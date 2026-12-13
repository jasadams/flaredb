//! One table's worst-case ingestion memory, reserved from the shared pool.
//!
//! A mutable segment seals once it reaches [`IngestionConfig::max_segment_bytes`],
//! and each partition also holds its fixed native receive queue. The dispatcher
//! seals inline, so no successor fills during a seal: what coexists is the
//! segment being sealed and its dictionary-encoded capture (plus the sorted
//! chunks taken from that capture when the sort column is unordered). One
//! partition can therefore hold **two** full segments at once, which bounds a
//! table's ingestion memory at `partitions × (2 × max_segment_bytes + queue)`.
//! An out-of-order sort column adds its sort key and sort scratch on top of the
//! figure during the seal: the merged key, `sort_to_indices`' temporary
//! (value, index) array, and the 4 B/row sorted indices. That matters for a
//! narrow table whose sort key is most of each row; FLA-200-shaped rows stay
//! inside the figure (measured 225 MiB growth for a 128 MiB segment against the
//! 256 MiB figure).
//! The table reserves that figure once, up front, against the same `DataFusion`
//! memory pool that queries and the decoded-column cache use. Every partition
//! context shares the reservation slot, so dropping the source returns it only
//! after the last running task context drops. There is no per-batch accounting:
//! a table either fits and runs inside its reservation or does not start.
//! Segments kept alive by readers' snapshots after a seal, the aggregation
//! snapshot caches, and the star-tree/inverted/range sidecar builders' working
//! memory and the plain-text copy built for them are not part of the figure.

use std::fmt;
use std::sync::Arc;

use anyhow::{Context, Result};
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};

use super::config::IngestionConfig;

/// Native receive queue one partition holds, in KiB. It is part of the figure
/// because the queue is memory the table owns for as long as it ingests.
pub(crate) const NATIVE_QUEUE_KIB: usize = 256;

/// Human-readable pool limit used by reservation errors and diagnostics.
pub(crate) fn format_memory_limit(limit: &MemoryLimit) -> String {
    match limit {
        MemoryLimit::Finite(bytes) => format!("{bytes} bytes"),
        MemoryLimit::Infinite | MemoryLimit::Unknown => "unlimited".to_owned(),
    }
}

/// Bytes of one partition's native receive queue.
pub const fn native_queue_bytes() -> usize {
    NATIVE_QUEUE_KIB * 1024
}

/// Worst-case bytes one partition of this table holds.
///
/// That is `2 × max_segment_bytes` (the segment and its dictionary-encoded
/// capture a seal builds from it, plus the sorted chunks of an unordered sort
/// column) plus its native receive queue.
///
/// It does not include the sort key and sort scratch an out-of-order sort column
/// holds during the seal: the merged key, `sort_to_indices`' temporary
/// (value, index) array, and the 4 B/row sorted indices. Those come on top and
/// matter for a narrow table whose sort key is most of each row; FLA-200-shaped
/// rows stay inside the figure (measured 225 MiB growth for a 128 MiB segment
/// against 256 MiB).
///
/// A segment can exceed `max_segment_bytes` by at most the batch that crossed
/// the threshold, because the check runs after every append; that overshoot is
/// bounded by one record and is not part of the figure.
///
/// # Errors
/// The byte limit does not fit `usize`.
pub fn per_partition_bytes(config: &IngestionConfig) -> Result<usize> {
    let segment = usize::try_from(config.max_segment_bytes)
        .context("max_segment_bytes exceeds usize")?
        .checked_mul(2)
        .context("2 x max_segment_bytes exceeds usize")?;
    segment
        .checked_add(native_queue_bytes())
        .context("per-partition ingestion reservation overflow")
}

/// A table's registered consumer and reservation on the shared memory pool.
///
/// The reservation grows by one partition's share when the partition watcher
/// adds a partition. Dropping it releases everything the table held.
#[derive(Debug)]
pub struct IngestMemoryReservation {
    table: String,
    per_partition_bytes: usize,
    partitions: usize,
    reservation: MemoryReservation,
    pool: Arc<dyn MemoryPool>,
}

impl IngestMemoryReservation {
    /// Register one consumer for `config.table_name` and reserve nothing yet.
    ///
    /// # Errors
    /// The table's per-partition figure cannot be computed.
    pub fn register(pool: &Arc<dyn MemoryPool>, config: &IngestionConfig) -> Result<Self> {
        let per_partition_bytes = per_partition_bytes(config)?;
        let reservation = MemoryConsumer::new(format!("ingest:{}", config.table_name))
            .with_can_spill(false)
            .register(pool);
        Ok(Self {
            table: config.table_name.clone(),
            per_partition_bytes,
            partitions: 0,
            reservation,
            pool: Arc::clone(pool),
        })
    }

    /// Reserve `additional` more partitions' worth.
    ///
    /// # Errors
    /// The pool cannot grant the growth. The error names the table, the figure
    /// and the pool's limit and current use.
    pub fn grow(&mut self, additional: usize) -> Result<()> {
        if additional == 0 {
            return Ok(());
        }
        let added = additional
            .checked_mul(self.per_partition_bytes)
            .context("ingestion reservation growth overflow")?;
        let needed = self
            .reservation
            .size()
            .checked_add(added)
            .context("ingestion reservation size overflow")?;
        let partitions = self
            .partitions
            .checked_add(additional)
            .context("ingestion partition count overflow")?;
        self.reservation.try_grow(added).map_err(|error| {
            IngestReservationError {
                message: format!(
                    "ingestion for table '{}' cannot reserve {} bytes for {} partition(s) x {} bytes (2 x max_segment_bytes + {} byte native queue for the segment and its dictionary capture during a seal): pool limit {} with {} already reserved: {error}",
                    self.table,
                    needed,
                    partitions,
                    self.per_partition_bytes,
                    native_queue_bytes(),
                    self.limit(),
                    self.pool.reserved(),
                ),
            }
        })?;
        self.partitions = partitions;
        Ok(())
    }

    /// Give back `removed` partitions' shares after a partition failed to
    /// register. The figure returns to exactly the partitions that started.
    pub fn shrink(&mut self, removed: usize) -> Result<()> {
        if removed == 0 {
            return Ok(());
        }
        let bytes = removed
            .checked_mul(self.per_partition_bytes)
            .context("ingestion reservation shrink overflow")?;
        self.reservation
            .try_shrink(bytes)
            .context("ingestion reservation shrink")?;
        self.partitions = self
            .partitions
            .checked_sub(removed)
            .context("ingestion reservation partition underflow")?;
        Ok(())
    }

    /// Bytes this table holds in the pool.
    pub fn bytes(&self) -> usize {
        self.reservation.size()
    }

    /// Partitions the reservation covers.
    pub const fn partitions(&self) -> usize {
        self.partitions
    }

    fn limit(&self) -> String {
        format_memory_limit(&self.pool.memory_limit())
    }
}

/// The table's worst case cannot be reserved on the shared pool.
#[derive(Debug)]
pub struct IngestReservationError {
    message: String,
}

impl fmt::Display for IngestReservationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for IngestReservationError {}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::execution::memory_pool::GreedyMemoryPool;

    fn config(table: &str, max_segment_bytes: u64) -> IngestionConfig {
        let mut config = IngestionConfig::new(
            "localhost:9092".to_owned(),
            format!("{table}-topic"),
            table.to_owned(),
            format!("{table}-group"),
        );
        config.max_segment_bytes = max_segment_bytes;
        config
    }

    fn pool(limit: usize) -> Arc<dyn MemoryPool> {
        Arc::new(GreedyMemoryPool::new(limit))
    }

    #[test]
    fn a_table_with_the_default_byte_limit_reserves_the_default_figure() {
        let config = IngestionConfig::new(
            "localhost:9092".to_owned(),
            "events-topic".to_owned(),
            "events".to_owned(),
            "events-group".to_owned(),
        );
        let default = usize::try_from(crate::ingestion::config::DEFAULT_MAX_SEGMENT_BYTES).unwrap();
        assert_eq!(
            per_partition_bytes(&config).unwrap(),
            2 * default + native_queue_bytes()
        );
        let pool = pool(2 * default + native_queue_bytes());
        let mut reservation = IngestMemoryReservation::register(&pool, &config).unwrap();
        reservation.grow(1).unwrap();
        assert_eq!(reservation.bytes(), 2 * default + native_queue_bytes());
    }

    #[test]
    fn the_figure_is_max_segment_bytes_plus_the_native_queue() {
        let config = config("events", 1_048_576);
        assert_eq!(
            per_partition_bytes(&config).unwrap(),
            2 * 1_048_576 + native_queue_bytes()
        );
    }

    #[test]
    fn two_tables_only_fit_one_and_the_second_is_refused_clearly() {
        let pool = pool(5 * 1024 * 1024);
        let mut first =
            IngestMemoryReservation::register(&pool, &config("first", 1_048_576)).unwrap();
        first.grow(1).unwrap();
        let error = IngestMemoryReservation::register(&pool, &config("second", 2 * 1024 * 1024))
            .unwrap()
            .grow(1)
            .unwrap_err()
            .to_string();
        assert!(error.contains("table 'second'"), "{error}");
        assert!(error.contains("4456448"), "{error}");
        assert!(error.contains("pool limit 5242880 bytes"), "{error}");
        assert_eq!(
            first.partitions(),
            1,
            "the refused table did not affect the first"
        );
        assert_eq!(first.bytes(), 2 * 1_048_576 + native_queue_bytes());
        first.grow(1).unwrap();
        assert_eq!(first.bytes(), 2 * (2 * 1_048_576 + native_queue_bytes()));
    }

    #[test]
    fn partition_growth_that_does_not_fit_names_table_and_the_pool() {
        let pool = pool(3 * 1024 * 1024);
        let mut reservation =
            IngestMemoryReservation::register(&pool, &config("events", 1_048_576)).unwrap();
        reservation.grow(1).unwrap();
        let error = reservation.grow(1).unwrap_err().to_string();
        assert!(error.contains("table 'events'"), "{error}");
        assert!(error.contains("2 partition(s)"), "{error}");
        assert!(error.contains("pool limit 3145728 bytes"), "{error}");
        assert_eq!(
            reservation.partitions(),
            1,
            "a refused growth reserves nothing"
        );
    }

    #[test]
    fn a_failed_partition_registration_gives_exactly_its_share_back() {
        let pool = pool(5 * 1024 * 1024);
        let mut reservation =
            IngestMemoryReservation::register(&pool, &config("events", 1_048_576)).unwrap();
        reservation.grow(2).unwrap();
        reservation.shrink(1).unwrap();
        assert_eq!(reservation.partitions(), 1);
        assert_eq!(reservation.bytes(), 2 * 1_048_576 + native_queue_bytes());
        assert_eq!(pool.reserved(), reservation.bytes());
    }

    #[test]
    fn dropping_the_reservation_returns_its_bytes() {
        let pool = pool(5 * 1024 * 1024);
        let mut reservation =
            IngestMemoryReservation::register(&pool, &config("events", 1_048_576)).unwrap();
        reservation.grow(2).unwrap();
        assert!(pool.reserved() > 0);
        drop(reservation);
        assert_eq!(pool.reserved(), 0);
    }
}
