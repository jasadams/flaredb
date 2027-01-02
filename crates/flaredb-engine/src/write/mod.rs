//! Writing rows into a table as a stream: the one path rows take into a table's
//! in-memory segments and from there into Iceberg.
//!
//! A [`TableWriter`] is one source writing one table. Each of its partitions is
//! a [`PartitionWriter`] that takes Arrow batches with the source position of
//! their last row. A batch is visible to queries when the call that wrote it
//! returns. It is saved once a segment holding it has been committed to Iceberg
//! together with that position, which [`PartitionWriter::saved_offset`] then
//! reports, also after a restart: resend everything after it.
//!
//! A save that has started runs to its end in a task of its own. Dropping the
//! call that was waiting for it, as a timeout does, only stops the waiting.

mod save;
mod stream;

pub use stream::{RunningStream, StreamConnector, StreamStart, StreamStats};

use std::fmt;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::memory_pool::MemoryPool;
use tokio::sync::{OwnedMutexGuard, watch};

use crate::catalog::Catalog;
use crate::iceberg_sink::{IcebergSink, OffsetWatermark};
use crate::indexer::IndexQueue;
use crate::ingestion::config::{
    DEFAULT_MAX_ROWS_PER_SEGMENT, DEFAULT_MAX_SEGMENT_BYTES, DEFAULT_MAX_SEGMENT_DURATION,
};
use crate::ingestion::live_table::LiveTable;
use crate::ingestion::mutable_segment::MutableSegment;
use crate::ingestion::reservation::IngestMemoryReservation;
use crate::ingestion::transform::{TransformConfig, apply_transforms};
use crate::upsert::manager::{Admission, PartitionUpsertManager};

/// No position has been saved.
const NO_OFFSET: i64 = i64::MIN;

/// When a partition's in-memory segment is saved.
#[derive(Debug, Clone, Copy)]
pub struct SegmentLimits {
    pub max_rows: usize,
    /// Also the memory reserved: two segments of this size per partition.
    pub max_bytes: u64,
    /// The oldest a segment may get. It is checked when the writer is called.
    pub max_duration: Option<Duration>,
}

impl Default for SegmentLimits {
    /// What a table with no settings of its own is saved by.
    fn default() -> Self {
        Self {
            max_rows: DEFAULT_MAX_ROWS_PER_SEGMENT,
            max_bytes: DEFAULT_MAX_SEGMENT_BYTES,
            max_duration: DEFAULT_MAX_SEGMENT_DURATION,
        }
    }
}

/// Why a write was not accepted, or a save did not happen.
#[derive(Debug)]
pub enum WriteError {
    /// The writer is closed: its table was dropped or its stream stopped.
    Closed,
    /// Saving failed, so this writer accepts nothing more. The saved position
    /// did not move past what Iceberg holds.
    Failed(anyhow::Error),
    /// The table's transforms cannot take this batch. The writer stays usable.
    Rejected(anyhow::Error),
    /// The batch is larger than a whole segment may be.
    TooLarge { required: u64, limit: u64 },
    /// The offset does not come after the last one the partition took. Rows
    /// saved under a reused position would be lost, so they are refused.
    OffsetNotIncreasing { offset: i64, last: i64 },
    /// The batch could not be added.
    Other(anyhow::Error),
}

impl fmt::Display for WriteError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed => formatter.write_str("the writer is closed"),
            Self::Failed(error) => write!(formatter, "saving failed: {error:#}"),
            Self::Rejected(error) | Self::Other(error) => write!(formatter, "{error:#}"),
            Self::TooLarge { required, limit } => write!(
                formatter,
                "batch cannot fit: it needs {required} bytes and max_segment_bytes is {limit}"
            ),
            Self::OffsetNotIncreasing { offset, last } => write!(
                formatter,
                "offset {offset} does not come after {last}, the last offset this partition took"
            ),
        }
    }
}

impl std::error::Error for WriteError {}

/// What a partition has done since its writer was opened.
#[derive(Debug)]
pub struct PartitionStats {
    pub(crate) rows_written: AtomicU64,
    pub(crate) saves: AtomicU64,
    saved_offset: AtomicI64,
    /// When the last save completed, in milliseconds since the Unix epoch.
    saved_at: AtomicI64,
    save_failed: AtomicBool,
}

/// `saved_at` before any save.
const NEVER_SAVED: i64 = i64::MIN;

/// A partition nothing has been written to or saved for.
impl Default for PartitionStats {
    fn default() -> Self {
        Self::new(None)
    }
}

impl PartitionStats {
    pub(crate) const fn new(saved_offset: Option<i64>) -> Self {
        Self {
            rows_written: AtomicU64::new(0),
            saves: AtomicU64::new(0),
            saved_offset: AtomicI64::new(match saved_offset {
                Some(offset) => offset,
                None => NO_OFFSET,
            }),
            saved_at: AtomicI64::new(NEVER_SAVED),
            save_failed: AtomicBool::new(false),
        }
    }

    /// Rows accepted.
    pub fn rows_written(&self) -> u64 {
        self.rows_written.load(Ordering::Relaxed)
    }

    /// Saves completed.
    pub fn saves(&self) -> u64 {
        self.saves.load(Ordering::Relaxed)
    }

    /// When the last save completed.
    pub fn last_save_at(&self) -> Option<DateTime<Utc>> {
        Some(self.saved_at.load(Ordering::Relaxed))
            .filter(|millis| *millis != NEVER_SAVED)
            .and_then(DateTime::from_timestamp_millis)
    }

    /// Whether a save of this partition failed, which fails its writer.
    pub fn save_failed(&self) -> bool {
        self.save_failed.load(Ordering::Relaxed)
    }

    /// The offset of the last row Iceberg holds.
    pub fn saved_offset(&self) -> Option<i64> {
        Some(self.saved_offset.load(Ordering::Relaxed)).filter(|offset| *offset != NO_OFFSET)
    }

    fn complete_save(&self, offset: i64) {
        self.saved_offset.store(offset, Ordering::Relaxed);
        self.saved_at
            .store(Utc::now().timestamp_millis(), Ordering::Relaxed);
        self.saves.fetch_add(1, Ordering::Relaxed);
    }
}

/// What a [`TableWriter`] is built from: the engine's parts for one table. A
/// program using the engine does not build one.
pub struct WriterParts {
    pub table_name: String,
    /// The name the saved positions are recorded under.
    pub source: String,
    pub limits: SegmentLimits,
    pub schema: SchemaRef,
    pub transforms: Option<Vec<TransformConfig>>,
    pub upsert_manager: Option<Arc<Mutex<PartitionUpsertManager>>>,
    pub catalog: Arc<RwLock<Catalog>>,
    pub data_dir: PathBuf,
    pub provider: Arc<LiveTable>,
    pub bitmap_registry: crate::bitmap_registry::BitmapRegistry,
    pub iceberg_sink: Arc<IcebergSink>,
    /// The shared pool a save's star-tree build is counted in.
    pub memory_pool: Arc<dyn MemoryPool>,
    /// Where an index a save could not build is queued.
    pub index_queue: IndexQueue,
    /// The positions Iceberg recorded for the partitions this table already had.
    pub watermark: Option<OffsetWatermark>,
}

impl fmt::Debug for WriterParts {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WriterParts")
            .field("table_name", &self.table_name)
            .field("source", &self.source)
            .finish_non_exhaustive()
    }
}

struct TableCore {
    parts: WriterParts,
    /// The table's generation when the writer was opened: a save never commits
    /// into a table dropped and created again since.
    native_uuid: String,
    input_schema: SchemaRef,
    /// The table's worst-case memory, grown as partitions open.
    reservation: Mutex<Option<IngestMemoryReservation>>,
    aborted: AtomicBool,
    /// How many closes and stops are refusing writes: no more rows are taken,
    /// and what was taken is still saved. Counted, so that one giving up leaves
    /// the others' refusal in place.
    refusals: AtomicUsize,
    /// Set by [`TableWriter::close`], once everything was saved.
    saved_at_close: AtomicBool,
    /// Why saving failed, once it has.
    failure: watch::Sender<Option<String>>,
    partitions: Mutex<Vec<Arc<Partition>>>,
}

struct Partition {
    id: i32,
    stats: Arc<PartitionStats>,
    abandoned: AtomicBool,
    /// Held while a batch is added and while the segment is saved.
    state: Arc<tokio::sync::Mutex<PartitionState>>,
}

struct PartitionState {
    /// The segment taking rows. A save switches to a fresh empty successor and
    /// retires the old one from the published snapshot.
    segment: Arc<MutableSegment>,
    /// The offset of the last batch accepted, or the saved one.
    last_offset: Option<i64>,
}

/// One source writing into one table. Cloning shares the writer.
#[derive(Clone)]
pub struct TableWriter {
    core: Arc<TableCore>,
}

impl fmt::Debug for TableWriter {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TableWriter")
            .field("table", &self.core.parts.table_name)
            .field("source", &self.core.parts.source)
            .finish_non_exhaustive()
    }
}

impl TableWriter {
    /// Open the writer of one table over `reservation`, which holds nothing yet.
    ///
    /// # Errors
    /// The table is not in the catalog, or a lock is poisoned.
    pub fn new(parts: WriterParts, reservation: IngestMemoryReservation) -> Result<Self> {
        let native_uuid = parts
            .catalog
            .read()
            .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?
            .get_table(&parts.table_name)
            .with_context(|| format!("ingestion table '{}' missing", parts.table_name))?
            .table_uuid()
            .to_owned();
        let input_schema = input_schema(&parts.schema, parts.transforms.as_deref());
        Ok(Self {
            core: Arc::new(TableCore {
                parts,
                native_uuid,
                input_schema,
                reservation: Mutex::new(Some(reservation)),
                aborted: AtomicBool::new(false),
                refusals: AtomicUsize::new(0),
                saved_at_close: AtomicBool::new(false),
                failure: watch::Sender::new(None),
                partitions: Mutex::new(Vec::new()),
            }),
        })
    }

    /// The columns a batch written to this table has: the table's, without the
    /// ones its transforms derive.
    #[must_use]
    pub fn input_schema(&self) -> &SchemaRef {
        &self.core.input_schema
    }

    /// Open `partitions`, reserving memory for the ones not open yet. One that
    /// is open already is handed out again. The reservation is made for all of
    /// them or for none.
    ///
    /// # Errors
    /// The memory does not fit the shared pool, or a partition cannot be added
    /// to the table.
    pub fn open_partitions(&self, partitions: Range<i32>) -> Result<Vec<PartitionWriter>> {
        let mut open = self.core.partitions();
        // Looked at under the list's lock, so a close sees every partition.
        anyhow::ensure!(!self.core.refusing(), "the writer is closed");
        let added: Vec<i32> = partitions
            .clone()
            .filter(|id| !open.iter().any(|partition| partition.id == *id))
            .collect();
        self.core.reserve(added.len())?;
        for (position, id) in added.iter().enumerate() {
            match self.core.open_partition(*id) {
                Ok(partition) => open.push(partition),
                Err(error) => {
                    self.core.unreserve(added.len() - position);
                    return Err(error);
                }
            }
        }
        Ok(open
            .iter()
            .filter(|partition| partitions.contains(&partition.id))
            .map(|partition| PartitionWriter {
                core: Arc::clone(&self.core),
                partition: Arc::clone(partition),
            })
            .collect())
    }

    /// Save every partition's unsaved rows and position.
    ///
    /// # Errors
    /// A save failed, or a partition had stopped with rows it could not save;
    /// the others are saved first.
    pub async fn flush(&self) -> Result<(), WriteError> {
        // [`Self::close`] left nothing unsaved.
        if self.core.saved_at_close.load(Ordering::Acquire) {
            return Ok(());
        }
        let partitions = self.core.partitions().clone();
        let mut abandoned = None;
        for partition in partitions {
            if partition.abandoned.load(Ordering::Acquire) {
                abandoned = Some(partition.id);
                continue;
            }
            PartitionWriter {
                core: Arc::clone(&self.core),
                partition,
            }
            .flush()
            .await?;
        }
        abandoned.map_or(Ok(()), |id| {
            Err(WriteError::Failed(anyhow::anyhow!(
                "partition {id} stopped after an error"
            )))
        })
    }

    /// Whether the writer takes no more rows.
    pub(crate) fn is_closed(&self) -> bool {
        self.core.aborted.load(Ordering::Acquire)
    }

    /// Take no more rows, save everything, then close the writer and give its
    /// memory back. A write made meanwhile is refused with
    /// [`WriteError::Closed`].
    ///
    /// # Errors
    /// As [`Self::flush`]; the writer is then left open, as it is when the
    /// call is dropped before it returns.
    pub async fn close(&self) -> Result<(), WriteError> {
        let refusal = self.refuse_writes();
        if let Err(error) = self.flush().await {
            // Another close that saved everything closes the writer under this
            // one's feet.
            if !self.core.saved_at_close.load(Ordering::Acquire) {
                return Err(error);
            }
        }
        self.core.saved_at_close.store(true, Ordering::Release);
        refusal.keep();
        self.abort();
        self.release_memory();
        Ok(())
    }

    /// Take no more rows until the returned guard is dropped, or for good once
    /// it is kept. Every row accepted before is in a segment by the time the
    /// partition it went to can be locked.
    pub(crate) fn refuse_writes(&self) -> Refusal<'_> {
        self.core.refusals.fetch_add(1, Ordering::AcqRel);
        Refusal {
            core: &self.core,
            kept: false,
        }
    }

    /// Wait until no save is running: one whose caller stopped waiting runs on.
    pub(crate) async fn settle(&self) {
        let partitions = self.core.partitions().clone();
        for partition in partitions {
            drop(partition.state.lock().await);
        }
    }

    /// Stop taking and saving rows, for a table that is being dropped. A save
    /// waiting to retry wakes; one already inside an Iceberg commit finishes it.
    pub(crate) fn abort(&self) {
        self.core.aborted.store(true, Ordering::Release);
    }

    /// Return the reservation to the pool, once no rows are left in memory.
    pub(crate) fn release_memory(&self) {
        let reservation = match self.core.reservation.lock() {
            Ok(mut reservation) => reservation.take(),
            Err(poison) => poison.into_inner().take(),
        };
        drop(reservation);
    }
}

/// Writes refused for as long as this lives, see [`TableWriter::refuse_writes`].
pub(crate) struct Refusal<'a> {
    core: &'a TableCore,
    kept: bool,
}

impl Refusal<'_> {
    pub(crate) fn keep(mut self) {
        self.kept = true;
    }
}

impl Drop for Refusal<'_> {
    fn drop(&mut self) {
        if !self.kept {
            self.core.refusals.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

impl TableCore {
    /// The open partitions. A poisoned lock still exposes its intact list.
    fn partitions(&self) -> std::sync::MutexGuard<'_, Vec<Arc<Partition>>> {
        self.partitions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn refusing(&self) -> bool {
        self.refusals.load(Ordering::Acquire) > 0
    }

    fn reserve(&self, partitions: usize) -> Result<()> {
        self.reservation
            .lock()
            .map_err(|e| anyhow::anyhow!("ingestion reservation poisoned: {e}"))?
            .as_mut()
            .context("ingestion reservation already released")?
            .grow(partitions)
    }

    fn unreserve(&self, partitions: usize) {
        let result = self
            .reservation
            .lock()
            .map_err(|e| anyhow::anyhow!("ingestion reservation poisoned: {e}"))
            .and_then(|mut slot| {
                slot.as_mut()
                    .context("ingestion reservation already released")?
                    .shrink(partitions)
            });
        if let Err(error) = result {
            tracing::warn!(
                table = %self.parts.table_name,
                "ingestion reservation accounting out of step: {error:#}"
            );
        }
    }

    /// Give the table an empty segment for partition `id`, one past what is
    /// saved, and make it readable.
    fn open_partition(&self, id: i32) -> Result<Arc<Partition>> {
        let parts = &self.parts;
        let saved = parts.watermark.as_ref().and_then(|mark| mark.offset(id));
        let start = saved.map_or(0, |offset| offset + 1);
        let segment = Arc::new(
            if parts.upsert_manager.is_some() {
                MutableSegment::try_new_with_upsert(Arc::clone(&parts.schema), id, start)
            } else {
                MutableSegment::try_new(Arc::clone(&parts.schema), id, start)
            }
            .with_context(|| {
                format!("table '{}' cannot buffer partition {id}", parts.table_name)
            })?,
        );
        parts.provider.add_partition(&parts.table_name, &segment)?;
        Ok(Arc::new(Partition {
            id,
            stats: Arc::new(PartitionStats::new(saved)),
            abandoned: AtomicBool::new(false),
            state: Arc::new(tokio::sync::Mutex::new(PartitionState {
                segment,
                last_offset: saved,
            })),
        }))
    }

    /// Whether rows may still be written and saved.
    fn check_open(&self, partition: &Partition) -> Result<(), WriteError> {
        if self.aborted.load(Ordering::Acquire) {
            return Err(WriteError::Closed);
        }
        let failure = self.failure.borrow().clone();
        if let Some(failure) = failure {
            return Err(WriteError::Failed(anyhow::anyhow!(
                "an earlier save failed: {failure}"
            )));
        }
        if partition.abandoned.load(Ordering::Acquire) {
            return Err(WriteError::Failed(anyhow::anyhow!(
                "partition {} stopped after an error",
                partition.id
            )));
        }
        Ok(())
    }

    /// Whether rows may still be taken.
    fn check_takes_rows(&self, partition: &Partition) -> Result<(), WriteError> {
        if self.refusing() {
            return Err(WriteError::Closed);
        }
        self.check_open(partition)
    }

    /// Whether the segment has reached a limit.
    fn due(&self, segment: &MutableSegment) -> bool {
        let limits = self.parts.limits;
        segment.num_rows() > 0
            && (segment.num_rows() >= limits.max_rows
                || limits
                    .max_duration
                    .is_some_and(|duration| segment.created_at().elapsed() >= duration)
                || segment.estimated_bytes() >= limits.max_bytes)
    }

    /// The rows the segment takes for `batch`: with the table's derived columns.
    fn transform(&self, batch: &RecordBatch) -> Result<RecordBatch, WriteError> {
        match &self.parts.transforms {
            Some(transforms) if batch.num_rows() > 0 => {
                crate::blocking::in_place(|| apply_transforms(batch, transforms))
                    .map_err(WriteError::Rejected)
            }
            _ => Ok(batch.clone()),
        }
    }

    /// Add one transformed batch to the partition and publish it to readers: the
    /// whole batch or none of it.
    fn append(
        &self,
        partition: &Partition,
        state: &mut PartitionState,
        batch: &RecordBatch,
        offset: i64,
    ) -> Result<(), WriteError> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        if let Some(last) = state.last_offset
            && offset <= last
        {
            return Err(WriteError::OffsetNotIncreasing { offset, last });
        }
        let parts = &self.parts;
        self.check_size(batch)?;
        Admission::new(
            &parts.provider,
            &state.segment,
            parts.upsert_manager.as_deref(),
            &parts.bitmap_registry,
            &parts.table_name,
        )
        .append(batch, offset)
        .map_err(WriteError::Other)?;
        state.last_offset = Some(offset);
        partition.stats.rows_written.fetch_add(
            u64::try_from(batch.num_rows()).map_err(|e| WriteError::Other(e.into()))?,
            Ordering::Relaxed,
        );
        Ok(())
    }

    /// Refuse a batch no empty segment could hold.
    fn check_size(&self, batch: &RecordBatch) -> Result<(), WriteError> {
        let limit = self.parts.limits.max_bytes;
        let required = batch_bytes(batch, limit)?;
        if required > limit {
            return Err(WriteError::TooLarge { required, limit });
        }
        Ok(())
    }
}

/// The bytes `batch`'s own rows take. The size of its buffers is cheaper to ask
/// for and never less, so it is the answer while it fits in `room`; a slice of a
/// larger batch reports its whole parent's, and is then measured by its rows.
fn batch_bytes(batch: &RecordBatch, room: u64) -> Result<u64, WriteError> {
    let allocated: u64 = batch
        .columns()
        .iter()
        .map(|column| column.get_array_memory_size() as u64)
        .sum();
    if allocated <= room {
        return Ok(allocated);
    }
    batch
        .columns()
        .iter()
        .map(|column| column.to_data().get_slice_memory_size())
        .try_fold(0_u64, |sum, size| size.map(|size| sum + size as u64))
        .map_err(|e| WriteError::Other(e.into()))
}

/// One partition of a [`TableWriter`]. Cloning shares the partition.
#[derive(Clone)]
pub struct PartitionWriter {
    core: Arc<TableCore>,
    partition: Arc<Partition>,
}

impl fmt::Debug for PartitionWriter {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PartitionWriter")
            .field("table", &self.core.parts.table_name)
            .field("partition", &self.partition.id)
            .finish_non_exhaustive()
    }
}

impl PartitionWriter {
    #[must_use]
    pub fn partition(&self) -> i32 {
        self.partition.id
    }

    /// The writer of the whole table.
    #[must_use]
    pub fn table(&self) -> TableWriter {
        TableWriter {
            core: Arc::clone(&self.core),
        }
    }

    /// What this partition has done.
    #[must_use]
    pub fn stats(&self) -> Arc<PartitionStats> {
        Arc::clone(&self.partition.stats)
    }

    /// The offset of the last row Iceberg holds, read back after a restart.
    /// Everything after it is to be sent again.
    #[must_use]
    pub fn saved_offset(&self) -> Option<i64> {
        self.partition.stats.saved_offset()
    }

    /// Give up on this partition: the rows it has not saved stay unsaved, and it
    /// takes no more.
    pub fn abandon(&self) {
        self.partition.abandoned.store(true, Ordering::Release);
    }

    async fn lock(&self) -> OwnedMutexGuard<PartitionState> {
        Arc::clone(&self.partition.state).lock_owned().await
    }

    /// The partition, locked for adding rows.
    async fn lock_for_rows(&self) -> Result<OwnedMutexGuard<PartitionState>, WriteError> {
        let state = self.lock().await;
        self.core.check_takes_rows(&self.partition)?;
        Ok(state)
    }

    /// Save the segment, waiting for the table's turn to commit: one save at a
    /// time per table, with `.load`, from the capture through publication, so
    /// the Iceberg commit order is the publication order.
    async fn save_in_turn(
        &self,
        state: OwnedMutexGuard<PartitionState>,
    ) -> Result<OwnedMutexGuard<PartitionState>, WriteError> {
        let seal = self.core.parts.provider.seal_lock().lock_owned().await;
        // The save waited for may have failed, and nothing is written after that.
        self.core.check_open(&self.partition)?;
        self.core.save_to_end(&self.partition, state, seal).await
    }

    /// Wait until a save of the table has failed, whoever made it: the writer
    /// takes no more rows from then on, which the next call reports. A caller
    /// with nothing to write waits for this too.
    pub async fn failed(&self) {
        let mut failure = self.core.failure.subscribe();
        // The sender lives in the core this writer holds.
        let _ = failure.wait_for(Option::is_some).await;
    }

    /// Write `batch`, whose last row is at `offset` in the source, waiting while
    /// the partition's segment is full. Offsets must increase. The whole batch
    /// is added or none of it, and it is visible to queries on `Ok`, which does
    /// not mean saved: see [`Self::saved_offset`] and [`Self::flush`]. A
    /// segment with rows that the batch would take past a limit is saved first,
    /// and one the batch fills is saved before the call returns.
    ///
    /// A call dropped before it returns may have added the batch: sending it
    /// again is then refused with [`WriteError::OffsetNotIncreasing`].
    ///
    /// # Errors
    /// See [`WriteError`].
    pub async fn write(&self, batch: &RecordBatch, offset: i64) -> Result<(), WriteError> {
        // Once, before the segment is asked for room, which the derived columns
        // take too.
        let batch = self.core.transform(batch)?;
        let mut state = self.room_for(&batch).await?;
        // Copying a batch into the segment takes a while, and an upsert table's
        // admission also reads and writes the key index.
        crate::blocking::in_place(|| {
            self.core
                .append(&self.partition, &mut state, &batch, offset)
        })?;
        drop(state);
        // Save a segment this batch filled. A failure here is reported by the
        // next call, because the batch itself was accepted.
        match self.save_due().await {
            Ok(_) | Err(WriteError::Closed) => {}
            Err(error) => tracing::error!(
                table = %self.core.parts.table_name,
                partition = self.partition.id,
                "{error}"
            ),
        }
        Ok(())
    }

    /// The partition, locked for adding `batch`, after waiting while the segment
    /// has no room for it.
    async fn room_for(
        &self,
        batch: &RecordBatch,
    ) -> Result<OwnedMutexGuard<PartitionState>, WriteError> {
        let mut state = self.lock_for_rows().await?;
        if self.core.due(&state.segment) || self.would_overflow(&state.segment, batch)? {
            state = self.save_in_turn(state).await?;
        }
        Ok(state)
    }

    /// Whether adding `batch` to a segment that has rows could take it past its
    /// row limit or past what is reserved for it.
    fn would_overflow(
        &self,
        segment: &MutableSegment,
        batch: &RecordBatch,
    ) -> Result<bool, WriteError> {
        if batch.num_rows() <= 1 || segment.num_rows() == 0 {
            return Ok(false);
        }
        if batch.num_rows()
            > self
                .core
                .parts
                .limits
                .max_rows
                .saturating_sub(segment.num_rows())
        {
            return Ok(true);
        }
        let room = self
            .core
            .parts
            .limits
            .max_bytes
            .saturating_sub(segment.estimated_bytes());
        Ok(batch_bytes(batch, room)? > room)
    }

    /// Save the partition's segment if it has reached a limit, waiting for the
    /// table's turn to commit, and give the time its age will next make it due:
    /// `None` for a segment with no rows or no age limit. A caller with nothing
    /// to write calls this again then.
    ///
    /// # Errors
    /// The writer is closed or failed, or the save failed.
    pub async fn save_due(&self) -> Result<Option<Instant>, WriteError> {
        let mut state = self.lock_for_rows().await?;
        if self.core.due(&state.segment) {
            state = self.save_in_turn(state).await?;
        }
        let age_limit = self.core.parts.limits.max_duration;
        let due = age_limit
            .filter(|_| state.segment.num_rows() > 0)
            .and_then(|limit| state.segment.created_at().checked_add(limit));
        drop(state);
        Ok(due)
    }

    /// Save the rows of this partition that are not saved, waiting for the
    /// table's turn to commit.
    ///
    /// # Errors
    /// The writer is closed or failed, or the save failed.
    pub async fn flush(&self) -> Result<(), WriteError> {
        let state = self.lock().await;
        self.core.check_open(&self.partition)?;
        if state.segment.num_rows() == 0 {
            drop(state);
            return Ok(());
        }
        self.save_in_turn(state).await.map(drop)
    }
}

/// The table's columns a writer supplies: all but those its transforms derive.
fn input_schema(schema: &SchemaRef, transforms: Option<&[TransformConfig]>) -> SchemaRef {
    transforms.map_or_else(
        || Arc::clone(schema),
        |transforms| {
            let derived: std::collections::HashSet<&str> = transforms
                .iter()
                .map(|transform| transform.derived_column.as_str())
                .collect();
            let base: Vec<_> = schema
                .fields()
                .iter()
                .filter(|field| !derived.contains(field.name().as_str()))
                .cloned()
                .collect();
            Arc::new(Schema::new(base))
        },
    )
}

/// Report how many segments `table` has.
pub(crate) fn record_segment_count(table: &str, segments: usize) {
    // A gauge is a float; no table has more segments than one holds exactly.
    let segments = f64::from(u32::try_from(segments).unwrap_or(u32::MAX));
    metrics::gauge!("flaredb_segments_total", "table" => table.to_owned()).set(segments);
}
