use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::record_batch::RecordBatch;
use roaring::RoaringBitmap;
use xxhash_rust::xxh64::xxh64;

use crate::ingestion::mutable_segment::MutableSegment;

const COLUMN_SEPARATOR: u8 = 0xFF;
const NULL_MARKER: u8 = 0x00;

/// Identifies which segment holds a record.
#[derive(Debug, Clone)]
pub enum SegmentRef {
    Mutable(Arc<MutableSegment>),
    Immutable { segment_id: String },
}

/// Pinpoints a record's location: which segment and which row.
#[derive(Debug, Clone)]
pub struct RecordLocation {
    pub segment_ref: SegmentRef,
    pub doc_id: u32,
}

/// Per-partition primary key index for upsert deduplication.
///
/// Maintains a `HashMap<u64, RecordLocation>` mapping hashed primary keys to
/// their current location across all segments (mutable and immutable) in a
/// single Kafka partition.
#[derive(Debug, Clone)]
pub struct PartitionUpsertManager {
    primary_key_columns: Vec<String>,
    pk_index: HashMap<u64, RecordLocation>,
    /// Entries visited by per-segment retains in this manager. Test-only: proves
    /// startup recovery is insert-only and a seal rebuild retains exactly once.
    #[cfg(test)]
    retain_visits: std::cell::Cell<u64>,
}

impl PartitionUpsertManager {
    pub fn new(primary_key_columns: Vec<String>) -> Self {
        Self {
            primary_key_columns,
            pk_index: HashMap::new(),
            #[cfg(test)]
            retain_visits: std::cell::Cell::new(0),
        }
    }

    /// Insert or replace a record in the PK index.
    ///
    /// Returns the old `RecordLocation` if the PK already existed (caller must
    /// invalidate that row), or `None` if this is a new PK.
    pub(crate) fn add_record(
        &mut self,
        pk_hash: u64,
        segment_ref: SegmentRef,
        doc_id: u32,
    ) -> Option<RecordLocation> {
        self.pk_index.insert(
            pk_hash,
            RecordLocation {
                segment_ref,
                doc_id,
            },
        )
    }

    /// Hash the primary key columns for a specific row in a batch.
    ///
    /// Concatenates each PK column's value with a 0xFF separator byte,
    /// then hashes the result with xxhash64.
    pub fn hash_primary_key(&self, batch: &RecordBatch, row: usize) -> Result<u64> {
        if row >= batch.num_rows() {
            bail!(
                "row index {row} out of bounds for batch with {} rows",
                batch.num_rows()
            );
        }

        let mut buf = Vec::with_capacity(64);

        for (i, col_name) in self.primary_key_columns.iter().enumerate() {
            if i > 0 {
                buf.push(COLUMN_SEPARATOR);
            }

            let col_idx = batch.schema().index_of(col_name).map_err(|_| {
                anyhow::anyhow!("primary key column '{col_name}' not found in batch")
            })?;

            let array = batch.column(col_idx);

            if array.is_null(row) {
                buf.push(NULL_MARKER);
                continue;
            }

            append_value_to_buf(array.as_ref(), row, &mut buf)
                .with_context(|| format!("failed to hash PK column '{col_name}'"))?;
        }

        Ok(xxh64(&buf, 0))
    }

    /// Re-point all entries currently referencing the mutable segment to
    /// an immutable segment after a flush.
    ///
    /// **Important:** After `freeze()` compacts invalidated rows, the mutable
    /// `doc_id` values no longer correspond to Parquet row positions. Callers
    /// MUST call [`Self::rebuild_segment_index_from_batches`] immediately after
    /// this method to correct the `doc_id` values from the written data file.
    #[cfg(test)]
    pub(crate) fn remap_mutable_to_immutable(&mut self, new_segment_id: &str) {
        for loc in self.pk_index.values_mut() {
            if matches!(&loc.segment_ref, SegmentRef::Mutable(_)) {
                loc.segment_ref = SegmentRef::Immutable {
                    segment_id: new_segment_id.to_owned(),
                };
            }
        }
    }

    /// Re-point only this published source; other partitions remain mutable.
    pub(crate) fn remap_source_to_immutable(
        &mut self,
        source: &Arc<MutableSegment>,
        new_segment_id: &str,
    ) {
        for location in self.pk_index.values_mut() {
            if matches!(&location.segment_ref, SegmentRef::Mutable(segment) if Arc::ptr_eq(segment, source))
            {
                location.segment_ref = SegmentRef::Immutable {
                    segment_id: new_segment_id.to_owned(),
                };
            }
        }
    }

    /// Rebuild PK index entries for a single immutable segment from its rows,
    /// removing the stale entries that point to it first.
    ///
    /// Single-copy (M3): a sealed segment has no local Parquet — its rows are read
    /// back from the Iceberg copy (the sealed source of truth), in committed order,
    /// and re-indexed with correct `doc_id`s.
    pub fn rebuild_segment_index_from_batches(
        &mut self,
        segment_id: &str,
        batches: &[RecordBatch],
        bitmap: Option<&RoaringBitmap>,
    ) -> Result<()> {
        let staged = self.stage_segment_index(segment_id, batches, bitmap)?;
        self.apply_staged_segment_index(segment_id, staged);
        Ok(())
    }

    pub fn len(&self) -> usize {
        self.pk_index.len()
    }

    /// Whether the PK index is empty.
    pub fn is_empty(&self) -> bool {
        self.pk_index.is_empty()
    }

    /// Evict PK index entries for the oldest segments when the index exceeds
    /// `max_entries`.
    ///
    /// Segments are sorted lexicographically by ID — this works for both the
    /// deterministic `{table}__p{partition}__o{offset}` format (higher offsets
    /// are newer) and legacy ULID-based IDs (ULIDs are time-ordered). Starting
    /// from the oldest segment, all entries for that segment are removed until
    /// the index is at or below the cap.
    ///
    /// Returns the total number of entries evicted. Mutable segment entries are
    /// never evicted (they represent in-flight data not yet flushed).
    /// Apply the table's `max_entries` cap, if it has one, and log what it evicted.
    pub fn enforce_max_entries(&mut self, max_entries: Option<usize>, table_name: &str) {
        if let Some(max_entries) = max_entries {
            let evicted = self.evict_if_over_cap(max_entries, table_name);
            if evicted > 0 {
                tracing::info!(
                    table = table_name,
                    evicted,
                    remaining = self.len(),
                    max_entries,
                    "evicted PK index entries for oldest segments",
                );
            }
        }
    }

    pub fn evict_if_over_cap(&mut self, max_entries: usize, table_name: &str) -> usize {
        if self.pk_index.len() <= max_entries {
            return 0;
        }

        // Collect distinct immutable segment IDs.
        // Uses owned Strings so the borrow on `pk_index` is released before
        // we call `retain()`.
        let mut segment_ids: Vec<String> = self
            .pk_index
            .values()
            .filter_map(|loc| {
                if let SegmentRef::Immutable { segment_id } = &loc.segment_ref {
                    Some(segment_id.clone())
                } else {
                    None
                }
            })
            .collect();
        segment_ids.sort_unstable();
        segment_ids.dedup();

        let mut total_evicted: usize = 0;

        for seg_id in &segment_ids {
            if self.pk_index.len() <= max_entries {
                break;
            }

            let before = self.pk_index.len();
            self.pk_index.retain(|_, loc| {
                !matches!(
                    &loc.segment_ref,
                    SegmentRef::Immutable { segment_id } if segment_id == seg_id
                )
            });
            let removed = before - self.pk_index.len();

            total_evicted += removed;

            tracing::info!(
                table = table_name,
                segment_id = %seg_id,
                entries_removed = removed,
                remaining = self.pk_index.len(),
                "evicted PK index entries for old segment",
            );
        }

        if total_evicted > 0 {
            metrics::counter!(
                "flaredb_pk_index_evictions_total",
                "table" => table_name.to_owned()
            )
            .increment(total_evicted as u64);
        }

        total_evicted
    }

    /// Restore an unpublished update while the table writer lock and manager
    /// lock are held. Authoritative PK backing remains storage-owned.
    pub(crate) fn restore_record(&mut self, pk_hash: u64, previous: Option<RecordLocation>) {
        if let Some(previous) = previous {
            self.pk_index.insert(pk_hash, previous);
        } else {
            self.pk_index.remove(&pk_hash);
        }
    }

    /// Look up the record location for a given PK hash.
    ///
    /// Returns `None` if the key is not in the index. Used by the PK index
    /// optimizer for sub-millisecond point lookups on upsert tables.
    pub fn lookup(&self, pk_hash: u64) -> Option<&RecordLocation> {
        self.pk_index.get(&pk_hash)
    }

    /// Convenience wrapper around [`hash_pk_bytes`] for callers that have a
    /// manager instance.
    pub fn hash_pk_values(&self, values: &[&[u8]]) -> u64 {
        hash_pk_bytes(values)
    }

    /// Get the primary key column names.
    pub fn primary_key_columns(&self) -> &[String] {
        &self.primary_key_columns
    }

    /// Derive each immutable segment's valid (still-current) doc-id set from the
    /// rebuilt PK index: a `doc_id` is valid iff the index still points at it for
    /// its primary key. This is the **ground-truth validity** a reader with no
    /// local config reconstructs from committed data, independent of any published /
    /// shared validity bitmap (which can lag the writer's live state). Build the
    /// index over ALL physical rows (no input bitmap) oldest-first first, then
    /// call this — last-writer-wins leaves only current doc-ids in the index.
    #[must_use]
    pub fn valid_doc_ids_by_segment(&self) -> HashMap<String, RoaringBitmap> {
        let mut by_segment: HashMap<String, RoaringBitmap> = HashMap::new();
        for loc in self.pk_index.values() {
            if let SegmentRef::Immutable { segment_id } = &loc.segment_ref {
                by_segment
                    .entry(segment_id.clone())
                    .or_default()
                    .insert(loc.doc_id);
            }
        }
        by_segment
    }

    /// Index a single segment's (PK-projected) record batches into the PK index.
    ///
    /// Doc IDs are assigned by row position in file order across the batches;
    /// rows whose bit is cleared in `bitmap` (superseded by later upserts) are
    /// skipped. Newer segments must be indexed after older ones so their entries
    /// win (last-writer-wins).
    ///
    /// Startup recovery reads each committed segment's primary-key columns from
    /// its Iceberg data file and indexes them here, oldest commit first.
    ///
    /// Insert-only: each call touches only the new segment's keys, so recovery
    /// over N files costs O(total keys), not O(N x index size). Callers that may
    /// re-index a segment which already has entries use
    /// [`Self::rebuild_segment_index_from_batches`] instead.
    pub fn index_segment_batches(
        &mut self,
        segment_id: &str,
        batches: &[RecordBatch],
        bitmap: Option<&RoaringBitmap>,
    ) -> Result<()> {
        let staged = self.stage_segment_index(segment_id, batches, bitmap)?;
        self.pk_index.extend(staged);
        Ok(())
    }

    /// Build one immutable segment's index entries without changing the live
    /// index.
    ///
    /// A seal stages the entries before catalog membership, then applies them
    /// after membership succeeds, so a failed publication cannot leave the key
    /// index pointing at a segment the catalog does not contain. Doc ids are
    /// assigned by row position in file order across the batches; rows whose
    /// bit is cleared in `bitmap` are skipped.
    ///
    /// # Errors
    /// A primary key column is missing or a row cannot be hashed.
    pub fn stage_segment_index(
        &self,
        segment_id: &str,
        batches: &[RecordBatch],
        bitmap: Option<&RoaringBitmap>,
    ) -> Result<HashMap<u64, RecordLocation>> {
        // Track the global row offset across batches within this segment.
        let mut global_row: u32 = 0;
        let mut staged = HashMap::new();

        for batch in batches {
            let num_rows = batch.num_rows();

            for row_offset in 0..num_rows {
                let doc_id = global_row
                    .checked_add(
                        u32::try_from(row_offset).context("row offset overflow in rebuild")?,
                    )
                    .context("doc_id overflow in rebuild")?;

                // Skip invalidated rows (cleared bits in the bitmap).
                if let Some(bm) = bitmap
                    && !bm.contains(doc_id)
                {
                    continue;
                }

                let pk_hash = self.hash_primary_key(batch, row_offset).with_context(|| {
                    format!("failed to hash PK for row {doc_id} in segment '{segment_id}'")
                })?;

                // Insert (or overwrite) — newer segments are processed later
                // so their entries naturally win.
                staged.insert(
                    pk_hash,
                    RecordLocation {
                        segment_ref: SegmentRef::Immutable {
                            segment_id: segment_id.to_owned(),
                        },
                        doc_id,
                    },
                );
            }

            global_row = global_row
                .checked_add(
                    u32::try_from(num_rows).context("batch row count overflow in rebuild")?,
                )
                .context("global row offset overflow in rebuild")?;
        }

        Ok(staged)
    }

    /// Replace one immutable segment's live index entries with the staged set.
    ///
    /// Infallible: everything that can fail (hashing, columns) happened in
    /// [`Self::stage_segment_index`].
    pub fn apply_staged_segment_index(
        &mut self,
        segment_id: &str,
        staged: HashMap<u64, RecordLocation>,
    ) {
        #[cfg(test)]
        let mut visited = 0_u64;
        self.pk_index.retain(|_, loc| {
            #[cfg(test)]
            {
                visited += 1;
            }
            !matches!(&loc.segment_ref, SegmentRef::Immutable { segment_id: sid } if sid == segment_id)
        });
        #[cfg(test)]
        self.retain_visits.set(self.retain_visits.get() + visited);
        self.pk_index.extend(staged);
    }

    /// Entries visited by per-segment retains so far. Test-only.
    #[cfg(test)]
    pub fn retain_visits(&self) -> u64 {
        self.retain_visits.get()
    }
}

/// Compute a PK hash from raw byte slices, using the same algorithm
/// as [`PartitionUpsertManager::hash_primary_key`].
///
/// Values must be provided for ALL PK columns, in PK column order. Each
/// value is the byte representation produced by `to_le_bytes` (for numeric
/// types) or raw UTF-8 bytes (for string types). The values are separated
/// by `0xFF` bytes, then hashed with xxh64.
pub fn hash_pk_bytes(values: &[&[u8]]) -> u64 {
    let mut buf = Vec::with_capacity(64);
    for (i, val) in values.iter().enumerate() {
        if i > 0 {
            buf.push(COLUMN_SEPARATOR);
        }
        buf.extend_from_slice(val);
    }
    xxh64(&buf, 0)
}

fn append_value_to_buf(array: &dyn Array, row: usize, buf: &mut Vec<u8>) -> Result<()> {
    match array.data_type() {
        DataType::Int8 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::Int8Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::Int16 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::Int16Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::Int32 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::Int32Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::Int64 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::Int64Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::UInt8 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::UInt8Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::UInt16 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::UInt16Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::UInt32 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::UInt32Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::UInt64 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::UInt64Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::Float32 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::Float32Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::Float64 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::Float64Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::Boolean => {
            let arr = array.as_boolean();
            buf.push(u8::from(arr.value(row)));
        }
        DataType::Utf8 => {
            buf.extend_from_slice(array.as_string::<i32>().value(row).as_bytes());
        }
        DataType::LargeUtf8 => {
            buf.extend_from_slice(array.as_string::<i64>().value(row).as_bytes());
        }
        DataType::Utf8View => {
            buf.extend_from_slice(array.as_string_view().value(row).as_bytes());
        }
        DataType::Date32 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::Date32Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::Date64 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::Date64Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::Timestamp(unit, _) => {
            append_timestamp(array, row, *unit, buf);
        }
        other => bail!("unsupported PK column type: {other}"),
    }
    Ok(())
}

fn append_timestamp(
    array: &dyn Array,
    row: usize,
    unit: datafusion::arrow::datatypes::TimeUnit,
    buf: &mut Vec<u8>,
) {
    use datafusion::arrow::datatypes::{
        TimeUnit, TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
        TimestampSecondType,
    };
    match unit {
        TimeUnit::Second => {
            let arr = array.as_primitive::<TimestampSecondType>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        TimeUnit::Millisecond => {
            let arr = array.as_primitive::<TimestampMillisecondType>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        TimeUnit::Microsecond => {
            let arr = array.as_primitive::<TimestampMicrosecondType>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        TimeUnit::Nanosecond => {
            let arr = array.as_primitive::<TimestampNanosecondType>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
    }
}

/// What one record's admission works on: the table's live mutable segment, the
/// key index (`None` for an append-only table), the validity registry, and the
/// provider whose snapshot this batch publishes.
pub struct Admission<'a> {
    provider: &'a crate::ingestion::mutable_table_provider::MutableTableProvider,
    segment: &'a Arc<MutableSegment>,
    manager: Option<&'a std::sync::Mutex<PartitionUpsertManager>>,
    bitmaps: &'a crate::bitmap_registry::BitmapRegistry,
    table_name: &'a str,
    /// The ingestion task's numbered failure points, which its tests use to
    /// prove each stage rolls back. Exists only in test builds.
    #[cfg(test)]
    fail_point: Option<&'a std::sync::atomic::AtomicU8>,
}

impl std::fmt::Debug for Admission<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Admission")
            .field("table_name", &self.table_name)
            .field("upsert", &self.manager.is_some())
            .finish_non_exhaustive()
    }
}

/// Add one hot row to its segment's batched invalidation list.
fn push_hot_invalidation(
    invalidations: &mut Vec<(Arc<MutableSegment>, Vec<u32>)>,
    segment: &Arc<MutableSegment>,
    doc_id: u32,
) {
    if let Some((_, rows)) = invalidations
        .iter_mut()
        .find(|(candidate, _)| Arc::ptr_eq(candidate, segment))
    {
        rows.push(doc_id);
    } else {
        invalidations.push((Arc::clone(segment), vec![doc_id]));
    }
}

impl<'a> Admission<'a> {
    pub const fn new(
        provider: &'a crate::ingestion::mutable_table_provider::MutableTableProvider,
        segment: &'a Arc<MutableSegment>,
        manager: Option<&'a std::sync::Mutex<PartitionUpsertManager>>,
        bitmaps: &'a crate::bitmap_registry::BitmapRegistry,
        table_name: &'a str,
    ) -> Self {
        Self {
            provider,
            segment,
            manager,
            bitmaps,
            table_name,
            #[cfg(test)]
            fail_point: None,
        }
    }

    #[cfg(test)]
    pub(crate) const fn with_fail_point(mut self, point: &'a std::sync::atomic::AtomicU8) -> Self {
        self.fail_point = Some(point);
        self
    }

    /// Fail here when the task's tests selected failure point `point`.
    #[cfg(test)]
    fn stage(&self, point: u8) -> Result<()> {
        if let Some(selected) = self.fail_point {
            anyhow::ensure!(
                selected.load(std::sync::atomic::Ordering::Relaxed) != point,
                "injected ingestion stage failure {point}"
            );
        }
        Ok(())
    }

    /// Admit one record: append it and invalidate any earlier row with its key.
    ///
    /// For an upsert table the append, the invalidated rows and the published
    /// snapshot are one step under the table's writer lock, and it is the
    /// admission the ingestion task runs for every record. A reader sees the new
    /// row and the invalidated old row together or neither. On any failure the
    /// append and the index changes are rolled back.
    ///
    /// # Errors
    /// A poisoned lock, a primary key that cannot be hashed, a missing validity
    /// bitmap for a prior row, or a failed append.
    pub fn append(&self, batch: &RecordBatch, offset: i64) -> Result<()> {
        // Expensive batch preparation happens before the table-wide writer
        // lock; only the owning partition mutates this segment.
        let prepared = self.segment.prepare_append(batch.clone(), offset)?;
        #[cfg(test)]
        self.stage(1)?;
        // One writer at a time per table: an append can never interleave with a
        // seal's row retirement, and every successful batch publishes one
        // snapshot with its rows and the validity they superseded.
        let writer = self.provider.publication_writer()?;
        let previous_offset = self.segment.latest_offset();
        let mut manager = self
            .manager
            .map(|mutex| {
                mutex
                    .lock()
                    .map_err(|e| anyhow::anyhow!("upsert manager poisoned: {e}"))
            })
            .transpose()?;
        // Validate PK extraction and prior validity access before publishing any
        // append.
        let hashes = manager
            .as_ref()
            .map(|mgr| {
                (0..batch.num_rows())
                    .map(|row| mgr.hash_primary_key(batch, row))
                    .collect::<Result<Vec<_>>>()
            })
            .transpose()?;
        if let (Some(manager), Some(hashes)) = (manager.as_ref(), hashes.as_ref()) {
            self.validate_prior_validity(manager, hashes)?;
        }
        let start_row = self.segment.append_prepared(prepared)?;
        #[cfg(test)]
        if let Err(error) = self.stage(2) {
            self.segment.rollback_append(start_row, previous_offset)?;
            return Err(error);
        }
        let sealed_changed = if let (Some(manager), Some(hashes)) = (manager.as_mut(), hashes) {
            self.publish_upsert_rows(manager, hashes, start_row, previous_offset)?
        } else {
            false
        };
        self.provider
            .publish_mutable_locked_with(self.table_name, !sealed_changed)?;
        drop(manager);
        drop(writer);
        Ok(())
    }

    fn validate_prior_validity(
        &self,
        manager: &PartitionUpsertManager,
        hashes: &[u64],
    ) -> Result<()> {
        for hash in hashes {
            if let Some(old) = manager.lookup(*hash)
                && let SegmentRef::Immutable { segment_id } = &old.segment_ref
            {
                crate::bitmap_registry::get_bitmap(self.bitmaps, self.table_name, segment_id)
                    .context("prior row bitmap missing")?;
            }
        }
        Ok(())
    }

    fn publish_upsert_rows(
        &self,
        mgr: &mut PartitionUpsertManager,
        hashes: Vec<u64>,
        start_row: u32,
        previous_offset: i64,
    ) -> Result<bool> {
        let mut undo: Vec<(u64, Option<RecordLocation>)> = Vec::new();
        // One batch's sealed-segment invalidations, published together after
        // every row has been admitted. Keyed by segment so each bitmap is
        // copied once no matter how many rows of the batch touch it.
        let mut invalidations: std::collections::HashMap<String, RoaringBitmap> =
            std::collections::HashMap::new();
        // The same batching for hot rows: one copy per touched mutable segment.
        let mut hot_invalidations: Vec<(Arc<MutableSegment>, Vec<u32>)> = Vec::new();
        for (row, hash) in hashes.into_iter().enumerate() {
            let previous = mgr.add_record(
                hash,
                SegmentRef::Mutable(Arc::clone(self.segment)),
                start_row + u32::try_from(row)?,
            );
            #[cfg(test)]
            let injected = self.stage(3);
            #[cfg(not(test))]
            let injected: Result<()> = Ok(());
            let result = injected.and_then(|()| {
                previous
                    .as_ref()
                    .map_or(Ok(()), |previous| match &previous.segment_ref {
                        SegmentRef::Mutable(old) => {
                            push_hot_invalidation(&mut hot_invalidations, old, previous.doc_id);
                            Ok(())
                        }
                        SegmentRef::Immutable { segment_id } => {
                            invalidations
                                .entry(segment_id.clone())
                                .or_default()
                                .insert(previous.doc_id);
                            Ok(())
                        }
                    })
            });
            if let Err(error) = result {
                mgr.restore_record(hash, previous);
                self.rollback_admission(mgr, undo, &[], start_row, previous_offset)?;
                return Err(error.context("unpublished upsert rolled back"));
            }
            undo.push((hash, previous));
        }
        #[cfg(test)]
        if let Err(error) = self.stage(8) {
            self.rollback_admission(mgr, undo, &[], start_row, previous_offset)?;
            return Err(error);
        }
        // The whole batch's hot invalidations: at most one bitmap copy per
        // touched segment.
        let mut applied_hot: Vec<(Arc<MutableSegment>, Vec<u32>)> = Vec::new();
        for (segment, rows) in hot_invalidations {
            if let Err(error) = segment.invalidate_rows(&rows) {
                self.rollback_admission(mgr, undo, &applied_hot, start_row, previous_offset)?;
                return Err(error.context("unpublished upsert validity rolled back"));
            }
            applied_hot.push((segment, rows));
        }
        // Publish the whole batch's sealed-segment invalidations as one
        // generation, so a reader sees all of them or none.
        if !invalidations.is_empty()
            && let Err(error) = crate::bitmap_registry::invalidate_rows(
                self.bitmaps,
                self.table_name,
                &invalidations,
            )
        {
            self.rollback_admission(mgr, undo, &applied_hot, start_row, previous_offset)?;
            return Err(error.context("unpublished upsert validity rolled back"));
        }
        Ok(!invalidations.is_empty())
    }

    /// Undo an unpublished admission batch: restore the hot rows the batch
    /// invalidated and the key-index winners, then roll back the append.
    ///
    /// Sealed-segment validity needs no undo: the batch's invalidations are only
    /// published after every row succeeded, in one generation.
    fn rollback_admission(
        &self,
        mgr: &mut PartitionUpsertManager,
        undo: Vec<(u64, Option<RecordLocation>)>,
        applied_hot: &[(Arc<MutableSegment>, Vec<u32>)],
        start_row: u32,
        previous_offset: i64,
    ) -> Result<()> {
        for (segment, rows) in applied_hot {
            segment.mark_rows_valid(rows)?;
        }
        for (hash, old) in undo.into_iter().rev() {
            mgr.restore_record(hash, old);
        }
        self.segment.rollback_append(start_row, previous_offset)?;
        Ok(())
    }
}

#[cfg(test)]
impl PartitionUpsertManager {
    /// Remove all entries pointing at a given immutable segment.
    pub(crate) fn remove_segment(&mut self, segment_id: &str) {
        self.pk_index.retain(|_, loc| {
            !matches!(&loc.segment_ref, SegmentRef::Immutable { segment_id: id } if id == segment_id)
        });
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{Field, Schema};

    use super::*;

    fn pk_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("tenant_id", DataType::Utf8, false),
            Field::new("user_id", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]))
    }

    fn make_batch(
        schema: &Arc<Schema>,
        tenants: &[&str],
        users: &[&str],
        values: &[i64],
    ) -> RecordBatch {
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(StringArray::from(tenants.to_vec())),
                Arc::new(StringArray::from(users.to_vec())),
                Arc::new(Int64Array::from(values.to_vec())),
            ],
        )
        .expect("failed to create test batch")
    }

    #[test]
    fn add_record_new_pk_returns_none() {
        let mut mgr = PartitionUpsertManager::new(vec!["tenant_id".into(), "user_id".into()]);
        let result = mgr.add_record(
            123,
            SegmentRef::Immutable {
                segment_id: "seg1".into(),
            },
            0,
        );
        assert!(result.is_none(), "new PK should return None");
        assert_eq!(mgr.len(), 1);
    }

    #[test]
    fn add_record_existing_pk_returns_old_location() {
        let mut mgr = PartitionUpsertManager::new(vec!["tenant_id".into()]);
        mgr.add_record(
            42,
            SegmentRef::Immutable {
                segment_id: "seg1".into(),
            },
            5,
        );

        let old = mgr.add_record(
            42,
            SegmentRef::Immutable {
                segment_id: "seg2".into(),
            },
            10,
        );
        assert!(old.is_some(), "existing PK should return old location");

        let old = old.unwrap();
        assert_eq!(old.doc_id, 5);
        assert!(
            matches!(old.segment_ref, SegmentRef::Immutable { segment_id } if segment_id == "seg1")
        );
        assert_eq!(mgr.len(), 1);
    }

    /// Single-copy step 4.1c: `rebuild_segment_index_from_batches` re-indexes a
    /// segment from in-memory batches (the M3 PK rebuild reads these back from the
    /// Iceberg copy) — assigning batch-order `doc_id`s, replacing the segment's
    /// stale entries, and leaving other segments' entries intact.
    #[test]
    fn rebuild_segment_index_from_batches_replaces_stale_and_assigns_doc_ids() {
        let schema = pk_schema();
        let mut mgr = PartitionUpsertManager::new(vec!["tenant_id".into(), "user_id".into()]);
        let batch = make_batch(&schema, &["t1", "t2"], &["u1", "u2"], &[10, 20]);
        let h0 = mgr.hash_primary_key(&batch, 0).expect("hash row 0");
        let h1 = mgr.hash_primary_key(&batch, 1).expect("hash row 1");

        // Seed a STALE seg1 entry (wrong doc_id) + a DIFFERENT-segment entry.
        mgr.add_record(
            h0,
            SegmentRef::Immutable {
                segment_id: "seg1".into(),
            },
            99,
        );
        mgr.add_record(
            424_242,
            SegmentRef::Immutable {
                segment_id: "seg2".into(),
            },
            7,
        );

        mgr.rebuild_segment_index_from_batches("seg1", std::slice::from_ref(&batch), None)
            .expect("rebuild from batches");

        // seg1's rows now carry batch-order doc_ids (0, 1), replacing the stale 99.
        let l0 = mgr.lookup(h0).expect("t1/u1 present");
        assert_eq!(l0.doc_id, 0, "row 0 must be re-indexed at doc_id 0");
        assert!(
            matches!(&l0.segment_ref, SegmentRef::Immutable { segment_id } if segment_id == "seg1")
        );
        assert_eq!(
            mgr.lookup(h1).expect("t2/u2 present").doc_id,
            1,
            "row 1 must be re-indexed at doc_id 1"
        );
        // The other segment's entry must survive the rebuild.
        assert!(mgr.lookup(424_242).is_some(), "seg2 entry must survive");
    }

    /// Recovery indexes one committed file at a time and must not rescan the
    /// growing index for each new segment; only a rebuild of an existing
    /// segment retains, and exactly once.
    #[test]
    fn recovery_indexing_never_rescans_the_index() {
        let schema = pk_schema();
        let mut mgr = PartitionUpsertManager::new(vec!["tenant_id".into(), "user_id".into()]);
        for file in 0..100_u32 {
            let tenant = format!("t{file}");
            let batch = make_batch(
                &schema,
                &[tenant.as_str(), tenant.as_str()],
                &["u0", "u1"],
                &[i64::from(file), i64::from(file)],
            );
            mgr.index_segment_batches(
                &format!("file-{file:03}"),
                std::slice::from_ref(&batch),
                None,
            )
            .expect("index a committed file");
        }
        assert_eq!(mgr.len(), 200);
        assert_eq!(
            mgr.retain_visits(),
            0,
            "recovery must insert only; any retain here makes cost O(files x keys)"
        );

        let tenant = "t0";
        let rebuilt = make_batch(&schema, &[tenant, tenant], &["u0", "u1"], &[7, 7]);
        mgr.rebuild_segment_index_from_batches("file-000", std::slice::from_ref(&rebuilt), None)
            .expect("rebuild an existing segment");
        assert_eq!(
            mgr.retain_visits(),
            200,
            "a rebuild retains the live index once, not twice"
        );
        assert_eq!(
            mgr.len(),
            200,
            "the segment's two keys are replaced in place"
        );
    }

    /// Ground-truth validity (fix B): after indexing all committed
    /// segments oldest-first, `valid_doc_ids_by_segment` returns each segment's
    /// still-current doc-ids — a row superseded by a later segment is excluded
    /// from the older segment's valid set. This is what a reader with no local config
    /// reconstructs from committed data, independent of any published bitmap.
    #[test]
    fn valid_doc_ids_by_segment_reflects_cross_segment_supersession() {
        let schema = pk_schema();
        let mut mgr = PartitionUpsertManager::new(vec!["tenant_id".into(), "user_id".into()]);
        // seg1 (older): t1/u1 @ doc 0, t2/u2 @ doc 1.
        let seg1 = make_batch(&schema, &["t1", "t2"], &["u1", "u2"], &[10, 20]);
        // seg2 (newer): t1/u1 @ doc 0 — supersedes seg1's t1/u1.
        let seg2 = make_batch(&schema, &["t1"], &["u1"], &[99]);
        mgr.index_segment_batches("seg1", std::slice::from_ref(&seg1), None)
            .expect("index seg1");
        mgr.index_segment_batches("seg2", std::slice::from_ref(&seg2), None)
            .expect("index seg2");

        let by_seg = mgr.valid_doc_ids_by_segment();
        let seg1_valid: Vec<u32> = by_seg
            .get("seg1")
            .cloned()
            .unwrap_or_default()
            .iter()
            .collect();
        let seg2_valid: Vec<u32> = by_seg
            .get("seg2")
            .cloned()
            .unwrap_or_default()
            .iter()
            .collect();
        assert_eq!(
            seg1_valid,
            vec![1u32],
            "seg1 keeps only doc 1 (t2/u2); doc 0 (t1/u1) was superseded by seg2"
        );
        assert_eq!(
            seg2_valid,
            vec![0u32],
            "seg2's t1/u1 is the current version"
        );
    }

    #[test]
    fn hash_primary_key_consistent_for_same_values() {
        let schema = pk_schema();
        let batch = make_batch(&schema, &["t1", "t1"], &["u1", "u1"], &[100, 200]);
        let mgr = PartitionUpsertManager::new(vec!["tenant_id".into(), "user_id".into()]);

        let h1 = mgr
            .hash_primary_key(&batch, 0)
            .expect("hash should succeed");
        let h2 = mgr
            .hash_primary_key(&batch, 1)
            .expect("hash should succeed");
        assert_eq!(h1, h2, "same PK values should produce same hash");
    }

    #[test]
    fn hash_primary_key_differs_for_different_values() {
        let schema = pk_schema();
        let batch = make_batch(&schema, &["t1", "t2"], &["u1", "u1"], &[100, 100]);
        let mgr = PartitionUpsertManager::new(vec!["tenant_id".into(), "user_id".into()]);

        let h1 = mgr
            .hash_primary_key(&batch, 0)
            .expect("hash should succeed");
        let h2 = mgr
            .hash_primary_key(&batch, 1)
            .expect("hash should succeed");
        assert_ne!(
            h1, h2,
            "different PK values should produce different hashes"
        );
    }

    #[test]
    fn hash_composite_pk_column_order_matters() {
        let schema = pk_schema();
        let batch = make_batch(&schema, &["a", "b"], &["b", "a"], &[1, 1]);

        let mgr_ab = PartitionUpsertManager::new(vec!["tenant_id".into(), "user_id".into()]);
        let h1 = mgr_ab
            .hash_primary_key(&batch, 0)
            .expect("hash should succeed");
        let h2 = mgr_ab
            .hash_primary_key(&batch, 1)
            .expect("hash should succeed");
        assert_ne!(h1, h2, "swapped values should produce different hashes");
    }

    #[test]
    fn hash_primary_key_out_of_bounds() {
        let schema = pk_schema();
        let batch = make_batch(&schema, &["t1"], &["u1"], &[1]);
        let mgr = PartitionUpsertManager::new(vec!["tenant_id".into()]);

        let result = mgr.hash_primary_key(&batch, 5);
        assert!(result.is_err(), "out of bounds should fail");
    }

    #[test]
    fn hash_primary_key_missing_column() {
        let schema = pk_schema();
        let batch = make_batch(&schema, &["t1"], &["u1"], &[1]);
        let mgr = PartitionUpsertManager::new(vec!["nonexistent".into()]);

        let result = mgr.hash_primary_key(&batch, 0);
        assert!(result.is_err(), "missing column should fail");
    }

    #[test]
    fn hash_int_pk() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![42, 42, 99])),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
            ],
        )
        .unwrap();

        let mgr = PartitionUpsertManager::new(vec!["id".into()]);
        let h1 = mgr.hash_primary_key(&batch, 0).unwrap();
        let h2 = mgr.hash_primary_key(&batch, 1).unwrap();
        let h3 = mgr.hash_primary_key(&batch, 2).unwrap();

        assert_eq!(h1, h2, "same int PK should hash the same");
        assert_ne!(h1, h3, "different int PK should hash differently");
    }

    #[test]
    fn remove_segment_clears_matching_entries() {
        let mut mgr = PartitionUpsertManager::new(vec!["id".into()]);
        mgr.add_record(
            1,
            SegmentRef::Immutable {
                segment_id: "seg-a".into(),
            },
            0,
        );
        mgr.add_record(
            2,
            SegmentRef::Immutable {
                segment_id: "seg-a".into(),
            },
            1,
        );
        mgr.add_record(
            3,
            SegmentRef::Immutable {
                segment_id: "seg-b".into(),
            },
            0,
        );

        assert_eq!(mgr.len(), 3);
        mgr.remove_segment("seg-a");
        assert_eq!(mgr.len(), 1, "should only keep seg-b entries");
    }

    #[test]
    fn remove_segment_leaves_mutable_entries() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let seg = Arc::new(MutableSegment::new_with_upsert(schema, 0, 0));

        let mut mgr = PartitionUpsertManager::new(vec!["v".into()]);
        mgr.add_record(1, SegmentRef::Mutable(Arc::clone(&seg)), 0);
        mgr.add_record(
            2,
            SegmentRef::Immutable {
                segment_id: "seg-x".into(),
            },
            0,
        );

        mgr.remove_segment("seg-x");
        assert_eq!(mgr.len(), 1, "mutable entry should remain");
    }

    #[test]
    fn remap_mutable_to_immutable_updates_refs() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let seg = Arc::new(MutableSegment::new_with_upsert(schema, 0, 0));

        let mut mgr = PartitionUpsertManager::new(vec!["v".into()]);
        mgr.add_record(1, SegmentRef::Mutable(Arc::clone(&seg)), 0);
        mgr.add_record(2, SegmentRef::Mutable(Arc::clone(&seg)), 1);
        mgr.add_record(
            3,
            SegmentRef::Immutable {
                segment_id: "existing-seg".into(),
            },
            5,
        );

        mgr.remap_mutable_to_immutable("new-seg-id");
        assert_eq!(mgr.len(), 3);

        // Entries 1 and 2 should now be Immutable pointing at "new-seg-id".
        mgr.remove_segment("new-seg-id");
        assert_eq!(
            mgr.len(),
            1,
            "previously-mutable entries should now be immutable at new-seg-id"
        );

        // The remaining entry should be the pre-existing "existing-seg" entry.
        mgr.remove_segment("existing-seg");
        assert_eq!(
            mgr.len(),
            0,
            "pre-existing immutable entry should be unchanged after remap"
        );
    }

    #[test]
    fn hash_then_upsert_end_to_end() {
        let schema = pk_schema();
        let batch1 = make_batch(&schema, &["t1", "t2"], &["u1", "u2"], &[100, 200]);
        let batch2 = make_batch(&schema, &["t1"], &["u1"], &[300]);

        let mut mgr = PartitionUpsertManager::new(vec!["tenant_id".into(), "user_id".into()]);

        let h0 = mgr.hash_primary_key(&batch1, 0).unwrap();
        let h1 = mgr.hash_primary_key(&batch1, 1).unwrap();
        assert!(
            mgr.add_record(
                h0,
                SegmentRef::Immutable {
                    segment_id: "s1".into()
                },
                0
            )
            .is_none()
        );
        assert!(
            mgr.add_record(
                h1,
                SegmentRef::Immutable {
                    segment_id: "s1".into()
                },
                1
            )
            .is_none()
        );
        assert_eq!(mgr.len(), 2);

        let h_update = mgr.hash_primary_key(&batch2, 0).unwrap();
        assert_eq!(
            h_update, h0,
            "same PK should produce same hash across batches"
        );

        let old = mgr.add_record(
            h_update,
            SegmentRef::Immutable {
                segment_id: "s2".into(),
            },
            0,
        );
        assert!(old.is_some(), "should replace existing entry");
        assert_eq!(old.unwrap().doc_id, 0);
        assert_eq!(mgr.len(), 2, "count should stay the same after replacement");
    }

    // ─── evict_if_over_cap tests ─────────────────────────────────────

    #[test]
    fn evict_no_op_when_under_cap() {
        let mut mgr = PartitionUpsertManager::new(vec!["id".into()]);
        for i in 0..10u64 {
            mgr.add_record(
                i,
                SegmentRef::Immutable {
                    segment_id: "seg_a".into(),
                },
                i as u32,
            );
        }
        assert_eq!(mgr.len(), 10);

        let evicted = mgr.evict_if_over_cap(100, "test_table");
        assert_eq!(evicted, 0, "should not evict when under cap");
        assert_eq!(mgr.len(), 10, "all entries should remain");
    }

    #[test]
    fn evict_no_op_when_exactly_at_cap() {
        let mut mgr = PartitionUpsertManager::new(vec!["id".into()]);
        for i in 0..50u64 {
            mgr.add_record(
                i,
                SegmentRef::Immutable {
                    segment_id: "seg_a".into(),
                },
                i as u32,
            );
        }
        assert_eq!(mgr.len(), 50);

        let evicted = mgr.evict_if_over_cap(50, "test_table");
        assert_eq!(evicted, 0, "should not evict when exactly at cap");
        assert_eq!(mgr.len(), 50);
    }

    #[test]
    fn evict_removes_oldest_segment_first() {
        let mut mgr = PartitionUpsertManager::new(vec!["id".into()]);

        // Segment A (oldest): 20 entries with hashes 0..20.
        for i in 0..20u64 {
            mgr.add_record(
                i,
                SegmentRef::Immutable {
                    segment_id: "table__p0__o0000000100".into(),
                },
                i as u32,
            );
        }
        // Segment B (middle): 20 entries with hashes 20..40.
        for i in 20..40u64 {
            mgr.add_record(
                i,
                SegmentRef::Immutable {
                    segment_id: "table__p0__o0000000200".into(),
                },
                (i - 20) as u32,
            );
        }
        // Segment C (newest): 20 entries with hashes 40..60.
        for i in 40..60u64 {
            mgr.add_record(
                i,
                SegmentRef::Immutable {
                    segment_id: "table__p0__o0000000300".into(),
                },
                (i - 40) as u32,
            );
        }

        assert_eq!(mgr.len(), 60);

        // Cap at 50 — should evict segment A (20 entries), leaving 40.
        let evicted = mgr.evict_if_over_cap(50, "test_table");
        assert_eq!(evicted, 20, "should evict 20 entries from oldest segment");
        assert_eq!(mgr.len(), 40, "should have 40 remaining");

        // Verify segment A entries are gone.
        for i in 0..20u64 {
            assert!(
                mgr.lookup(i).is_none(),
                "entry {i} from oldest segment should be evicted"
            );
        }
        // Segments B and C should still exist.
        for i in 20..60u64 {
            assert!(
                mgr.lookup(i).is_some(),
                "entry {i} from newer segments should remain"
            );
        }
    }

    #[test]
    fn evict_removes_multiple_segments_until_under_cap() {
        let mut mgr = PartitionUpsertManager::new(vec!["id".into()]);

        // 5 segments, 20 entries each = 100 total.
        let segment_ids = [
            "table__p0__o0000000100",
            "table__p0__o0000000200",
            "table__p0__o0000000300",
            "table__p0__o0000000400",
            "table__p0__o0000000500",
        ];
        for (seg_idx, seg_id) in segment_ids.iter().enumerate() {
            let base = (seg_idx * 20) as u64;
            for i in 0..20u64 {
                mgr.add_record(
                    base + i,
                    SegmentRef::Immutable {
                        segment_id: (*seg_id).to_owned(),
                    },
                    i as u32,
                );
            }
        }
        assert_eq!(mgr.len(), 100);

        // Cap at 50 — need to evict 3 oldest segments (60 entries) to get to 40.
        // After evicting segment 0 (20 removed → 80), segment 1 (20 removed → 60),
        // segment 2 (20 removed → 40). 40 <= 50, done.
        let evicted = mgr.evict_if_over_cap(50, "test_table");
        assert_eq!(evicted, 60, "should evict entries from 3 oldest segments");
        assert_eq!(mgr.len(), 40, "should have 40 remaining (segments 3 and 4)");

        // Verify oldest 3 segments are gone.
        for i in 0..60u64 {
            assert!(
                mgr.lookup(i).is_none(),
                "entry {i} from evicted segments should be gone"
            );
        }
        // Newest 2 segments remain.
        for i in 60..100u64 {
            assert!(
                mgr.lookup(i).is_some(),
                "entry {i} from newest segments should remain"
            );
        }
    }

    #[test]
    fn evict_skips_mutable_entries() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let seg = Arc::new(MutableSegment::new_with_upsert(schema, 0, 0));

        let mut mgr = PartitionUpsertManager::new(vec!["id".into()]);

        // 10 mutable entries.
        for i in 0..10u64 {
            mgr.add_record(i, SegmentRef::Mutable(Arc::clone(&seg)), i as u32);
        }
        // 10 immutable entries.
        for i in 10..20u64 {
            mgr.add_record(
                i,
                SegmentRef::Immutable {
                    segment_id: "seg_old".into(),
                },
                (i - 10) as u32,
            );
        }

        assert_eq!(mgr.len(), 20);

        // Cap at 5 — evict all immutable entries but mutable entries remain.
        let evicted = mgr.evict_if_over_cap(5, "test_table");
        assert_eq!(evicted, 10, "should evict all 10 immutable entries");
        assert_eq!(
            mgr.len(),
            10,
            "10 mutable entries should remain (never evicted)"
        );

        // Mutable entries still present.
        for i in 0..10u64 {
            assert!(mgr.lookup(i).is_some(), "mutable entry {i} should remain");
        }
    }

    #[test]
    fn evict_returns_total_evicted_count() {
        let mut mgr = PartitionUpsertManager::new(vec!["id".into()]);

        for i in 0..30u64 {
            let seg_id = if i < 10 {
                "seg_a"
            } else if i < 20 {
                "seg_b"
            } else {
                "seg_c"
            };
            mgr.add_record(
                i,
                SegmentRef::Immutable {
                    segment_id: seg_id.into(),
                },
                (i % 10) as u32,
            );
        }

        // Cap at 15 — evict seg_a (10), leaving 20. Still over 15, evict
        // seg_b (10), leaving 10.
        let evicted = mgr.evict_if_over_cap(15, "test_table");
        assert_eq!(evicted, 20, "should evict 20 entries total (seg_a + seg_b)");
        assert_eq!(mgr.len(), 10, "only seg_c should remain");
    }
}
