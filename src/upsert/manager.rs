use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use roaring::RoaringBitmap;
use xxhash_rust::xxh64::xxh64;

use crate::ingestion::mutable_segment::MutableSegment;
use crate::parquet_segment::ParquetSegment;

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
}

impl PartitionUpsertManager {
    pub fn new(primary_key_columns: Vec<String>) -> Self {
        Self {
            primary_key_columns,
            pk_index: HashMap::new(),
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
    /// MUST call [`rebuild_segment_index`] immediately after this method to
    /// correct the `doc_id` values by re-scanning the written Parquet file.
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

    /// Rebuild PK index entries for a single immutable segment by scanning
    /// its Parquet file. This corrects `doc_id` values that become stale when
    /// rows are compacted out during `freeze()`.
    ///
    /// Removes all existing entries pointing to `segment_id`, then re-inserts
    /// them with correct Parquet row positions by delegating to
    /// [`rebuild_from_segments`].
    pub fn rebuild_segment_index(
        &mut self,
        segment_id: &str,
        segment_dir: &std::path::Path,
    ) -> Result<()> {
        // Remove all stale entries for this segment.
        self.pk_index.retain(|_, loc| {
            !matches!(&loc.segment_ref, SegmentRef::Immutable { segment_id: sid } if sid == segment_id)
        });

        // Re-scan the Parquet file and insert with correct doc_ids.
        self.rebuild_from_segments(&[(segment_id.to_owned(), segment_dir.to_path_buf())])
    }

    /// Like [`rebuild_segment_index`], but rebuilds from in-memory batches rather
    /// than re-reading a local `data.parquet`.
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
        // Remove all stale entries for this segment, then re-index from the batches.
        self.pk_index.retain(|_, loc| {
            !matches!(&loc.segment_ref, SegmentRef::Immutable { segment_id: sid } if sid == segment_id)
        });
        self.index_segment_batches(segment_id, batches, bitmap)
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

    /// Restore an unpublished update while the table publication fence and
    /// manager lock are held. Authoritative PK backing remains storage-owned.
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
    /// its primary key. This is the **ground-truth validity** a stateless read
    /// replica reconstructs from committed data, independent of any published /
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

    /// Rebuild the PK index from existing immutable segments on disk.
    ///
    /// Called during startup when an upsert table already has flushed segments.
    /// Segments must be provided in oldest-first order so that newer segments'
    /// entries overwrite older ones (last-writer-wins).
    ///
    /// For each segment:
    /// 1. Read the Parquet `data.parquet` file (only PK columns via projection)
    /// 2. Load the validity bitmap if it exists (`valid_docs.bitmap`)
    /// 3. For each valid row, hash the PK columns and insert into the index
    pub fn rebuild_from_segments(&mut self, segment_dirs: &[(String, PathBuf)]) -> Result<()> {
        for (segment_id, segment_dir) in segment_dirs {
            let parquet_path = segment_dir.join("data.parquet");
            if !parquet_path.exists() {
                bail!(
                    "data.parquet not found for segment '{segment_id}' at {}",
                    parquet_path.display()
                );
            }

            // Load validity bitmap (returns None for append-only segments).
            let bitmap = ParquetSegment::load_bitmap(segment_dir).with_context(|| {
                format!("failed to load validity bitmap for segment '{segment_id}'")
            })?;

            // Open the Parquet file and set up projection for PK columns only.
            let file = std::fs::File::open(&parquet_path).with_context(|| {
                format!(
                    "failed to open parquet file for segment '{segment_id}': {}",
                    parquet_path.display()
                )
            })?;

            let builder = ParquetRecordBatchReaderBuilder::try_new(file).with_context(|| {
                format!("failed to create parquet reader for segment '{segment_id}'")
            })?;

            // Compute projection indices for PK columns only.
            let arrow_schema = builder.schema();
            let pk_column_indices: Vec<usize> = self
                .primary_key_columns
                .iter()
                .map(|col_name| {
                    arrow_schema.index_of(col_name).map_err(|_| {
                        anyhow::anyhow!(
                            "PK column '{col_name}' not found in segment '{segment_id}'"
                        )
                    })
                })
                .collect::<Result<Vec<_>>>()?;

            // Build the projection mask before consuming the builder, since
            // `parquet_schema()` borrows and `with_projection()` moves.
            let projection = datafusion::parquet::arrow::ProjectionMask::roots(
                builder.parquet_schema(),
                pk_column_indices,
            );
            let reader = builder
                .with_projection(projection)
                .build()
                .with_context(|| {
                    format!("failed to build parquet reader for segment '{segment_id}'")
                })?;

            let mut batches = Vec::new();
            for batch_result in reader {
                batches.push(batch_result.with_context(|| {
                    format!("failed to read parquet batch from segment '{segment_id}'")
                })?);
            }

            self.index_segment_batches(segment_id, &batches, bitmap.as_ref())?;
        }

        Ok(())
    }

    /// Index a single segment's (PK-projected) record batches into the PK index.
    ///
    /// Doc IDs are assigned by row position in file order across the batches;
    /// rows whose bit is cleared in `bitmap` (superseded by later upserts) are
    /// skipped. Newer segments must be indexed after older ones so their entries
    /// win (last-writer-wins).
    ///
    /// This is the batch-based core shared by [`rebuild_from_segments`] (local
    /// file read) and startup recovery for S3-backed segments (Parquet streamed
    /// from object storage into memory — no local copy).
    /// Consume one projected batch without retaining the historical file.
    pub(crate) fn index_segment_batch_at(
        &mut self,
        segment_id: &str,
        batch: &RecordBatch,
        offset: u32,
    ) -> Result<()> {
        for row in 0..batch.num_rows() {
            let doc_id = offset
                .checked_add(u32::try_from(row)?)
                .context("PK doc-id overflow")?;
            let hash = self.hash_primary_key(batch, row)?;
            self.pk_index.insert(
                hash,
                RecordLocation {
                    segment_ref: SegmentRef::Immutable {
                        segment_id: segment_id.to_owned(),
                    },
                    doc_id,
                },
            );
        }
        Ok(())
    }
    pub fn index_segment_batches(
        &mut self,
        segment_id: &str,
        batches: &[RecordBatch],
        bitmap: Option<&RoaringBitmap>,
    ) -> Result<()> {
        // Track the global row offset across batches within this segment.
        let mut global_row: u32 = 0;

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
                self.pk_index.insert(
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

        Ok(())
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
    use std::path::Path;
    use std::sync::Arc;

    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::parquet::arrow::ArrowWriter;
    use roaring::RoaringBitmap;
    use tempfile::TempDir;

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

    /// Ground-truth replica validity (fix B): after indexing all committed
    /// segments oldest-first, `valid_doc_ids_by_segment` returns each segment's
    /// still-current doc-ids — a row superseded by a later segment is excluded
    /// from the older segment's valid set. This is what a read replica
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

    // ─── rebuild_from_segments helpers ─────────────────────────────────

    /// Write a `RecordBatch` as `data.parquet` inside the given segment dir.
    fn write_segment_parquet(segment_dir: &Path, batch: &RecordBatch) {
        std::fs::create_dir_all(segment_dir).expect("create segment dir");
        let parquet_path = segment_dir.join("data.parquet");
        let file = std::fs::File::create(&parquet_path).expect("create parquet file");
        let mut writer =
            ArrowWriter::try_new(file, batch.schema(), None).expect("create arrow writer");
        writer.write(batch).expect("write batch");
        writer.close().expect("close writer");
    }

    /// Write a validity bitmap to `valid_docs.bitmap` inside the given segment dir.
    fn write_bitmap(segment_dir: &Path, bitmap: &RoaringBitmap) {
        let bitmap_path = segment_dir.join("valid_docs.bitmap");
        let file = std::fs::File::create(&bitmap_path).expect("create bitmap file");
        let mut writer = std::io::BufWriter::new(file);
        bitmap
            .serialize_into(&mut writer)
            .expect("serialize bitmap");
    }

    // ─── rebuild_from_segments tests ──────────────────────────────────

    #[test]
    fn rebuild_empty_segment_list_returns_empty_index() {
        let mut mgr = PartitionUpsertManager::new(vec!["tenant_id".into(), "user_id".into()]);
        mgr.rebuild_from_segments(&[])
            .expect("rebuild with empty list should succeed");
        assert_eq!(mgr.len(), 0, "index should be empty with no segments");
    }

    #[test]
    fn rebuild_single_segment_all_rows_valid() {
        let tmp = TempDir::new().expect("create temp dir");
        let seg_dir = tmp.path().join("seg_001");
        let schema = pk_schema();
        let batch = make_batch(
            &schema,
            &["t1", "t2", "t1"],
            &["u1", "u2", "u3"],
            &[100, 200, 300],
        );
        write_segment_parquet(&seg_dir, &batch);

        let mut mgr = PartitionUpsertManager::new(vec!["tenant_id".into(), "user_id".into()]);
        mgr.rebuild_from_segments(&[("seg_001".to_owned(), seg_dir)])
            .expect("rebuild should succeed");

        assert_eq!(
            mgr.len(),
            3,
            "index should contain 3 entries (one per unique PK)"
        );
    }

    #[test]
    fn rebuild_single_segment_with_bitmap_filters_invalidated_rows() {
        let tmp = TempDir::new().expect("create temp dir");
        let seg_dir = tmp.path().join("seg_002");
        let schema = pk_schema();
        let batch = make_batch(
            &schema,
            &["t1", "t2", "t3", "t4"],
            &["u1", "u2", "u3", "u4"],
            &[100, 200, 300, 400],
        );
        write_segment_parquet(&seg_dir, &batch);

        // Bitmap: rows 0 and 2 are valid, rows 1 and 3 are invalidated.
        let mut bitmap = RoaringBitmap::new();
        bitmap.insert(0);
        bitmap.insert(2);
        write_bitmap(&seg_dir, &bitmap);

        let mut mgr = PartitionUpsertManager::new(vec!["tenant_id".into(), "user_id".into()]);
        mgr.rebuild_from_segments(&[("seg_002".to_owned(), seg_dir)])
            .expect("rebuild should succeed");

        assert_eq!(
            mgr.len(),
            2,
            "index should contain 2 entries (invalidated rows excluded)"
        );
    }

    #[test]
    fn rebuild_multiple_segments_newer_overwrites_older() {
        let tmp = TempDir::new().expect("create temp dir");
        let schema = pk_schema();

        // Older segment: (t1, u1) -> row 0, (t2, u2) -> row 1
        let seg1_dir = tmp.path().join("seg_old");
        let batch1 = make_batch(&schema, &["t1", "t2"], &["u1", "u2"], &[100, 200]);
        write_segment_parquet(&seg1_dir, &batch1);

        // Newer segment: (t1, u1) -> row 0 (overwrites old), (t3, u3) -> row 1 (new)
        let seg2_dir = tmp.path().join("seg_new");
        let batch2 = make_batch(&schema, &["t1", "t3"], &["u1", "u3"], &[999, 300]);
        write_segment_parquet(&seg2_dir, &batch2);

        let mut mgr = PartitionUpsertManager::new(vec!["tenant_id".into(), "user_id".into()]);
        mgr.rebuild_from_segments(&[
            ("seg_old".to_owned(), seg1_dir),
            ("seg_new".to_owned(), seg2_dir),
        ])
        .expect("rebuild should succeed");

        assert_eq!(
            mgr.len(),
            3,
            "index should have 3 unique PKs: (t1,u1), (t2,u2), (t3,u3)"
        );

        // Verify that (t1, u1) now points to the newer segment.
        let pk_hash = mgr
            .hash_primary_key(&make_batch(&schema, &["t1"], &["u1"], &[0]), 0)
            .expect("hash should succeed");
        let location = mgr
            .pk_index
            .get(&pk_hash)
            .expect("PK (t1, u1) should exist in index");
        assert!(
            matches!(
                &location.segment_ref,
                SegmentRef::Immutable { segment_id } if segment_id == "seg_new"
            ),
            "PK (t1, u1) should point to the newer segment 'seg_new', got: {:?}",
            location.segment_ref
        );
    }

    #[test]
    fn rebuild_multiple_segments_with_bitmap_on_newer() {
        let tmp = TempDir::new().expect("create temp dir");
        let schema = pk_schema();

        // Older segment: (t1, u1) at row 0
        let seg1_dir = tmp.path().join("seg_old");
        let batch1 = make_batch(&schema, &["t1"], &["u1"], &[100]);
        write_segment_parquet(&seg1_dir, &batch1);

        // Newer segment: (t1, u1) at row 0, (t2, u2) at row 1.
        // Bitmap invalidates row 0, so (t1, u1) in this segment is dead.
        // The older segment's (t1, u1) should have been overwritten by the
        // newer one, then the bitmap excludes it -- so the final state should
        // have (t1, u1) pointing at seg_old (because seg_new's row was skipped).
        //
        // Wait -- actually, segments are processed oldest-first, so seg_old is
        // processed first (inserting t1,u1 -> seg_old), then seg_new is
        // processed and row 0 is skipped (bitmap), row 1 is inserted.
        // So the final state: (t1, u1) -> seg_old, (t2, u2) -> seg_new.
        let seg2_dir = tmp.path().join("seg_new");
        let batch2 = make_batch(&schema, &["t1", "t2"], &["u1", "u2"], &[999, 200]);
        write_segment_parquet(&seg2_dir, &batch2);

        let mut bitmap = RoaringBitmap::new();
        bitmap.insert(1); // Only row 1 is valid; row 0 is invalidated.
        write_bitmap(&seg2_dir, &bitmap);

        let mut mgr = PartitionUpsertManager::new(vec!["tenant_id".into(), "user_id".into()]);
        mgr.rebuild_from_segments(&[
            ("seg_old".to_owned(), seg1_dir),
            ("seg_new".to_owned(), seg2_dir),
        ])
        .expect("rebuild should succeed");

        assert_eq!(
            mgr.len(),
            2,
            "index should have 2 PKs: (t1,u1) from old, (t2,u2) from new"
        );

        // (t1, u1) should still point at seg_old since seg_new's row was invalidated.
        let pk_hash = mgr
            .hash_primary_key(&make_batch(&schema, &["t1"], &["u1"], &[0]), 0)
            .expect("hash should succeed");
        let location = mgr.pk_index.get(&pk_hash).expect("PK should exist");
        assert!(
            matches!(
                &location.segment_ref,
                SegmentRef::Immutable { segment_id } if segment_id == "seg_old"
            ),
            "(t1, u1) should still point to seg_old since seg_new's copy was invalidated"
        );

        // (t2, u2) should point at seg_new.
        let pk_hash2 = mgr
            .hash_primary_key(&make_batch(&schema, &["t2"], &["u2"], &[0]), 0)
            .expect("hash should succeed");
        let location2 = mgr.pk_index.get(&pk_hash2).expect("PK should exist");
        assert!(
            matches!(
                &location2.segment_ref,
                SegmentRef::Immutable { segment_id } if segment_id == "seg_new"
            ),
            "(t2, u2) should point to seg_new"
        );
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
