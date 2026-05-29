use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use anyhow::{Context, Result};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use roaring::RoaringBitmap;
use tokio::task::JoinHandle;

use crate::catalog::Catalog;
use crate::parquet_segment::ParquetSegment;
use crate::segment::build_writer_properties;
use crate::segment_query::filter_batches_by_bitmap;

/// A list of `(table_name, segment_id)` pairs identifying segments.
type SegmentList = Vec<(String, String)>;

// ---------------------------------------------------------------------------
// CompactionPolicy
// ---------------------------------------------------------------------------

/// Thresholds that control when a segment is eligible for compaction.
#[derive(Clone)]
pub struct CompactionPolicy {
    /// Segments younger than this are not compacted — avoids rewriting
    /// recently created segments that are still receiving upsert traffic.
    pub min_segment_age: Duration,
    /// Minimum number of invalid rows before compaction is worthwhile.
    pub min_invalid_rows: usize,
    /// Minimum ratio of invalid rows to total rows (0.0 – 1.0).
    pub min_invalid_ratio: f64,
    /// How often the background task scans the catalog.
    pub scan_interval: Duration,
}

impl Default for CompactionPolicy {
    fn default() -> Self {
        Self {
            min_segment_age: Duration::from_hours(1),
            min_invalid_rows: 1000,
            min_invalid_ratio: 0.20,
            scan_interval: Duration::from_mins(1),
        }
    }
}

// ---------------------------------------------------------------------------
// BackgroundCompactionTask
// ---------------------------------------------------------------------------

/// Periodically scans upsert-enabled tables for segments with significant
/// invalid (superseded) rows and rewrites them with only live rows, reclaiming
/// disk space.
///
/// Structural twin of [`crate::retention::BackgroundRetentionTask`]: uses
/// `Arc<RwLock<Catalog>>`, `AtomicBool` for shutdown, and a `JoinHandle` for
/// the background loop.
#[derive(Debug)]
pub struct BackgroundCompactionTask {
    catalog: Arc<RwLock<Catalog>>,
    data_dir: PathBuf,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
    policy: CompactionPolicy,
}

impl BackgroundCompactionTask {
    /// Create a new `BackgroundCompactionTask` that is not yet running.
    ///
    /// Call [`start`] to spawn the background scanning loop.
    #[must_use]
    pub fn new(catalog: Arc<RwLock<Catalog>>, data_dir: PathBuf) -> Self {
        Self {
            catalog,
            data_dir,
            shutdown: Arc::new(AtomicBool::new(false)),
            handle: None,
            policy: CompactionPolicy::default(),
        }
    }

    /// Spawn the background scanning loop if it is not already running.
    ///
    /// The loop scans all upsert tables for compaction candidates at the
    /// configured scan interval. It exits when the shutdown flag is set.
    pub fn start(&mut self) {
        if self.handle.is_some() {
            return;
        }

        self.shutdown.store(false, Ordering::SeqCst);

        let catalog = Arc::clone(&self.catalog);
        let data_dir = self.data_dir.clone();
        let shutdown = Arc::clone(&self.shutdown);
        let scan_interval_secs = self.policy.scan_interval.as_secs();
        let policy = self.policy.clone();

        let handle = tokio::spawn(async move {
            loop {
                if shutdown.load(Ordering::Relaxed) {
                    break;
                }

                {
                    let catalog_c = Arc::clone(&catalog);
                    let data_dir_c = data_dir.clone();
                    let policy_c = policy.clone();
                    if let Err(e) = tokio::task::spawn_blocking(move || {
                        scan_and_compact(&catalog_c, &data_dir_c, &policy_c);
                    })
                    .await
                    {
                        tracing::error!("compaction: scan task panicked: {e}");
                    }
                }

                // Sleep in 1-second increments so we can respond to shutdown
                // promptly without waiting the full scan interval.
                for _ in 0..scan_interval_secs {
                    if shutdown.load(Ordering::Relaxed) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        });

        self.handle = Some(handle);
    }

    /// Signal the background loop to stop and wait for it to finish.
    pub async fn shutdown(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);

        if let Some(handle) = self.handle.take()
            && let Err(e) = handle.await
        {
            eprintln!("Warning: background compaction task panicked during shutdown: {e}");
        }
    }
}

// Manual `Debug` for `CompactionPolicy` since `Duration` debug output is fine.
impl std::fmt::Debug for CompactionPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompactionPolicy")
            .field("min_segment_age", &self.min_segment_age)
            .field("min_invalid_rows", &self.min_invalid_rows)
            .field("min_invalid_ratio", &self.min_invalid_ratio)
            .field("scan_interval", &self.scan_interval)
            .finish()
    }
}

// ---------------------------------------------------------------------------
// Scanning logic
// ---------------------------------------------------------------------------

/// Scan upsert tables for compaction candidates, then compact or delete each.
fn scan_and_compact(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &std::path::Path,
    policy: &CompactionPolicy,
) {
    let (to_compact, to_delete) = match collect_compaction_candidates(catalog, policy) {
        Ok(result) => result,
        Err(e) => {
            tracing::warn!("compaction: failed to scan for candidates: {e:#}");
            return;
        }
    };

    if to_compact.is_empty() && to_delete.is_empty() {
        return;
    }

    // Process full deletions first (cheaper).
    for (table_name, segment_id) in to_delete {
        if let Err(e) = delete_dead_segment(catalog, data_dir, &table_name, &segment_id) {
            tracing::warn!(
                "compaction: failed to delete dead segment {segment_id} from {table_name}: {e:#}"
            );
        }
    }

    // Process compactions.
    for (table_name, segment_id) in to_compact {
        if let Err(e) = compact_segment(catalog, data_dir, &table_name, &segment_id) {
            tracing::warn!(
                "compaction: failed to compact segment {segment_id} from {table_name}: {e:#}"
            );
        }
    }
}

/// Scan all upsert tables for segments eligible for compaction.
///
/// Returns two lists:
/// - `to_compact`: segments with enough invalid rows to justify rewriting
/// - `to_delete`: segments where 100% of rows are invalid (fully dead)
///
/// Only acquires a read lock on the catalog.
fn collect_compaction_candidates(
    catalog: &Arc<RwLock<Catalog>>,
    policy: &CompactionPolicy,
) -> Result<(SegmentList, SegmentList)> {
    let cat = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

    let now = chrono::Utc::now();
    let min_age = chrono::Duration::from_std(policy.min_segment_age)
        .context("min_segment_age overflow in chrono conversion")?;

    let mut to_compact = Vec::new();
    let mut to_delete = Vec::new();

    for table_name in cat.list_tables() {
        let Some(table) = cat.get_table(table_name) else {
            continue;
        };

        // Only upsert tables have validity bitmaps.
        if table.upsert_config().is_none() {
            continue;
        }

        for seg in table.segments() {
            // Check segment age — skip segments that are too young.
            if seg.created_at + min_age > now {
                continue;
            }

            // Only consider segments that have a recorded invalid count.
            let Some(invalid_count) = seg.invalid_row_count else {
                continue;
            };

            if invalid_count == 0 {
                continue;
            }

            // 100% invalid — mark for deletion.
            if invalid_count >= seg.row_count {
                to_delete.push((table_name.to_owned(), seg.id.clone()));
                continue;
            }

            // Check minimum thresholds.
            #[expect(
                clippy::cast_precision_loss,
                reason = "row counts are well below f64 mantissa limit"
            )]
            let ratio = invalid_count as f64 / seg.row_count as f64;
            if invalid_count >= policy.min_invalid_rows && ratio >= policy.min_invalid_ratio {
                to_compact.push((table_name.to_owned(), seg.id.clone()));
            }
        }
    }

    drop(cat);
    Ok((to_compact, to_delete))
}

/// Remove a fully-dead segment from the catalog and delete its directory.
fn delete_dead_segment(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &std::path::Path,
    table_name: &str,
    segment_id: &str,
) -> Result<()> {
    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.remove_segment(table_name, segment_id)?;
        cat.save()?;
    }

    let segment_dir = data_dir.join("tables").join(table_name).join(segment_id);
    if segment_dir.exists() {
        std::fs::remove_dir_all(&segment_dir)
            .with_context(|| format!("failed to delete segment dir: {}", segment_dir.display()))?;
    }

    tracing::info!("compaction: deleted fully-dead segment {segment_id} from table {table_name}");
    Ok(())
}

/// Read all batches from a Parquet file synchronously and return them with
/// the schema.
fn read_parquet_batches(
    parquet_path: &std::path::Path,
) -> Result<(datafusion::arrow::datatypes::SchemaRef, Vec<RecordBatch>)> {
    let file = std::fs::File::open(parquet_path)
        .with_context(|| format!("failed to open Parquet file: {}", parquet_path.display()))?;

    let reader_builder = ParquetRecordBatchReaderBuilder::try_new(file).with_context(|| {
        format!(
            "failed to create Parquet reader: {}",
            parquet_path.display()
        )
    })?;

    let schema = reader_builder.schema().clone();
    let reader = reader_builder
        .build()
        .with_context(|| format!("failed to build Parquet reader: {}", parquet_path.display()))?;

    let mut batches = Vec::new();
    for batch_result in reader {
        let batch = batch_result
            .with_context(|| format!("failed to read batch from: {}", parquet_path.display()))?;
        batches.push(batch);
    }

    Ok((schema, batches))
}

/// Write filtered batches and a fresh bitmap to `.tmp` files in the segment
/// directory, then atomically rename them into place.
fn write_compacted_files(
    segment_dir: &std::path::Path,
    schema: &datafusion::arrow::datatypes::SchemaRef,
    filtered: &[RecordBatch],
    live_row_count: usize,
    bloom_configs: Option<&[crate::catalog::BloomFilterColumnConfig]>,
) -> Result<()> {
    let parquet_path = segment_dir.join("data.parquet");
    let parquet_tmp = segment_dir.join("data.parquet.tmp");
    let bitmap_tmp = segment_dir.join("valid_docs.bitmap.tmp");

    // Write the compacted Parquet file.
    {
        let file = std::fs::File::create(&parquet_tmp).with_context(|| {
            format!(
                "failed to create temp Parquet file: {}",
                parquet_tmp.display()
            )
        })?;
        let props = build_writer_properties(bloom_configs);
        let mut writer = ArrowWriter::try_new(file, Arc::clone(schema), Some(props))
            .context("failed to create ArrowWriter for compaction")?;

        for batch in filtered {
            writer
                .write(batch)
                .context("failed to write compacted batch")?;
        }

        writer
            .close()
            .context("failed to close compacted Parquet")?;
    }

    // Write a fresh bitmap with all bits set for the new row count.
    {
        let new_row_count =
            u32::try_from(live_row_count).context("compacted row count exceeds u32::MAX")?;
        let new_bitmap: RoaringBitmap = (0..new_row_count).collect();
        let file = std::fs::File::create(&bitmap_tmp).with_context(|| {
            format!(
                "failed to create temp bitmap file: {}",
                bitmap_tmp.display()
            )
        })?;
        let mut writer = std::io::BufWriter::new(file);
        new_bitmap
            .serialize_into(&mut writer)
            .context("failed to serialize compacted bitmap")?;
    }

    // Atomic swap: rename .tmp files to final names.
    std::fs::rename(&parquet_tmp, &parquet_path).with_context(|| {
        format!(
            "failed to rename {} to {}",
            parquet_tmp.display(),
            parquet_path.display()
        )
    })?;

    let bitmap_final = segment_dir.join("valid_docs.bitmap");
    std::fs::rename(&bitmap_tmp, &bitmap_final).with_context(|| {
        format!(
            "failed to rename {} to {}",
            bitmap_tmp.display(),
            bitmap_final.display()
        )
    })?;

    Ok(())
}

/// Rewrite a segment, keeping only live rows according to its validity bitmap.
///
/// Steps:
/// 1. Read `data.parquet` using the synchronous Parquet reader
/// 2. Load `valid_docs.bitmap` using `ParquetSegment::load_bitmap()`
/// 3. Filter batches using `filter_batches_by_bitmap()`
/// 4. If no live rows remain: delete the segment entirely
/// 5. Otherwise: write filtered data to `.tmp` files, atomic-swap, update catalog
fn compact_segment(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &std::path::Path,
    table_name: &str,
    segment_id: &str,
) -> Result<()> {
    let segment_dir = data_dir.join("tables").join(table_name).join(segment_id);
    let parquet_path = segment_dir.join("data.parquet");

    // Step 1: Read Parquet data synchronously.
    let (schema, batches) = read_parquet_batches(&parquet_path)?;

    // Step 2: Load validity bitmap.
    let bitmap = ParquetSegment::load_bitmap(&segment_dir)?
        .context("compaction target has no validity bitmap")?;

    // Step 3: Filter batches.
    let filtered = filter_batches_by_bitmap(&batches, &bitmap)?;

    let live_row_count: usize = filtered.iter().map(RecordBatch::num_rows).sum();

    // Step 4: If no live rows, delete the segment entirely.
    if live_row_count == 0 {
        return delete_dead_segment(catalog, data_dir, table_name, segment_id);
    }

    // Fetch bloom filter config from catalog (read lock).
    let bloom_configs = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table = cat
            .get_table(table_name)
            .context("table disappeared during compaction")?;
        let configs = table.bloom_filter_columns().map(<[_]>::to_vec);
        drop(cat);
        configs
    };

    // Step 5: Write filtered data to temporary files and atomic-swap.
    write_compacted_files(
        &segment_dir,
        &schema,
        &filtered,
        live_row_count,
        bloom_configs.as_deref(),
    )?;

    // Update catalog with new metadata.
    let new_size = std::fs::metadata(&parquet_path)
        .with_context(|| {
            format!(
                "failed to read metadata for compacted file: {}",
                parquet_path.display()
            )
        })?
        .len();

    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

        let table = cat
            .get_table(table_name)
            .context("table disappeared during compaction")?;

        let seg = table
            .segments()
            .iter()
            .find(|s| s.id == segment_id)
            .with_context(|| format!("segment '{segment_id}' not found in table '{table_name}'"))?;

        // Remove and re-add with updated fields. Preserves original created_at
        // so retention policies still work correctly.
        let mut updated_seg = seg.clone();
        updated_seg.row_count = live_row_count;
        updated_seg.size_bytes = new_size;
        updated_seg.invalid_row_count = Some(0);

        cat.remove_segment(table_name, segment_id)?;
        cat.add_segment(table_name, updated_seg)?;
        cat.save()?;
    }

    tracing::info!(
        "compaction: compacted segment {segment_id} in table {table_name}: \
         {live_row_count} live rows, {new_size} bytes"
    );

    Ok(())
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{Catalog, SegmentMetadata};
    use crate::upsert::{UpsertConfig, UpsertMode};
    use chrono::Utc;
    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::arrow::record_batch::RecordBatch;
    use tempfile::TempDir;

    /// Helper: create a simple schema for testing.
    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]))
    }

    /// Helper: create an upsert config using "id" as primary key.
    fn test_upsert_config() -> UpsertConfig {
        UpsertConfig {
            mode: UpsertMode::Full,
            primary_key_columns: vec!["id".to_owned()],
            comparison_column: None,
        }
    }

    /// Helper: create a segment with a specific created_at and invalid count.
    fn segment_with_invalids(
        id: &str,
        created_at: chrono::DateTime<Utc>,
        row_count: usize,
        invalid_count: Option<usize>,
    ) -> SegmentMetadata {
        SegmentMetadata {
            id: id.to_owned(),
            row_count,
            size_bytes: 5000,
            created_at,
            index_config_hash: None,
            index_size_bytes: None,
            indexed_at: None,
            invalid_row_count: invalid_count,
        }
    }

    /// Helper: write a test Parquet file and bitmap to a segment directory.
    fn write_test_segment(
        data_dir: &std::path::Path,
        table_name: &str,
        segment_id: &str,
        ids: &[i64],
        names: &[&str],
        valid_rows: &[u32],
    ) -> PathBuf {
        let segment_dir = data_dir.join("tables").join(table_name).join(segment_id);
        std::fs::create_dir_all(&segment_dir).expect("create segment dir");

        let schema = test_schema();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringArray::from(
                    names.iter().map(|s| Some(*s)).collect::<Vec<_>>(),
                )),
            ],
        )
        .expect("create test batch");

        // Write Parquet.
        let parquet_path = segment_dir.join("data.parquet");
        let file = std::fs::File::create(&parquet_path).expect("create parquet file");
        let mut writer = ArrowWriter::try_new(file, schema, None).expect("create writer");
        writer.write(&batch).expect("write batch");
        writer.close().expect("close writer");

        // Write bitmap.
        let bitmap: RoaringBitmap = valid_rows.iter().copied().collect();
        let bitmap_path = segment_dir.join("valid_docs.bitmap");
        let bmp_file = std::fs::File::create(&bitmap_path).expect("create bitmap file");
        let mut bmp_writer = std::io::BufWriter::new(bmp_file);
        bitmap
            .serialize_into(&mut bmp_writer)
            .expect("serialize bitmap");

        segment_dir
    }

    // -- collect_compaction_candidates tests --

    #[test]
    fn candidates_only_from_upsert_tables() {
        let tmp = TempDir::new().expect("create temp dir");

        let mut catalog = Catalog::load(tmp.path()).expect("load catalog");

        // Create an append-only table with "invalid" rows — should be ignored.
        catalog
            .create_table("append_table", test_schema())
            .expect("create append table");
        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");
        catalog
            .add_segment(
                "append_table",
                segment_with_invalids("seg-a", old, 5000, Some(2000)),
            )
            .expect("add segment");

        // Create an upsert table with invalid rows — should be picked up.
        catalog
            .create_table_with_config(
                "upsert_table",
                test_schema(),
                None,
                Some(test_upsert_config()),
            )
            .expect("create upsert table");
        catalog
            .add_segment(
                "upsert_table",
                segment_with_invalids("seg-u", old, 5000, Some(2000)),
            )
            .expect("add segment");

        catalog.save().expect("save");

        let catalog_arc = Arc::new(RwLock::new(catalog));
        let policy = CompactionPolicy::default();

        let (to_compact, to_delete) =
            collect_compaction_candidates(&catalog_arc, &policy).expect("collect candidates");

        // Only the upsert table should be considered.
        assert!(
            to_compact.iter().any(|(t, _)| t == "upsert_table"),
            "upsert table segment should be a compaction candidate"
        );
        assert!(
            !to_compact.iter().any(|(t, _)| t == "append_table"),
            "append-only table should not be a compaction candidate"
        );
        assert!(to_delete.is_empty(), "no segments should be fully dead");
    }

    #[test]
    fn candidates_respect_min_segment_age() {
        let tmp = TempDir::new().expect("create temp dir");

        let mut catalog = Catalog::load(tmp.path()).expect("load catalog");
        catalog
            .create_table_with_config("events", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");

        // Fresh segment (just created) — should not be picked up.
        let fresh = Utc::now();
        catalog
            .add_segment(
                "events",
                segment_with_invalids("fresh-seg", fresh, 5000, Some(2000)),
            )
            .expect("add segment");

        // Old segment — should be picked up.
        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");
        catalog
            .add_segment(
                "events",
                segment_with_invalids("old-seg", old, 5000, Some(2000)),
            )
            .expect("add segment");

        catalog.save().expect("save");

        let catalog_arc = Arc::new(RwLock::new(catalog));
        let policy = CompactionPolicy::default();

        let (to_compact, _) =
            collect_compaction_candidates(&catalog_arc, &policy).expect("collect candidates");

        let compact_ids: Vec<&str> = to_compact.iter().map(|(_, id)| id.as_str()).collect();
        assert!(
            compact_ids.contains(&"old-seg"),
            "old segment should be a compaction candidate"
        );
        assert!(
            !compact_ids.contains(&"fresh-seg"),
            "fresh segment should NOT be a compaction candidate"
        );
    }

    #[test]
    fn candidates_respect_min_invalid_rows_threshold() {
        let tmp = TempDir::new().expect("create temp dir");

        let mut catalog = Catalog::load(tmp.path()).expect("load catalog");
        catalog
            .create_table_with_config("events", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");

        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");

        // Segment with too few invalid rows — below the default 1000 threshold.
        catalog
            .add_segment(
                "events",
                segment_with_invalids("few-invalid", old, 5000, Some(100)),
            )
            .expect("add segment");

        // Segment with enough invalid rows.
        catalog
            .add_segment(
                "events",
                segment_with_invalids("many-invalid", old, 5000, Some(2000)),
            )
            .expect("add segment");

        catalog.save().expect("save");

        let catalog_arc = Arc::new(RwLock::new(catalog));
        let policy = CompactionPolicy::default();

        let (to_compact, _) =
            collect_compaction_candidates(&catalog_arc, &policy).expect("collect candidates");

        let compact_ids: Vec<&str> = to_compact.iter().map(|(_, id)| id.as_str()).collect();
        assert!(
            compact_ids.contains(&"many-invalid"),
            "segment with many invalid rows should be a candidate"
        );
        assert!(
            !compact_ids.contains(&"few-invalid"),
            "segment with few invalid rows should not be a candidate"
        );
    }

    #[test]
    fn candidates_respect_min_invalid_ratio() {
        let tmp = TempDir::new().expect("create temp dir");

        let mut catalog = Catalog::load(tmp.path()).expect("load catalog");
        catalog
            .create_table_with_config("events", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");

        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");

        // Segment with 10% invalid (below 20% threshold) but > 1000 invalid rows.
        catalog
            .add_segment(
                "events",
                segment_with_invalids("low-ratio", old, 20_000, Some(1500)),
            )
            .expect("add segment");

        // Segment with 50% invalid (above 20% threshold).
        catalog
            .add_segment(
                "events",
                segment_with_invalids("high-ratio", old, 4000, Some(2000)),
            )
            .expect("add segment");

        catalog.save().expect("save");

        let catalog_arc = Arc::new(RwLock::new(catalog));
        let policy = CompactionPolicy::default();

        let (to_compact, _) =
            collect_compaction_candidates(&catalog_arc, &policy).expect("collect candidates");

        let compact_ids: Vec<&str> = to_compact.iter().map(|(_, id)| id.as_str()).collect();
        assert!(
            compact_ids.contains(&"high-ratio"),
            "segment with high invalid ratio should be a candidate"
        );
        assert!(
            !compact_ids.contains(&"low-ratio"),
            "segment with low invalid ratio should not be a candidate"
        );
    }

    #[test]
    fn fully_dead_segments_marked_for_deletion() {
        let tmp = TempDir::new().expect("create temp dir");

        let mut catalog = Catalog::load(tmp.path()).expect("load catalog");
        catalog
            .create_table_with_config("events", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");

        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");

        // 100% invalid — all rows dead.
        catalog
            .add_segment(
                "events",
                segment_with_invalids("all-dead", old, 1000, Some(1000)),
            )
            .expect("add segment");

        // More invalid than total (edge case: invalid_count > row_count).
        catalog
            .add_segment(
                "events",
                segment_with_invalids("over-dead", old, 500, Some(600)),
            )
            .expect("add segment");

        catalog.save().expect("save");

        let catalog_arc = Arc::new(RwLock::new(catalog));
        let policy = CompactionPolicy::default();

        let (to_compact, to_delete) =
            collect_compaction_candidates(&catalog_arc, &policy).expect("collect candidates");

        let delete_ids: Vec<&str> = to_delete.iter().map(|(_, id)| id.as_str()).collect();
        assert!(
            delete_ids.contains(&"all-dead"),
            "100% dead segment should be in delete list"
        );
        assert!(
            delete_ids.contains(&"over-dead"),
            "over-dead segment should be in delete list"
        );
        assert!(
            to_compact.is_empty(),
            "fully-dead segments should not be in compact list"
        );
    }

    #[test]
    fn segments_without_invalid_count_skipped() {
        let tmp = TempDir::new().expect("create temp dir");

        let mut catalog = Catalog::load(tmp.path()).expect("load catalog");
        catalog
            .create_table_with_config("events", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");

        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");

        // Segment with no invalid_row_count set (None).
        catalog
            .add_segment("events", segment_with_invalids("no-count", old, 1000, None))
            .expect("add segment");

        // Segment with invalid_count = 0.
        catalog
            .add_segment(
                "events",
                segment_with_invalids("zero-invalid", old, 1000, Some(0)),
            )
            .expect("add segment");

        catalog.save().expect("save");

        let catalog_arc = Arc::new(RwLock::new(catalog));
        let policy = CompactionPolicy::default();

        let (to_compact, to_delete) =
            collect_compaction_candidates(&catalog_arc, &policy).expect("collect candidates");

        assert!(
            to_compact.is_empty(),
            "segments with no/zero invalid count should not be candidates"
        );
        assert!(
            to_delete.is_empty(),
            "segments with no/zero invalid count should not be in delete list"
        );
    }

    // -- compact_segment tests --

    #[test]
    fn compact_segment_rewrites_with_only_live_rows() {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("load catalog");
        catalog
            .create_table_with_config("users", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");

        // Write a segment with 5 rows where rows 1 and 3 are invalid.
        let ids = [1, 2, 3, 4, 5];
        let names = ["Alice", "Bob", "Charlie", "Dave", "Eve"];
        let valid_rows = [0, 2, 4]; // rows 0 (Alice), 2 (Charlie), 4 (Eve) are valid
        write_test_segment(data_dir, "users", "seg-compact", &ids, &names, &valid_rows);

        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");
        let seg_dir = data_dir.join("tables").join("users").join("seg-compact");
        let size_bytes = std::fs::metadata(seg_dir.join("data.parquet"))
            .expect("parquet meta")
            .len();

        catalog
            .add_segment(
                "users",
                SegmentMetadata {
                    id: "seg-compact".to_owned(),
                    row_count: 5,
                    size_bytes,
                    created_at: old,
                    index_config_hash: None,
                    index_size_bytes: None,
                    indexed_at: None,
                    invalid_row_count: Some(2),
                },
            )
            .expect("add segment");
        catalog.save().expect("save");

        let catalog_arc = Arc::new(RwLock::new(catalog));

        // Run compaction.
        compact_segment(&catalog_arc, data_dir, "users", "seg-compact")
            .expect("compact should succeed");

        // Verify catalog was updated.
        let cat = catalog_arc.read().expect("read lock");
        let table = cat.get_table("users").expect("table exists");
        let seg = table
            .segments()
            .iter()
            .find(|s| s.id == "seg-compact")
            .expect("segment should still exist");

        assert_eq!(seg.row_count, 3, "should have 3 live rows after compaction");
        assert_eq!(
            seg.invalid_row_count,
            Some(0),
            "invalid row count should be 0 after compaction"
        );

        drop(cat);

        // Verify the Parquet file was rewritten.
        let parquet_path = seg_dir.join("data.parquet");
        let file = std::fs::File::open(&parquet_path).expect("open compacted parquet");
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .expect("reader builder")
            .build()
            .expect("reader");

        let batches: Vec<_> = reader.map(|r| r.expect("read batch")).collect();
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 3, "compacted Parquet should have 3 rows");

        // Verify the bitmap was rewritten (all bits set for 3 rows).
        let bitmap = ParquetSegment::load_bitmap(&seg_dir)
            .expect("load bitmap")
            .expect("bitmap should exist");
        assert_eq!(bitmap.len(), 3, "new bitmap should have 3 valid rows");
        for i in 0..3 {
            assert!(
                bitmap.contains(i),
                "row {i} should be valid in compacted bitmap"
            );
        }

        // Verify no .tmp files remain.
        assert!(
            !seg_dir.join("data.parquet.tmp").exists(),
            "temp parquet file should not exist after compaction"
        );
        assert!(
            !seg_dir.join("valid_docs.bitmap.tmp").exists(),
            "temp bitmap file should not exist after compaction"
        );
    }

    #[test]
    fn compact_segment_deletes_when_no_live_rows() {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("load catalog");
        catalog
            .create_table_with_config("users", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");

        // Write a segment where all rows are invalid (empty valid set).
        let ids = [1, 2, 3];
        let names = ["Alice", "Bob", "Charlie"];
        let valid_rows: &[u32] = &[]; // no valid rows
        write_test_segment(data_dir, "users", "seg-dead", &ids, &names, valid_rows);

        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");
        let seg_dir = data_dir.join("tables").join("users").join("seg-dead");
        let size_bytes = std::fs::metadata(seg_dir.join("data.parquet"))
            .expect("parquet meta")
            .len();

        catalog
            .add_segment(
                "users",
                SegmentMetadata {
                    id: "seg-dead".to_owned(),
                    row_count: 3,
                    size_bytes,
                    created_at: old,
                    index_config_hash: None,
                    index_size_bytes: None,
                    indexed_at: None,
                    invalid_row_count: Some(3),
                },
            )
            .expect("add segment");
        catalog.save().expect("save");

        let catalog_arc = Arc::new(RwLock::new(catalog));

        // Run compaction — should delete the segment.
        compact_segment(&catalog_arc, data_dir, "users", "seg-dead")
            .expect("compact should succeed");

        // Segment should be removed from catalog.
        let cat = catalog_arc.read().expect("read lock");
        let table = cat.get_table("users").expect("table exists");
        assert!(
            table.segments().is_empty(),
            "segment should be removed when all rows are dead"
        );

        drop(cat);

        // Segment directory should be deleted.
        assert!(
            !seg_dir.exists(),
            "segment directory should be deleted when all rows are dead"
        );
    }

    #[test]
    fn delete_dead_segment_removes_from_catalog_and_disk() {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("load catalog");
        catalog
            .create_table_with_config("events", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");

        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");
        catalog
            .add_segment(
                "events",
                segment_with_invalids("dead-seg", old, 100, Some(100)),
            )
            .expect("add segment");
        catalog.save().expect("save");

        // Create the segment directory.
        let seg_dir = data_dir.join("tables").join("events").join("dead-seg");
        std::fs::create_dir_all(&seg_dir).expect("create dir");
        std::fs::write(seg_dir.join("data.parquet"), b"fake").expect("write fake parquet");

        let catalog_arc = Arc::new(RwLock::new(catalog));

        delete_dead_segment(&catalog_arc, data_dir, "events", "dead-seg")
            .expect("delete should succeed");

        // Verify removal from catalog.
        let cat = catalog_arc.read().expect("read lock");
        assert!(
            cat.get_table("events")
                .expect("table exists")
                .segments()
                .is_empty(),
            "segment should be removed from catalog"
        );
        drop(cat);

        // Verify directory deletion.
        assert!(!seg_dir.exists(), "segment directory should be deleted");
    }

    #[test]
    fn delete_dead_segment_handles_missing_directory() {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("load catalog");
        catalog
            .create_table_with_config("events", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");

        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");
        catalog
            .add_segment(
                "events",
                segment_with_invalids("ghost-seg", old, 100, Some(100)),
            )
            .expect("add segment");
        catalog.save().expect("save");

        // Do NOT create the directory — should not error.
        let catalog_arc = Arc::new(RwLock::new(catalog));

        delete_dead_segment(&catalog_arc, data_dir, "events", "ghost-seg")
            .expect("delete should succeed even if dir is missing");

        let cat = catalog_arc.read().expect("read lock");
        assert!(
            cat.get_table("events")
                .expect("table exists")
                .segments()
                .is_empty(),
            "segment should be removed from catalog even if dir is missing"
        );
    }

    // -- scan_and_compact integration test --

    #[test]
    fn scan_and_compact_processes_eligible_segments() {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("load catalog");
        catalog
            .create_table_with_config("users", test_schema(), None, Some(test_upsert_config()))
            .expect("create table");

        // Create a segment with 50% invalid rows.
        let ids = [1, 2, 3, 4];
        let names = ["Alice", "Bob", "Charlie", "Dave"];
        let valid_rows = [0, 2]; // Alice and Charlie are valid
        write_test_segment(data_dir, "users", "seg-scan", &ids, &names, &valid_rows);

        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");
        let seg_dir = data_dir.join("tables").join("users").join("seg-scan");
        let size_bytes = std::fs::metadata(seg_dir.join("data.parquet"))
            .expect("parquet meta")
            .len();

        catalog
            .add_segment(
                "users",
                SegmentMetadata {
                    id: "seg-scan".to_owned(),
                    row_count: 4,
                    size_bytes,
                    created_at: old,
                    index_config_hash: None,
                    index_size_bytes: None,
                    indexed_at: None,
                    invalid_row_count: Some(2),
                },
            )
            .expect("add segment");
        catalog.save().expect("save");

        let catalog_arc = Arc::new(RwLock::new(catalog));

        // Use a policy with low thresholds to trigger compaction.
        let (to_compact, to_delete) = collect_compaction_candidates(
            &catalog_arc,
            &CompactionPolicy {
                min_segment_age: Duration::from_secs(0),
                min_invalid_rows: 1,
                min_invalid_ratio: 0.10,
                scan_interval: Duration::from_secs(60),
            },
        )
        .expect("collect candidates");

        assert_eq!(to_compact.len(), 1, "should find 1 compaction candidate");
        assert!(to_delete.is_empty(), "should find no deletion candidates");
        assert_eq!(to_compact[0].1, "seg-scan");
    }

    // -- Lifecycle tests --

    #[tokio::test]
    async fn shutdown_without_start_is_no_op() {
        let tmp = TempDir::new().expect("create temp dir");
        let catalog = Catalog::load(tmp.path()).expect("load catalog");
        let catalog_arc = Arc::new(RwLock::new(catalog));
        let mut task = BackgroundCompactionTask::new(catalog_arc, tmp.path().to_path_buf());

        // Should not panic or hang.
        task.shutdown().await;
    }

    #[tokio::test]
    async fn start_and_shutdown_completes() {
        let tmp = TempDir::new().expect("create temp dir");
        let catalog = Catalog::load(tmp.path()).expect("load catalog");
        let catalog_arc = Arc::new(RwLock::new(catalog));
        let mut task = BackgroundCompactionTask::new(catalog_arc, tmp.path().to_path_buf());

        task.start();
        // Give the loop a moment to start.
        tokio::time::sleep(Duration::from_millis(50)).await;

        task.shutdown().await;

        assert!(
            task.handle.is_none(),
            "handle should be None after shutdown"
        );
    }

    #[tokio::test]
    async fn start_is_idempotent() {
        let tmp = TempDir::new().expect("create temp dir");
        let catalog = Catalog::load(tmp.path()).expect("load catalog");
        let catalog_arc = Arc::new(RwLock::new(catalog));
        let mut task = BackgroundCompactionTask::new(catalog_arc, tmp.path().to_path_buf());

        task.start();
        task.start(); // Should be a no-op since handle already exists.

        task.shutdown().await;
    }
}
