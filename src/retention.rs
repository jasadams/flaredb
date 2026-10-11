use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use chrono::Utc;
use tokio::task::JoinHandle;

use crate::catalog::Catalog;
use crate::column_cache::DecodedColumnCache;
use crate::parquet_metadata_cache::ParquetMetadataCache;

// ---------------------------------------------------------------------------
// BackgroundRetentionTask
// ---------------------------------------------------------------------------

/// Periodically scans all tables for expired segments and deletes them.
///
/// For each table with a `retention_period`, segments whose `created_at`
/// timestamp plus the retention period is before the current time are
/// considered expired. Expired segments are removed from the catalog and
/// their on-disk files (Parquet data and star-tree index) are deleted.
///
/// Modelled after [`crate::indexer::BackgroundIndexer`]: uses
/// `Arc<RwLock<Catalog>>`, `AtomicBool` for shutdown, and a `JoinHandle` for
/// the background loop.
#[derive(Debug)]
pub struct BackgroundRetentionTask {
    catalog: Arc<RwLock<Catalog>>,
    data_dir: PathBuf,
    parquet_metadata_cache: Arc<ParquetMetadataCache>,
    decoded_column_cache: Option<Arc<DecodedColumnCache>>,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl BackgroundRetentionTask {
    /// Create a new `BackgroundRetentionTask` that is not yet running.
    ///
    /// Call [`start`] to spawn the background scanning loop.
    pub fn new(
        catalog: Arc<RwLock<Catalog>>,
        data_dir: PathBuf,
        parquet_metadata_cache: Arc<ParquetMetadataCache>,
    ) -> Self {
        Self {
            catalog,
            data_dir,
            parquet_metadata_cache,
            decoded_column_cache: None,
            shutdown: Arc::new(AtomicBool::new(false)),
            handle: None,
        }
    }

    /// Share the storage cache so expired segments release retained columns.
    pub fn set_decoded_column_cache(&mut self, cache: Arc<DecodedColumnCache>) {
        self.decoded_column_cache = Some(cache);
    }

    /// Spawn the background scanning loop if it is not already running.
    ///
    /// The loop scans all tables every 60 seconds for expired segments. It
    /// exits when the shutdown flag is set.
    pub fn start(&mut self) {
        if self.handle.is_some() {
            return;
        }

        self.shutdown.store(false, Ordering::SeqCst);

        let catalog = Arc::clone(&self.catalog);
        let data_dir = self.data_dir.clone();
        let parquet_metadata_cache = Arc::clone(&self.parquet_metadata_cache);
        let decoded_column_cache = self.decoded_column_cache.clone();
        let shutdown = Arc::clone(&self.shutdown);

        let handle = tokio::spawn(async move {
            loop {
                if shutdown.load(Ordering::Relaxed) {
                    break;
                }

                {
                    let catalog_c = Arc::clone(&catalog);
                    let data_dir_c = data_dir.clone();
                    let cache_c = Arc::clone(&parquet_metadata_cache);
                    let decoded_cache_c = decoded_column_cache.clone();
                    if let Err(e) = tokio::task::spawn_blocking(move || {
                        scan_and_delete_expired(
                            &catalog_c,
                            &data_dir_c,
                            &cache_c,
                            decoded_cache_c.as_deref(),
                            RetentionMode::Managed,
                        );
                    })
                    .await
                    {
                        tracing::error!("retention: scan task panicked: {e}");
                    }
                }

                // Sleep in 1-second increments so we can respond to shutdown
                // promptly without waiting the full 60 seconds.
                for _ in 0..60 {
                    if shutdown.load(Ordering::Relaxed) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        });

        self.handle = Some(handle);
    }

    /// Take ownership of the background task's `JoinHandle`, if running.
    ///
    /// After calling this, the caller is responsible for awaiting the handle
    /// (e.g. for health monitoring). [`shutdown`] will no longer be able to
    /// await the task, so the caller must ensure the task is monitored
    /// externally.
    pub const fn take_handle(&mut self) -> Option<JoinHandle<()>> {
        self.handle.take()
    }

    /// Signal the background loop to stop and wait for it to finish.
    pub async fn shutdown(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);

        if let Some(handle) = self.handle.take()
            && let Err(e) = handle.await
        {
            eprintln!("Warning: background retention task panicked during shutdown: {e}");
        }
    }
}

// ---------------------------------------------------------------------------
// Scanning logic
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq)]
enum RetentionMode {
    Managed,
    #[cfg(test)] // Explicit standalone fixture mode; production uses the gate.
    Unmanaged,
}

/// Journal before removing visibility; managed physical deletion belongs to
/// the shared durable collector, including the full hold after writer replay.
fn scan_and_delete_expired(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &std::path::Path,
    parquet_metadata_cache: &ParquetMetadataCache,
    decoded_column_cache: Option<&DecodedColumnCache>,
    mode: RetentionMode,
) {
    let expired = match collect_expired_segments(catalog) {
        Ok(expired) => expired,
        Err(error) => {
            tracing::warn!("retention: expired scan failed: {error:#}");
            return;
        }
    };
    for (table_name, segment_id) in expired {
        let segment_dir = data_dir.join("tables").join(&table_name).join(&segment_id);
        let result = (|| -> anyhow::Result<()> {
            let mut cat = catalog
                .write()
                .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?;
            let original = cat
                .get_table(&table_name)
                .and_then(|table| {
                    table
                        .segments()
                        .iter()
                        .find(|segment| segment.id == segment_id)
                })
                .cloned();
            let Some(original) = original else {
                return Ok(());
            };
            if mode == RetentionMode::Managed {
                crate::compaction::journal_segment_root(
                    data_dir,
                    &cat,
                    &table_name,
                    &segment_id,
                    &segment_dir,
                    original.parquet_location.as_deref(),
                )?;
            } else {
                // Explicit standalone fixture mode, outside GC-managed storage.
                let parquet = segment_dir.join("data.parquet");
                let identity = if parquet.try_exists()? {
                    Some(
                        std::fs::canonicalize(&parquet)?
                            .to_string_lossy()
                            .into_owned(),
                    )
                } else {
                    None
                };
                crate::file_lifetime::with_local_mutation(|| {
                    match std::fs::remove_dir_all(&segment_dir) {
                        Ok(()) => Ok(()),
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                        Err(error) => Err(error.into()),
                    }
                })?;
                if let Some(cache) = decoded_column_cache
                    && let Some(identity) = identity
                {
                    cache.invalidate_location(&identity);
                }
                parquet_metadata_cache.invalidate(&parquet);
            }
            cat.remove_segment(&table_name, &segment_id)?;
            if let Err(error) = cat.save() {
                cat.add_segment(&table_name, original)?;
                drop(cat);
                return Err(error);
            }
            drop(cat);
            Ok(())
        })();
        match result {
            Ok(()) => {
                tracing::info!("retention: retired expired segment {segment_id} from {table_name}");
            }
            Err(error) => tracing::error!(
                "retention: protected retirement failed for {table_name}/{segment_id}: {error:#}"
            ),
        }
    }
}

fn collect_expired_segments(
    catalog: &Arc<RwLock<Catalog>>,
) -> anyhow::Result<Vec<(String, String)>> {
    let cat = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

    let now = Utc::now();
    let mut expired = Vec::new();

    for table_name in cat.list_tables() {
        let Some(table) = cat.get_table(table_name) else {
            continue;
        };
        let Some(retention) = table.retention_period() else {
            continue;
        };

        for seg in table.segments() {
            if seg.created_at + *retention < now {
                expired.push((table_name.to_owned(), seg.id.clone()));
            }
        }
    }
    drop(cat);

    Ok(expired)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{Catalog, SegmentMetadata};
    use crate::parquet_metadata_cache::ParquetMetadataCache;
    use chrono::TimeZone;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use tempfile::TempDir;

    fn no_cache() -> Arc<ParquetMetadataCache> {
        Arc::new(ParquetMetadataCache::new(0))
    }

    /// Helper: create a simple schema for testing.
    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Float64, false),
        ]))
    }

    /// Helper: create a segment with a specific `created_at` timestamp.
    fn segment_at(id: &str, created_at: chrono::DateTime<Utc>) -> SegmentMetadata {
        SegmentMetadata {
            id: id.to_owned(),
            row_count: 100,
            size_bytes: 5000,
            created_at,
            index_config_hash: None,
            index_size_bytes: None,
            indexed_at: None,
            invalid_row_count: None,
            inverted_index_hash: None,
            bloom_filter_hash: None,
            range_index_hash: None,
            parquet_location: None,
        }
    }

    #[test]
    fn managed_retention_journals_before_visibility_removal_and_preserves_files() {
        let temporary = TempDir::new().unwrap();
        let data_dir = temporary.path();
        let mut catalog = Catalog::load(data_dir).unwrap();
        catalog.create_table("events", test_schema()).unwrap();
        catalog
            .set_retention_period("events", chrono::Duration::days(1))
            .unwrap();
        catalog
            .add_segment(
                "events",
                segment_at("expired", Utc::now() - chrono::Duration::days(3)),
            )
            .unwrap();
        let policy =
            crate::read_lifetime::ReaderPolicy::new("retention-test".into(), 10, 1030).unwrap();
        catalog.set_reader_policy(&policy).unwrap();
        catalog.save().unwrap();
        let segment = data_dir.join("tables/events/expired");
        std::fs::create_dir_all(&segment).unwrap();
        std::fs::write(segment.join("data.parquet"), b"immutable old data").unwrap();
        let authority = Arc::new(crate::reader_retirement::NativeRetirementAuthority {
            data_dir: data_dir.to_owned(),
            policy: policy.clone(),
            owned: None,
            native_remote: true,
        });
        crate::reader_retirement::install_writer_gate(data_dir, policy.clone(), false, authority)
            .unwrap();
        let catalog = Arc::new(RwLock::new(catalog));
        scan_and_delete_expired(
            &catalog,
            data_dir,
            &ParquetMetadataCache::new(0),
            None,
            RetentionMode::Managed,
        );
        assert!(
            catalog
                .read()
                .unwrap()
                .get_table("events")
                .unwrap()
                .segments()
                .is_empty()
        );
        assert!(segment.join("data.parquet").exists());
        let replay =
            crate::reader_retirement::RetirementCatalog::open(data_dir, policy, false).unwrap();
        let root = replay.roots().next().unwrap().unwrap();
        assert_eq!(
            root.state,
            crate::reader_retirement::RetirementState::Prepared
        );
        assert_eq!(root.objects, [segment.to_string_lossy().to_string()]);
    }

    #[test]
    fn find_expired_segments_identifies_correct_segments() {
        let tmp = TempDir::new().expect("should create temp dir");

        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        // Set retention to 7 days.
        let retention = chrono::Duration::try_days(7).expect("valid duration");
        catalog
            .set_retention_period("events", retention)
            .expect("should set retention");

        // Add a segment from 10 days ago (expired).
        let old = Utc::now() - chrono::Duration::try_days(10).expect("valid");
        catalog
            .add_segment("events", segment_at("old-seg", old))
            .expect("should add old segment");

        // Add a segment from 2 days ago (not expired).
        let recent = Utc::now() - chrono::Duration::try_days(2).expect("valid");
        catalog
            .add_segment("events", segment_at("new-seg", recent))
            .expect("should add new segment");

        // Add a segment from exactly the boundary — 7 days ago + 1 second
        // (should be expired because created_at + 7d < now).
        let boundary = Utc::now()
            - chrono::Duration::try_days(7).expect("valid")
            - chrono::Duration::try_seconds(1).expect("valid");
        catalog
            .add_segment("events", segment_at("boundary-seg", boundary))
            .expect("should add boundary segment");

        catalog.save().expect("should save");

        let catalog_arc = Arc::new(RwLock::new(catalog));
        let expired =
            collect_expired_segments(&catalog_arc).expect("should collect expired segments");

        // Should find old-seg and boundary-seg, but not new-seg.
        let expired_ids: Vec<&str> = expired.iter().map(|(_, id)| id.as_str()).collect();
        assert!(
            expired_ids.contains(&"old-seg"),
            "old-seg should be expired"
        );
        assert!(
            expired_ids.contains(&"boundary-seg"),
            "boundary-seg should be expired"
        );
        assert!(
            !expired_ids.contains(&"new-seg"),
            "new-seg should NOT be expired"
        );
        assert_eq!(expired.len(), 2, "should have exactly 2 expired segments");
    }

    #[test]
    fn find_expired_segments_skips_tables_without_retention() {
        let tmp = TempDir::new().expect("should create temp dir");

        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        // No retention period set — even old segments should not be expired.
        let old = Utc.with_ymd_and_hms(2020, 1, 1, 0, 0, 0).unwrap();
        catalog
            .add_segment("events", segment_at("ancient-seg", old))
            .expect("should add segment");

        catalog.save().expect("should save");

        let catalog_arc = Arc::new(RwLock::new(catalog));
        let expired =
            collect_expired_segments(&catalog_arc).expect("should collect expired segments");

        assert!(
            expired.is_empty(),
            "should have no expired segments when retention is not set"
        );
    }

    #[test]
    fn scan_and_delete_removes_expired_segments_from_catalog() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        // Set retention to 1 day.
        let retention = chrono::Duration::try_days(1).expect("valid duration");
        catalog
            .set_retention_period("events", retention)
            .expect("should set retention");

        // Add an expired segment (3 days ago).
        let old = Utc::now() - chrono::Duration::try_days(3).expect("valid");
        catalog
            .add_segment("events", segment_at("expired-seg", old))
            .expect("should add expired segment");

        // Add a fresh segment.
        let fresh = Utc::now();
        catalog
            .add_segment("events", segment_at("fresh-seg", fresh))
            .expect("should add fresh segment");

        // Create segment directories on disk.
        let expired_dir = data_dir.join("tables").join("events").join("expired-seg");
        std::fs::create_dir_all(&expired_dir).expect("create expired segment dir");
        std::fs::write(expired_dir.join("data.parquet"), b"fake parquet")
            .expect("write fake parquet");

        let fresh_dir = data_dir.join("tables").join("events").join("fresh-seg");
        std::fs::create_dir_all(&fresh_dir).expect("create fresh segment dir");
        std::fs::write(fresh_dir.join("data.parquet"), b"fake parquet")
            .expect("write fake parquet");

        catalog.save().expect("should save");

        let catalog_arc = Arc::new(RwLock::new(catalog));

        // Run the scan-and-delete.
        scan_and_delete_expired(
            &catalog_arc,
            data_dir,
            &ParquetMetadataCache::new(0),
            None,
            RetentionMode::Unmanaged,
        );

        // Verify: expired segment removed from catalog.
        let cat = catalog_arc.read().expect("read lock");
        let segments = cat.get_table("events").expect("table exists").segments();
        assert_eq!(segments.len(), 1, "should have 1 segment after expiry");
        assert_eq!(
            segments[0].id, "fresh-seg",
            "remaining segment should be fresh-seg"
        );

        // Verify: expired segment directory deleted.
        assert!(
            !expired_dir.exists(),
            "expired segment directory should be deleted"
        );

        // Verify: fresh segment directory still exists.
        assert!(
            fresh_dir.exists(),
            "fresh segment directory should still exist"
        );
    }

    #[test]
    fn scan_and_delete_handles_missing_segment_directory() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        let retention = chrono::Duration::try_hours(1).expect("valid duration");
        catalog
            .set_retention_period("events", retention)
            .expect("should set retention");

        // Add an expired segment but do NOT create its directory on disk.
        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");
        catalog
            .add_segment("events", segment_at("ghost-seg", old))
            .expect("should add segment");

        catalog.save().expect("should save");

        let catalog_arc = Arc::new(RwLock::new(catalog));

        // Should not panic even if the directory doesn't exist.
        scan_and_delete_expired(
            &catalog_arc,
            data_dir,
            &ParquetMetadataCache::new(0),
            None,
            RetentionMode::Unmanaged,
        );

        // Segment should still be removed from catalog.
        let cat = catalog_arc.read().expect("read lock");
        let segments = cat.get_table("events").expect("table exists").segments();
        assert!(
            segments.is_empty(),
            "segment should be removed from catalog even if dir is missing"
        );
    }

    #[test]
    fn scan_and_delete_skips_segment_when_directory_deletion_fails() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        let retention = chrono::Duration::try_hours(1).expect("valid duration");
        catalog
            .set_retention_period("events", retention)
            .expect("should set retention");

        // Add an expired segment and create its directory on disk.
        let old = Utc::now() - chrono::Duration::try_hours(2).expect("valid");
        catalog
            .add_segment("events", segment_at("undeletable-seg", old))
            .expect("should add segment");

        let table_dir = data_dir.join("tables").join("events");
        let segment_dir = table_dir.join("undeletable-seg");
        std::fs::create_dir_all(&segment_dir).expect("create segment dir");
        std::fs::write(segment_dir.join("data.parquet"), b"fake parquet")
            .expect("write fake parquet");

        // Make the parent directory read-only so `remove_dir_all` will fail.
        let original_perms = std::fs::metadata(&table_dir)
            .expect("get metadata")
            .permissions();
        let mut readonly_perms = original_perms.clone();
        readonly_perms.set_mode(0o555);
        std::fs::set_permissions(&table_dir, readonly_perms).expect("set readonly");

        catalog.save().expect("should save");

        let catalog_arc = Arc::new(RwLock::new(catalog));

        // Run the scan-and-delete — directory deletion should fail.
        scan_and_delete_expired(
            &catalog_arc,
            data_dir,
            &ParquetMetadataCache::new(0),
            None,
            RetentionMode::Unmanaged,
        );

        // Restore permissions so TempDir cleanup works.
        std::fs::set_permissions(&table_dir, original_perms).expect("restore permissions");

        // The segment should still be in the catalog because deletion failed.
        let cat = catalog_arc.read().expect("read lock");
        let segments = cat.get_table("events").expect("table exists").segments();
        assert_eq!(
            segments.len(),
            1,
            "segment should remain in catalog when directory deletion fails"
        );
        assert_eq!(
            segments[0].id, "undeletable-seg",
            "the undeletable segment should still be in catalog"
        );

        // The directory should still exist on disk.
        assert!(
            segment_dir.exists(),
            "segment directory should still exist after failed deletion"
        );
    }

    #[tokio::test]
    async fn shutdown_without_start_is_no_op() {
        let tmp = TempDir::new().expect("should create temp dir");
        let catalog = Catalog::load(tmp.path()).expect("should load");
        let catalog_arc = Arc::new(RwLock::new(catalog));
        let mut task =
            BackgroundRetentionTask::new(catalog_arc, tmp.path().to_path_buf(), no_cache());

        // Should not panic or hang.
        task.shutdown().await;
    }

    #[tokio::test]
    async fn start_and_shutdown_completes() {
        let tmp = TempDir::new().expect("should create temp dir");
        let catalog = Catalog::load(tmp.path()).expect("should load");
        let catalog_arc = Arc::new(RwLock::new(catalog));
        let mut task =
            BackgroundRetentionTask::new(catalog_arc, tmp.path().to_path_buf(), no_cache());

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
        let tmp = TempDir::new().expect("should create temp dir");
        let catalog = Catalog::load(tmp.path()).expect("should load");
        let catalog_arc = Arc::new(RwLock::new(catalog));
        let mut task =
            BackgroundRetentionTask::new(catalog_arc, tmp.path().to_path_buf(), no_cache());

        task.start();
        task.start(); // Should be a no-op since handle already exists.

        task.shutdown().await;
    }

    #[test]
    fn backward_compatibility_catalog_without_retention_loads_fine() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        // Write a catalog without retention_period_secs.
        let old_json = r#"{
            "version": 1,
            "tables": {
                "legacy": {
                    "schema": {
                        "fields": [
                            {"name": "id", "data_type": "Int64", "nullable": false}
                        ]
                    },
                    "segments": [
                        {
                            "id": "seg1",
                            "row_count": 100,
                            "size_bytes": 5000,
                            "created_at": "2020-01-01T00:00:00Z"
                        }
                    ]
                }
            }
        }"#;
        std::fs::write(data_dir.join("catalog.json"), old_json)
            .expect("should write old format catalog");

        // Create a valid parquet file so segment passes startup validation.
        let parquet_path = data_dir
            .join("tables")
            .join("legacy")
            .join("seg1")
            .join("data.parquet");
        std::fs::create_dir_all(parquet_path.parent().expect("parent"))
            .expect("should create segment dir");
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = datafusion::arrow::record_batch::RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(datafusion::arrow::array::Int64Array::from(vec![
                1,
            ]))],
        )
        .expect("should create batch");
        let file = std::fs::File::create(&parquet_path).expect("should create parquet file");
        let mut writer =
            datafusion::parquet::arrow::ArrowWriter::try_new(file, Arc::clone(&schema), None)
                .expect("should create writer");
        writer.write(&batch).expect("should write batch");
        writer.close().expect("should close writer");

        let loaded = Catalog::load(data_dir).expect("should load old format catalog");
        let table = loaded.get_table("legacy").expect("table should exist");
        assert!(
            table.retention_period().is_none(),
            "retention_period should be None for old catalog without the field"
        );
        assert_eq!(table.segments().len(), 1);
    }
}
