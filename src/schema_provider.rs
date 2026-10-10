use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use datafusion::catalog::{SchemaProvider, TableProvider};
use datafusion::common::DataFusionError;

use crate::catalog::Catalog;
use crate::health::{RecoveryRegistry, RecoveryStatus};
use crate::index_cache::{
    BloomFilterCache, InvertedIndexCache, RangeIndexCache, StarTreeIndexCache,
};
use crate::parquet_metadata_cache::ParquetMetadataCache;
use crate::parquet_segment::ParquetSegment;
use crate::table_provider::SegmentTable;

/// A `DataFusion` [`SchemaProvider`] backed by the OLAP catalog.
///
/// `OlapSchema` resolves table names to [`SegmentTable`] instances by reading
/// metadata from the shared [`Catalog`]. This is the glue that lets `DataFusion`'s
/// SQL engine query tables managed by rust-olap without manual per-table
/// registration.
///
/// The `overrides` map holds table providers that were explicitly registered
/// via [`SchemaProvider::register_table`] (e.g., a [`MutableTableProvider`]
/// during streaming ingestion). When a table name appears in `overrides`, the
/// override takes precedence over the catalog-backed `SegmentTable`.
pub struct OlapSchema {
    catalog: Arc<RwLock<Catalog>>,
    overrides: RwLock<HashMap<String, Arc<dyn TableProvider>>>,
    /// LRU cache for deserialized inverted indexes, keyed by `inverted.idx`
    /// file path. Indexes are loaded lazily on first query and evicted under
    /// memory pressure (least-recently-used first).
    inverted_cache: Arc<InvertedIndexCache>,
    /// LRU cache for bloom filters loaded from Parquet metadata.
    bloom_cache: Arc<BloomFilterCache>,
    /// LRU cache for range indexes.
    range_cache: Option<Arc<RangeIndexCache>>,
    parquet_metadata_cache: Arc<ParquetMetadataCache>,
    /// S3 object storage config. When set, S3-backed segments built for the
    /// `DataFusion` scan path carry their `parquet_location` + store config so a
    /// remote segment resolves correctly instead of looking for a local
    /// `data.parquet` that was removed after flush (FLA-108 bug #2).
    object_store_config: Option<Arc<crate::object_storage::ObjectStorageConfig>>,
    /// Per-table recovery status, consulted (non-blocking) at the start of
    /// [`SchemaProvider::table`] so a query against an upsert table whose
    /// PK-index rebuild has not finished returns a clear "recovering" error
    /// instead of a silently-wrong (un-deduplicated) result (FLA-121). `None`
    /// when no recovery is in flight — every table serves immediately.
    recovery_registry: Option<RecoveryRegistry>,
    /// Per-segment upsert validity bitmaps, so the native (`SELECT *`) scan path
    /// excludes upsert-invalidated (dead) rows — including a bare `SELECT *` with
    /// no predicate (single-copy step 4.4 / the F2 gap). `None` for append-only
    /// deployments (no upsert table ever registers a bitmap). Looked up
    /// registry-first, with a local `valid_docs.bitmap` disk fallback.
    bitmap_registry: Option<crate::bitmap_registry::BitmapRegistry>,
}

impl fmt::Debug for OlapSchema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OlapSchema")
            .field("catalog", &"<locked>")
            .finish()
    }
}

impl OlapSchema {
    /// Create a new `OlapSchema` wrapping the given shared catalog and
    /// index caches.
    pub fn new(
        catalog: Arc<RwLock<Catalog>>,
        inverted_cache: Arc<InvertedIndexCache>,
        bloom_cache: Arc<BloomFilterCache>,
        range_cache: Option<Arc<RangeIndexCache>>,
        parquet_metadata_cache: Arc<ParquetMetadataCache>,
    ) -> Self {
        Self {
            catalog,
            overrides: RwLock::new(HashMap::new()),
            inverted_cache,
            bloom_cache,
            range_cache,
            parquet_metadata_cache,
            object_store_config: None,
            recovery_registry: None,
            bitmap_registry: None,
        }
    }

    /// Attach the per-segment upsert validity-bitmap registry so the native scan
    /// path excludes dead rows (single-copy step 4.4). When unset, the disk
    /// fallback (`valid_docs.bitmap`) is used; append-only tables have neither.
    #[must_use]
    pub fn with_bitmap_registry(
        mut self,
        registry: crate::bitmap_registry::BitmapRegistry,
    ) -> Self {
        self.bitmap_registry = Some(registry);
        self
    }

    /// Resolve a segment's validity bitmap: in-memory registry first (live upsert
    /// invalidations), else the local `valid_docs.bitmap`. `None` ⇒ all rows valid.
    ///
    /// Delegates to [`crate::bitmap_registry::resolve_validity`] so this path and
    /// the streaming `MutableTableProvider` override resolve validity identically
    /// (FLA-127 — the override previously ignored the registry and served physical
    /// counts).
    fn validity_bitmap(
        &self,
        table_name: &str,
        segment_id: &str,
        segment_dir: &std::path::Path,
    ) -> Option<crate::bitmap_registry::BitmapHandle> {
        crate::bitmap_registry::resolve_validity(
            self.bitmap_registry.as_ref(),
            table_name,
            segment_id,
            segment_dir,
        )
    }

    /// Attach a per-table recovery registry so the query path gates queries
    /// against not-yet-recovered upsert tables with a clear error (FLA-121).
    #[must_use]
    pub fn with_recovery_registry(mut self, registry: RecoveryRegistry) -> Self {
        self.recovery_registry = Some(registry);
        self
    }

    /// Attach an S3 object storage config so S3-backed segments served via the
    /// `DataFusion` scan path stream their Parquet from object storage.
    #[must_use]
    pub fn with_object_store_config(
        mut self,
        config: Option<Arc<crate::object_storage::ObjectStorageConfig>>,
    ) -> Self {
        self.object_store_config = config;
        self
    }
}

#[async_trait]
impl SchemaProvider for OlapSchema {
    fn table_names(&self) -> Vec<String> {
        let mut names: Vec<String> = match self.catalog.read() {
            Ok(catalog) => catalog
                .list_tables()
                .into_iter()
                .map(String::from)
                .collect(),
            Err(e) => {
                eprintln!("BUG: catalog RwLock poisoned in table_names(): {e}");
                Vec::new()
            }
        };

        // Merge in any override names not already present from the catalog.
        if let Ok(overrides) = self.overrides.read() {
            for key in overrides.keys() {
                if !names.contains(key) {
                    names.push(key.clone());
                }
            }
        }

        names
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>, DataFusionError> {
        // Recovery gate (FLA-121): an upsert table whose PK-index rebuild has
        // not finished must NOT serve a query — without the rebuilt index the
        // dead-row dedup is incomplete, so the result would be silently wrong.
        // Reject with a clear, retryable error. The read is non-blocking and
        // holds the lock only long enough to copy one entry, so a query can
        // never wedge behind the recovery writer. Absent / Ready / Failed tables
        // proceed as normal (append/config-less tables are seeded Ready).
        if let Some(ref registry) = self.recovery_registry
            && crate::health::status_nonblocking(registry, name) == Some(RecoveryStatus::Recovering)
        {
            return Err(DataFusionError::Plan(format!(
                "table '{name}' is recovering; retry shortly"
            )));
        }

        // Check overrides first — an explicitly registered provider (e.g. a
        // MutableTableProvider during streaming ingestion) takes precedence
        // over the catalog-backed SegmentTable.
        if let Ok(overrides) = self.overrides.read()
            && let Some(provider) = overrides.get(name)
        {
            return Ok(Some(Arc::clone(provider)));
        }

        let storage = Self {
            catalog: Arc::clone(&self.catalog),
            overrides: RwLock::new(HashMap::new()),
            inverted_cache: Arc::clone(&self.inverted_cache),
            bloom_cache: Arc::clone(&self.bloom_cache),
            range_cache: self.range_cache.as_ref().map(Arc::clone),
            parquet_metadata_cache: Arc::clone(&self.parquet_metadata_cache),
            object_store_config: self.object_store_config.as_ref().map(Arc::clone),
            recovery_registry: None,
            bitmap_registry: self.bitmap_registry.as_ref().map(Arc::clone),
        };
        let name = name.to_owned();
        tokio::task::spawn_blocking(move || storage.build_native_table(&name))
            .await
            .map_err(|error| {
                DataFusionError::Execution(format!("native provider construction failed: {error}"))
            })?
    }

    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> datafusion::common::Result<Option<Arc<dyn TableProvider>>> {
        let mut overrides = self
            .overrides
            .write()
            .map_err(|e| DataFusionError::Internal(format!("overrides lock poisoned: {e}")))?;
        Ok(overrides.insert(name, table))
    }

    fn deregister_table(
        &self,
        name: &str,
    ) -> datafusion::common::Result<Option<Arc<dyn TableProvider>>> {
        let mut overrides = self
            .overrides
            .write()
            .map_err(|e| DataFusionError::Internal(format!("overrides lock poisoned: {e}")))?;
        Ok(overrides.remove(name))
    }

    fn table_exist(&self, name: &str) -> bool {
        // Check overrides first.
        if let Ok(overrides) = self.overrides.read()
            && overrides.contains_key(name)
        {
            return true;
        }

        match self.catalog.read() {
            Ok(catalog) => catalog.get_table(name).is_some(),
            Err(e) => {
                eprintln!("BUG: catalog RwLock poisoned in table_exist(): {e}");
                false
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

impl OlapSchema {
    fn build_native_table(
        &self,
        name: &str,
    ) -> Result<Option<Arc<dyn TableProvider>>, DataFusionError> {
        let catalog = self
            .catalog
            .read()
            .map_err(|e| DataFusionError::Internal(format!("catalog lock poisoned: {e}")))?;

        let Some(table_meta) = catalog.get_table(name) else {
            return Ok(None);
        };

        let data_dir = catalog.data_dir().to_path_buf();
        let segments_meta = table_meta.segments().to_vec();
        let schema = Arc::clone(table_meta.schema());
        // Capture the indexed-column sets so can_prune() can gate inverted/bloom
        // index-file loads on column membership (FLA-119).
        let inverted_columns = table_meta
            .inverted_index_columns()
            .map(Arc::<[String]>::from);
        let bloom_columns = Arc::<[String]>::from(table_meta.bloom_filter_column_names());
        // Build the per-table index overlay from catalog ground truth so segment
        // index resolution routes through the shared catalog seam (FLA Phase 1).
        let index_catalog: Arc<dyn crate::index_catalog::IndexCatalog> = Arc::new(
            crate::index_catalog::ManifestIndexCatalog::from_table(name, table_meta),
        );

        // Build ParquetSegments with shared inverted and bloom caches.
        // Star-tree is not used via the SegmentTable path (the star-tree
        // optimizer handles that), so pass a zero-budget dummy cache.
        let segments: Vec<Arc<ParquetSegment>> = segments_meta
            .iter()
            .map(|seg| {
                let seg_dir = data_dir.join("tables").join(name).join(&seg.id);
                // Upsert validity bitmap (single-copy step 4.4): so the native
                // scan excludes dead rows even for a bare `SELECT *`.
                let valid_doc_ids = self.validity_bitmap(name, &seg.id, &seg_dir);
                let ps = ParquetSegment::with_index_cache_and_location(
                    seg_dir,
                    Arc::clone(&schema),
                    None,
                    None,
                    valid_doc_ids,
                    seg.row_count,
                    Arc::new(StarTreeIndexCache::new(0)),
                    Some(Arc::clone(&self.inverted_cache)),
                    Some(Arc::clone(&self.bloom_cache)),
                    self.range_cache.as_ref().map(Arc::clone),
                    seg.parquet_location.clone(),
                    seg.size_bytes,
                );
                // S3-backed segments need the store config so the scan path can
                // fetch the Parquet into the read-through cache.
                let ps = if seg.parquet_location.is_some() {
                    if let Some(ref osc) = self.object_store_config {
                        ps.with_object_store_config(Arc::clone(osc))
                    } else {
                        ps
                    }
                } else {
                    ps
                };
                let ps = ps.with_metadata_cache(Arc::clone(&self.parquet_metadata_cache));
                let ps = ps
                    .with_index_columns(inverted_columns.clone(), Some(Arc::clone(&bloom_columns)));
                let ps = ps.with_index_catalog(Arc::clone(&index_catalog), name);
                Arc::new(ps)
            })
            .collect();
        drop(catalog);

        Ok(Some(Arc::new(SegmentTable::new(
            schema,
            segments,
            Arc::clone(&self.parquet_metadata_cache),
        ))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::SegmentMetadata;
    use crate::index_cache::{BloomFilterCache, InvertedIndexCache};
    use crate::parquet_metadata_cache::ParquetMetadataCache;
    use crate::segment::write_segment;
    use chrono::{TimeZone, Utc};
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::prelude::SessionContext;
    use std::path::PathBuf;
    use tempfile::TempDir;

    /// Default inverted index cache for tests (256 MB budget).
    fn test_inverted_cache() -> Arc<InvertedIndexCache> {
        Arc::new(InvertedIndexCache::new(256 * 1024 * 1024))
    }

    /// Default bloom filter cache for tests (64 MB budget).
    fn test_bloom_cache() -> Arc<BloomFilterCache> {
        Arc::new(BloomFilterCache::new(64 * 1024 * 1024))
    }

    fn no_cache() -> Arc<ParquetMetadataCache> {
        Arc::new(ParquetMetadataCache::new(0))
    }

    /// Helper: create a simple Arrow schema for testing.
    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("amount", DataType::Float64, false),
        ]))
    }

    /// Helper: create a `SegmentMetadata` for testing.
    fn test_segment(id: &str) -> SegmentMetadata {
        SegmentMetadata {
            id: id.to_owned(),
            row_count: 1000,
            size_bytes: 50_000,
            created_at: Utc.with_ymd_and_hms(2026, 5, 28, 10, 30, 0).unwrap(),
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

    /// Helper: write a CSV file to the given directory.
    fn write_csv(dir: &std::path::Path, name: &str, content: &str) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, content).expect("failed to write CSV file");
        path
    }

    #[test]
    fn table_names_empty_catalog() {
        let tmp = TempDir::new().expect("should create temp dir");
        let catalog = Catalog::load(tmp.path()).expect("should load empty catalog");
        let schema = OlapSchema::new(
            Arc::new(RwLock::new(catalog)),
            test_inverted_cache(),
            test_bloom_cache(),
            None,
            no_cache(),
        );

        assert!(
            schema.table_names().is_empty(),
            "empty catalog should have no table names"
        );
    }

    #[test]
    fn table_names_returns_all_tables() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("alpha", test_schema())
            .expect("should create table");
        catalog
            .create_table("beta", test_schema())
            .expect("should create table");

        let schema = OlapSchema::new(
            Arc::new(RwLock::new(catalog)),
            test_inverted_cache(),
            test_bloom_cache(),
            None,
            no_cache(),
        );
        let mut names = schema.table_names();
        names.sort();
        assert_eq!(names, vec!["alpha", "beta"]);
    }

    #[test]
    fn table_exist_returns_true_for_existing_table() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        let schema = OlapSchema::new(
            Arc::new(RwLock::new(catalog)),
            test_inverted_cache(),
            test_bloom_cache(),
            None,
            no_cache(),
        );
        assert!(schema.table_exist("events"), "existing table should exist");
        assert!(
            !schema.table_exist("nonexistent"),
            "missing table should not exist"
        );
    }

    #[tokio::test]
    async fn table_returns_none_for_missing_table() {
        let tmp = TempDir::new().expect("should create temp dir");
        let catalog = Catalog::load(tmp.path()).expect("should load");
        let schema = OlapSchema::new(
            Arc::new(RwLock::new(catalog)),
            test_inverted_cache(),
            test_bloom_cache(),
            None,
            no_cache(),
        );

        let result = schema
            .table("nonexistent")
            .await
            .expect("should not error for missing table");
        assert!(result.is_none(), "missing table should return None");
    }

    #[tokio::test]
    async fn table_returns_segment_table_for_existing_table() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("orders", test_schema())
            .expect("should create table");
        catalog
            .add_segment("orders", test_segment("seg001"))
            .expect("should add segment");

        let schema = OlapSchema::new(
            Arc::new(RwLock::new(catalog)),
            test_inverted_cache(),
            test_bloom_cache(),
            None,
            no_cache(),
        );

        let result = schema
            .table("orders")
            .await
            .expect("should not error for existing table");
        assert!(
            result.is_some(),
            "existing table should return Some(TableProvider)"
        );

        let provider = result.expect("already checked is_some");
        assert_eq!(
            provider.schema(),
            test_schema(),
            "returned provider should have the table's schema"
        );
    }

    #[tokio::test]
    async fn table_error_when_recovering() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("orders", test_schema())
            .expect("should create table");
        catalog
            .add_segment("orders", test_segment("seg001"))
            .expect("should add segment");

        let registry = crate::health::new_recovery_registry();
        crate::health::mark(&registry, "orders", RecoveryStatus::Recovering)
            .expect("mark recovering");

        let schema = OlapSchema::new(
            Arc::new(RwLock::new(catalog)),
            test_inverted_cache(),
            test_bloom_cache(),
            None,
            no_cache(),
        )
        .with_recovery_registry(registry);

        let err = schema
            .table("orders")
            .await
            .expect_err("recovering table must be gated with an error");
        assert!(
            err.to_string().contains("recovering"),
            "gate error should mention recovering, got: {err}"
        );
    }

    #[tokio::test]
    async fn table_passes_through_when_failed_or_absent() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("failed_table", test_schema())
            .expect("should create table");
        catalog
            .add_segment("failed_table", test_segment("seg001"))
            .expect("should add segment");
        catalog
            .create_table("absent_table", test_schema())
            .expect("should create table");
        catalog
            .add_segment("absent_table", test_segment("seg002"))
            .expect("should add segment");

        // Only failed_table is marked (Failed); absent_table is left out of the
        // registry entirely — both must serve.
        let registry = crate::health::new_recovery_registry();
        crate::health::mark(&registry, "failed_table", RecoveryStatus::Failed)
            .expect("mark failed");

        let schema = OlapSchema::new(
            Arc::new(RwLock::new(catalog)),
            test_inverted_cache(),
            test_bloom_cache(),
            None,
            no_cache(),
        )
        .with_recovery_registry(registry);

        let failed = schema
            .table("failed_table")
            .await
            .expect("failed table must not be gated");
        assert!(
            failed.is_some(),
            "a Failed table proceeds and returns its provider"
        );

        let absent = schema
            .table("absent_table")
            .await
            .expect("absent table must not be gated");
        assert!(
            absent.is_some(),
            "a table absent from the registry proceeds and returns its provider"
        );
    }

    #[tokio::test]
    async fn integration_register_olap_schema_and_query_table() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("should create csv dir");

        // Write two CSV files with the same schema.
        let csv1 = write_csv(
            &csv_dir,
            "batch1.csv",
            "city,country,population\nTokyo,Japan,13960000\nDelhi,India,11030000\n",
        );
        let csv2 = write_csv(
            &csv_dir,
            "batch2.csv",
            "city,country,population\nLondon,UK,8982000\nParis,France,2161000\nBerlin,Germany,3645000\n",
        );

        // Write segments to disk using the segment writer.
        let (schema, meta1) = write_segment(
            &csv1, "cities", &data_dir, None, None, None, None, None, None,
        )
        .await
        .expect("write_segment for batch1 should succeed");
        let (_schema2, meta2) = write_segment(
            &csv2, "cities", &data_dir, None, None, None, None, None, None,
        )
        .await
        .expect("write_segment for batch2 should succeed");

        // Build a catalog with the table and both segments.
        let mut catalog = Catalog::load(&data_dir).expect("should load catalog");
        catalog
            .create_table("cities", schema)
            .expect("should create table");
        catalog
            .add_segment("cities", meta1)
            .expect("should add segment 1");
        catalog
            .add_segment("cities", meta2)
            .expect("should add segment 2");

        // Create OlapSchema and register it with DataFusion as the "public" schema.
        let olap_schema = OlapSchema::new(
            Arc::new(RwLock::new(catalog)),
            test_inverted_cache(),
            test_bloom_cache(),
            None,
            no_cache(),
        );
        let ctx = SessionContext::new_with_config(crate::default_session_config());

        let catalog_provider = ctx
            .catalog("datafusion")
            .expect("default catalog should exist");
        catalog_provider
            .register_schema("public", Arc::new(olap_schema))
            .expect("should register schema");

        // Query: COUNT(*) should return 5 (2 + 3 rows from two segments).
        let df = ctx
            .sql("SELECT COUNT(*) AS cnt FROM cities")
            .await
            .expect("SQL query should succeed");
        let results = df.collect().await.expect("collect should succeed");

        assert_eq!(results.len(), 1, "should have one result batch");
        let batch = &results[0];
        let count_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .expect("count column should be Int64");
        assert_eq!(
            count_col.value(0),
            5,
            "COUNT(*) should return 5 (2 + 3 rows from two segments)"
        );

        // Query: filter by country.
        let df = ctx
            .sql("SELECT city FROM cities WHERE country = 'Japan'")
            .await
            .expect("SQL query should succeed");
        let results = df.collect().await.expect("collect should succeed");

        let row_count: usize = results.iter().map(|b| b.num_rows()).sum();
        assert_eq!(row_count, 1, "only Tokyo should match country = 'Japan'");

        let city_col = results[0]
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .expect("city column should be StringArray");
        assert_eq!(city_col.value(0), "Tokyo");
    }
}
