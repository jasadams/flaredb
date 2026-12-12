use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use datafusion::catalog::{SchemaProvider, TableProvider};
use datafusion::common::DataFusionError;

use crate::catalog::Catalog;
use crate::health::RecoveryRegistry;
use crate::index_cache::{
    BloomFilterCache, InvertedIndexCache, RangeIndexCache, StarTreeIndexCache,
};
use crate::parquet_metadata_cache::ParquetMetadataCache;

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
    /// deployments (no upsert table ever registers a bitmap). The registry is the
    /// one validity store.
    bitmap_registry: Option<crate::bitmap_registry::BitmapRegistry>,
}

impl fmt::Debug for OlapSchema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OlapSchema")
            .field("catalog", &"<locked>")
            .finish()
    }
}

/// A provider together with the one [`crate::table_snapshot::TableSnapshot`]
/// that resolution captured for this query statement.
///
/// `DataFusion` resolves each distinct table reference once per statement, so the
/// provider and the extension planner both receive this same capture: a writer
/// publication that lands after resolution cannot give the scan and the
/// aggregate different views of one table. `scan` delegates unchanged, so the
/// physical plan is the delegate's.
#[derive(Debug)]
pub(crate) struct CapturedProvider {
    inner: Arc<dyn TableProvider>,
    snapshot: Arc<crate::table_snapshot::TableSnapshot>,
}

impl CapturedProvider {
    #[must_use]
    pub(crate) const fn new(
        inner: Arc<dyn TableProvider>,
        snapshot: Arc<crate::table_snapshot::TableSnapshot>,
    ) -> Self {
        Self { inner, snapshot }
    }

    #[must_use]
    pub(crate) const fn snapshot(&self) -> &Arc<crate::table_snapshot::TableSnapshot> {
        &self.snapshot
    }
}

#[async_trait]
impl TableProvider for CapturedProvider {
    fn schema(&self) -> datafusion::arrow::datatypes::SchemaRef {
        self.inner.schema()
    }

    fn table_type(&self) -> datafusion::logical_expr::TableType {
        self.inner.table_type()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&datafusion::logical_expr::Expr],
    ) -> datafusion::common::Result<Vec<datafusion::logical_expr::TableProviderFilterPushDown>>
    {
        self.inner.supports_filters_pushdown(filters)
    }

    fn statistics(&self) -> Option<datafusion::common::Statistics> {
        self.inner.statistics()
    }

    async fn scan(
        &self,
        state: &dyn datafusion::catalog::Session,
        projection: Option<&Vec<usize>>,
        filters: &[datafusion::logical_expr::Expr],
        limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        self.inner.scan(state, projection, filters, limit).await
    }
}

/// Freeze the published snapshot of a live streaming provider into one provider
/// that both scans of a query statement share. The capture runs off the async
/// workers; a transient memory-ledger collision retries a bounded fresh capture.
async fn freeze_live_provider(
    provider: Arc<dyn TableProvider>,
    metadata_cache: Arc<ParquetMetadataCache>,
    upsert: bool,
) -> Result<CapturedProvider, DataFusionError> {
    crate::query_exec::retry_contended_capture(|| {
        let provider = Arc::clone(&provider);
        let metadata_cache = Arc::clone(&metadata_cache);
        async move {
            tokio::task::spawn_blocking(move || -> anyhow::Result<CapturedProvider> {
                let mutable = provider
                    .downcast_ref::<crate::ingestion::mutable_table_provider::MutableTableProvider>(
                    )
                    .ok_or_else(|| {
                        anyhow::anyhow!("live table provider changed type during capture")
                    })?;
                let snapshot = mutable.snapshot()?;
                // A committed upsert segment without a validity bitmap would
                // read every superseded row as live. Refuse the capture.
                if upsert && !snapshot.sealed_metadata().is_empty() {
                    let generation = snapshot.validity().ok_or_else(|| {
                        anyhow::anyhow!("committed upsert table has no validity generation")
                    })?;
                    for segment in snapshot.sealed_metadata() {
                        anyhow::ensure!(
                            generation.segment(&segment.id).is_some(),
                            "committed native segment '{}' has missing validity",
                            segment.id
                        );
                    }
                }
                let immutable = snapshot.sealed_table(mutable.schema(), metadata_cache);
                let hot = snapshot.materialize_mutable(None)?;
                let inner = mutable.admit_with_immutable(Arc::new(immutable), hot)?;
                Ok(CapturedProvider::new(inner, snapshot))
            })
            .await
            .map_err(|error| {
                DataFusionError::Execution(format!("table snapshot capture failed: {error}"))
            })?
            .map_err(|error| DataFusionError::External(error.into()))
        }
    })
    .await
}

/// The refusal a query against a gated table gets, or `None` when it may proceed.
fn query_gate_refusal(registry: &RecoveryRegistry, name: &str) -> Option<String> {
    use crate::health::QueryGate;
    match crate::health::query_gate_nonblocking(registry, name) {
        QueryGate::Open => None,
        QueryGate::Recovering => Some(format!("table '{name}' is recovering; retry shortly")),
        QueryGate::Unavailable(cause) => Some(format!(
            "table '{name}' is unavailable: it could not be rebuilt from Iceberg at startup: {cause}"
        )),
        QueryGate::Unknown => Some(format!(
            "the recovery status of table '{name}' could not be read; retry shortly"
        )),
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
    /// path excludes dead rows (single-copy step 4.4). When unset, the
    /// registry is absent and every row reads as valid; append-only tables have none.
    #[must_use]
    pub fn with_bitmap_registry(
        mut self,
        registry: crate::bitmap_registry::BitmapRegistry,
    ) -> Self {
        self.bitmap_registry = Some(registry);
        self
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
            && let Some(refusal) = query_gate_refusal(registry, name)
        {
            return Err(DataFusionError::Plan(refusal));
        }

        // Check overrides first — an explicitly registered provider (e.g. a
        // MutableTableProvider during streaming ingestion) takes precedence
        // over the catalog-backed SegmentTable.
        let override_provider = self
            .overrides
            .read()
            .map_err(|error| {
                DataFusionError::Internal(format!("overrides lock poisoned: {error}"))
            })?
            .get(name)
            .cloned();
        if let Some(provider) = override_provider {
            // A live streaming provider is resolved once per query statement
            // (DataFusion resolves each distinct table reference once), so freeze
            // the snapshot it has published now: both references of a self-join
            // read exactly these sealed segments, hot rows and validity.
            if provider
                .downcast_ref::<crate::ingestion::mutable_table_provider::MutableTableProvider>()
                .is_some()
            {
                let upsert = self
                    .catalog
                    .read()
                    .map_err(|error| {
                        DataFusionError::Internal(format!("catalog lock poisoned: {error}"))
                    })?
                    .get_table(name)
                    .is_some_and(|table| table.upsert_config().is_some());
                let captured = freeze_live_provider(
                    provider,
                    Arc::clone(&self.parquet_metadata_cache),
                    upsert,
                )
                .await?;
                return Ok(Some(Arc::new(captured)));
            }
            // A non-mutable explicit provider still resolves through the
            // catalog: the statement's one capture is the same sealed/validity
            // view the extension planner uses. A provider the catalog does not
            // know is returned unchanged (it can only be scanned).
            let known = self
                .catalog
                .read()
                .map_err(|error| {
                    DataFusionError::Internal(format!("catalog lock poisoned: {error}"))
                })?
                .get_table(name)
                .is_some();
            if !known {
                return Ok(Some(provider));
            }
            let star_tree_cache = Arc::new(StarTreeIndexCache::new(0));
            let snapshot = crate::table_snapshot::TableSnapshot::capture_catalog(
                &crate::table_snapshot::SnapshotCatalog {
                    catalog: &self.catalog,
                    bitmaps: self.bitmap_registry.as_ref(),
                    table_name: name,
                    star_tree_cache: &star_tree_cache,
                    inverted_cache: Some(&self.inverted_cache),
                    bloom_cache: Some(&self.bloom_cache),
                    range_cache: self.range_cache.as_ref(),
                    metadata_cache: &self.parquet_metadata_cache,
                    object_store: self.object_store_config.as_ref(),
                },
            )
            .map(crate::table_snapshot::CatalogCapture::into_metadata_snapshot)
            .map_err(|error| DataFusionError::External(error.into()))?;
            return Ok(Some(Arc::new(CapturedProvider::new(
                provider,
                Arc::new(snapshot),
            ))));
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
// Native table provider construction
// ---------------------------------------------------------------------------

impl OlapSchema {
    fn build_native_table(
        &self,
        name: &str,
    ) -> Result<Option<Arc<dyn TableProvider>>, DataFusionError> {
        {
            let catalog = self
                .catalog
                .read()
                .map_err(|e| DataFusionError::Internal(format!("catalog lock poisoned: {e}")))?;
            if catalog.get_table(name).is_none() {
                return Ok(None);
            }
        }
        // Star-tree is not used via the SegmentTable path (the optimizer handles
        // it), so pass a zero-budget dummy cache.
        let star_tree_cache = Arc::new(StarTreeIndexCache::new(0));
        // One catalog capture: its sealed membership and validity feed both the
        // `DataFusionScan` provider and the extension planner of the statement.
        let capture = crate::table_snapshot::TableSnapshot::capture_catalog(
            &crate::table_snapshot::SnapshotCatalog {
                catalog: &self.catalog,
                bitmaps: self.bitmap_registry.as_ref(),
                table_name: name,
                star_tree_cache: &star_tree_cache,
                inverted_cache: Some(&self.inverted_cache),
                bloom_cache: Some(&self.bloom_cache),
                range_cache: self.range_cache.as_ref(),
                metadata_cache: &self.parquet_metadata_cache,
                object_store: self.object_store_config.as_ref(),
            },
        )
        .map_err(|error| {
            DataFusionError::Internal(format!("native table capture failed: {error:#}"))
        })?;
        let snapshot = Arc::new(capture.into_snapshot());
        let provider = snapshot.sealed_table(
            Arc::clone(snapshot.schema()),
            Arc::clone(&self.parquet_metadata_cache),
        );
        Ok(Some(Arc::new(CapturedProvider::new(
            Arc::new(provider),
            snapshot,
        ))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::SegmentMetadata;
    use crate::health::RecoveryStatus;
    use crate::index_cache::{BloomFilterCache, InvertedIndexCache};
    use crate::parquet_metadata_cache::ParquetMetadataCache;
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
            parquet_location: format!("/data/tables/t/{id}/data.parquet"),
            indexes: Default::default(),
        }
    }

    /// Helper: write a CSV file to the given directory.
    fn write_csv(dir: &std::path::Path, name: &str, content: &str) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, content).expect("failed to write CSV file");
        path
    }

    fn upsert_config() -> crate::upsert::UpsertConfig {
        crate::upsert::UpsertConfig {
            mode: crate::upsert::UpsertMode::Full,
            primary_key_columns: vec!["id".to_owned()],
            comparison_column: None,
            max_entries: None,
        }
    }

    /// A committed upsert segment without a validity bitmap would read every
    /// superseded row as live; the per-statement capture must refuse it
    /// (restored FLA-239 guard).
    #[tokio::test]
    async fn committed_upsert_segment_without_validity_is_refused() {
        let directory = TempDir::new().unwrap();
        let csv = write_csv(directory.path(), "rows.csv", "id\n1\n2\n");
        let (arrow_schema, metadata) = crate::test_utils::seal_csv_segment(
            directory.path(),
            "items",
            &csv,
            crate::ingestion::flush::SealIndexConfig::default(),
            Default::default(),
        )
        .await;
        let mut catalog = Catalog::new(directory.path());
        catalog
            .create_table_with_settings(
                "items",
                &arrow_schema,
                crate::table_settings::TableSettings {
                    upsert: Some(upsert_config()),
                    ..Default::default()
                },
            )
            .unwrap();
        catalog.add_segment("items", metadata).unwrap();
        let schema = OlapSchema::new(
            Arc::new(RwLock::new(catalog)),
            test_inverted_cache(),
            test_bloom_cache(),
            None,
            no_cache(),
        );
        let error = schema
            .table("items")
            .await
            .expect_err("capture must refuse");
        let message = error.to_string();
        assert!(
            message.contains("committed native segment") && message.contains("missing validity")
                || message.contains("committed upsert table has no validity generation"),
            "names the missing validity, got: {message}"
        );
    }

    /// The live-provider capture carries the same guard.
    #[tokio::test]
    async fn live_upsert_view_without_validity_is_refused() {
        let directory = TempDir::new().unwrap();
        let csv = write_csv(directory.path(), "rows.csv", "id\n1\n2\n");
        let (arrow_schema, metadata) = crate::test_utils::seal_csv_segment(
            directory.path(),
            "items",
            &csv,
            crate::ingestion::flush::SealIndexConfig::default(),
            Default::default(),
        )
        .await;
        let mut catalog = Catalog::new(directory.path());
        catalog
            .create_table_with_settings(
                "items",
                &arrow_schema,
                crate::table_settings::TableSettings {
                    upsert: Some(upsert_config()),
                    ..Default::default()
                },
            )
            .unwrap();
        catalog.add_segment("items", metadata.clone()).unwrap();
        let catalog = Arc::new(RwLock::new(catalog));
        let cache = no_cache();
        // A cold provider over the committed segment with no validity bound:
        // the live provider's seed snapshot carries it into the capture.
        let segment = Arc::new(
            crate::parquet_segment::ParquetSegment::with_index_cache_and_location(
                directory.path().join("tables/items").join(&metadata.id),
                Arc::clone(&arrow_schema),
                None,
                None,
                metadata.row_count,
                Arc::new(crate::index_cache::StarTreeIndexCache::new(0)),
                None,
                None,
                None,
                metadata.parquet_location.clone(),
                metadata.size_bytes,
            ),
        );
        let provider = crate::ingestion::mutable_table_provider::MutableTableProvider::new(
            Arc::clone(&arrow_schema),
            Arc::new(crate::table_provider::SegmentTable::new(
                Arc::clone(&arrow_schema),
                vec![segment],
                Arc::clone(&cache),
            )),
            Arc::new(RwLock::new(Vec::new())),
            Arc::clone(&cache),
        )
        .unwrap();
        let schema = OlapSchema::new(
            Arc::clone(&catalog),
            test_inverted_cache(),
            test_bloom_cache(),
            None,
            Arc::clone(&cache),
        );
        schema
            .register_table("items".into(), Arc::new(provider))
            .unwrap();
        let error = schema
            .table("items")
            .await
            .expect_err("capture must refuse");
        assert!(
            error.to_string().contains("validity"),
            "names the missing validity, got: {error}"
        );
    }

    /// A non-mutable override that the catalog knows still resolves through a
    /// captured provider: its statement sees one sealed/validity view, exactly
    /// like the catalog-backed path. An override the catalog does not know is
    /// returned unchanged (there is nothing to capture or rewrite).
    #[tokio::test]
    async fn a_non_mutable_override_resolves_with_the_statement_capture() {
        let tmp = TempDir::new().unwrap();
        let mut catalog = Catalog::new(tmp.path());
        catalog.create_table("items", test_schema()).unwrap();
        let schema = OlapSchema::new(
            Arc::new(RwLock::new(catalog)),
            test_inverted_cache(),
            test_bloom_cache(),
            None,
            no_cache(),
        );
        let known = Arc::new(
            datafusion::datasource::MemTable::try_new(test_schema(), vec![vec![]]).unwrap(),
        );
        schema
            .register_table("items".into(), Arc::clone(&known) as Arc<dyn TableProvider>)
            .unwrap();
        let resolved = schema.table("items").await.unwrap().unwrap();
        assert!(
            resolved.downcast_ref::<CapturedProvider>().is_some(),
            "a catalog-backed override must carry its statement capture"
        );

        schema
            .register_table("view_only".into(), known as Arc<dyn TableProvider>)
            .unwrap();
        let resolved = schema.table("view_only").await.unwrap().unwrap();
        assert!(
            resolved.downcast_ref::<CapturedProvider>().is_none(),
            "an unknown override stays a plain scan"
        );
    }

    #[test]
    fn table_names_empty_catalog() {
        let tmp = TempDir::new().expect("should create temp dir");
        let catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());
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
        let catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());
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

    /// A table whose committed state could not be rebuilt at startup refuses its
    /// queries with the table and the cause; it never looks empty.
    #[tokio::test]
    async fn an_unavailable_table_refuses_queries_with_its_cause() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::new(tmp.path());
        catalog
            .create_table("orders", test_schema())
            .expect("should create table");
        let registry = crate::health::new_recovery_registry();
        crate::health::mark_unavailable(&registry, "orders", "the data file is missing")
            .expect("mark unavailable");
        let schema = OlapSchema::new(
            Arc::new(RwLock::new(catalog)),
            test_inverted_cache(),
            test_bloom_cache(),
            None,
            no_cache(),
        )
        .with_recovery_registry(registry);

        let error = schema
            .table("orders")
            .await
            .expect_err("an unavailable table refuses the query");
        let message = error.to_string();
        assert!(
            message.contains("table 'orders' is unavailable")
                && message.contains("the data file is missing"),
            "names the table and the cause, got: {message}"
        );
    }

    #[tokio::test]
    async fn table_error_when_recovering() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());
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
        let (schema, meta1) = crate::test_utils::seal_csv_segment(
            &data_dir,
            "cities",
            &csv1,
            crate::ingestion::flush::SealIndexConfig::default(),
            Default::default(),
        )
        .await;
        let (_schema2, meta2) = crate::test_utils::seal_csv_segment(
            &data_dir,
            "cities",
            &csv2,
            crate::ingestion::flush::SealIndexConfig::default(),
            Default::default(),
        )
        .await;

        // Build a catalog with the table and both segments.
        let mut catalog = Catalog::new(&data_dir);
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
