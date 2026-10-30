//! Query path optimization tests.
//!
//! These tests verify that the optimizer selects the correct execution path
//! for each query pattern — star-tree index, Parquet scan fallback, or
//! optimizer bypass. They test path selection, not result correctness.
//!
//! The harness inspects the physical plan via `extract_query_path()` without
//! executing the query. This is fast and decoupled from result verification.

#[path = "../src/http_api.rs"]
mod http_api;

use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::*;
use tempfile::TempDir;

use rust_olap::catalog::Catalog;
use rust_olap::ingestion::mutable_segment::MutableSegment;
use rust_olap::ingestion::transform::{TransformConfig, TransformFunction};
use rust_olap::query_exec::{MutableSegmentsRegistry, SegmentQueryPlanner};
use rust_olap::query_path::{QueryPath, QueryPathInfo, extract_query_path};
use rust_olap::schema_provider::OlapSchema;
use rust_olap::segment::{build_star_tree_for_segment, write_segment};
use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};

// ---------------------------------------------------------------------------
// Test harness
// ---------------------------------------------------------------------------

struct OptimizationTestHarness {
    ctx: SessionContext,
    managed: bool,
    catalog: Arc<RwLock<Catalog>>,
    mutable_provider:
        Option<Arc<rust_olap::ingestion::mutable_table_provider::MutableTableProvider>>,
    /// Handle to the registered live mutable segment (when the harness was
    /// built with one), so tests can assert fan-out snapshot cache behavior.
    mutable_segment: Option<Arc<MutableSegment>>,
    /// Shared inverted-index LRU cache wired into the SegmentQuery path, so
    /// tests can assert how many inverted-index loads a query triggers
    /// (FLA-119: a non-inverted predicate column must trigger zero loads).
    inverted_cache: Arc<rust_olap::index_cache::InvertedIndexCache>,
    _tmp: TempDir,
}

impl OptimizationTestHarness {
    fn builder() -> HarnessBuilder {
        HarnessBuilder {
            managed: false,
            upsert_mutable: false,
            csv_content: String::new(),
            table_name: "t".to_owned(),
            star_tree_config: None,
            transform_configs: None,
            extra_csvs: Vec::new(),
            index_second_segment: true,
            inverted_index_columns: None,
            range_index_columns: None,
            mutable_segment_csv: None,
        }
    }

    async fn query_path(&self, sql: &str) -> QueryPathInfo {
        if self.managed {
            let query = rust_olap::managed_query::ManagedQuery::begin(&self.ctx, None)
                .await
                .unwrap();
            let plan = query.plan(query.sql(sql).await.unwrap()).await.unwrap();
            return extract_query_path(&plan);
        }
        let df = self
            .ctx
            .sql(sql)
            .await
            .unwrap_or_else(|e| panic!("SQL parse failed for: {sql}\nerror: {e}"));
        let plan = df
            .create_physical_plan()
            .await
            .unwrap_or_else(|e| panic!("physical plan failed for: {sql}\nerror: {e}"));
        extract_query_path(&plan)
    }

    async fn assert_uses_index(&self, sql: &str) {
        let info = self.query_path(sql).await;
        assert_eq!(
            info.path,
            QueryPath::SegmentQuery,
            "expected SegmentQuery path for: {sql}\ngot: {info:?}"
        );
        assert_eq!(
            info.scan_segments, 0,
            "expected all segments indexed for: {sql}\ngot: {info:?}"
        );
        assert!(
            info.indexed_segments > 0,
            "expected at least one indexed segment for: {sql}\ngot: {info:?}"
        );
    }

    async fn assert_bypasses_optimizer(&self, sql: &str) {
        let info = self.query_path(sql).await;
        assert_eq!(
            info.path,
            QueryPath::DataFusionScan,
            "expected DataFusionScan (optimizer bypass) for: {sql}\ngot: {info:?}"
        );
    }

    async fn assert_partial_index(&self, sql: &str) {
        let info = self.query_path(sql).await;
        assert_eq!(
            info.path,
            QueryPath::SegmentQuery,
            "expected SegmentQuery path for: {sql}\ngot: {info:?}"
        );
        assert!(
            info.indexed_segments > 0 && info.scan_segments > 0,
            "expected mixed index/scan for: {sql}\n\
             indexed={}, scan={}\ngot: {info:?}",
            info.indexed_segments,
            info.scan_segments
        );
    }

    /// Assert the query is rewritten to `SegmentQuery` but every segment
    /// falls back to the Parquet scan path (no index used). This proves a
    /// test exercises `query_via_scan_async`, not the star-tree querier.
    async fn assert_scan_fallback(&self, sql: &str) {
        let info = self.query_path(sql).await;
        assert_eq!(
            info.path,
            QueryPath::SegmentQuery,
            "expected SegmentQuery path for: {sql}\ngot: {info:?}"
        );
        assert_eq!(
            info.indexed_segments, 0,
            "expected no indexed segments for: {sql}\ngot: {info:?}"
        );
        assert!(
            info.scan_segments > 0,
            "expected at least one scan segment for: {sql}\ngot: {info:?}"
        );
    }

    async fn assert_inverted_count(&self, sql: &str) {
        let info = self.query_path(sql).await;
        assert_eq!(
            info.path,
            QueryPath::InvertedCount,
            "expected InvertedCount path for: {sql}\ngot: {info:?}"
        );
        assert!(
            info.total_segments > 0,
            "expected at least one segment for: {sql}\ngot: {info:?}"
        );
        assert_eq!(
            info.scan_segments, 0,
            "expected no scan segments for: {sql}\ngot: {info:?}"
        );
    }

    async fn assert_not_inverted_count(&self, sql: &str) {
        let info = self.query_path(sql).await;
        assert_ne!(
            info.path,
            QueryPath::InvertedCount,
            "expected non-InvertedCount path for: {sql}\ngot: {info:?}"
        );
    }

    async fn assert_metadata_only(&self, sql: &str) {
        let info = self.query_path(sql).await;
        assert_eq!(
            info.path,
            QueryPath::MetadataOnly,
            "expected MetadataOnly path for: {sql}\ngot: {info:?}"
        );
    }

    async fn assert_not_metadata_only(&self, sql: &str) {
        let info = self.query_path(sql).await;
        assert_ne!(
            info.path,
            QueryPath::MetadataOnly,
            "expected non-MetadataOnly path for: {sql}\ngot: {info:?}"
        );
    }

    /// Assert that every segment (immutable AND mutable) is pruned at plan
    /// time, so the query is answered via the PRUNED/empty fast path with
    /// zero segments queried.
    async fn assert_pruned(&self, sql: &str) {
        let info = self.query_path(sql).await;
        assert_eq!(
            info.path,
            QueryPath::SegmentQuery,
            "expected SegmentQuery path for: {sql}\ngot: {info:?}"
        );
        assert_eq!(
            info.total_segments, 0,
            "expected ALL segments pruned (PRUNED fast path) for: {sql}\ngot: {info:?}"
        );
    }

    async fn execute_sql(&self, sql: &str) -> Vec<datafusion::arrow::record_batch::RecordBatch> {
        if self.managed {
            return rust_olap::managed_query::ManagedQuery::begin(&self.ctx, None)
                .await
                .unwrap()
                .collect(sql)
                .await
                .unwrap();
        }
        let df = self
            .ctx
            .sql(sql)
            .await
            .unwrap_or_else(|e| panic!("SQL parse failed for: {sql}\nerror: {e}"));
        df.collect()
            .await
            .unwrap_or_else(|e| panic!("SQL collect failed for: {sql}\nerror: {e}"))
    }
}

struct HarnessBuilder {
    managed: bool,
    upsert_mutable: bool,
    csv_content: String,
    table_name: String,
    star_tree_config: Option<StarTreeConfig>,
    transform_configs: Option<Vec<TransformConfig>>,
    /// Additional segments beyond the first, one per CSV, in order.
    extra_csvs: Vec<String>,
    index_second_segment: bool,
    inverted_index_columns: Option<Vec<String>>,
    range_index_columns: Option<Vec<String>>,
    /// `Some` registers a live mutable segment for the table (mirrors a
    /// table with active streaming ingestion). The CSV rows are appended
    /// to the segment; an empty string registers an empty segment (the
    /// post-flush state). Columns must match the table's FULL schema
    /// (base + derived), as the ingestion task applies transforms before
    /// appending.
    mutable_segment_csv: Option<String>,
}

impl HarnessBuilder {
    fn managed(mut self) -> Self {
        self.managed = true;
        self
    }

    fn table(mut self, name: &str, csv: &str) -> Self {
        self.table_name = name.to_owned();
        self.csv_content = csv.to_owned();
        self
    }

    fn mutable_segment(mut self, csv: &str) -> Self {
        self.mutable_segment_csv = Some(csv.to_owned());
        self
    }

    fn star_tree_config(mut self, config: StarTreeConfig) -> Self {
        self.star_tree_config = Some(config);
        self
    }

    fn transform_configs(mut self, configs: Vec<TransformConfig>) -> Self {
        self.transform_configs = Some(configs);
        self
    }

    fn extra_segment(mut self, csv: &str) -> Self {
        self.extra_csvs.push(csv.to_owned());
        self
    }

    fn skip_index_on_second_segment(mut self) -> Self {
        self.index_second_segment = false;
        self
    }

    fn inverted_index_columns(mut self, columns: Vec<String>) -> Self {
        self.inverted_index_columns = Some(columns);
        self
    }

    fn range_index_columns(mut self, columns: Vec<String>) -> Self {
        self.range_index_columns = Some(columns);
        self
    }

    async fn build(self) -> OptimizationTestHarness {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csv");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).expect("load catalog")));

        let transforms_ref = self.transform_configs.as_deref();
        let inverted_ref = self.inverted_index_columns.as_deref();

        let csv_path = write_csv(&csv_dir, "data.csv", &self.csv_content);
        let seg1_id = load_csv_segment_with_transforms(
            &catalog,
            &data_dir,
            &csv_path,
            &self.table_name,
            transforms_ref,
            inverted_ref,
        )
        .await;

        let mut seg_ids = vec![seg1_id];

        for (i, extra) in self.extra_csvs.iter().enumerate() {
            let extra_path = write_csv(&csv_dir, &format!("data{}.csv", i + 2), extra);
            let extra_seg_id = load_csv_segment_with_transforms(
                &catalog,
                &data_dir,
                &extra_path,
                &self.table_name,
                transforms_ref,
                inverted_ref,
            )
            .await;
            seg_ids.push(extra_seg_id);
        }

        // Configure inverted index columns on the catalog so the optimizer
        // can detect coverage and route to the INVERTED_COUNT path.
        if let Some(columns) = &self.inverted_index_columns {
            let mut cat = catalog.write().unwrap();
            cat.set_inverted_index_columns(&self.table_name, columns.clone())
                .expect("set inverted index columns");
            cat.save().expect("save catalog");
        }

        // Build range indexes for segments that have range index columns configured.
        if let Some(ri_cols) = &self.range_index_columns {
            {
                let mut cat = catalog.write().unwrap();
                cat.set_range_index_columns(&self.table_name, ri_cols.clone())
                    .expect("set range index columns");
                cat.save().expect("save catalog");
            }
            for seg_id in &seg_ids {
                let seg_dir = data_dir.join("tables").join(&self.table_name).join(seg_id);
                let parquet_path = seg_dir.join("data.parquet");
                rust_olap::ingestion::flush::build_range_indexes(&parquet_path, &seg_dir, ri_cols)
                    .expect("build_range_indexes should succeed");
            }
        }

        if let Some(config) = &self.star_tree_config {
            {
                let mut cat = catalog.write().unwrap();
                cat.set_star_tree_config(&self.table_name, config.clone())
                    .unwrap();
                cat.save().unwrap();
            }

            for (i, seg_id) in seg_ids.iter().enumerate() {
                if i > 0 && !self.index_second_segment {
                    continue;
                }
                let seg_dir = data_dir.join("tables").join(&self.table_name).join(seg_id);
                build_star_tree_for_segment(&seg_dir, config, None)
                    .await
                    .expect("star-tree build should succeed");
            }
        }

        // Register a live mutable segment when requested, mirroring a table
        // with active streaming ingestion (the ingestion task registers one
        // mutable segment per table at startup and it stays registered even
        // when empty after a flush).
        let mut mutable_segment_handle: Option<Arc<MutableSegment>> = None;
        let mut mutable_table_list: Option<Arc<RwLock<Vec<Arc<MutableSegment>>>>> = None;
        let mutable_registry = self.mutable_segment_csv.as_ref().map(|csv| {
            let full_schema = {
                let cat = catalog.read().unwrap();
                let schema = Arc::clone(
                    cat.get_table(&self.table_name)
                        .expect("table must exist in catalog")
                        .schema(),
                );
                drop(cat);
                schema
            };
            let segment = Arc::new(if self.upsert_mutable {
                MutableSegment::new_with_upsert(Arc::clone(&full_schema), 0, 0)
            } else {
                MutableSegment::new(Arc::clone(&full_schema), 0, 0)
            });
            if !csv.trim().is_empty() {
                let batch = batch_from_csv(&full_schema, csv);
                segment.append(batch, 0).expect("append to mutable segment");
            }
            mutable_segment_handle = Some(Arc::clone(&segment));
            let list = Arc::new(RwLock::new(vec![segment]));
            mutable_table_list = Some(Arc::clone(&list));
            let registry: MutableSegmentsRegistry = Arc::new(RwLock::new(
                std::collections::HashMap::from([(self.table_name.clone(), list)]),
            ));
            registry
        });

        let range_cache = self.range_index_columns.as_ref().map(|_| {
            Arc::new(rust_olap::index_cache::RangeIndexCache::new(
                256 * 1024 * 1024,
            ))
        });

        let (ctx, inverted_cache) = if let Some(ref rc) = range_cache {
            create_session_with_range_cache(
                &catalog,
                &data_dir,
                mutable_registry,
                Some(Arc::clone(rc)),
            )
        } else {
            create_session(&catalog, &data_dir, mutable_registry)
        };

        // Mirror production (recovery.rs): register a MutableTableProvider
        // override for the table so optimizer-BYPASSED queries
        // (COUNT(DISTINCT), AVG, SELECT *) also see mutable rows. The
        // SegmentQueryPlanner wiring inside create_session only covers the
        // rewritten SegmentQuery path.
        let mut mutable_provider = None;
        if let Some(list) = mutable_table_list {
            use rust_olap::ingestion::mutable_table_provider::MutableTableProvider;
            use rust_olap::table_provider::SegmentTable;

            let full_schema = {
                let cat = catalog.read().unwrap();
                Arc::clone(
                    cat.get_table(&self.table_name)
                        .expect("table must exist in catalog")
                        .schema(),
                )
            };
            let pq_cache =
                Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0));
            let empty_immutable: Arc<dyn datafusion::catalog::TableProvider> = Arc::new(
                SegmentTable::new(Arc::clone(&full_schema), Vec::new(), Arc::clone(&pq_cache)),
            );
            let provider = Arc::new(
                MutableTableProvider::new(full_schema, empty_immutable, list, pq_cache).unwrap(),
            );
            provider
                .refresh_immutable_from_catalog(&catalog, &self.table_name)
                .expect("refresh immutable snapshot from catalog");
            mutable_provider = Some(Arc::clone(&provider));
            ctx.register_table(
                format!("public.{}", self.table_name),
                provider as Arc<dyn datafusion::catalog::TableProvider>,
            )
            .expect("register mutable table provider override");
        }

        OptimizationTestHarness {
            ctx,
            managed: self.managed,
            catalog,
            mutable_provider,
            mutable_segment: mutable_segment_handle,
            inverted_cache,
            _tmp: tmp,
        }
    }
}

// ---------------------------------------------------------------------------
// Shared helpers (same pattern as star_tree_e2e.rs)
// ---------------------------------------------------------------------------

fn write_csv(dir: &Path, name: &str, content: &str) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, content).expect("write CSV");
    path
}

async fn load_csv_segment_with_transforms(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    csv_path: &Path,
    table_name: &str,
    transforms: Option<&[TransformConfig]>,
    inverted_index_columns: Option<&[String]>,
) -> String {
    let (full_schema, metadata) = write_segment(
        csv_path,
        table_name,
        data_dir,
        transforms,
        inverted_index_columns,
        None,
        None,
        None,
        None,
    )
    .await
    .expect("write_segment should succeed");
    let segment_id = metadata.id.clone();
    let mut cat = catalog.write().expect("catalog lock");
    if cat.get_table(table_name).is_none() {
        if let Some(configs) = transforms.filter(|t| !t.is_empty()) {
            // write_segment returns the full schema (base + derived columns).
            // create_table needs the BASE schema; set_transform_configs will
            // then recompute the full schema from base + transforms.
            let derived_names: std::collections::HashSet<&str> = configs
                .iter()
                .map(|tc| tc.derived_column.as_str())
                .collect();
            let base_fields: Vec<std::sync::Arc<datafusion::arrow::datatypes::Field>> = full_schema
                .fields()
                .iter()
                .filter(|f| !derived_names.contains(f.name().as_str()))
                .map(std::sync::Arc::clone)
                .collect();
            let base_schema =
                std::sync::Arc::new(datafusion::arrow::datatypes::Schema::new(base_fields));
            cat.create_table(table_name, base_schema)
                .expect("create table");
            cat.set_transform_configs(table_name, configs.to_vec())
                .expect("set transforms");
        } else {
            cat.create_table(table_name, full_schema)
                .expect("create table");
        }
    }
    cat.add_segment(table_name, metadata).expect("add segment");
    cat.save().expect("save catalog");
    segment_id
}

/// Build a typed `RecordBatch` from header-prefixed CSV text, casting each
/// column from Utf8 to the schema's field type (e.g. Utf8 → Timestamp).
fn batch_from_csv(
    schema: &datafusion::arrow::datatypes::SchemaRef,
    csv: &str,
) -> datafusion::arrow::record_batch::RecordBatch {
    use datafusion::arrow::array::{ArrayRef, StringArray};

    let mut lines = csv.trim().lines();
    let header: Vec<&str> = lines.next().expect("csv header").split(',').collect();
    let rows: Vec<Vec<&str>> = lines.map(|l| l.split(',').collect()).collect();

    let columns: Vec<ArrayRef> = schema
        .fields()
        .iter()
        .map(|field| {
            let col_idx = header
                .iter()
                .position(|h| h == field.name())
                .unwrap_or_else(|| panic!("csv missing column '{}'", field.name()));
            let values: Vec<&str> = rows.iter().map(|r| r[col_idx]).collect();
            let utf8: ArrayRef = Arc::new(StringArray::from(values));
            datafusion::arrow::compute::cast(&utf8, field.data_type())
                .unwrap_or_else(|e| panic!("cast column '{}': {e}", field.name()))
        })
        .collect();

    datafusion::arrow::record_batch::RecordBatch::try_new(Arc::clone(schema), columns)
        .expect("build mutable segment batch")
}

fn create_session(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    mutable_registry: Option<MutableSegmentsRegistry>,
) -> (
    SessionContext,
    Arc<rust_olap::index_cache::InvertedIndexCache>,
) {
    create_session_with_range_cache(catalog, data_dir, mutable_registry, None)
}

/// Returns the session plus the shared inverted-index cache, so tests can
/// assert how many inverted-index loads (misses) a query triggers on the
/// `SegmentQuery` path (FLA-119).
fn create_session_with_range_cache(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    mutable_registry: Option<MutableSegmentsRegistry>,
    range_cache: Option<Arc<rust_olap::index_cache::RangeIndexCache>>,
) -> (
    SessionContext,
    Arc<rust_olap::index_cache::InvertedIndexCache>,
) {
    let inverted_cache = Arc::new(rust_olap::index_cache::InvertedIndexCache::new(
        256 * 1024 * 1024,
    ));
    let bloom_cache = Arc::new(rust_olap::index_cache::BloomFilterCache::new(
        64 * 1024 * 1024,
    ));
    let olap_schema = OlapSchema::new(
        Arc::clone(catalog),
        Arc::clone(&inverted_cache),
        Arc::clone(&bloom_cache),
        range_cache.as_ref().map(Arc::clone),
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    );
    let optimizer = StarTreeOptimizer::new(Arc::clone(catalog));
    let index_cache = Arc::new(rust_olap::index_cache::StarTreeIndexCache::new(
        256 * 1024 * 1024,
    ));
    let mut segment_query_planner = SegmentQueryPlanner::new(
        Arc::clone(catalog),
        data_dir.to_path_buf(),
        index_cache,
        Some(Arc::clone(&inverted_cache)),
        Some(bloom_cache),
        range_cache,
    );
    if let Some(registry) = mutable_registry {
        segment_query_planner = segment_query_planner.with_mutable_segments(registry);
    }
    let query_planner = StarTreeQueryPlanner {
        extension_planners: vec![Arc::new(segment_query_planner)],
    };
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_optimizer_rule(Arc::new(optimizer))
        .with_physical_optimizer_rule(Arc::new(rust_olap::topk_pushdown::TopKPushdown))
        .with_query_planner(Arc::new(query_planner))
        .build();
    let ctx = SessionContext::new_with_state(state);
    ctx.catalog("datafusion")
        .expect("default catalog")
        .register_schema("public", Arc::new(olap_schema))
        .expect("register schema");
    (ctx, inverted_cache)
}

// ---------------------------------------------------------------------------
// Test data
// ---------------------------------------------------------------------------

const CLICKSTREAM_CSV: &str = "\
country,device,browser,page_url,duration_ms
US,mobile,Chrome,/home,100
US,desktop,Firefox,/about,200
US,mobile,Safari,/home,300
US,tablet,Chrome,/cart,150
DE,desktop,Chrome,/home,400
DE,mobile,Firefox,/about,500
DE,tablet,Safari,/cart,250
JP,mobile,Chrome,/home,600
JP,desktop,Edge,/about,700
BR,mobile,Safari,/cart,800
";

const CLICKSTREAM_BATCH2: &str = "\
country,device,browser,page_url,duration_ms
US,desktop,Chrome,/pricing,350
DE,mobile,Chrome,/docs,450
JP,tablet,Firefox,/blog,550
";

fn clickstream_star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec![
            "country".to_owned(),
            "device".to_owned(),
            "browser".to_owned(),
        ],
        metric_aggregations: vec![
            MetricAggregation {
                column: "duration_ms".to_owned(),
                functions: vec![
                    AggregationFunction::Sum,
                    AggregationFunction::Count,
                    AggregationFunction::Min,
                    AggregationFunction::Max,
                ],
            },
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
        ],
        max_leaf_records: 10,
    }
}

// ---------------------------------------------------------------------------
// Tests: queries that MUST use the star-tree index
// ---------------------------------------------------------------------------

async fn build_indexed_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("t", CLICKSTREAM_CSV)
        .star_tree_config(clickstream_star_tree_config())
        .build()
        .await
}

#[tokio::test]
async fn index_group_by_first_dimension() {
    let h = build_indexed_harness().await;
    h.assert_uses_index("SELECT country, SUM(duration_ms) FROM t GROUP BY country")
        .await;
}

#[tokio::test]
async fn index_group_by_second_dimension() {
    let h = build_indexed_harness().await;
    h.assert_uses_index("SELECT device, SUM(duration_ms) FROM t GROUP BY device")
        .await;
}

#[tokio::test]
async fn index_total_sum() {
    let h = build_indexed_harness().await;
    h.assert_uses_index("SELECT SUM(duration_ms) FROM t").await;
}

#[tokio::test]
async fn index_count_star() {
    let h = build_indexed_harness().await;
    // Unfiltered COUNT(*) now uses the metadata-only path (FLA-47).
    h.assert_metadata_only("SELECT COUNT(*) FROM t").await;
}

#[tokio::test]
async fn index_filtered_total() {
    let h = build_indexed_harness().await;
    h.assert_uses_index("SELECT SUM(duration_ms) FROM t WHERE country = 'US'")
        .await;
}

#[tokio::test]
async fn index_filtered_group_by_deeper_dimension() {
    let h = build_indexed_harness().await;
    h.assert_uses_index(
        "SELECT device, SUM(duration_ms) FROM t WHERE country = 'US' GROUP BY device",
    )
    .await;
}

#[tokio::test]
async fn index_filtered_group_by_third_dimension() {
    let h = build_indexed_harness().await;
    h.assert_uses_index("SELECT browser, COUNT(*) FROM t WHERE device = 'mobile' GROUP BY browser")
        .await;
}

#[tokio::test]
async fn index_multi_level_group_by() {
    let h = build_indexed_harness().await;
    h.assert_uses_index("SELECT country, device, SUM(duration_ms) FROM t GROUP BY country, device")
        .await;
}

#[tokio::test]
async fn index_min_max_functions() {
    let h = build_indexed_harness().await;
    h.assert_uses_index("SELECT MIN(duration_ms), MAX(duration_ms) FROM t")
        .await;
}

// ---------------------------------------------------------------------------
// Tests: queries that MUST bypass the optimizer
// ---------------------------------------------------------------------------

#[tokio::test]
async fn bypass_select_star() {
    let h = build_indexed_harness().await;
    h.assert_bypasses_optimizer("SELECT * FROM t LIMIT 5").await;
}

#[tokio::test]
async fn bypass_avg_not_configured() {
    let h = build_indexed_harness().await;
    h.assert_bypasses_optimizer("SELECT AVG(duration_ms) FROM t")
        .await;
}

#[tokio::test]
async fn bypass_group_by_non_dimension() {
    let h = build_indexed_harness().await;
    h.assert_bypasses_optimizer("SELECT page_url, COUNT(*) FROM t GROUP BY page_url")
        .await;
}

#[tokio::test]
async fn bypass_where_on_non_dimension() {
    let h = build_indexed_harness().await;
    h.assert_bypasses_optimizer("SELECT SUM(duration_ms) FROM t WHERE page_url = '/home'")
        .await;
}

#[tokio::test]
async fn bypass_or_predicate() {
    let h = build_indexed_harness().await;
    h.assert_bypasses_optimizer(
        "SELECT SUM(duration_ms) FROM t WHERE country = 'US' OR country = 'DE'",
    )
    .await;
}

#[tokio::test]
async fn bypass_range_predicate_on_metric_column() {
    let h = build_indexed_harness().await;
    h.assert_bypasses_optimizer("SELECT SUM(duration_ms) FROM t WHERE duration_ms > 100")
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dimension_range_predicate_uses_star_tree_index() {
    let h = build_indexed_harness().await;
    h.assert_uses_index("SELECT SUM(duration_ms) FROM t WHERE country >= 'JP'")
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn index_range_predicate_both_bounds() {
    let h = build_indexed_harness().await;
    h.assert_uses_index(
        "SELECT country, SUM(duration_ms) FROM t WHERE country >= 'DE' AND country <= 'JP' GROUP BY country",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn index_range_with_equality_predicate() {
    let h = build_indexed_harness().await;
    h.assert_uses_index(
        "SELECT SUM(duration_ms) FROM t WHERE country >= 'JP' AND device = 'mobile'",
    )
    .await;
}

#[tokio::test]
async fn bypass_range_on_non_dimension_column() {
    let h = build_indexed_harness().await;
    // page_url is not a dimension in the star-tree config.
    h.assert_bypasses_optimizer("SELECT SUM(duration_ms) FROM t WHERE page_url >= '/home'")
        .await;
}

#[tokio::test]
async fn bypass_mixed_dimension_and_non_dimension_range() {
    let h = build_indexed_harness().await;
    // country is a dimension but duration_ms is a metric — any non-dimension range bails.
    h.assert_bypasses_optimizer(
        "SELECT SUM(duration_ms) FROM t WHERE country >= 'JP' AND duration_ms > 100",
    )
    .await;
}

#[tokio::test]
async fn bypass_mixed_agg_one_uncovered() {
    let h = build_indexed_harness().await;
    h.assert_bypasses_optimizer("SELECT SUM(duration_ms), AVG(duration_ms) FROM t")
        .await;
}

#[tokio::test]
async fn bypass_non_aggregate_order_by() {
    let h = build_indexed_harness().await;
    h.assert_bypasses_optimizer("SELECT country, duration_ms FROM t ORDER BY duration_ms")
        .await;
}

// ---------------------------------------------------------------------------
// Tests: multiple predicates (AND) — should use index
// ---------------------------------------------------------------------------

#[tokio::test]
async fn index_multiple_predicates() {
    let h = build_indexed_harness().await;
    h.assert_uses_index(
        "SELECT SUM(duration_ms) FROM t WHERE country = 'US' AND device = 'mobile'",
    )
    .await;
}

#[tokio::test]
async fn index_predicate_with_group_by() {
    let h = build_indexed_harness().await;
    h.assert_uses_index(
        "SELECT browser, SUM(duration_ms) FROM t \
         WHERE country = 'US' AND device = 'mobile' GROUP BY browser",
    )
    .await;
}

// ---------------------------------------------------------------------------
// Tests: multiple aggregation functions — should use index
// ---------------------------------------------------------------------------

#[tokio::test]
async fn index_multiple_agg_functions() {
    let h = build_indexed_harness().await;
    h.assert_uses_index(
        "SELECT SUM(duration_ms), COUNT(*), MIN(duration_ms), MAX(duration_ms) FROM t",
    )
    .await;
}

#[tokio::test]
async fn index_grouped_with_multiple_aggs() {
    let h = build_indexed_harness().await;
    h.assert_uses_index("SELECT country, SUM(duration_ms), COUNT(*) FROM t GROUP BY country")
        .await;
}

// ---------------------------------------------------------------------------
// Tests: partial index coverage
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_index_one_of_two_segments() {
    let h = OptimizationTestHarness::builder()
        .table("t", CLICKSTREAM_CSV)
        .extra_segment(CLICKSTREAM_BATCH2)
        .star_tree_config(clickstream_star_tree_config())
        .skip_index_on_second_segment()
        .build()
        .await;

    h.assert_partial_index("SELECT country, SUM(duration_ms) FROM t GROUP BY country")
        .await;
}

// ---------------------------------------------------------------------------
// Tests: no index configured — optimizer should not match
// ---------------------------------------------------------------------------

#[tokio::test]
async fn no_config_optimizer_does_not_match() {
    let h = OptimizationTestHarness::builder()
        .table("t", CLICKSTREAM_CSV)
        .build()
        .await;

    h.assert_bypasses_optimizer("SELECT country, SUM(duration_ms) FROM t GROUP BY country")
        .await;
}

// ---------------------------------------------------------------------------
// Tests: config exists but index file missing — optimizer matches, scan path
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn config_without_index_file_optimizer_matches_segments_scan() {
    use rust_olap::star_tree::optimizer::STAR_TREE_INDEX_FILENAME;

    let h = OptimizationTestHarness::builder()
        .table("t", CLICKSTREAM_CSV)
        .star_tree_config(clickstream_star_tree_config())
        .build()
        .await;

    // The harness built the index — delete it to simulate a missing file.
    let data_dir = h._tmp.path().join("data");
    for entry in std::fs::read_dir(data_dir.join("tables").join("t")).unwrap() {
        let seg_dir = entry.unwrap().path();
        let idx_path = seg_dir.join(STAR_TREE_INDEX_FILENAME);
        if idx_path.exists() {
            std::fs::remove_file(&idx_path).unwrap();
        }
    }

    let info = h
        .query_path("SELECT country, SUM(duration_ms) FROM t GROUP BY country")
        .await;

    assert_eq!(info.path, QueryPath::SegmentQuery);
    assert_eq!(
        info.indexed_segments, 0,
        "no index files → all segments should scan"
    );
    assert!(info.scan_segments > 0);
}

// ---------------------------------------------------------------------------
// Tests: timestamp range predicate translation via transform configs (FLA-43)
// ---------------------------------------------------------------------------

const EVENTS_CSV: &str = "\
event_time,event_type,user_id,duration_ms
2026-05-25 10:00:00,click,1,100
2026-05-25 14:30:00,view,2,200
2026-05-26 09:00:00,click,3,300
2026-05-26 11:00:00,purchase,1,400
2026-05-27 08:00:00,view,2,500
2026-05-27 16:00:00,click,3,600
2026-05-28 12:00:00,view,1,700
2026-05-28 20:00:00,purchase,2,800
";

fn events_transform_configs() -> Vec<TransformConfig> {
    vec![TransformConfig::legacy(
        "event_time",
        "event_date",
        TransformFunction::DateFromTimestamp,
    )]
}

fn events_star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec!["event_date".to_owned(), "event_type".to_owned()],
        metric_aggregations: vec![
            MetricAggregation {
                column: "duration_ms".to_owned(),
                functions: vec![AggregationFunction::Sum],
            },
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
        ],
        max_leaf_records: 2,
    }
}

async fn build_events_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("events", EVENTS_CSV)
        .transform_configs(events_transform_configs())
        .star_tree_config(events_star_tree_config())
        .build()
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timestamp_range_translated_to_dimension_uses_index() {
    let h = build_events_harness().await;
    // event_time is NOT a dimension, but event_date IS, and a
    // DATE_FROM_TIMESTAMP transform maps event_time → event_date.
    // The optimizer should translate the predicate and use the index.
    h.assert_uses_index(
        "SELECT event_date, SUM(duration_ms) FROM events \
         WHERE event_time >= '2026-05-26 00:00:00' GROUP BY event_date",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timestamp_range_with_equality_uses_index() {
    let h = build_events_harness().await;
    // Combine a translated range predicate with an equality predicate
    // on a dimension column.
    h.assert_uses_index(
        "SELECT SUM(duration_ms) FROM events \
         WHERE event_time >= '2026-05-26 00:00:00' AND event_type = 'click'",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timestamp_range_upper_bound_translated() {
    let h = build_events_harness().await;
    // Upper-bound range: an exclusive, day-aligned bound is exactly
    // translatable (`< 2026-05-28 00:00:00` ≡ `event_date < '2026-05-28'`).
    // The previous `<= 23:59:59` shape is misaligned and now keeps the raw
    // predicate (FLA-93) — covered by the fla93_* tests.
    h.assert_uses_index(
        "SELECT event_date, COUNT(*) FROM events \
         WHERE event_time < '2026-05-28 00:00:00' GROUP BY event_date",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timestamp_range_both_bounds_translated() {
    let h = build_events_harness().await;
    // Both bounds aligned: inclusive lower at a granule start + exclusive
    // upper at a granule start — the only window shape that translates
    // exactly (FLA-93).
    h.assert_uses_index(
        "SELECT event_date, SUM(duration_ms) FROM events \
         WHERE event_time >= '2026-05-25 00:00:00' AND event_time < '2026-05-28 00:00:00' \
         GROUP BY event_date",
    )
    .await;
}

#[tokio::test]
async fn no_transform_for_column_bails_to_parquet() {
    let h = build_events_harness().await;
    // user_id has no transform config → should bail to Parquet.
    h.assert_bypasses_optimizer("SELECT SUM(duration_ms) FROM events WHERE user_id >= '2'")
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn translated_range_without_group_by_match_still_uses_index() {
    let h = build_events_harness().await;
    // event_date is not in GROUP BY (only event_type is), but the
    // translation to event_date still enables star-tree pruning.
    h.assert_uses_index(
        "SELECT event_type, COUNT(*) FROM events \
         WHERE event_time >= '2026-05-26 00:00:00' GROUP BY event_type",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hour_from_timestamp_range_translated_to_dimension_uses_index() {
    let transforms = vec![TransformConfig::legacy(
        "event_time",
        "event_hour",
        TransformFunction::HourFromTimestamp,
    )];
    let star_tree = StarTreeConfig {
        dimensions_split_order: vec!["event_hour".to_owned(), "event_type".to_owned()],
        metric_aggregations: vec![
            MetricAggregation {
                column: "duration_ms".to_owned(),
                functions: vec![AggregationFunction::Sum],
            },
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
        ],
        max_leaf_records: 2,
    };
    let h = OptimizationTestHarness::builder()
        .table("events", EVENTS_CSV)
        .transform_configs(transforms)
        .star_tree_config(star_tree)
        .build()
        .await;

    h.assert_uses_index(
        "SELECT event_hour, SUM(duration_ms) FROM events \
         WHERE event_time >= '2026-05-26 00:00:00' GROUP BY event_hour",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expression_date_format_range_translated_to_dimension_uses_index() {
    use rust_olap::ingestion::transform::TransformExpression;

    let transforms = vec![TransformConfig {
        derived_column: "event_date".to_owned(),
        expression: TransformExpression::DateFormat {
            column: "event_time".to_owned(),
            pattern: "%Y-%m-%d".to_owned(),
        },
    }];
    let star_tree = StarTreeConfig {
        dimensions_split_order: vec!["event_date".to_owned(), "event_type".to_owned()],
        metric_aggregations: vec![
            MetricAggregation {
                column: "duration_ms".to_owned(),
                functions: vec![AggregationFunction::Sum],
            },
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
        ],
        max_leaf_records: 2,
    };
    let h = OptimizationTestHarness::builder()
        .table("events", EVENTS_CSV)
        .transform_configs(transforms)
        .star_tree_config(star_tree)
        .build()
        .await;

    h.assert_uses_index(
        "SELECT event_date, SUM(duration_ms) FROM events \
         WHERE event_time >= '2026-05-26 00:00:00' GROUP BY event_date",
    )
    .await;
}

// ---------------------------------------------------------------------------
// Tests: exclusion predicates (NOT_EQ and NOT_IN) — FLA-44
// ---------------------------------------------------------------------------

#[tokio::test]
async fn index_not_eq_on_dimension() {
    let h = build_indexed_harness().await;
    // device is a star-tree dimension — NOT_EQ should use the index.
    h.assert_uses_index(
        "SELECT device, SUM(duration_ms) FROM t WHERE device != '' GROUP BY device",
    )
    .await;
}

#[tokio::test]
async fn index_not_eq_filter_only() {
    let h = build_indexed_harness().await;
    // country is a star-tree dimension — exclusion filter should use the index.
    h.assert_uses_index("SELECT SUM(duration_ms) FROM t WHERE country != 'BR'")
        .await;
}

#[tokio::test]
async fn index_not_eq_with_equality() {
    let h = build_indexed_harness().await;
    // Mixed equality + exclusion on dimension columns should use the index.
    h.assert_uses_index(
        "SELECT SUM(duration_ms) FROM t WHERE country = 'US' AND device != 'tablet'",
    )
    .await;
}

#[tokio::test]
async fn bypass_not_eq_on_non_dimension() {
    let h = build_indexed_harness().await;
    // page_url is not a star-tree dimension — optimizer must bail.
    h.assert_bypasses_optimizer("SELECT SUM(duration_ms) FROM t WHERE page_url != '/home'")
        .await;
}

#[tokio::test]
async fn index_not_in_on_dimension() {
    let h = build_indexed_harness().await;
    // NOT IN on a dimension column should use the index.
    h.assert_uses_index("SELECT SUM(duration_ms) FROM t WHERE country NOT IN ('BR', 'JP')")
        .await;
}

#[tokio::test]
async fn index_not_eq_with_range_predicate() {
    let h = build_indexed_harness().await;
    // Combined range predicate + exclusion predicate on dimension columns.
    h.assert_uses_index(
        "SELECT SUM(duration_ms) FROM t WHERE country >= 'DE' AND device != 'tablet'",
    )
    .await;
}

// ---------------------------------------------------------------------------
// Tests: X-Include-Stats HTTP header (FLA-68)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn segment_query_populates_query_stats_for_http_include_stats() {
    use rust_olap::query_exec::QUERY_STATS;

    let h = build_indexed_harness().await;

    let sql = "SELECT country, SUM(duration_ms) FROM t GROUP BY country";
    let stats = QUERY_STATS
        .scope(rust_olap::query_exec::QueryStatsSlot::default(), async {
            let df = h.ctx.sql(sql).await.expect("SQL parse");
            let _batches = df.collect().await.expect("collect");
            QUERY_STATS.with(|slot| slot.snapshot().expect("query statistics lock"))
        })
        .await;

    let qs = stats.expect("QUERY_STATS should be populated for segment queries");
    assert!(
        qs.segments_total > 0,
        "segments_total should be > 0 for a real segment query"
    );
    assert!(
        qs.segments_indexed > 0,
        "segments_indexed should be > 0 for an indexed query"
    );
    assert!(
        qs.elapsed_ms > 0 || qs.rows_scanned > 0,
        "stats should contain meaningful data: {qs:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hll_multi_segment_distinct_not_rowcount() {
    // Two segments, tenant=A, high-cardinality `bucket` (many tuples), but
    // `session` repeats → only 10 distinct sessions total. The true
    // DISTINCTCOUNTHLL(session) WHERE tenant='A' is ~10, NOT ~200 (rows) and
    // NOT ~20 (per-segment summed). Reproduces the real multi-segment bug
    // that single-segment tests miss.
    use datafusion::arrow::array::Int64Array;

    let mut csv1 = String::from("tenant,bucket,session\n");
    for i in 0..100 {
        csv1.push_str(&format!("A,b{i},s{}\n", i % 10));
    }
    let mut csv2 = String::from("tenant,bucket,session\n");
    for i in 100..200 {
        csv2.push_str(&format!("A,b{i},s{}\n", i % 10));
    }

    let config = StarTreeConfig {
        dimensions_split_order: vec!["tenant".to_owned(), "bucket".to_owned()],
        metric_aggregations: vec![MetricAggregation {
            column: "session".to_owned(),
            functions: vec![AggregationFunction::DistinctCountHll],
        }],
        max_leaf_records: 10,
    };

    let h = OptimizationTestHarness::builder()
        .table("t", &csv1)
        .extra_segment(&csv2)
        .star_tree_config(config)
        .build()
        .await;

    h.ctx
        .register_udaf(rust_olap::udaf::distinctcounthll_udaf_owned());

    let df = h
        .ctx
        .sql("SELECT DISTINCTCOUNTHLL(session) AS d FROM t WHERE tenant = 'A'")
        .await
        .expect("sql");
    let batches = df.collect().await.expect("collect");
    let est = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("Int64 result")
        .value(0);
    assert!(
        est < 20,
        "DISTINCTCOUNTHLL(session) for tenant=A should be ~10, got {est} \
         (~200 = row count, ~20 = per-segment summed)"
    );
}

/// End-to-end guard that reproduces the EXACT production failure shape and
/// self-validates: `DISTINCTCOUNTHLL` (star-tree path) must agree with
/// `COUNT(DISTINCT ...)` (DataFusion ground truth, index-independent) for the
/// same grouped+filtered query.
///
/// The bug (fixed in 25da877): the querier followed the star node even when a
/// DEEPER dimension still had a predicate/group-by. Split order
/// `[tenant, event_date, event_hour, country]`, query `WHERE tenant=.. AND
/// country=.. GROUP BY event_hour` — `event_date` (level 1) is starred while
/// `event_hour` (level 2) is grouped and `country` (level 3) is filtered. The
/// old code merged HLL sketches across dates/countries into each hour bucket,
/// inflating the estimate toward the row count.
///
/// This test is self-validating: it compares HLL to `COUNT(DISTINCT)` per
/// bucket, so ANY future optimization that re-introduces scope drift fails
/// here regardless of the specific wrong magnitude. It also asserts the HLL
/// query actually uses the index path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hll_grouped_deeper_dim_matches_exact_distinct_e2e() {
    use datafusion::arrow::array::Int64Array;
    use std::collections::HashMap;

    // tenant A, 2 dates × 2 hours × 2 countries. Sessions REPEAT across dates
    // (so true distinct per hour is small) and DIFFER across countries (so a
    // scoping failure that merges countries would inflate the count). Many
    // rows per bucket so the buggy "≈ row count" result is unmistakable.
    let mut csv = String::from("tenant,event_time,country,session_id,duration_ms\n");
    let dates = ["2026-05-26", "2026-05-27"];
    // (hour, country) -> its own session set, reused across both dates.
    let buckets: [(&str, &str, &[&str]); 4] = [
        ("10", "US", &["s_us_10_a", "s_us_10_b", "s_us_10_c"]),
        ("11", "US", &["s_us_11_a", "s_us_11_b", "s_us_11_c"]),
        ("10", "DE", &["s_de_10_a", "s_de_10_b"]),
        ("11", "DE", &["s_de_11_a", "s_de_11_b"]),
    ];
    for date in dates {
        for (hour, country, sessions) in buckets {
            // Repeat each bucket's sessions several times → many rows, few distinct.
            for _ in 0..5 {
                for s in sessions {
                    csv.push_str(&format!("A,{date} {hour}:30:00,{country},{s},100\n"));
                }
            }
        }
    }

    let transforms = vec![
        TransformConfig::legacy(
            "event_time",
            "event_date",
            TransformFunction::DateFromTimestamp,
        ),
        TransformConfig::legacy(
            "event_time",
            "event_hour",
            TransformFunction::HourFromTimestamp,
        ),
    ];
    let config = StarTreeConfig {
        dimensions_split_order: vec![
            "tenant".to_owned(),
            "event_date".to_owned(),
            "event_hour".to_owned(),
            "country".to_owned(),
        ],
        metric_aggregations: vec![
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
            MetricAggregation {
                column: "session_id".to_owned(),
                functions: vec![AggregationFunction::DistinctCountHll],
            },
        ],
        // Small leaf → forces star nodes at intermediate dimensions, which is
        // what triggers the scoping decision under test.
        max_leaf_records: 2,
    };

    let h = OptimizationTestHarness::builder()
        .table("events", &csv)
        .transform_configs(transforms)
        .star_tree_config(config)
        .build()
        .await;
    h.ctx
        .register_udaf(rust_olap::udaf::distinctcounthll_udaf_owned());

    // The HLL query must use the star-tree index path (not fall back to scan).
    let hll_sql = "SELECT event_hour, DISTINCTCOUNTHLL(session_id) AS d FROM events \
                   WHERE tenant = 'A' AND country = 'US' GROUP BY event_hour";
    h.assert_uses_index(hll_sql).await;

    // Ground truth via COUNT(DISTINCT) — DataFusion computes this directly from
    // Parquet (not a star-tree metric), independent of the index.
    let exact_sql = "SELECT event_hour, COUNT(DISTINCT session_id) AS d FROM events \
                     WHERE tenant = 'A' AND country = 'US' GROUP BY event_hour";

    let collect_map = |batches: Vec<datafusion::arrow::record_batch::RecordBatch>| {
        let mut m: HashMap<String, i64> = HashMap::new();
        for b in &batches {
            let hours = b
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringArray>()
                .expect("event_hour Utf8");
            let vals = b
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("count Int64");
            for r in 0..b.num_rows() {
                m.insert(hours.value(r).to_owned(), vals.value(r));
            }
        }
        m
    };

    let hll = collect_map(h.ctx.sql(hll_sql).await.unwrap().collect().await.unwrap());
    let exact = collect_map(h.ctx.sql(exact_sql).await.unwrap().collect().await.unwrap());

    assert_eq!(
        hll.keys().collect::<std::collections::HashSet<_>>(),
        exact.keys().collect::<std::collections::HashSet<_>>(),
        "HLL and exact must produce the same hour buckets"
    );
    assert!(!exact.is_empty(), "expected non-empty result");

    for (hour, &exact_v) in &exact {
        let hll_v = hll[hour];
        // True distinct per US hour is 3. At this cardinality HLL (log2m=8,
        // linear counting) is exact or within 1. A scoping regression would
        // push this toward the per-bucket row count (15) or merge DE in.
        assert_eq!(
            exact_v, 3,
            "ground-truth COUNT(DISTINCT) for hour {hour} should be 3, got {exact_v}"
        );
        assert!(
            (hll_v - exact_v).abs() <= 1,
            "DISTINCTCOUNTHLL({hour})={hll_v} diverged from COUNT(DISTINCT)={exact_v} \
             (15 = row count, 5 = countries merged) — star-node scope drift regressed"
        );
    }
}

// ---------------------------------------------------------------------------
// Tests: metadata-only COUNT(*) (FLA-47)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_count_star_uses_metadata_path() {
    let h = build_indexed_harness().await;
    h.assert_metadata_only("SELECT COUNT(*) FROM t").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_count_star_with_filter_is_not_metadata() {
    let h = build_indexed_harness().await;
    h.assert_not_metadata_only("SELECT COUNT(*) FROM t WHERE country = 'US'")
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_count_star_with_group_by_is_not_metadata() {
    let h = build_indexed_harness().await;
    h.assert_not_metadata_only("SELECT COUNT(*) FROM t GROUP BY country")
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_count_star_result_matches_star_tree_path() {
    let h = build_indexed_harness().await;

    // Get COUNT(*) via metadata path.
    let metadata_batches = h.execute_sql("SELECT COUNT(*) FROM t").await;
    assert_eq!(metadata_batches.len(), 1, "should produce one batch");
    let metadata_count = metadata_batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("count column should be Int64")
        .value(0);

    // Get the same count via a star-tree grouped query and sum.
    let grouped_batches = h
        .execute_sql("SELECT country, COUNT(*) FROM t GROUP BY country")
        .await;
    let total_from_groups: i64 = grouped_batches
        .iter()
        .map(|b| {
            let counts = b
                .column(1)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .expect("count column should be Int64");
            (0..counts.len()).map(|i| counts.value(i)).sum::<i64>()
        })
        .sum();

    assert_eq!(
        metadata_count, total_from_groups,
        "metadata COUNT(*) should match sum of per-group counts"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_count_star_multi_segment_result_correct() {
    // Build harness with two segments.
    let h = OptimizationTestHarness::builder()
        .table("t", CLICKSTREAM_CSV)
        .extra_segment(CLICKSTREAM_BATCH2)
        .star_tree_config(clickstream_star_tree_config())
        .build()
        .await;

    h.assert_metadata_only("SELECT COUNT(*) FROM t").await;

    let batches = h.execute_sql("SELECT COUNT(*) FROM t").await;
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("count column should be Int64")
        .value(0);

    // CLICKSTREAM_CSV has 10 data rows, CLICKSTREAM_BATCH2 has 3.
    assert_eq!(
        count, 13,
        "COUNT(*) across two segments should be 10 + 3 = 13"
    );
}

// ---------------------------------------------------------------------------
// Tests: column statistics segment pruning (FLA-XX)
// ---------------------------------------------------------------------------

const PRUNING_CSV_OLD: &str = "\
tenant_id,event_type,event_time,country,value
acme,page_view,2026-01-01 10:00:00,US,100
acme,click,2026-01-01 11:00:00,US,200
acme,page_view,2026-01-01 12:00:00,US,300
acme,click,2026-01-01 13:00:00,US,400
acme,page_view,2026-01-01 14:00:00,US,500
";

const PRUNING_CSV_RECENT: &str = "\
tenant_id,event_type,event_time,country,value
acme,page_view,2026-06-01 10:00:00,DE,600
acme,click,2026-06-01 11:00:00,DE,700
acme,page_view,2026-06-01 12:00:00,DE,800
";

fn pruning_star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec![
            "tenant_id".to_owned(),
            "event_type".to_owned(),
            "country".to_owned(),
        ],
        metric_aggregations: vec![
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
            MetricAggregation {
                column: "value".to_owned(),
                functions: vec![AggregationFunction::Sum],
            },
        ],
        max_leaf_records: 1,
    }
}

/// Star-tree config for timestamp pruning tests.
///
/// Uses `event_date` (derived from `event_time` via `DateFromTimestamp`)
/// as a dimension. The optimizer translates `event_time >= '...'` range
/// predicates to `event_date >= '...'`, and `stats_prune()` checks the
/// Parquet column statistics on `event_date`.
fn pruning_star_tree_config_with_time() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec![
            "tenant_id".to_owned(),
            "event_type".to_owned(),
            "event_date".to_owned(),
            "country".to_owned(),
        ],
        metric_aggregations: vec![
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
            MetricAggregation {
                column: "value".to_owned(),
                functions: vec![AggregationFunction::Sum],
            },
        ],
        max_leaf_records: 1,
    }
}

fn pruning_transform_configs() -> Vec<TransformConfig> {
    vec![TransformConfig::legacy(
        "event_time",
        "event_date",
        TransformFunction::DateFromTimestamp,
    )]
}

/// Build a two-segment harness for timestamp pruning tests.
///
/// Segment 1: old data (2026-01-01) → event_date = "2026-01-01"
/// Segment 2: recent data (2026-06-01) → event_date = "2026-06-01"
///
/// The optimizer translates `event_time >= '2026-05-01 00:00:00'` to
/// `event_date >= '2026-05-01'`, and `stats_prune()` checks `event_date`
/// column statistics to prune segment 1 whose max is "2026-01-01".
async fn build_time_pruning_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("events", PRUNING_CSV_OLD)
        .extra_segment(PRUNING_CSV_RECENT)
        .transform_configs(pruning_transform_configs())
        .star_tree_config(pruning_star_tree_config_with_time())
        .build()
        .await
}

/// Build a two-segment harness for string equality pruning tests.
///
/// Segment 1: all rows have country = 'US'
/// Segment 2: all rows have country = 'DE'
async fn build_country_pruning_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("events", PRUNING_CSV_OLD)
        .extra_segment(PRUNING_CSV_RECENT)
        .star_tree_config(pruning_star_tree_config())
        .build()
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stats_pruning_reduces_segment_count() {
    let h = build_time_pruning_harness().await;

    // Segment 1 has event_time max = "2026-01-01 14:00:00".
    // Segment 2 has event_time min = "2026-06-01 10:00:00".
    // The filter event_time >= '2026-05-01 00:00:00' should prune segment 1
    // because its max is before the filter's lower bound.
    let sql = "SELECT tenant_id, COUNT(*) FROM events \
               WHERE event_time >= '2026-05-01 00:00:00' GROUP BY tenant_id";
    let info = h.query_path(sql).await;

    assert_eq!(
        info.total_segments, 1,
        "expected 1 segment after pruning (old segment should be pruned), got: {info:?}"
    );
    assert_eq!(
        info.indexed_segments, 1,
        "the remaining segment should use the star-tree index, got: {info:?}"
    );
    assert_eq!(
        info.path,
        QueryPath::SegmentQuery,
        "expected SegmentQuery path, got: {info:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stats_pruning_results_correct_after_pruning() {
    let h = build_time_pruning_harness().await;

    // Only segment 2 (recent data) should survive pruning.
    // Segment 2 has 3 rows with values 600, 700, 800.
    let sql = "SELECT COUNT(*), SUM(value) FROM events \
               WHERE event_time >= '2026-05-01 00:00:00'";
    let batches = h.execute_sql(sql).await;

    assert_eq!(batches.len(), 1, "should produce one batch");
    let batch = &batches[0];

    let count = batch
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("COUNT(*) should be Int64")
        .value(0);
    assert_eq!(
        count, 3,
        "COUNT(*) should be 3 (only segment 2's rows), got {count}"
    );

    let sum = batch
        .column(1)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("SUM(value) should be Int64")
        .value(0);
    assert_eq!(
        sum, 2100,
        "SUM(value) should be 600+700+800=2100 (only segment 2), got {sum}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stats_pruning_no_prune_when_ranges_overlap() {
    let h = build_time_pruning_harness().await;

    // A filter that covers both segments' time ranges: both should survive.
    // Segment 1 min = "2026-01-01 10:00:00", Segment 2 min = "2026-06-01 10:00:00"
    // Filter: event_time >= '2025-01-01 00:00:00' — well before both.
    let sql = "SELECT tenant_id, COUNT(*) FROM events \
               WHERE event_time >= '2025-01-01 00:00:00' GROUP BY tenant_id";
    let info = h.query_path(sql).await;

    assert_eq!(
        info.total_segments, 2,
        "expected 2 segments (neither pruned) when filter covers both ranges, got: {info:?}"
    );

    // Also verify the result includes all rows.
    let batches = h.execute_sql(sql).await;
    let total_rows: i64 = batches
        .iter()
        .map(|b| {
            let counts = b
                .column(1)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .expect("count column should be Int64");
            (0..counts.len()).map(|i| counts.value(i)).sum::<i64>()
        })
        .sum();
    assert_eq!(
        total_rows, 8,
        "total COUNT(*) should be 5 + 3 = 8 (all rows from both segments), got {total_rows}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stats_pruning_equality_prunes_string_column() {
    let h = build_country_pruning_harness().await;

    // Segment 1 has country = 'US' only (min=max='US').
    // Segment 2 has country = 'DE' only (min=max='DE').
    // Querying for country = 'JP' should prune both segments since 'JP'
    // is outside both [US, US] and [DE, DE].
    let sql = "SELECT COUNT(*) FROM events WHERE country = 'JP'";
    let info = h.query_path(sql).await;

    assert_eq!(
        info.total_segments, 0,
        "expected 0 segments after pruning (neither segment contains JP), got: {info:?}"
    );

    // The query should return a count of 0 since no segments survive pruning.
    let batches = h.execute_sql(sql).await;
    let total_count: i64 = batches
        .iter()
        .map(|b| {
            let counts = b
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .expect("count column should be Int64");
            (0..counts.len()).map(|i| counts.value(i)).sum::<i64>()
        })
        .sum();
    assert_eq!(
        total_count, 0,
        "COUNT(*) should be 0 when all segments are pruned, got {total_count}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stats_pruning_equality_keeps_matching_segment() {
    let h = build_country_pruning_harness().await;

    // Segment 1 has country = 'US' only → kept.
    // Segment 2 has country = 'DE' only → pruned (US is outside [DE, DE]).
    let sql = "SELECT COUNT(*), SUM(value) FROM events WHERE country = 'US'";
    let info = h.query_path(sql).await;

    assert_eq!(
        info.total_segments, 1,
        "expected 1 segment after pruning (only US segment kept), got: {info:?}"
    );
    assert_eq!(
        info.indexed_segments, 1,
        "the remaining segment should use the star-tree index, got: {info:?}"
    );

    // Verify results: only segment 1's data (5 rows, values 100..500).
    let batches = h.execute_sql(sql).await;
    assert_eq!(batches.len(), 1, "should produce one batch");
    let batch = &batches[0];

    let count = batch
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("COUNT(*) should be Int64")
        .value(0);
    assert_eq!(
        count, 5,
        "COUNT(*) should be 5 (only US segment's rows), got {count}"
    );

    let sum = batch
        .column(1)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("SUM(value) should be Int64")
        .value(0);
    assert_eq!(
        sum, 1500,
        "SUM(value) should be 100+200+300+400+500=1500 (only US segment), got {sum}"
    );
}

// ---------------------------------------------------------------------------
// Tests: FLA-119 — can_prune must not load the inverted index for a predicate
// column that is NOT inverted-indexed (planning-time pruning cost).
// ---------------------------------------------------------------------------

/// A query whose equality predicate is on a star-tree DIMENSION that is NOT
/// inverted-indexed must be rewritten to the `SegmentQuery` path (so segment
/// pruning runs) yet must trigger ZERO inverted-index loads. Before FLA-119,
/// `can_prune` loaded every segment's inverted index unconditionally — a
/// multi-MB read per segment per plan — even though the predicate column had
/// no inverted index. Asserts the path AND the load count (per CLAUDE.md).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn can_prune_does_not_load_inverted_for_non_inverted_dimension() {
    // Star-tree dimensions: country, device, browser. Inverted index: country
    // ONLY. The predicate below is on `device`, a dimension with no inverted
    // index.
    let h = OptimizationTestHarness::builder()
        .table("t", CLICKSTREAM_CSV)
        .star_tree_config(clickstream_star_tree_config())
        .inverted_index_columns(vec!["country".to_owned()])
        .extra_segment(CLICKSTREAM_BATCH2)
        .build()
        .await;

    let sql = "SELECT browser, SUM(duration_ms) FROM t WHERE device = 'mobile' GROUP BY browser";
    // Must still be rewritten to the SegmentQuery path (pruning runs here).
    h.assert_uses_index(sql).await;

    assert_eq!(
        h.inverted_cache.miss_count(),
        0,
        "can_prune must NOT load any segment's inverted index when the \
         predicate column ('device') has no inverted index (FLA-119); \
         got {} loads",
        h.inverted_cache.miss_count()
    );

    // Correctness is unaffected: mobile rows are US/Safari(300), DE/Firefox(500),
    // JP/Chrome(600), BR/Safari(800), DE/Chrome(450) → Chrome 1050, Safari 1100,
    // Firefox 500. Just assert the query executes and returns rows.
    let batches = h.execute_sql(sql).await;
    let total_rows: usize = batches
        .iter()
        .map(datafusion::arrow::array::RecordBatch::num_rows)
        .sum();
    assert!(total_rows > 0, "query should return grouped rows");
}

/// No-regression companion: an equality predicate on the genuinely inverted
/// column `country` MUST still load the inverted index when the query is NOT
/// star-tree-servable (the gate only skips non-inverted columns and
/// star-tree-servable queries), proving FLA-119 did not disable inverted
/// pruning.
///
/// FLA-119 Fix C note: this table is built WITHOUT a star-tree config so the
/// filtered `COUNT(*)` routes via the optimizer's `try_inverted_count_star` path
/// to the `SegmentQuery` (inverted) path with no segment being
/// star-tree-servable. Were a star-tree config present and the query fully
/// covered, Fix C would correctly SKIP the inverted prune-probe (the star-tree
/// would serve and prune the equality at execution time), and there would be no
/// inverted load to assert. The star-tree-servable skip is covered by
/// `prune_probe_startree_gate::fix_c_*`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn can_prune_still_loads_inverted_for_inverted_dimension() {
    let h = OptimizationTestHarness::builder()
        .table("t", CLICKSTREAM_CSV)
        .inverted_index_columns(vec!["country".to_owned()])
        .extra_segment(CLICKSTREAM_BATCH2)
        .build()
        .await;

    // `country = 'MX'` is absent from every segment but lies WITHIN the column's
    // byte-range stats [BR, US], so stats pruning cannot short the path — the
    // inverted index must be consulted (loaded) to prove absence and prune.
    // `COUNT(*)` with no GROUP BY routes via `try_inverted_count_star` (no
    // star-tree config), so the query is NOT star-tree-servable.
    let sql = "SELECT COUNT(*) FROM t WHERE country = 'MX'";
    let _ = h.query_path(sql).await;

    assert!(
        h.inverted_cache.miss_count() >= 1,
        "the inverted index MUST be loaded for a NON-servable inverted predicate \
         column ('country') — the FLA-119 gate only skips non-inverted columns \
         and star-tree-servable queries"
    );
}

// ---------------------------------------------------------------------------
// Tests: INVERTED_COUNT path for filtered COUNT(*) via inverted indexes (FLA-79)
// ---------------------------------------------------------------------------

/// CSV test data for inverted index tests. No star-tree config — the inverted
/// index on `tenant_id` is the only index available.
const INVERTED_CSV: &str = "\
tenant_id,event_type,value
acme,click,100
acme,view,200
acme,click,300
globex,view,400
globex,purchase,500
initech,click,600
";

/// Build a harness with inverted index on `tenant_id` but NO star-tree config.
async fn build_inverted_index_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("inv", INVERTED_CSV)
        .inverted_index_columns(vec!["tenant_id".to_owned()])
        .build()
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inverted_count_star_uses_index_path() {
    let h = build_inverted_index_harness().await;

    // Filtered COUNT(*) WHERE tenant_id = 'acme' should use the INVERTED_COUNT
    // path because: no star-tree config, inverted index covers the predicate
    // column, and the query shape is SELECT COUNT(*) WHERE col = val.
    let sql = "SELECT COUNT(*) FROM inv WHERE tenant_id = 'acme'";
    h.assert_inverted_count(sql).await;

    // Also verify the result is correct.
    let batches = h.execute_sql(sql).await;
    assert_eq!(batches.len(), 1, "should produce one batch");
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("COUNT(*) should be Int64")
        .value(0);
    assert_eq!(
        count, 3,
        "COUNT(*) WHERE tenant_id='acme' should be 3 (3 acme rows), got {count}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inverted_count_star_different_value() {
    let h = build_inverted_index_harness().await;

    // Different predicate value — still uses INVERTED_COUNT.
    let sql = "SELECT COUNT(*) FROM inv WHERE tenant_id = 'globex'";
    h.assert_inverted_count(sql).await;

    let batches = h.execute_sql(sql).await;
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("COUNT(*) should be Int64")
        .value(0);
    assert_eq!(
        count, 2,
        "COUNT(*) WHERE tenant_id='globex' should be 2, got {count}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inverted_count_star_uncovered_column_not_inverted_path() {
    let h = build_inverted_index_harness().await;

    // Predicate on `event_type` which is NOT in inverted_index_columns —
    // should NOT use the INVERTED_COUNT path.
    let sql = "SELECT COUNT(*) FROM inv WHERE event_type = 'click'";
    h.assert_not_inverted_count(sql).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inverted_count_star_absent_value_returns_zero() {
    let h = build_inverted_index_harness().await;

    // 'beta' is alphabetically between 'acme' and 'initech', so column
    // statistics will NOT prune the segment. However, bloom filters inside
    // build_filter() prove 'beta' is absent, pruning the segment at plan
    // construction time. The InvertedCount path still applies (vacuously)
    // with 0 segments, giving COUNT(*) = 0.
    let sql = "SELECT COUNT(*) FROM inv WHERE tenant_id = 'beta'";

    // Verify the query returns the correct result (0).
    let batches = h.execute_sql(sql).await;
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("COUNT(*) should be Int64")
        .value(0);
    assert_eq!(
        count, 0,
        "COUNT(*) WHERE tenant_id='beta' should be 0 (no matching rows), got {count}"
    );

    // Bloom filters inside build_filter() prune all segments at plan
    // construction time, so the query never reaches SegmentQueryExec.
    // We verify correct results (count=0) above — the path assertion is
    // omitted because 0-segment InvertedCount is vacuously true and
    // doesn't test the index feature.
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inverted_count_star_multi_segment() {
    // Two segments, both with inverted indexes on tenant_id.
    const INVERTED_CSV2: &str = "\
tenant_id,event_type,value
acme,purchase,700
globex,click,800
";

    let h = OptimizationTestHarness::builder()
        .table("inv", INVERTED_CSV)
        .extra_segment(INVERTED_CSV2)
        .inverted_index_columns(vec!["tenant_id".to_owned()])
        .build()
        .await;

    let sql = "SELECT COUNT(*) FROM inv WHERE tenant_id = 'acme'";
    h.assert_inverted_count(sql).await;

    let batches = h.execute_sql(sql).await;
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("COUNT(*) should be Int64")
        .value(0);
    // 3 from INVERTED_CSV + 1 from INVERTED_CSV2 = 4
    assert_eq!(
        count, 4,
        "COUNT(*) WHERE tenant_id='acme' across 2 segments should be 4, got {count}"
    );
}

/// FLA-119 (plan-time mirror): a filtered `COUNT(*)` whose equality column is
/// an inverted-indexed STAR-TREE SPLIT DIMENSION must NOT be classified as
/// `InvertedCount`.
///
/// `country` is BOTH the leading star-tree split dimension AND inverted-indexed,
/// and `COUNT(*)` is a configured star-tree metric, so every segment is
/// star-tree-servable. At runtime `SegmentQueryExec::execute` routes this to the
/// star-tree fan-out (NOT the inverted INDEX_COUNT fast-path) and loads zero
/// inverted indexes; `extract_query_path()` / `is_inverted_count()` must report
/// the matching plan-time classification.
///
/// HOW THIS FAILS WITHOUT THE FIX: pre-fix, `is_inverted_count()` ignored
/// star-tree serviceability and called `build_filter()` for every segment of
/// this shape — both deserialising the inverted index at plan time AND reporting
/// `QueryPath::InvertedCount`, diverging from the runtime path that the staged
/// `execute()` gate now sends to the star-tree. The fix adds the same
/// `!star_tree_servable()` gate FIRST, so the classification matches the runtime
/// path and the expensive `build_filter()` is short-circuited.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startree_servable_filtered_count_not_inverted_count_path() {
    let h = OptimizationTestHarness::builder()
        .table("t", CLICKSTREAM_CSV)
        .inverted_index_columns(vec!["country".to_owned()])
        .star_tree_config(clickstream_star_tree_config())
        .build()
        .await;

    // country='US' is a star-tree split dimension AND inverted-indexed; with
    // COUNT(*) a configured metric the query is fully star-tree-servable, so it
    // must NOT classify as InvertedCount.
    h.assert_not_inverted_count("SELECT COUNT(*) FROM t WHERE country = 'US'")
        .await;
}

// ---------------------------------------------------------------------------
// Tests: TopK pushdown optimizer (FLA-61)
// ---------------------------------------------------------------------------

/// CSV data for segment 1: values 10, 30, 50, 70, 90
const TOPK_CSV_SEG1: &str = "\
name,value
alice,10
carol,30
eve,50
grace,70
iris,90
";

/// CSV data for segment 2: values 20, 40, 60, 80, 100
const TOPK_CSV_SEG2: &str = "\
name,value
bob,20
dave,40
frank,60
henry,80
jack,100
";

/// End-to-end correctness test for the `TopKPushdown` physical optimizer.
///
/// Creates a two-segment table (ensuring multi-partition execution), runs
/// `ORDER BY value ASC LIMIT 3` and `ORDER BY value DESC LIMIT 3`, and
/// verifies:
/// 1. Result values match the expected order and count.
/// 2. The EXPLAIN plan contains `SortPreservingMergeExec` (proving the
///    optimizer fired and replaced `CoalescePartitionsExec`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn topk_pushdown_results_match_expected_order() {
    use datafusion::arrow::array::{Array, Int64Array, StringArray};

    // Build a two-segment harness — no star-tree config needed; TopK pushdown
    // is a physical optimizer that applies to any multi-partition sort+limit.
    let h = OptimizationTestHarness::builder()
        .table("topk", TOPK_CSV_SEG1)
        .extra_segment(TOPK_CSV_SEG2)
        .build()
        .await;

    // --- ASC LIMIT 3: expect the 3 lowest values (10, 20, 30) ---
    let asc_sql = "SELECT name, value FROM topk ORDER BY value ASC LIMIT 3";
    let asc_batches = h.execute_sql(asc_sql).await;

    let asc_names: Vec<String> = asc_batches
        .iter()
        .flat_map(|b| {
            let col = b
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("name column should be Utf8");
            (0..col.len()).map(move |i| col.value(i).to_owned())
        })
        .collect();
    let asc_values: Vec<i64> = asc_batches
        .iter()
        .flat_map(|b| {
            let col = b
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("value column should be Int64");
            (0..col.len()).map(move |i| col.value(i))
        })
        .collect();

    assert_eq!(
        asc_values,
        vec![10, 20, 30],
        "ORDER BY value ASC LIMIT 3 should return [10, 20, 30], got {asc_values:?}"
    );
    assert_eq!(
        asc_names,
        vec!["alice", "bob", "carol"],
        "ORDER BY value ASC LIMIT 3 names should be [alice, bob, carol], got {asc_names:?}"
    );

    // --- DESC LIMIT 3: expect the 3 highest values (100, 90, 80) ---
    let desc_sql = "SELECT name, value FROM topk ORDER BY value DESC LIMIT 3";
    let desc_batches = h.execute_sql(desc_sql).await;

    let desc_names: Vec<String> = desc_batches
        .iter()
        .flat_map(|b| {
            let col = b
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("name column should be Utf8");
            (0..col.len()).map(move |i| col.value(i).to_owned())
        })
        .collect();
    let desc_values: Vec<i64> = desc_batches
        .iter()
        .flat_map(|b| {
            let col = b
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("value column should be Int64");
            (0..col.len()).map(move |i| col.value(i))
        })
        .collect();

    assert_eq!(
        desc_values,
        vec![100, 90, 80],
        "ORDER BY value DESC LIMIT 3 should return [100, 90, 80], got {desc_values:?}"
    );
    assert_eq!(
        desc_names,
        vec!["jack", "iris", "henry"],
        "ORDER BY value DESC LIMIT 3 names should be [jack, iris, henry], got {desc_names:?}"
    );

    // --- Verify the optimizer fired: EXPLAIN should show SortPreservingMergeExec ---
    let explain_sql = "EXPLAIN SELECT name, value FROM topk ORDER BY value ASC LIMIT 3";
    let explain_batches = h.execute_sql(explain_sql).await;

    let explain_text: String = explain_batches
        .iter()
        .flat_map(|b| {
            let col = b
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("EXPLAIN plan column should be Utf8");
            (0..col.len()).map(move |i| col.value(i).to_owned())
        })
        .collect::<Vec<_>>()
        .join("\n");

    assert!(
        explain_text.contains("SortPreservingMergeExec"),
        "EXPLAIN plan should contain SortPreservingMergeExec (TopK pushdown fired), \
         but got:\n{explain_text}"
    );
    // SortPreservingMergeExec replaces CoalescePartitionsExec — verify it's gone.
    assert!(
        !explain_text.contains("CoalescePartitionsExec"),
        "EXPLAIN plan should NOT contain CoalescePartitionsExec after TopK pushdown, \
         but got:\n{explain_text}"
    );
}

// ---------------------------------------------------------------------------
// FLA-87: ungrouped range predicate via transform uses star-tree
// ---------------------------------------------------------------------------

const FLA87_CSV: &str = "\
event_time,event_type,value
2026-06-01 10:05:00,click,100
2026-06-01 10:30:00,view,100
2026-06-01 11:10:00,click,100
2026-06-01 11:45:00,view,100
2026-06-01 12:15:00,click,100
2026-06-01 12:50:00,view,100
2026-06-01 13:05:00,click,100
2026-06-01 13:40:00,view,100
2026-06-01 14:20:00,click,100
2026-06-01 14:55:00,view,100
2026-06-01 15:10:00,click,100
2026-06-01 15:45:00,view,100
";

async fn build_fla87_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("events", FLA87_CSV)
        .transform_configs(vec![
            TransformConfig::legacy(
                "event_time",
                "event_date",
                TransformFunction::DateFromTimestamp,
            ),
            TransformConfig::legacy(
                "event_time",
                "event_hour",
                TransformFunction::HourFromTimestamp,
            ),
        ])
        .star_tree_config(StarTreeConfig {
            dimensions_split_order: vec![
                "event_date".to_owned(),
                "event_hour".to_owned(),
                "event_type".to_owned(),
            ],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "value".to_owned(),
                    functions: vec![AggregationFunction::Sum],
                },
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
            ],
            max_leaf_records: 1,
        })
        .build()
        .await
}

/// FLA-87: ungrouped aggregation with a range predicate on a non-dimension
/// source column (event_time) must still route through the star-tree index,
/// not silently fall back to Parquet scan.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla87_ungrouped_range_on_transform_column_uses_star_tree() {
    let h = build_fla87_harness().await;
    h.assert_uses_index("SELECT SUM(value) FROM events WHERE event_time >= '2026-06-01 13:00:00'")
        .await;
}

// ---------------------------------------------------------------------------
// Tests: FLA-90 — DISTINCTCOUNTHLL must honor predicates on the scan path
// ---------------------------------------------------------------------------
//
// The bug: `query_via_scan_async` collected the HLL columns with NO filters
// applied, so sketches covered every row in the segment while non-HLL
// aggregates were correctly filtered. These tests force the scan path
// (star-tree config present, index files deleted) and self-validate against
// `COUNT(DISTINCT ...)` ground truth, which DataFusion computes
// index-independently.

/// Distinct sessions: 2026-05-25 has 20 (`old_0..old_19`), 2026-05-27 has 8
/// (`new_0..new_7`); 28 total, NOTHING on 2026-05-26 (a gap inside the
/// segment's min/max, so a range targeting it survives stats pruning yet
/// matches zero rows). Each session appears in 2 rows. Even-indexed
/// sessions are `click`, odd are `view`; `i % 4 < 2` is tenant `acme`
/// (14 sessions), the rest `beta`.
fn fla90_events_csv() -> String {
    let mut csv = String::from("event_time,event_type,tenant,session_id,duration_ms\n");
    for (date, count, prefix) in [("2026-05-25", 20, "old"), ("2026-05-27", 8, "new")] {
        for i in 0..count {
            let etype = if i % 2 == 0 { "click" } else { "view" };
            let tenant = if i % 4 < 2 { "acme" } else { "beta" };
            for minute in [10, 40] {
                csv.push_str(&format!(
                    "{date} 11:{minute}:00,{etype},{tenant},{prefix}_{i},100\n"
                ));
            }
        }
    }
    csv
}

/// Build the events harness for the FLA-90 tests, then delete the star-tree
/// index files so every segment takes the scan path while the optimizer
/// still rewrites the query to `SegmentQuery`.
async fn build_fla90_scan_harness() -> OptimizationTestHarness {
    use rust_olap::star_tree::optimizer::STAR_TREE_INDEX_FILENAME;

    let h = OptimizationTestHarness::builder()
        .table("events", &fla90_events_csv())
        .transform_configs(vec![TransformConfig::legacy(
            "event_time",
            "event_date",
            TransformFunction::DateFromTimestamp,
        )])
        .star_tree_config(StarTreeConfig {
            dimensions_split_order: vec![
                "event_date".to_owned(),
                "tenant".to_owned(),
                "event_type".to_owned(),
            ],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
                MetricAggregation {
                    column: "session_id".to_owned(),
                    functions: vec![AggregationFunction::DistinctCountHll],
                },
            ],
            max_leaf_records: 2,
        })
        .build()
        .await;

    h.ctx
        .register_udaf(rust_olap::udaf::distinctcounthll_udaf_owned());

    let data_dir = h._tmp.path().join("data");
    for entry in std::fs::read_dir(data_dir.join("tables").join("events")).unwrap() {
        let idx_path = entry.unwrap().path().join(STAR_TREE_INDEX_FILENAME);
        if idx_path.exists() {
            std::fs::remove_file(&idx_path).unwrap();
        }
    }

    h
}

fn fla90_scalar_i64(batches: &[datafusion::arrow::record_batch::RecordBatch]) -> i64 {
    use datafusion::arrow::array::Int64Array;
    batches
        .iter()
        .find(|b| b.num_rows() > 0)
        .expect("expected a non-empty result batch")
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("Int64 scalar result")
        .value(0)
}

/// Run the HLL query and its `COUNT(DISTINCT)` ground truth, asserting the
/// HLL estimate lands within ±1 of the exact distinct count of MATCHING
/// rows (HLL is near-exact at these cardinalities; the buggy whole-segment
/// sketch is far outside this window).
async fn fla90_assert_hll_matches_exact(h: &OptimizationTestHarness, where_clause: &str) {
    let hll_sql =
        format!("SELECT DISTINCTCOUNTHLL(session_id) AS d FROM events WHERE {where_clause}");
    let exact_sql =
        format!("SELECT COUNT(DISTINCT session_id) AS d FROM events WHERE {where_clause}");

    h.assert_scan_fallback(&hll_sql).await;

    let hll = fla90_scalar_i64(&h.execute_sql(&hll_sql).await);
    let exact = fla90_scalar_i64(&h.execute_sql(&exact_sql).await);

    assert!(
        (exact - 1..=exact + 1).contains(&hll),
        "DISTINCTCOUNTHLL must reflect only rows matching `{where_clause}`: \
         expected ~{exact}, got {hll} (28 = whole-segment distinct count)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla90_hll_scan_range_predicate_filters_sketch() {
    let h = build_fla90_scan_harness().await;
    // Matches the 8 `new_*` sessions on 2026-05-27 — a strict subset.
    fla90_assert_hll_matches_exact(&h, "event_time >= '2026-05-27 00:00:00'").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla90_hll_scan_equality_predicate_filters_sketch() {
    let h = build_fla90_scan_harness().await;
    // tenant=acme owns 14 of the 28 sessions.
    fla90_assert_hll_matches_exact(&h, "tenant = 'acme'").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla90_hll_scan_zero_matching_rows_returns_zero() {
    let h = build_fla90_scan_harness().await;
    // The range targets the empty 2026-05-26 gap INSIDE the segment's
    // min/max span, so stats pruning keeps the segment but zero rows match.
    let hll_sql = "SELECT DISTINCTCOUNTHLL(session_id) AS d FROM events \
                   WHERE event_time >= '2026-05-26 00:00:00' \
                   AND event_time < '2026-05-27 00:00:00'";

    h.assert_scan_fallback(hll_sql).await;

    let hll = fla90_scalar_i64(&h.execute_sql(hll_sql).await);
    assert_eq!(
        hll, 0,
        "no rows match the predicate, so the distinct count must be 0 \
         (28 = whole-segment distinct count)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla90_hll_scan_grouped_range_predicate_filters_per_group() {
    use datafusion::arrow::array::Int64Array;
    use std::collections::HashMap;

    let h = build_fla90_scan_harness().await;
    // Group by event_type with a time-range predicate on a non-dimension
    // column: each group's sketch must cover only the matching rows
    // (4 click + 4 view sessions on 2026-05-27, vs 14/14 whole-segment).
    let hll_sql = "SELECT event_type, DISTINCTCOUNTHLL(session_id) AS d, COUNT(*) AS c \
                   FROM events WHERE event_time >= '2026-05-27 00:00:00' GROUP BY event_type";

    h.assert_scan_fallback(hll_sql).await;

    let mut got: HashMap<String, (i64, i64)> = HashMap::new();
    for batch in &h.execute_sql(hll_sql).await {
        let types = extract_utf8_column(batch.column(0).as_ref());
        let distincts = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64 distinct column");
        let counts = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64 count column");
        for row in 0..batch.num_rows() {
            got.insert(
                types[row].clone(),
                (distincts.value(row), counts.value(row)),
            );
        }
    }

    assert_eq!(got.len(), 2, "expected click and view groups, got {got:?}");
    for etype in ["click", "view"] {
        let (distinct, count) = got[etype];
        assert_eq!(
            count, 8,
            "{etype}: COUNT(*) should cover the 8 matching rows"
        );
        assert!(
            (3..=5).contains(&distinct),
            "{etype}: per-group sketch must cover only matching rows: \
             expected ~4 distinct sessions, got {distinct} \
             (14 = whole-segment per-group distinct count)"
        );
    }
}

/// Extract a Utf8 or Utf8View column as strings (scan results may be either).
fn extract_utf8_column(array: &dyn datafusion::arrow::array::Array) -> Vec<String> {
    use datafusion::arrow::array::{Array, AsArray};
    use datafusion::arrow::datatypes::DataType;
    match array.data_type() {
        DataType::Utf8 => {
            let arr = array.as_string::<i32>();
            (0..arr.len()).map(|i| arr.value(i).to_owned()).collect()
        }
        DataType::Utf8View => {
            let arr = array.as_string_view();
            (0..arr.len()).map(|i| arr.value(i).to_owned()).collect()
        }
        other => panic!("expected Utf8/Utf8View column, got {other}"),
    }
}

// ---------------------------------------------------------------------------
// Tests: FLA-91 — segment stats pruning must reach the PRUNED fast path
// ---------------------------------------------------------------------------
//
// A time-range query strictly outside every segment's [min, max] must be
// answered via the pruned/empty path with ZERO segments queried — including
// on live tables, where a mutable segment is always registered (and stays
// registered, empty, after the final flush). On the benchmark env this was
// the difference between "empty window = µs" and "empty window = full
// segment query": the mutable segment survived pruning unconditionally.

/// Mutable-segment rows in the FULL events schema (base + derived
/// `event_date`), as the ingestion task appends post-transform batches.
const MUTABLE_ROWS_JUNE: &str = "\
event_time,event_type,user_id,duration_ms,event_date
2026-06-15 10:00:00,click,7,900,2026-06-15
2026-06-15 11:00:00,view,8,950,2026-06-15
";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla91_range_outside_all_immutable_segments_takes_pruned_path() {
    // No mutable segment: every Parquet segment's event_date stats are
    // below the translated lower bound → all pruned, zero segments.
    let h = build_events_harness().await;
    h.assert_pruned(
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2027-01-01 00:00:00'",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla91_pruned_path_with_empty_live_mutable_segment() {
    // The post-flush state of a live table: the registered mutable segment
    // is empty. It must not keep the query off the PRUNED path.
    let h = OptimizationTestHarness::builder()
        .table("events", EVENTS_CSV)
        .transform_configs(events_transform_configs())
        .star_tree_config(events_star_tree_config())
        .mutable_segment("")
        .build()
        .await;
    h.assert_pruned(
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2027-01-01 00:00:00'",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla91_pruned_path_with_out_of_range_live_mutable_segment() {
    // The mutable segment holds buffered rows that are ALSO outside the
    // query window — its in-memory min/max stats must prune it just like
    // Parquet stats prune immutable segments.
    let h = OptimizationTestHarness::builder()
        .table("events", EVENTS_CSV)
        .transform_configs(events_transform_configs())
        .star_tree_config(events_star_tree_config())
        .mutable_segment(MUTABLE_ROWS_JUNE)
        .build()
        .await;
    h.assert_pruned(
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2027-01-01 00:00:00'",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla91_in_range_mutable_segment_is_not_pruned() {
    // Over-pruning guard: the window covers ONLY the mutable segment's rows
    // (immutable segments are all May, mutable rows are June 15). The
    // mutable segment must survive pruning and be scanned.
    let h = OptimizationTestHarness::builder()
        .table("events", EVENTS_CSV)
        .transform_configs(events_transform_configs())
        .star_tree_config(events_star_tree_config())
        .mutable_segment(MUTABLE_ROWS_JUNE)
        .build()
        .await;
    let info = h
        .query_path("SELECT SUM(duration_ms) FROM events WHERE event_time >= '2026-06-01 00:00:00'")
        .await;
    assert_eq!(
        info.path,
        QueryPath::SegmentQuery,
        "expected SegmentQuery path, got: {info:?}"
    );
    assert_eq!(
        info.total_segments, 1,
        "immutable segments pruned, mutable segment kept: {info:?}"
    );
}

// ---------------------------------------------------------------------------
// Tests: FLA-93 — range predicate translation to derived time dimensions must
// be exact, not granule-coarsened
// ---------------------------------------------------------------------------
//
// The bug: `try_translate_range_predicate` replaced a raw `event_time` range
// predicate with the truncated derived-dimension predicate (`event_time > X`
// → `event_hour > trunc(X)`), preserving the original bound inclusivity. The
// translated predicate became the ONLY row filter on every execution path, so
// any bound not aligned to the dimension granularity returned wrong results:
// an exclusive lower bound dropped the entire boundary granule (undercount),
// an inclusive lower bound mid-granule pulled in the whole granule
// (overcount), with the symmetric pair on upper bounds.
//
// Ground truth for every test is hand-computed from FLA93_EVENTS_CSV below —
// NOT derived from the optimizer path under test.

/// Five rows across three hours of 2026-06-10. Hand-computed expectations in
/// the tests reference these rows by their timestamp.
const FLA93_EVENTS_CSV: &str = "\
event_time,event_type,user_id,duration_ms
2026-06-10 06:30:00,click,1,10
2026-06-10 07:05:00,click,2,100
2026-06-10 07:30:00,view,3,200
2026-06-10 07:45:00,click,4,400
2026-06-10 08:15:00,view,5,800
";

fn fla93_transform_configs() -> Vec<TransformConfig> {
    vec![TransformConfig::legacy(
        "event_time",
        "event_hour",
        TransformFunction::HourFromTimestamp,
    )]
}

fn fla93_star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec!["event_hour".to_owned(), "event_type".to_owned()],
        metric_aggregations: vec![
            MetricAggregation {
                column: "duration_ms".to_owned(),
                functions: vec![AggregationFunction::Sum],
            },
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
        ],
        max_leaf_records: 2,
    }
}

/// Events harness with an HOUR-granularity transform (`event_time` →
/// `event_hour`), the granularity where misaligned live-window bounds bite.
async fn build_fla93_hour_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("events", FLA93_EVENTS_CSV)
        .transform_configs(fla93_transform_configs())
        .star_tree_config(fla93_star_tree_config())
        .build()
        .await
}

/// Run COUNT(*) and SUM(duration_ms) with the given WHERE clause through the
/// full optimizer session and assert both against hand-computed ground truth.
async fn fla93_assert_exact(
    h: &OptimizationTestHarness,
    where_clause: &str,
    expected_count: i64,
    expected_sum: i64,
) {
    let count_sql = format!("SELECT COUNT(*) FROM events WHERE {where_clause}");
    let count = fla90_scalar_i64(&h.execute_sql(&count_sql).await);
    assert_eq!(
        count, expected_count,
        "COUNT(*) wrong for `{where_clause}`: expected {expected_count}, got {count}"
    );

    let sum_sql = format!("SELECT SUM(duration_ms) FROM events WHERE {where_clause}");
    let sum = fla90_scalar_i64(&h.execute_sql(&sum_sql).await);
    assert_eq!(
        sum, expected_sum,
        "SUM(duration_ms) wrong for `{where_clause}`: expected {expected_sum}, got {sum}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla93_exclusive_lower_bound_mid_granule_does_not_drop_boundary_hour() {
    // The benchmark Q03/Q08 shape: `event_time > <mid-hour instant>`.
    // Matching rows: 07:30, 07:45, 08:15 → count 3, sum 200+400+800 = 1400.
    // Pre-fix: `event_hour > '2026-06-10 07'` dropped ALL of hour 07 →
    // count 1, sum 800 (undercount).
    let h = build_fla93_hour_harness().await;
    fla93_assert_exact(&h, "event_time > '2026-06-10 07:10:00'", 3, 1400).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla93_inclusive_lower_bound_mid_granule_does_not_include_earlier_rows() {
    // The overcount twin: `event_time >= <mid-hour instant>` must NOT count
    // the 07:05 row. Matching rows: 07:30, 07:45, 08:15 → count 3, sum 1400.
    // Pre-fix: `event_hour >= '2026-06-10 07'` pulled in 07:05 →
    // count 4, sum 1500 (overcount).
    let h = build_fla93_hour_harness().await;
    fla93_assert_exact(&h, "event_time >= '2026-06-10 07:10:00'", 3, 1400).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla93_inclusive_upper_bound_mid_granule_does_not_include_later_rows() {
    // `event_time <= '07:30:00'` matches 06:30, 07:05, 07:30 → count 3,
    // sum 10+100+200 = 310.
    // Pre-fix: `event_hour <= '2026-06-10 07'` pulled in 07:45 →
    // count 4, sum 710 (overcount).
    let h = build_fla93_hour_harness().await;
    fla93_assert_exact(&h, "event_time <= '2026-06-10 07:30:00'", 3, 310).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla93_exclusive_upper_bound_mid_granule_does_not_drop_boundary_hour() {
    // `event_time < '07:30:00'` matches 06:30, 07:05 → count 2, sum 110.
    // Pre-fix: `event_hour < '2026-06-10 07'` dropped ALL of hour 07 →
    // count 1, sum 10 (undercount).
    let h = build_fla93_hour_harness().await;
    fla93_assert_exact(&h, "event_time < '2026-06-10 07:30:00'", 2, 110).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla93_exclusive_lower_bound_at_granule_start_is_still_exact() {
    // `event_time > '07:00:00'` (aligned but EXCLUSIVE) excludes only the
    // exact instant 07:00:00 — every hour-07 row after it must match:
    // 07:05, 07:30, 07:45, 08:15 → count 4, sum 1500.
    // Pre-fix: `event_hour > '2026-06-10 07'` dropped hour 07 entirely →
    // count 1, sum 800.
    let h = build_fla93_hour_harness().await;
    fla93_assert_exact(&h, "event_time > '2026-06-10 07:00:00'", 4, 1500).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla93_inclusive_upper_bound_at_granule_start_is_still_exact() {
    // `event_time <= '08:00:00'` (aligned but INCLUSIVE) includes the exact
    // instant 08:00:00 of hour 08 and nothing after: 06:30, 07:05, 07:30,
    // 07:45 → count 4, sum 710.
    // Pre-fix: `event_hour <= '2026-06-10 08'` pulled in 08:15 →
    // count 5, sum 1510.
    let h = build_fla93_hour_harness().await;
    fla93_assert_exact(&h, "event_time <= '2026-06-10 08:00:00'", 4, 710).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla93_aligned_window_remains_exact_and_uses_index() {
    // The dashboard window shape: inclusive-aligned lower + exclusive-aligned
    // upper is EXACTLY translatable — it must keep the star-tree fast path
    // and exact results. Matches hour 07: 07:05, 07:30, 07:45 → count 3,
    // sum 700.
    let h = build_fla93_hour_harness().await;
    let window = "event_time >= '2026-06-10 07:00:00' AND event_time < '2026-06-10 08:00:00'";

    h.assert_uses_index(&format!(
        "SELECT SUM(duration_ms) FROM events WHERE {window}"
    ))
    .await;
    fla93_assert_exact(&h, window, 3, 700).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla93_aligned_inclusive_lower_uses_index() {
    // Aligned inclusive lower bound alone must keep the star-tree path.
    let h = build_fla93_hour_harness().await;
    h.assert_uses_index(
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2026-06-10 07:00:00'",
    )
    .await;
    fla93_assert_exact(&h, "event_time >= '2026-06-10 07:00:00'", 4, 1500).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla93_misaligned_bound_routes_to_scan_fallback() {
    // Misaligned bounds cannot be answered exactly from pre-aggregated
    // star-tree nodes — the raw predicate must be kept and segments routed
    // to the scan path (NOT silently approximated via the index, and NOT
    // bailed out of SegmentQuery entirely, which would lose stats pruning).
    let h = build_fla93_hour_harness().await;
    h.assert_scan_fallback(
        "SELECT SUM(duration_ms) FROM events WHERE event_time > '2026-06-10 07:10:00'",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla93_misaligned_window_outside_all_segments_still_pruned() {
    // A misaligned window strictly outside every segment's [min, max] must
    // still hit the PRUNED fast path with zero segments: the raw
    // `event_time` predicate prunes via FLA-91's normalized column stats.
    let h = build_fla93_hour_harness().await;
    h.assert_pruned("SELECT SUM(duration_ms) FROM events WHERE event_time > '2027-01-01 00:23:45'")
        .await;
}

/// Mutable-segment rows in the FULL fla93 events schema (base + derived
/// `event_hour`), as the ingestion task appends post-transform batches.
const FLA93_MUTABLE_ROWS: &str = "\
event_time,event_type,user_id,duration_ms,event_hour
2026-06-10 09:05:00,click,7,32,2026-06-10 09
2026-06-10 09:40:00,view,8,64,2026-06-10 09
";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla93_misaligned_bound_filters_mutable_segment_rows_exactly() {
    // The live-window scenario: buffered (mutable segment) rows mid-hour
    // with a misaligned bound. `event_time > '09:10:00'` matches only the
    // 09:40 mutable row → count 1, sum 64. All immutable rows are earlier.
    // Pre-fix: `event_hour > '2026-06-10 09'` matched nothing → count 0.
    let h = OptimizationTestHarness::builder()
        .table("events", FLA93_EVENTS_CSV)
        .transform_configs(fla93_transform_configs())
        .star_tree_config(fla93_star_tree_config())
        .mutable_segment(FLA93_MUTABLE_ROWS)
        .build()
        .await;

    let count = fla90_scalar_i64(
        &h.execute_sql("SELECT COUNT(*) FROM events WHERE event_time > '2026-06-10 09:10:00'")
            .await,
    );
    assert_eq!(
        count, 1,
        "only the 09:40 mutable row matches `event_time > 09:10:00`"
    );

    let sum = fla90_scalar_i64(
        &h.execute_sql(
            "SELECT SUM(duration_ms) FROM events WHERE event_time > '2026-06-10 09:10:00'",
        )
        .await,
    );
    assert_eq!(sum, 64, "only the 09:40 mutable row (duration 64) matches");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla103_fanout_agg_snapshot_built_at_most_once_across_repeat_queries() {
    // FLA-103: the SegmentQueryExec fan-out path memoizes the mutable
    // segment's aggregation-shaped snapshot, keyed by the same generation
    // counter as the FLA-97 full-schema snapshot cache. Running the same
    // aggregation twice through a production-configured SessionContext must
    // build the fan-out snapshot at most once, with identical results.
    let h = OptimizationTestHarness::builder()
        .table("events", FLA93_EVENTS_CSV)
        .transform_configs(fla93_transform_configs())
        .star_tree_config(fla93_star_tree_config())
        .mutable_segment(FLA93_MUTABLE_ROWS)
        .build()
        .await;
    let seg = h
        .mutable_segment
        .as_ref()
        .expect("harness was built with a mutable segment");

    let sql =
        "SELECT event_type, COUNT(*) AS c FROM events GROUP BY event_type ORDER BY event_type";

    // The query must route through SegmentQuery — the fan-out path under test.
    let info = h.query_path(sql).await;
    assert_eq!(
        info.path,
        QueryPath::SegmentQuery,
        "query must route through the SegmentQuery fan-out: {info:?}"
    );

    let r1 = h.execute_sql(sql).await;
    let builds_after_first = seg.agg_snapshot_build_count();
    assert!(
        builds_after_first >= 1,
        "first execution must reach the mutable-segment fan-out snapshot \
         (0 builds means the query never hit the path under test)"
    );
    assert_eq!(
        builds_after_first, 1,
        "first execution must build the fan-out snapshot exactly once"
    );

    let r2 = h.execute_sql(sql).await;
    assert_eq!(
        seg.agg_snapshot_build_count(),
        builds_after_first,
        "second identical query must reuse the cached fan-out snapshot"
    );

    // Results must be identical content either way (cache hit vs build).
    let fmt = |batches: &[datafusion::arrow::record_batch::RecordBatch]| {
        datafusion::arrow::util::pretty::pretty_format_batches(batches)
            .expect("format batches")
            .to_string()
    };
    let formatted = fmt(&r1);
    assert_eq!(
        formatted,
        fmt(&r2),
        "cached snapshot must not change results"
    );
    // Ground truth: immutable (click ×3, view ×2) + mutable (click ×1, view ×1).
    let collapsed: String = formatted.chars().filter(|c| *c != ' ').collect();
    assert!(
        collapsed.contains("|click|4|") && collapsed.contains("|view|3|"),
        "expected click=4 and view=3 (immutable + mutable rows merged):\n{formatted}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla93_day_granularity_misaligned_bound_is_exact() {
    // DATE_FROM_TIMESTAMP has the same failure mode at day granularity: any
    // sub-day bound is misaligned. `event_time > '2026-05-26 12:00:00'`
    // matches 2026-05-27 08:00, 16:00 and 2026-05-28 12:00, 20:00 from
    // EVENTS_CSV → count 4, sum 500+600+700+800 = 2600.
    // Pre-fix: `event_date > '2026-05-26'` happens to give the same rows
    // ONLY because no row falls between 12:00 and midnight on the 26th —
    // so use a bound that bites: `> '2026-05-27 10:00:00'` matches
    // 2026-05-27 16:00 and both 05-28 rows → count 3, sum 600+700+800=2100.
    // Pre-fix: `event_date > '2026-05-27'` dropped the 16:00 row →
    // count 2, sum 1500 (undercount).
    let h = build_events_harness().await;
    let count = fla90_scalar_i64(
        &h.execute_sql("SELECT COUNT(*) FROM events WHERE event_time > '2026-05-27 10:00:00'")
            .await,
    );
    assert_eq!(count, 3, "rows at 05-27 16:00, 05-28 12:00, 05-28 20:00");

    let sum = fla90_scalar_i64(
        &h.execute_sql(
            "SELECT SUM(duration_ms) FROM events WHERE event_time > '2026-05-27 10:00:00'",
        )
        .await,
    );
    assert_eq!(sum, 2100, "600 + 700 + 800");
}

// ---------------------------------------------------------------------------
// Tests: FLA-81 — range index query path assertion tests
// ---------------------------------------------------------------------------

const RANGE_INDEX_CSV: &str = "\
tenant_id,event_type,value
acme,click,100
acme,view,200
acme,click,300
globex,view,400
globex,purchase,500
initech,click,600
";

/// Build a harness with range index on `value` but NO star-tree config.
async fn build_range_index_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("ri", RANGE_INDEX_CSV)
        .range_index_columns(vec!["value".to_owned()])
        .build()
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn range_index_count_star_with_range_filter_uses_inverted_count_path() {
    let h = build_range_index_harness().await;

    // Filtered COUNT(*) WHERE value >= 300 should use the INVERTED_COUNT
    // path because: no star-tree config, range index covers the predicate
    // column, and the query shape is SELECT COUNT(*) WHERE col >= val.
    // The range index filter supports can_optimize_count().
    let sql = "SELECT COUNT(*) FROM ri WHERE value >= 300";
    h.assert_inverted_count(sql).await;

    // Also verify the result is correct: values >= 300 are 300, 400, 500, 600 → 4 rows.
    let batches = h.execute_sql(sql).await;
    assert_eq!(batches.len(), 1, "should produce one batch");
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("COUNT(*) should be Int64")
        .value(0);
    assert_eq!(
        count, 4,
        "COUNT(*) WHERE value >= 300 should be 4, got {count}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn range_index_count_star_with_upper_bound_uses_inverted_count_path() {
    let h = build_range_index_harness().await;

    let sql = "SELECT COUNT(*) FROM ri WHERE value <= 200";
    h.assert_inverted_count(sql).await;

    let batches = h.execute_sql(sql).await;
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("COUNT(*) should be Int64")
        .value(0);
    assert_eq!(
        count, 2,
        "COUNT(*) WHERE value <= 200 should be 2, got {count}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn range_index_count_star_with_between_uses_inverted_count_path() {
    let h = build_range_index_harness().await;

    let sql = "SELECT COUNT(*) FROM ri WHERE value >= 200 AND value <= 400";
    h.assert_inverted_count(sql).await;

    let batches = h.execute_sql(sql).await;
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("COUNT(*) should be Int64")
        .value(0);
    assert_eq!(
        count, 3,
        "COUNT(*) WHERE value BETWEEN 200 AND 400 should be 3, got {count}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn range_index_with_equality_filter_composes_both_indexes() {
    // Build a harness with BOTH inverted index on tenant_id AND range index on value.
    let h = OptimizationTestHarness::builder()
        .table("ri", RANGE_INDEX_CSV)
        .inverted_index_columns(vec!["tenant_id".to_owned()])
        .range_index_columns(vec!["value".to_owned()])
        .build()
        .await;

    // Filtered COUNT(*) WHERE tenant_id = 'acme' AND value >= 200 should use
    // the INVERTED_COUNT path because both inverted index (equality) and range
    // index (range) filters are composed via AND.
    let sql = "SELECT COUNT(*) FROM ri WHERE tenant_id = 'acme' AND value >= 200";
    h.assert_inverted_count(sql).await;

    // Verify correct result: acme rows with value >= 200 are 200 and 300 → 2 rows.
    let batches = h.execute_sql(sql).await;
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .expect("COUNT(*) should be Int64")
        .value(0);
    assert_eq!(
        count, 2,
        "COUNT(*) WHERE tenant_id='acme' AND value >= 200 should be 2, got {count}"
    );
}

// ---------------------------------------------------------------------------
// Tests: FLA-106 — per-segment vacuous-predicate elision for misaligned
// timestamp ranges
// ---------------------------------------------------------------------------
//
// A raw (misaligned) `event_time` range bound keeps the raw predicate
// (FLA-93) and used to disqualify EVERY segment from the star-tree. With
// elision, a segment whose column stats PROVE every row satisfies the bound
// (e.g. seg.min >= T for `>= T`) drops that bound for itself and serves the
// query from the star-tree; only boundary segments raw-scan.
//
// Ground truth for every test is hand-computed from the three segment CSVs
// below — NOT derived from the path under test. Timestamps carry explicit
// milliseconds so the boundary matrix can probe exact-ms inclusivity:
// SEG1.max == 2026-06-02 11:59:59.999 and SEG2.min == 2026-06-02 12:00:00.000
// are 1 ms apart.

/// Segment 1: 2026-06-01 00:10:00.000 → 2026-06-02 11:59:59.999.
/// durations 10, 20, 40 (sum 70). Users u1, u2, u3.
const FLA106_SEG1_CSV: &str = "\
event_time,event_type,user_id,duration_ms
2026-06-01 00:10:00.000,click,u1,10
2026-06-01 09:00:00.500,view,u2,20
2026-06-02 11:59:59.999,click,u3,40
";

/// Segment 2: 2026-06-02 12:00:00.000 → 2026-06-02 23:00:00.000.
/// durations 80, 160, 320 (sum 560). Users u3, u4, u5 (u3 also in SEG1).
const FLA106_SEG2_CSV: &str = "\
event_time,event_type,user_id,duration_ms
2026-06-02 12:00:00.000,view,u3,80
2026-06-02 15:30:00.250,click,u4,160
2026-06-02 23:00:00.000,view,u5,320
";

/// Segment 3: 2026-06-03 01:00:00.000 → 2026-06-03 21:00:00.000.
/// durations 640, 1280, 2560 (sum 4480). Users u1, u6, u7.
const FLA106_SEG3_CSV: &str = "\
event_time,event_type,user_id,duration_ms
2026-06-03 01:00:00.000,click,u1,640
2026-06-03 08:45:10.123,view,u6,1280
2026-06-03 21:00:00.000,click,u7,2560
";

/// Mutable-segment rows (FULL schema: base + derived `event_date`), the
/// most recent data. durations 5120, 10240. Users u1 (repeat), u8.
const FLA106_MUTABLE_ROWS: &str = "\
event_time,event_type,user_id,duration_ms,event_date
2026-06-03 22:00:00.000,click,u1,5120,2026-06-03
2026-06-03 22:30:00.500,view,u8,10240,2026-06-03
";

fn fla106_transform_configs() -> Vec<TransformConfig> {
    vec![TransformConfig::legacy(
        "event_time",
        "event_date",
        TransformFunction::DateFromTimestamp,
    )]
}

fn fla106_star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec!["event_date".to_owned(), "event_type".to_owned()],
        metric_aggregations: vec![
            MetricAggregation {
                column: "duration_ms".to_owned(),
                functions: vec![
                    AggregationFunction::Sum,
                    AggregationFunction::Count,
                    AggregationFunction::Min,
                    AggregationFunction::Max,
                ],
            },
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
            MetricAggregation {
                column: "user_id".to_owned(),
                functions: vec![AggregationFunction::DistinctCountHll],
            },
        ],
        max_leaf_records: 2,
    }
}

/// Three immutable segments with disjoint `event_time` ranges, day-granule
/// transform, star-tree on every segment.
async fn build_fla106_harness() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("events", FLA106_SEG1_CSV)
        .extra_segment(FLA106_SEG2_CSV)
        .extra_segment(FLA106_SEG3_CSV)
        .transform_configs(fla106_transform_configs())
        .star_tree_config(fla106_star_tree_config())
        .build()
        .await
}

/// Same harness plus a live mutable segment with in-window rows.
async fn build_fla106_harness_with_mutable() -> OptimizationTestHarness {
    OptimizationTestHarness::builder()
        .table("events", FLA106_SEG1_CSV)
        .extra_segment(FLA106_SEG2_CSV)
        .extra_segment(FLA106_SEG3_CSV)
        .transform_configs(fla106_transform_configs())
        .star_tree_config(fla106_star_tree_config())
        .mutable_segment(FLA106_MUTABLE_ROWS)
        .build()
        .await
}

/// `COUNT(*)` and `SUM(duration_ms)` for the WHERE clause, asserted exactly
/// against hand-computed ground truth. COUNT is the sharp tool: it detects
/// any per-segment drop/double-count with zero tolerance.
async fn fla106_assert_exact(
    h: &OptimizationTestHarness,
    where_clause: &str,
    expected_count: i64,
    expected_sum: i64,
) {
    let count = fla90_scalar_i64(
        &h.execute_sql(&format!("SELECT COUNT(*) FROM events WHERE {where_clause}"))
            .await,
    );
    assert_eq!(
        count, expected_count,
        "COUNT(*) wrong for `{where_clause}`: expected {expected_count}, got {count}"
    );
    let sum = fla90_scalar_i64(
        &h.execute_sql(&format!(
            "SELECT SUM(duration_ms) FROM events WHERE {where_clause}"
        ))
        .await,
    );
    assert_eq!(
        sum, expected_sum,
        "SUM(duration_ms) wrong for `{where_clause}`: expected {expected_sum}, got {sum}"
    );
}

/// THE feature's existence proof: a misaligned `event_time >=` bound landing
/// inside segment 1 must route segment 1 to the scan path and segments 2+3
/// (whose stats prove the bound vacuous) to the star-tree — PARTIAL path.
/// Pre-FLA-106 this query was `FULL_SCAN` with 0 segments indexed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_misaligned_lower_bound_elides_interior_segments() {
    let h = build_fla106_harness().await;
    let sql = "SELECT SUM(duration_ms) FROM events \
               WHERE event_time >= '2026-06-01 09:00:00.500'";

    let info = h.query_path(sql).await;
    assert_eq!(
        info.path,
        QueryPath::SegmentQuery,
        "expected SegmentQuery path: {info:?}"
    );
    assert_eq!(
        info.indexed_segments, 2,
        "segments 2 and 3 must elide the vacuous bound and use the star-tree: {info:?}"
    );
    assert_eq!(
        info.scan_segments, 1,
        "only boundary segment 1 may scan: {info:?}"
    );

    // Boundary inclusivity: the row AT the bound (09:00:00.500, inclusive)
    // counts; 00:10:00.000 does not. seg1 contributes 2 rows (20+40),
    // seg2+seg3 contribute all 6 rows (560+4480).
    fla106_assert_exact(&h, "event_time >= '2026-06-01 09:00:00.500'", 8, 5100).await;
}

/// Inclusive lower bound exactly AT a segment minimum: `>= SEG2.min` is
/// vacuous for segment 2 (the row at the bound satisfies `>=`), segment 1
/// (max == T − 1 ms) is stats-pruned → fully indexed path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_inclusive_lower_at_segment_min_elides() {
    let h = build_fla106_harness().await;
    h.assert_uses_index(
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2026-06-02 12:00:00'",
    )
    .await;
    // seg2 (3 rows, 560) + seg3 (3 rows, 4480); the 12:00:00.000 row counts.
    fla106_assert_exact(&h, "event_time >= '2026-06-02 12:00:00'", 6, 5040).await;
}

/// Exclusive lower bound exactly AT a segment minimum: `> SEG2.min` is NOT
/// vacuous for segment 2 (its row at exactly T fails `>`), so segment 2 must
/// scan while segment 3 elides → PARTIAL. An elision that confused `>` with
/// `>=` would index segment 2 and overcount by the row at T.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_exclusive_lower_at_segment_min_does_not_elide_boundary() {
    let h = build_fla106_harness().await;
    let sql = "SELECT SUM(duration_ms) FROM events WHERE event_time > '2026-06-02 12:00:00'";

    let info = h.query_path(sql).await;
    assert_eq!(info.path, QueryPath::SegmentQuery, "{info:?}");
    assert_eq!(
        info.indexed_segments, 1,
        "only segment 3 is provably vacuous under `>`: {info:?}"
    );
    assert_eq!(
        info.scan_segments, 1,
        "segment 2 must scan (row at exactly T fails `>`): {info:?}"
    );

    // seg1 pruned; seg2 scan keeps 160+320 (NOT the row at T); seg3 4480.
    fla106_assert_exact(&h, "event_time > '2026-06-02 12:00:00'", 5, 4960).await;
}

/// Exclusive lower bound 1 ms BELOW a segment minimum: `> (SEG2.min − 1ms)`
/// IS vacuous for segment 2 (min > T-1ms strictly) → fully indexed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_exclusive_lower_one_ms_below_segment_min_elides() {
    let h = build_fla106_harness().await;
    h.assert_uses_index(
        "SELECT SUM(duration_ms) FROM events WHERE event_time > '2026-06-02 11:59:59.999'",
    )
    .await;
    fla106_assert_exact(&h, "event_time > '2026-06-02 11:59:59.999'", 6, 5040).await;
}

/// Inclusive upper bound exactly AT a segment maximum: `<= SEG1.max` is
/// vacuous for segment 1; segments 2+3 are stats-pruned → fully indexed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_inclusive_upper_at_segment_max_elides() {
    let h = build_fla106_harness().await;
    h.assert_uses_index(
        "SELECT SUM(duration_ms) FROM events WHERE event_time <= '2026-06-02 11:59:59.999'",
    )
    .await;
    fla106_assert_exact(&h, "event_time <= '2026-06-02 11:59:59.999'", 3, 70).await;
}

/// Exclusive upper bound exactly AT a segment maximum: `< SEG2.max` is NOT
/// vacuous for segment 2 (its row at exactly U fails `<`) → segment 2
/// scans, segment 1 elides (max < U), segment 3 pruned → PARTIAL.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_exclusive_upper_at_segment_max_does_not_elide_boundary() {
    let h = build_fla106_harness().await;
    let sql = "SELECT SUM(duration_ms) FROM events WHERE event_time < '2026-06-02 23:00:00'";

    let info = h.query_path(sql).await;
    assert_eq!(info.path, QueryPath::SegmentQuery, "{info:?}");
    assert_eq!(
        info.indexed_segments, 1,
        "segment 1 is provably vacuous under `<`: {info:?}"
    );
    assert_eq!(
        info.scan_segments, 1,
        "segment 2 must scan (row at exactly U fails `<`): {info:?}"
    );

    // seg1 all (70) + seg2 rows strictly before 23:00 (80+160).
    fla106_assert_exact(&h, "event_time < '2026-06-02 23:00:00'", 5, 310).await;
}

/// Inclusive upper bound exactly AT a segment maximum: `<= SEG2.max` IS
/// vacuous for segment 2 → segments 1+2 indexed, segment 3 pruned.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_inclusive_upper_at_interior_segment_max_elides() {
    let h = build_fla106_harness().await;
    h.assert_uses_index(
        "SELECT SUM(duration_ms) FROM events WHERE event_time <= '2026-06-02 23:00:00'",
    )
    .await;
    fla106_assert_exact(&h, "event_time <= '2026-06-02 23:00:00'", 6, 630).await;
}

/// Exclusive upper bound exactly at SEG2.min: segment 1 elides (max < U),
/// segment 2 is pruned (no row strictly before its own minimum) → indexed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_exclusive_upper_at_next_segment_min_elides_earlier_segment() {
    let h = build_fla106_harness().await;
    h.assert_uses_index(
        "SELECT SUM(duration_ms) FROM events WHERE event_time < '2026-06-02 12:00:00'",
    )
    .await;
    fla106_assert_exact(&h, "event_time < '2026-06-02 12:00:00'", 3, 70).await;
}

/// BETWEEN with BOTH bounds misaligned, spanning all three segments: the
/// interior segment (both bounds vacuous) is indexed; both boundary
/// segments scan. The upper boundary probes ms inclusivity: the row at
/// 08:45:10.123 is 1 ms past the bound and must be excluded.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_between_both_bounds_misaligned_indexes_interior_segment() {
    let h = build_fla106_harness().await;
    let window = "event_time >= '2026-06-01 09:00:00.500' \
                  AND event_time <= '2026-06-03 08:45:10.122'";
    let sql = format!("SELECT SUM(duration_ms) FROM events WHERE {window}");

    let info = h.query_path(&sql).await;
    assert_eq!(info.path, QueryPath::SegmentQuery, "{info:?}");
    assert_eq!(
        info.indexed_segments, 1,
        "interior segment 2 must elide the whole BETWEEN: {info:?}"
    );
    assert_eq!(
        info.scan_segments, 2,
        "boundary segments 1 and 3 must scan: {info:?}"
    );

    // seg1: rows at 09:00:00.500, 11:59:59.999 (20+40); seg2: all (560);
    // seg3: only 01:00:00.000 (640) — 08:45:10.123 is 1 ms past the bound.
    fla106_assert_exact(&h, window, 6, 1260).await;
}

/// Aligned (midnight) bound regression guard: still translated to the
/// `event_date` dimension by the optimizer — index path, exact results.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_aligned_midnight_bound_still_translates_and_uses_index() {
    let h = build_fla106_harness().await;
    h.assert_uses_index(
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2026-06-02 00:00:00'",
    )
    .await;
    // event_date >= '2026-06-02': seg1's 11:59:59.999 row + seg2 + seg3.
    fla106_assert_exact(&h, "event_time >= '2026-06-02 00:00:00'", 7, 5080).await;
}

/// Misaligned bound after every segment maximum: stats pruning (FLA-91)
/// must still answer via the PRUNED fast path — elision must not regress it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_bound_after_all_maxima_still_pruned() {
    let h = build_fla106_harness().await;
    h.assert_pruned(
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2026-06-04 07:08:09'",
    )
    .await;
}

/// Misaligned bound before every segment minimum: vacuous everywhere →
/// every immutable segment elides and uses the star-tree.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_bound_before_all_minima_fully_elides() {
    let h = build_fla106_harness().await;
    h.assert_uses_index(
        "SELECT SUM(duration_ms) FROM events WHERE event_time >= '2026-05-31 18:30:00'",
    )
    .await;
    fla106_assert_exact(&h, "event_time >= '2026-05-31 18:30:00'", 9, 5110).await;
}

/// All five aggregate functions through MIXED paths (boundary scan + elided
/// star-tree + mutable scan), each asserted exactly against hand-computed
/// ground truth (HLL against the exact distinct count; at cardinality 8
/// with log2m=8 linear counting the estimate must land within ±1).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_all_aggregates_exact_across_mixed_paths_with_mutable() {
    use datafusion::arrow::array::Int64Array;

    let h = build_fla106_harness_with_mutable().await;
    h.ctx
        .register_udaf(rust_olap::udaf::distinctcounthll_udaf_owned());

    let window = "event_time >= '2026-06-01 09:00:00.500'";
    let sql = format!(
        "SELECT COUNT(*), SUM(duration_ms), MIN(duration_ms), MAX(duration_ms), \
         DISTINCTCOUNTHLL(user_id) FROM events WHERE {window}"
    );

    // Path: seg1 scans (boundary), seg2+seg3 elide (star-tree), the mutable
    // segment always scans → PARTIAL with exactly 2 indexed / 2 scanning.
    let info = h.query_path(&sql).await;
    assert_eq!(info.path, QueryPath::SegmentQuery, "{info:?}");
    assert_eq!(info.indexed_segments, 2, "{info:?}");
    assert_eq!(
        info.scan_segments, 2,
        "boundary segment 1 + mutable segment must scan: {info:?}"
    );

    let batches = h.execute_sql(&sql).await;
    let batch = batches.iter().find(|b| b.num_rows() > 0).expect("result");
    let col_i64 = |i: usize| -> i64 {
        batch
            .column(i)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap_or_else(|| panic!("column {i} should be Int64"))
            .value(0)
    };

    // Mutable rows are included EXACTLY once: COUNT 10 (2 seg1 + 3 seg2 +
    // 3 seg3 + 2 mutable); 8 would mean dropped, 12 double-counted.
    assert_eq!(col_i64(0), 10, "COUNT(*) across mixed paths");
    assert_eq!(col_i64(1), 20_460, "SUM = 60 + 560 + 4480 + 15360");
    assert_eq!(col_i64(2), 20, "MIN is the boundary-scan row at the bound");
    assert_eq!(col_i64(3), 10_240, "MAX comes from the mutable segment");

    // Exact distinct users in-window: u1..u8 = 8 (u1 and u3 straddle paths).
    let exact = fla90_scalar_i64(
        &h.execute_sql(&format!(
            "SELECT COUNT(DISTINCT user_id) FROM events WHERE {window}"
        ))
        .await,
    );
    assert_eq!(exact, 8, "ground-truth distinct users");
    let hll = col_i64(4);
    assert!(
        (hll - exact).abs() <= 1,
        "DISTINCTCOUNTHLL={hll} diverged from COUNT(DISTINCT)={exact} — \
         cross-path sketch merge is broken"
    );
}

/// Grouped HLL across mixed paths: the 06-02 group receives partial results
/// from BOTH the boundary scan (seg1's 11:59:59.999 row) and an elided
/// star-tree segment (seg2) — sketches must union per group, not
/// double-count; the 06-03 group merges star-tree + mutable rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_grouped_hll_matches_exact_across_mixed_paths() {
    use datafusion::arrow::array::{Int64Array, StringArray};
    use std::collections::HashMap;

    let h = build_fla106_harness_with_mutable().await;
    h.ctx
        .register_udaf(rust_olap::udaf::distinctcounthll_udaf_owned());

    let window = "event_time >= '2026-06-01 09:00:00.500'";
    let hll_sql = format!(
        "SELECT event_date, DISTINCTCOUNTHLL(user_id) AS d FROM events \
         WHERE {window} GROUP BY event_date"
    );
    let exact_sql = format!(
        "SELECT event_date, COUNT(DISTINCT user_id) AS d FROM events \
         WHERE {window} GROUP BY event_date"
    );

    let info = h.query_path(&hll_sql).await;
    assert_eq!(info.path, QueryPath::SegmentQuery, "{info:?}");
    assert!(
        info.indexed_segments == 2 && info.scan_segments == 2,
        "expected 2 elided + 2 scanning segments: {info:?}"
    );

    let collect_map = |batches: Vec<datafusion::arrow::record_batch::RecordBatch>| {
        let mut m: HashMap<String, i64> = HashMap::new();
        for b in &batches {
            let dates = b
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("event_date Utf8");
            let vals = b
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("count Int64");
            for r in 0..b.num_rows() {
                m.insert(dates.value(r).to_owned(), vals.value(r));
            }
        }
        m
    };

    let hll = collect_map(h.execute_sql(&hll_sql).await);
    let exact = collect_map(h.execute_sql(&exact_sql).await);

    // Hand-computed: 06-01 {u2}=1; 06-02 {u3,u4,u5}=3 (u3 arrives via BOTH
    // the seg1 scan and the elided seg2 star-tree — union, not 4);
    // 06-03 {u1,u6,u7} ∪ mutable {u1,u8} = 4.
    let expected: HashMap<String, i64> = HashMap::from([
        ("2026-06-01".to_owned(), 1),
        ("2026-06-02".to_owned(), 3),
        ("2026-06-03".to_owned(), 4),
    ]);
    assert_eq!(exact, expected, "COUNT(DISTINCT) ground truth mismatch");
    assert_eq!(
        hll.keys().collect::<std::collections::HashSet<_>>(),
        exact.keys().collect::<std::collections::HashSet<_>>(),
        "HLL and exact must produce the same date groups"
    );
    for (date, &exact_v) in &exact {
        let hll_v = hll[date];
        assert!(
            (hll_v - exact_v).abs() <= 1,
            "DISTINCTCOUNTHLL({date})={hll_v} diverged from exact {exact_v}"
        );
    }
}

/// Mutable-segment union sanity at the elision boundary: a misaligned bound
/// inside the mutable window keeps every immutable segment pruned and
/// filters mutable rows exactly (neither dropped nor double-counted).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla106_misaligned_bound_inside_mutable_window_exact() {
    let h = build_fla106_harness_with_mutable().await;
    // Only the 22:30:00.500 mutable row is past the bound; the 22:00:00.000
    // row and every immutable row are before it.
    fla106_assert_exact(&h, "event_time > '2026-06-03 22:00:00'", 1, 10_240).await;
    // And at the exact mutable row timestamp, inclusive keeps it.
    fla106_assert_exact(&h, "event_time >= '2026-06-03 22:30:00.500'", 1, 10_240).await;
}

// FLA-189: these fixtures must enter ManagedQuery's admission schema. Direct
// SessionContext queries never encounter the mutable-provider optimizer guard.
const FLA189_SEALED: &str = "event_hour,event_type,duration_ms,session\n2026-10-29 13,click,10,a\n2026-10-29 14,view,20,b\n2026-10-29 15,click,30,a\n";
const FLA189_SECOND: &str = "event_hour,event_type,duration_ms,session\n2026-10-29 13,view,40,b\n2026-10-29 14,click,50,c\n";
const FLA189_HOT: &str = "event_hour,event_type,duration_ms,session\n2026-10-29 13,click,60,a\n2026-10-29 14,view,70,d\n";

async fn fla189_harness(hot: &str, managed: bool, partial: bool) -> OptimizationTestHarness {
    let mut builder = OptimizationTestHarness::builder()
        .table("events", FLA189_SEALED)
        .extra_segment(FLA189_SECOND)
        .mutable_segment(hot)
        .star_tree_config(StarTreeConfig {
            dimensions_split_order: vec!["event_hour".into(), "event_type".into()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "*".into(),
                    functions: vec![AggregationFunction::Count],
                },
                MetricAggregation {
                    column: "duration_ms".into(),
                    functions: vec![
                        AggregationFunction::Sum,
                        AggregationFunction::Min,
                        AggregationFunction::Max,
                    ],
                },
                MetricAggregation {
                    column: "session".into(),
                    functions: vec![AggregationFunction::DistinctCountHll],
                },
            ],
            max_leaf_records: 1,
        });
    if managed {
        builder = builder.managed();
    }
    if partial {
        builder = builder.skip_index_on_second_segment();
    }
    let harness = builder.build().await;
    harness
        .ctx
        .register_udaf(rust_olap::udaf::distinctcounthll_udaf_owned());
    harness
}

fn fla189_rows(batches: &[datafusion::arrow::record_batch::RecordBatch]) -> Vec<Vec<String>> {
    batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(move |row| {
                batch
                    .columns()
                    .iter()
                    .map(|column| {
                        datafusion::arrow::util::display::array_value_to_string(
                            column.as_ref(),
                            row,
                        )
                        .unwrap()
                    })
                    .collect()
            })
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla189_managed_indexed_sealed_and_hot_count_order_limit() {
    fla189_count_order_limit(FLA189_HOT).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla189_managed_indexed_sealed_and_empty_hot_count_order_limit() {
    fla189_count_order_limit("").await;
}

async fn fla189_count_order_limit(hot: &str) {
    for managed in [false, true] {
        let h = fla189_harness(hot, managed, false).await;
        let sql = "SELECT event_hour AS time_bucket,event_type,COUNT(*) AS value FROM events WHERE event_hour >= '2026-10-29 13' GROUP BY time_bucket,event_type ORDER BY time_bucket ASC,event_type ASC LIMIT 480";
        let started = std::time::Instant::now();
        let info = h.query_path(sql).await;
        let plan_elapsed = started.elapsed();
        let result = h.execute_sql(sql).await;
        println!(
            "FLA189 frozen fixture managed={managed} hot_rows={} plan_us={} total_us={} path={info:?} result={:?}",
            if hot.is_empty() { 0 } else { 2 },
            plan_elapsed.as_micros(),
            started.elapsed().as_micros(),
            fla189_rows(&result)
        );
        assert_eq!(
            info.path,
            QueryPath::SegmentQuery,
            "managed={managed}, empty_hot={}: {info:?}",
            hot.is_empty()
        );
        assert_eq!(
            info.indexed_segments, 2,
            "both sealed files must contribute through their indexes: {info:?}"
        );
        let first = if hot.is_empty() { "1" } else { "2" };
        assert_eq!(
            fla189_rows(&result),
            vec![
                vec!["2026-10-29 13", "click", first],
                vec!["2026-10-29 13", "view", "1"],
                vec!["2026-10-29 14", "click", "1"],
                vec!["2026-10-29 14", "view", first],
                vec!["2026-10-29 15", "click", "1"],
            ]
        );
        let count = "SELECT COUNT(*) AS value FROM events WHERE event_hour >= '2026-10-29 13'";
        assert!(h.query_path(count).await.indexed_segments >= 2);
        assert_eq!(
            fla90_scalar_i64(&h.execute_sql(count).await),
            if hot.is_empty() { 5 } else { 7 }
        );
        assert_eq!(
            fla90_scalar_i64(
                &h.execute_sql("SELECT COUNT(*) FROM events WHERE event_hour >= '2026-10-30 00'")
                    .await
            ),
            0
        );
        assert_eq!(fla189_rows(&h.execute_sql("SELECT event_type,COUNT(*) FROM events WHERE event_hour >= '2026-10-29 14' GROUP BY event_type ORDER BY COUNT(*) DESC,event_type LIMIT 1").await), vec![vec!["click", "2"]]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla189_managed_mixed_index_aggregates_and_hll() {
    let h = fla189_harness(FLA189_HOT, true, true).await;
    let sql = "SELECT SUM(duration_ms),MIN(duration_ms),MAX(duration_ms),COUNT(*) FROM events WHERE event_hour >= '2026-10-29 13'";
    h.assert_partial_index(sql).await;
    assert_eq!(
        fla189_rows(&h.execute_sql(sql).await),
        vec![vec!["280", "10", "70", "7"]]
    );
    let hll = "SELECT DISTINCTCOUNTHLL(session) FROM events WHERE event_hour >= '2026-10-29 13'";
    h.assert_partial_index(hll).await;
    assert_eq!(
        fla90_scalar_i64(&h.execute_sql(hll).await),
        4,
        "overlapping session a/b across sealed and hot must merge sketches, never sum estimates"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla189_managed_snapshot_aliases_append_and_expiry() {
    use rust_olap::managed_query::ManagedQuery;
    let h = fla189_harness(FLA189_HOT, true, false).await;
    let query = ManagedQuery::begin(&h.ctx, None).await.unwrap();
    let sql = "SELECT event_type,COUNT(*) FROM events GROUP BY event_type ORDER BY event_type";
    // Binding a table captures the selected view before any later append.
    let df = query.sql(sql).await.unwrap();
    let segment = h.mutable_segment.as_ref().unwrap();
    let appended = batch_from_csv(
        &segment.snapshot().unwrap()[0].schema(),
        "event_hour,event_type,duration_ms,session\n2026-10-29 13,click,999,new\n",
    );
    segment.append(appended, 1).unwrap();
    let plan = query.plan(df).await.unwrap();
    assert_eq!(extract_query_path(&plan).indexed_segments, 2);
    let batches = datafusion::physical_plan::collect(plan, query.ctx.task_ctx())
        .await
        .unwrap();
    assert_eq!(
        fla189_rows(&batches),
        vec![vec!["click", "4"], vec!["view", "3"]]
    );
    let aliases = "SELECT (SELECT COUNT(*) FROM events a WHERE a.event_hour >= '2026-10-29 13') AS a,(SELECT COUNT(*) FROM events b WHERE b.event_hour >= '2026-10-29 13') AS b";
    assert_eq!(
        fla189_rows(&query.collect(aliases).await.unwrap()),
        vec![vec!["7", "7"]]
    );
    assert_eq!(
        fla90_scalar_i64(&h.execute_sql("SELECT COUNT(*) FROM events").await),
        8
    );
    query.lifetime.cancel();
    fla189_assert_lifetime_error(
        query.collect(sql).await.unwrap_err(),
        rust_olap::read_lifetime::ReadLifetimeError::Cancelled,
    );
    let expired = ManagedQuery::begin(&h.ctx, Some(std::time::Duration::from_secs(1)))
        .await
        .unwrap();
    let df = expired.sql(sql).await.unwrap();
    let plan = df.create_physical_plan().await.unwrap();
    assert_eq!(extract_query_path(&plan).indexed_segments, 2);
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    fla189_assert_lifetime_error(
        datafusion::physical_plan::collect(Arc::clone(&plan), h.ctx.task_ctx())
            .await
            .unwrap_err()
            .into(),
        rust_olap::read_lifetime::ReadLifetimeError::DeadlineExceeded,
    );
    fla189_assert_lifetime_error(
        datafusion::physical_plan::collect(plan, expired.ctx.task_ctx())
            .await
            .unwrap_err()
            .into(),
        rust_olap::read_lifetime::ReadLifetimeError::DeadlineExceeded,
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla189_http_managed_streaming_uses_sealed_indexes() {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;
    for hot in ["", FLA189_HOT] {
        let h = fla189_harness(hot, true, false).await;
        let state = http_api::AppState {
            ctx: h.ctx.clone(),
            catalog: Arc::clone(&h.catalog),
            start_time: std::time::Instant::now(),
            ingestion_health: Arc::new(RwLock::new(std::collections::HashMap::new())),
            task_health: Arc::new(RwLock::new(std::collections::HashMap::new())),
            recovery: rust_olap::health::new_recovery_registry(),
            query_timeout: std::time::Duration::from_secs(30),
            metrics_handle: None,
        };
        let sql = "SELECT event_hour AS time_bucket,event_type,COUNT(*) AS value FROM events WHERE event_hour >= '2026-10-29 13' GROUP BY time_bucket,event_type ORDER BY time_bucket ASC,event_type ASC LIMIT 480";
        let response = http_api::create_router(state)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/query/sql")
                    .header("content-type", "application/json")
                    .header("X-Include-Stats", "true")
                    .body(Body::from(serde_json::json!({"sql": sql}).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let response: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            response["query_stats"]["segments_indexed"], 2,
            "HTTP must report actual sealed index contribution: {response}"
        );
        let first = if hot.is_empty() { 1 } else { 2 };
        assert_eq!(
            response["result_table"]["rows"],
            serde_json::json!([
                ["2026-10-29 13", "click", first],
                ["2026-10-29 13", "view", 1],
                ["2026-10-29 14", "click", 1],
                ["2026-10-29 14", "view", first],
                ["2026-10-29 15", "click", 1]
            ])
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla189_managed_captured_hot_survives_indexed_flush_publication() {
    let h = fla189_harness(FLA189_HOT, true, false).await;
    let query = rust_olap::managed_query::ManagedQuery::begin(&h.ctx, None)
        .await
        .unwrap();
    let sql = "SELECT event_type,COUNT(*) FROM events WHERE event_hour >= '2026-10-29 13' GROUP BY event_type ORDER BY event_type";
    let df = query.sql(sql).await.unwrap();
    let source = h.mutable_segment.as_ref().unwrap();
    let provider = h.mutable_provider.as_ref().unwrap();
    let (captured, offset) = source.freeze_capture().unwrap();
    let schema = captured.to_vec()[0].schema();
    let config = h
        .catalog
        .read()
        .unwrap()
        .get_table("events")
        .unwrap()
        .star_tree_config()
        .cloned();
    let metadata = rust_olap::ingestion::flush::flush_batches(
        captured.to_vec(),
        "events",
        &h._tmp.path().join("data"),
        schema,
        config.as_ref(),
        None,
        None,
        None,
        None,
        None,
        0,
        offset,
        None,
    )
    .await
    .unwrap()
    .unwrap();
    {
        let _publication = provider.publication_fence().lock().unwrap();
        provider.stage_flush_unfenced(source, &metadata.id).unwrap();
        let mut catalog = h.catalog.write().unwrap();
        catalog.add_segment("events", metadata).unwrap();
        catalog.save().unwrap();
    }
    provider
        .finish_flush(&h.catalog, "events", source, || Ok(()))
        .unwrap();
    assert_eq!(source.num_rows(), 0);
    let plan = query.plan(df).await.unwrap();
    assert_eq!(
        extract_query_path(&plan).indexed_segments,
        2,
        "old admission retains original sealed membership"
    );
    let result = datafusion::physical_plan::collect(plan, query.ctx.task_ctx())
        .await
        .unwrap();
    assert_eq!(
        fla189_rows(&result),
        vec![vec!["click", "4"], vec!["view", "3"]]
    );
    let new_info = h.query_path(sql).await;
    assert_eq!(
        new_info.indexed_segments, 3,
        "fresh admission includes newly sealed index"
    );
    assert_eq!(
        fla189_rows(&h.execute_sql(sql).await),
        vec![vec!["click", "4"], vec!["view", "3"]],
        "publication must transfer hot ownership exactly once"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla189_managed_nullable_count_and_mutable_invalidation() {
    let mut builder = OptimizationTestHarness::builder()
        .managed()
        .table("t", "country,device,browser,page_url,duration_ms\nUS,mobile,Chrome,/a,10\nUS,mobile,Chrome,/b,\n")
        .star_tree_config(clickstream_star_tree_config())
        .mutable_segment("country,device,browser,page_url,duration_ms\nUS,mobile,Chrome,/a,20\nUS,mobile,Chrome,/b,\n");
    builder.upsert_mutable = true;
    let h = builder.build().await;
    let sql = "SELECT COUNT(duration_ms),COUNT(*),SUM(duration_ms) FROM t WHERE country = 'US'";
    let raw = h.execute_sql("SELECT COUNT(duration_ms),COUNT(*),SUM(duration_ms) FROM t WHERE page_url IN ('/a','/b')").await;
    println!(
        "FLA189 nullable raw={:?} hot_nulls={:?}",
        fla189_rows(&raw),
        h.mutable_segment
            .as_ref()
            .unwrap()
            .snapshot()
            .unwrap()
            .iter()
            .map(|b| b.column(4).null_count())
            .collect::<Vec<_>>()
    );
    let direct = h.ctx.sql(sql).await.unwrap().collect().await.unwrap();
    println!("FLA189 nullable direct_index={:?}", fla189_rows(&direct));
    assert_eq!(fla189_rows(&raw), vec![vec!["2", "4", "30"]]);
    let query = rust_olap::managed_query::ManagedQuery::begin(&h.ctx, None)
        .await
        .unwrap();
    let df = query.sql(sql).await.unwrap();
    h.mutable_segment
        .as_ref()
        .unwrap()
        .invalidate_row(0)
        .unwrap();
    let plan = query.plan(df).await.unwrap();
    assert_eq!(extract_query_path(&plan).indexed_segments, 1);
    let batches = datafusion::physical_plan::collect(plan, query.ctx.task_ctx())
        .await
        .unwrap();
    assert_eq!(
        fla189_rows(&batches),
        vec![vec!["2", "4", "30"]],
        "admitted validity must survive later invalidation and COUNT(column) must exclude NULL"
    );
    let info = h.query_path(sql).await;
    assert_eq!(
        info.indexed_segments, 1,
        "unmodified sealed index remains eligible"
    );
    assert_eq!(
        fla189_rows(&h.execute_sql(sql).await),
        vec![vec!["1", "3", "10"]],
        "fresh admission must exclude invalidated hot row"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla189_managed_all_valid_capture_ignores_later_disk_bitmap() {
    let h = fla189_harness(FLA189_HOT, true, false).await;
    let query = rust_olap::managed_query::ManagedQuery::begin(&h.ctx, None)
        .await
        .unwrap();
    let sql = "SELECT COUNT(*) FROM events WHERE event_hour >= '2026-10-29 13'";
    let df = query.sql(sql).await.unwrap();
    let id = h
        .catalog
        .read()
        .unwrap()
        .get_table("events")
        .unwrap()
        .segments()[0]
        .id
        .clone();
    let path = h
        ._tmp
        .path()
        .join("data/tables/events")
        .join(id)
        .join("valid_docs.bitmap");
    let bitmap = roaring::RoaringBitmap::from_iter([0, 1]);
    bitmap
        .serialize_into(std::fs::File::create(path).unwrap())
        .unwrap();
    let plan = query.plan(df).await.unwrap();
    assert_eq!(
        extract_query_path(&plan).indexed_segments,
        2,
        "all-valid admission retains both indexes despite a later bitmap"
    );
    let result = datafusion::physical_plan::collect(plan, query.ctx.task_ctx())
        .await
        .unwrap();
    assert_eq!(
        fla90_scalar_i64(&result),
        7,
        "physical planning must not recapture later disk validity"
    );
    let fresh = h.query_path(sql).await;
    assert_eq!(
        fresh.indexed_segments, 1,
        "fresh admission must not index invalidated sealed rows"
    );
    assert_eq!(fla90_scalar_i64(&h.execute_sql(sql).await), 6);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla189_managed_derived_hour_index_and_hot_full_schema() {
    let h = OptimizationTestHarness::builder()
        .managed()
        .table("events", FLA93_EVENTS_CSV)
        .transform_configs(fla93_transform_configs())
        .star_tree_config(fla93_star_tree_config())
        .mutable_segment(FLA93_MUTABLE_ROWS)
        .build()
        .await;
    let sql = "SELECT event_hour AS time_bucket,event_type,COUNT(*) AS value FROM events WHERE event_hour >= '2026-06-10 07' GROUP BY time_bucket,event_type ORDER BY time_bucket ASC,event_type ASC LIMIT 480";
    let info = h.query_path(sql).await;
    assert_eq!(info.path, QueryPath::SegmentQuery);
    assert_eq!(info.indexed_segments, 1);
    assert_eq!(
        fla189_rows(&h.execute_sql(sql).await),
        vec![
            vec!["2026-06-10 07", "click", "2"],
            vec!["2026-06-10 07", "view", "1"],
            vec!["2026-06-10 08", "view", "1"],
            vec!["2026-06-10 09", "click", "1"],
            vec!["2026-06-10 09", "view", "1"],
        ]
    );
    let count = "SELECT COUNT(*) FROM events WHERE event_hour >= '2026-06-10 07'";
    assert_eq!(h.query_path(count).await.indexed_segments, 1);
    assert_eq!(fla90_scalar_i64(&h.execute_sql(count).await), 6);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla189_direct_extension_plan_keeps_original_admitted_deadline() {
    use datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};
    let h = fla189_harness(FLA189_HOT, true, false).await;
    let query = rust_olap::managed_query::ManagedQuery::begin(
        &h.ctx,
        Some(std::time::Duration::from_secs(1)),
    )
    .await
    .unwrap();
    let planner =
        DefaultPhysicalPlanner::with_extension_planners(vec![Arc::new(SegmentQueryPlanner::new(
            Arc::clone(&h.catalog),
            h._tmp.path().join("data"),
            Arc::new(rust_olap::index_cache::StarTreeIndexCache::new(
                64 * 1024 * 1024,
            )),
            None,
            None,
            None,
        ))]);
    let state = query.ctx.state();
    let mut plans = Vec::new();
    for sql in [
        "SELECT COUNT(*) FROM events",
        "SELECT COUNT(*) FROM events WHERE event_hour >= '2026-10-29 13'",
        "SELECT COUNT(*) FROM events WHERE event_hour >= '2026-10-29 14'",
    ] {
        let logical = query.sql(sql).await.unwrap().into_optimized_plan().unwrap();
        let plan = planner
            .create_physical_plan(&logical, &state)
            .await
            .unwrap();
        assert!(matches!(
            extract_query_path(&plan).path,
            QueryPath::SegmentQuery | QueryPath::MetadataOnly
        ));
        plans.push(plan);
    }
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    for plan in plans {
        fla189_assert_lifetime_error(
            datafusion::physical_plan::collect(plan, h.ctx.task_ctx())
                .await
                .unwrap_err()
                .into(),
            rust_olap::read_lifetime::ReadLifetimeError::DeadlineExceeded,
        );
    }
}

fn fla189_assert_lifetime_error(
    error: anyhow::Error,
    expected: rust_olap::read_lifetime::ReadLifetimeError,
) {
    assert!(
        error.chain().any(|cause| cause
            .downcast_ref::<rust_olap::read_lifetime::ReadLifetimeError>()
            == Some(&expected)),
        "expected typed {expected:?}, got: {error:#}"
    );
}

const FLA191_SEALED: &str = "country,device,browser,page_url,duration_ms,session\nUS,mobile,Chrome,/a,10,a\nUS,mobile,Chrome,/b,,a\n";
const FLA191_HOT: &str = "country,device,browser,page_url,duration_ms,session\nUS,mobile,Chrome,/a,20,a\nUS,mobile,Chrome,/b,,b\n";

fn fla191_config() -> StarTreeConfig {
    let mut config = clickstream_star_tree_config();
    config.metric_aggregations.push(MetricAggregation {
        column: "session".to_owned(),
        functions: vec![AggregationFunction::DistinctCountHll],
    });
    config
}

fn fla191_fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/fla191")
        .join(name)
}

fn fla191_raw_batch() -> datafusion::arrow::record_batch::RecordBatch {
    datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        std::fs::File::open(fla191_fixture("raw.parquet")).unwrap(),
    )
    .unwrap()
    .build()
    .unwrap()
    .next()
    .unwrap()
    .unwrap()
}

fn fla191_star_count(
    index: &rust_olap::star_tree::builder::StarTreeIndex,
    column: &str,
) -> anyhow::Result<datafusion::arrow::record_batch::RecordBatch> {
    rust_olap::star_tree::query::StarTreeQuerier::new(index).query(
        &[],
        &[],
        &[],
        &[],
        &[(column.to_owned(), AggregationFunction::Count)],
    )
}

fn fla191_request(column: &str) -> rust_olap::segment_query::AggregationRequest {
    rust_olap::segment_query::AggregationRequest {
        group_by: vec![],
        aggregates: vec![rust_olap::segment_query::AggregateExpr {
            column: column.to_owned(),
            function: rust_olap::segment_query::AggFunction::Count,
        }],
        predicates: vec![],
        range_predicates: vec![],
        exclusion_predicates: vec![],
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla191_genuine_legacy_native_count_scans_but_other_metrics_stay_indexed() {
    for managed in [false, true] {
        let mut builder = OptimizationTestHarness::builder()
            .table("t", FLA191_SEALED)
            .star_tree_config(fla191_config())
            .mutable_segment(FLA191_HOT);
        if managed {
            builder = builder.managed();
        }
        let h = builder.build().await;
        let id = h.catalog.read().unwrap().get_table("t").unwrap().segments()[0]
            .id
            .clone();
        let path = h
            ._tmp
            .path()
            .join("data/tables/t")
            .join(id)
            .join(rust_olap::star_tree::optimizer::STAR_TREE_INDEX_FILENAME);
        std::fs::copy(fla191_fixture("legacy-star-tree.idx"), path).unwrap();
        let sql = "SELECT COUNT(duration_ms),COUNT(*),SUM(duration_ms) FROM t WHERE country = 'US'";
        h.assert_scan_fallback(sql).await;
        assert_eq!(
            fla189_rows(&h.execute_sql(sql).await),
            vec![vec!["2", "4", "30"]]
        );
        let unaffected = "SELECT COUNT(*),SUM(duration_ms),DISTINCTCOUNTHLL(session) FROM t WHERE country = 'US'";
        h.ctx
            .register_udaf(rust_olap::udaf::distinctcounthll_udaf_owned());
        h.assert_partial_index(unaffected).await;
        assert_eq!(
            fla189_rows(&h.execute_sql(unaffected).await),
            vec![vec!["4", "30", "2"]],
            "legacy COUNT(*)/SUM/HLL remain accelerated and hot HLL merges"
        );
    }
}

// The public writer accepts in-memory metric stores. Materialize the actual old
// reader's states without replacing its provenance or rebuilding any aggregates.
fn fla191_materialize_legacy(
    mut index: rust_olap::star_tree::builder::StarTreeIndex,
) -> rust_olap::star_tree::builder::StarTreeIndex {
    use rust_olap::star_tree::builder::{
        InMemoryMetrics, METRIC_TAG_BINARY, METRIC_TAG_FLOAT64, METRIC_TAG_INT64, MetricStore,
        MetricValue,
    };
    let columns = (0..index.metric_specs.len())
        .map(|column| {
            let tag = index.metric_store.metric_tag(column).unwrap();
            (0..index.num_docs)
                .map(|row| match tag {
                    METRIC_TAG_INT64 => {
                        MetricValue::Int64(index.metric_store.read_i64(column, row).unwrap())
                    }
                    METRIC_TAG_FLOAT64 => {
                        MetricValue::Float64(index.metric_store.read_f64(column, row).unwrap())
                    }
                    METRIC_TAG_BINARY => {
                        MetricValue::Binary(index.metric_store.read_bytes(column, row).unwrap())
                    }
                    other => panic!("unexpected actual legacy metric type tag: {other}"),
                })
                .collect()
        })
        .collect();
    index.metric_store = MetricStore::InMemory(InMemoryMetrics { columns });
    index
}

#[test]
fn fla191_legacy_round_trip_never_certifies_and_atomic_cache_replacement_reloads() {
    use rust_olap::star_tree::builder::{StarTreeBuilder, StarTreeIndex};
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("star_tree.idx");
    std::fs::copy(fla191_fixture("legacy-star-tree.idx"), &path).unwrap();
    let cache = rust_olap::index_cache::StarTreeIndexCache::new(1024 * 1024);
    let legacy = cache.get_or_load(&path).unwrap();
    assert!(
        fla191_star_count(&legacy, "duration_ms").is_err(),
        "genuine old artifact contains wrong COUNT(column), must reject direct service"
    );
    assert_eq!(
        fla90_scalar_i64(&[fla191_star_count(&legacy, "*").unwrap()]),
        2
    );
    let rewritten = root.path().join("legacy-rewritten.idx");
    fla191_materialize_legacy(StarTreeIndex::read_from(&path).unwrap())
        .write_to(&rewritten)
        .unwrap();
    let reread = StarTreeIndex::read_from(&rewritten).unwrap();
    assert!(
        fla191_star_count(&reread, "duration_ms").is_err(),
        "read-write cannot certify precomputed wrong states"
    );
    assert_eq!(
        fla90_scalar_i64(&[fla191_star_count(&reread, "*").unwrap()]),
        2
    );
    let corrected = StarTreeBuilder::build(&[fla191_raw_batch()], &fla191_config()).unwrap();
    let replacement = root.path().join("replacement.idx");
    corrected.write_to(&replacement).unwrap();
    let modified = std::fs::metadata(&path).unwrap().modified().unwrap();
    std::fs::File::open(&replacement)
        .unwrap()
        .set_times(std::fs::FileTimes::new().set_modified(modified))
        .unwrap();
    std::fs::rename(&replacement, &path).unwrap();
    let current = cache.get_or_load(&path).unwrap();
    assert!(
        !Arc::ptr_eq(&legacy, &current),
        "same path and mtime replacement must refresh cached capability and states"
    );
    assert_eq!(cache.miss_count(), 2);
    assert_eq!(
        fla90_scalar_i64(&[fla191_star_count(&current, "duration_ms").unwrap()]),
        1
    );
    assert!(
        fla191_star_count(&legacy, "duration_ms").is_err(),
        "old lazy Arc cannot acquire the replacement's certification"
    );
    assert_eq!(
        fla90_scalar_i64(&[fla191_star_count(&legacy, "*").unwrap()]),
        2
    );
}

#[test]
fn fla191_foreign_iceberg_segment_respects_artifact_count_capability() {
    use rust_olap::iceberg_startree::segment::IcebergStarTreeSegment;
    use rust_olap::segment_query::Segment;
    use rust_olap::star_tree::builder::{StarTreeBuilder, StarTreeIndex};
    let legacy = IcebergStarTreeSegment::new(
        Arc::from("lake.bench.events"),
        rust_olap::index_catalog::SnapshotId(17),
        Arc::new(StarTreeIndex::read_from(&fla191_fixture("legacy-star-tree.idx")).unwrap()),
        fla191_config(),
    );
    assert!(
        !legacy.can_use_index(&fla191_request("duration_ms")),
        "foreign admission cannot trust legacy COUNT(column)"
    );
    assert!(legacy.query(&fla191_request("duration_ms")).is_err());
    assert!(legacy.can_use_index(&fla191_request("*")));
    assert_eq!(
        fla90_scalar_i64(&[legacy.query(&fla191_request("*")).unwrap()]),
        2
    );
    let corrected = IcebergStarTreeSegment::new(
        Arc::from("lake.bench.events"),
        rust_olap::index_catalog::SnapshotId(17),
        Arc::new(StarTreeBuilder::build(&[fla191_raw_batch()], &fla191_config()).unwrap()),
        fla191_config(),
    );
    assert!(corrected.can_use_index(&fla191_request("duration_ms")));
    assert_eq!(
        fla90_scalar_i64(&[corrected.query(&fla191_request("duration_ms")).unwrap()]),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla191_cube_genuine_legacy_rejects_count_and_native_scan_is_exact() {
    use rust_olap::segment_query::Segment;
    let request = fla191_request("duration_ms");
    let config = fla191_config();
    assert!(
        rust_olap::cube_index::CubeQuerier::query(
            &fla191_fixture("legacy-cube.parquet"),
            &request,
            &config.dimensions_split_order
        )
        .is_err(),
        "direct cube reader must reject legacy count states"
    );
    assert_eq!(
        fla90_scalar_i64(&[rust_olap::cube_index::CubeQuerier::query(
            &fla191_fixture("legacy-cube.parquet"),
            &fla191_request("*"),
            &config.dimensions_split_order
        )
        .unwrap()]),
        2
    );
    let root = tempfile::tempdir().unwrap();
    std::fs::copy(
        fla191_fixture("raw.parquet"),
        root.path().join("data.parquet"),
    )
    .unwrap();
    std::fs::copy(
        fla191_fixture("legacy-cube.parquet"),
        root.path().join(rust_olap::cube_index::CUBE_INDEX_FILENAME),
    )
    .unwrap();
    let segment = Arc::new(
        rust_olap::parquet_segment::ParquetSegment::with_cube_config(
            root.path().to_owned(),
            fla191_raw_batch().schema(),
            None,
            Some(config.clone()),
            None,
            2,
        ),
    );
    assert!(
        !segment.can_use_index(&request),
        "unprepared capability cannot claim cube acceleration"
    );
    Arc::clone(&segment)
        .prepare_scan_provider(&request)
        .await
        .unwrap();
    assert!(
        !segment.can_use_index(&request),
        "genuine legacy cube count must take common raw reader"
    );
    assert_eq!(
        fla90_scalar_i64(&[segment.query_async(&request).await.unwrap()]),
        1
    );
    let cube =
        rust_olap::cube_index::CubeIndexBuilder::build(&[fla191_raw_batch()], &config).unwrap();
    let replacement = root.path().join("replacement.parquet");
    let mut writer = datafusion::parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(&replacement).unwrap(),
        cube.schema(),
        None,
    )
    .unwrap();
    writer.write(&cube).unwrap();
    writer.close().unwrap();
    std::fs::rename(
        replacement,
        root.path().join(rust_olap::cube_index::CUBE_INDEX_FILENAME),
    )
    .unwrap();
    let corrected = Arc::new(
        rust_olap::parquet_segment::ParquetSegment::with_cube_config(
            root.path().to_owned(),
            fla191_raw_batch().schema(),
            None,
            Some(config),
            None,
            2,
        ),
    );
    Arc::clone(&corrected)
        .prepare_scan_provider(&request)
        .await
        .unwrap();
    assert!(
        corrected.can_use_index(&request),
        "rebuilt cube count must actually accelerate"
    );
    assert_eq!(
        fla90_scalar_i64(&[corrected.query_async(&request).await.unwrap()]),
        1
    );
    assert!(
        !segment.can_use_index(&request),
        "old segment's exact cube generation must retain legacy capability"
    );
}

#[test]
fn fla191_count_column_hash_change_does_not_invalidate_unaffected_configs() {
    let mut config = fla191_config();
    assert_ne!(
        config.config_hash(),
        "8bfd74eccf648eb0ab9f547db40bf6bd3b766f71752da6560bb86c73864dbcce",
        "COUNT(column) semantics change should schedule a rebuild of this old config"
    );
    for metric in &mut config.metric_aggregations {
        if metric.column != "*" {
            metric
                .functions
                .retain(|function| *function != AggregationFunction::Count);
        }
    }
    assert_eq!(
        config.config_hash(),
        "de8a0803fe811be2c91d79dd2e907ef7a02ed5738a8d64f34d0c89d9edc94161",
        "COUNT(*)/SUM/HLL-only config hashes must remain byte-for-byte compatible"
    );
}

fn fla191_write_cube(path: &Path, batch: &datafusion::arrow::record_batch::RecordBatch) {
    let mut writer = datafusion::parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(path).unwrap(),
        batch.schema(),
        None,
    )
    .unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla191_corrected_count_nullable_types_all_null_and_roundtrip() {
    use datafusion::arrow::array::{Int64Array, StringArray};
    use rust_olap::star_tree::builder::{StarTreeBuilder, StarTreeIndex};
    let source = fla191_raw_batch();
    let mut columns = source.columns().to_vec();
    columns[4] = Arc::new(Int64Array::from(vec![None::<i64>, None]));
    columns[5] = Arc::new(StringArray::from(vec![Some("a"), None]));
    let all_null =
        datafusion::arrow::record_batch::RecordBatch::try_new(source.schema(), columns).unwrap();
    let mut config = fla191_config();
    config
        .metric_aggregations
        .last_mut()
        .unwrap()
        .functions
        .push(AggregationFunction::Count);
    let index = StarTreeBuilder::build(&[all_null.clone()], &config).unwrap();
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("corrected.idx");
    index.write_to(&path).unwrap();
    let restored = StarTreeIndex::read_from(&path).unwrap();
    for (column, expected) in [("duration_ms", 0), ("session", 1), ("*", 2)] {
        assert_eq!(
            fla90_scalar_i64(&[fla191_star_count(&restored, column).unwrap()]),
            expected,
            "persisted corrected COUNT({column}) must ignore NULL for numeric and string inputs"
        );
    }
    let cube = rust_olap::cube_index::CubeIndexBuilder::build(&[all_null], &config).unwrap();
    let path = root.path().join("corrected.parquet");
    fla191_write_cube(&path, &cube);
    for (column, expected) in [("duration_ms", 0), ("session", 1), ("*", 2)] {
        assert_eq!(
            fla90_scalar_i64(&[rust_olap::cube_index::CubeQuerier::query(
                &path,
                &fla191_request(column),
                &config.dimensions_split_order
            )
            .unwrap()]),
            expected
        );
    }
    let grouped = datafusion::arrow::record_batch::RecordBatch::try_new(
        source.schema(),
        vec![
            Arc::new(StringArray::from(vec!["US", "US", "DE", "DE", "JP"])),
            Arc::new(StringArray::from(vec![
                "mobile", "mobile", "mobile", "mobile", "desktop",
            ])),
            Arc::new(StringArray::from(vec!["Chrome"; 5])),
            Arc::new(StringArray::from(vec!["/a", "/b", "/a", "/b", "/excluded"])),
            Arc::new(Int64Array::from(vec![Some(10), None, None, None, Some(99)])),
            Arc::new(StringArray::from(vec![
                Some("a"),
                None,
                Some("b"),
                None,
                Some("x"),
            ])),
        ],
    )
    .unwrap();
    let raw = SessionContext::new();
    raw.register_batch("raw", grouped.clone()).unwrap();
    let oracle = fla189_rows(&raw.sql("SELECT country,COUNT(duration_ms),COUNT(session),COUNT(*) FROM raw WHERE device = 'mobile' GROUP BY country ORDER BY country").await.unwrap().collect().await.unwrap());
    assert_eq!(
        oracle,
        vec![vec!["DE", "0", "1", "2"], vec!["US", "1", "1", "2"]]
    );
    let index = StarTreeBuilder::build(&[grouped.clone()], &config).unwrap();
    let path = root.path().join("corrected-grouped.idx");
    index.write_to(&path).unwrap();
    let index = StarTreeIndex::read_from(&path).unwrap();
    let result = rust_olap::star_tree::query::StarTreeQuerier::new(&index)
        .query(
            &[rust_olap::star_tree::query::DimensionPredicate {
                dimension: "device".to_owned(),
                value: "mobile".to_owned(),
            }],
            &[],
            &[],
            &["country".to_owned()],
            &[
                ("duration_ms".to_owned(), AggregationFunction::Count),
                ("session".to_owned(), AggregationFunction::Count),
                ("*".to_owned(), AggregationFunction::Count),
            ],
        )
        .unwrap();
    let mut indexed = fla189_rows(&[result]);
    indexed.sort();
    assert_eq!(
        indexed, oracle,
        "persisted star-tree must answer grouped numeric/string counts including an all-NULL group"
    );
    let cube = rust_olap::cube_index::CubeIndexBuilder::build(&[grouped], &config).unwrap();
    let path = root.path().join("corrected-grouped.parquet");
    fla191_write_cube(&path, &cube);
    let mut request = fla191_request("duration_ms");
    request.group_by = vec!["country".to_owned()];
    request
        .predicates
        .push(rust_olap::segment_query::EqualityPredicate {
            column: "device".to_owned(),
            value: "mobile".to_owned(),
        });
    request.aggregates.extend([
        rust_olap::segment_query::AggregateExpr {
            column: "session".to_owned(),
            function: rust_olap::segment_query::AggFunction::Count,
        },
        rust_olap::segment_query::AggregateExpr {
            column: "*".to_owned(),
            function: rust_olap::segment_query::AggFunction::Count,
        },
    ]);
    let mut indexed = fla189_rows(&[rust_olap::cube_index::CubeQuerier::query(
        &path,
        &request,
        &config.dimensions_split_order,
    )
    .unwrap()]);
    indexed.sort();
    assert_eq!(
        indexed, oracle,
        "persisted cube must answer covered filtered GROUP BY using corrected states"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla191_cube_malformed_count_marker_fails_closed_before_raw_or_union() {
    use rust_olap::segment_query::Segment;
    let config = fla191_config();
    let cube =
        rust_olap::cube_index::CubeIndexBuilder::build(&[fla191_raw_batch()], &config).unwrap();
    let mut fields = cube.schema().fields().to_vec();
    let column = cube.schema().index_of("duration_ms_COUNT").unwrap();
    assert_eq!(
        fields[column]
            .metadata()
            .get("flaredb.count_column_semantics")
            .map(String::as_str),
        Some("non_null_v1")
    );
    let mut metadata = fields[column].metadata().clone();
    metadata.insert(
        "flaredb.count_column_semantics".to_owned(),
        "future_unknown_semantics".to_owned(),
    );
    fields[column] = Arc::new(fields[column].as_ref().clone().with_metadata(metadata));
    let malformed = datafusion::arrow::record_batch::RecordBatch::try_new(
        Arc::new(datafusion::arrow::datatypes::Schema::new(fields)),
        cube.columns().to_vec(),
    )
    .unwrap();
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join(rust_olap::cube_index::CUBE_INDEX_FILENAME);
    fla191_write_cube(&path, &malformed);
    assert!(
        rust_olap::cube_index::CubeQuerier::query(
            &path,
            &fla191_request("duration_ms"),
            &config.dimensions_split_order
        )
        .is_err(),
        "unknown marker must be rejected using original field schema"
    );
    assert_eq!(
        fla90_scalar_i64(&[rust_olap::cube_index::CubeQuerier::query(
            &path,
            &fla191_request("*"),
            &config.dimensions_split_order
        )
        .unwrap()]),
        2,
        "unrequested COUNT(column) marker must not invalidate COUNT(*)"
    );
    std::fs::copy(
        fla191_fixture("raw-nonnull-nullable-schema.parquet"),
        root.path().join("data.parquet"),
    )
    .unwrap();
    let segment = Arc::new(
        rust_olap::parquet_segment::ParquetSegment::with_cube_config(
            root.path().to_owned(),
            fla191_raw_batch().schema(),
            None,
            Some(config),
            None,
            2,
        ),
    );
    assert!(
        segment
            .prepare_scan_provider(&fla191_request("duration_ms"))
            .await
            .is_err(),
        "unknown marker must fail even when this raw generation proves every value nonnull"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla191_managed_cube_min_diagnostic_uses_raw_path() {
    let h = OptimizationTestHarness::builder()
        .managed()
        .table("t", FLA191_SEALED)
        .star_tree_config(fla191_config())
        .mutable_segment("")
        .build()
        .await;
    let id = h.catalog.read().unwrap().get_table("t").unwrap().segments()[0]
        .id
        .clone();
    let directory = h._tmp.path().join("data/tables/t").join(id);
    std::fs::remove_file(directory.join(rust_olap::star_tree::optimizer::STAR_TREE_INDEX_FILENAME))
        .unwrap();
    std::fs::copy(
        fla191_fixture("legacy-cube.parquet"),
        directory.join(rust_olap::cube_index::CUBE_INDEX_FILENAME),
    )
    .unwrap();
    let sql = "SELECT MIN(duration_ms) FROM t WHERE country = 'US'";
    let path = h.query_path(sql).await;
    assert_eq!(path.path, QueryPath::SegmentQuery);
    assert_eq!(
        path.indexed_segments, 0,
        "managed native planner does not select cube indexes"
    );
    let managed = fla90_scalar_i64(&h.execute_sql(sql).await);
    assert_eq!(managed, 10, "managed fallback MIN must ignore NULL");
    let mut min = fla191_request("duration_ms");
    min.aggregates[0].function = rust_olap::segment_query::AggFunction::Min;
    let direct = fla90_scalar_i64(&[rust_olap::cube_index::CubeQuerier::query(
        &fla191_fixture("legacy-cube.parquet"),
        &min,
        &fla191_config().dimensions_split_order,
    )
    .unwrap()]);
    println!(
        "FLA192 bounded MIN diagnostic raw_oracle=10 managed={managed} direct_legacy_cube={direct} managed_path={path:?}; cube NULL MIN tracked separately, COUNT marker certifies no MIN semantics"
    );
}

fn fla191_read_raw(name: &str) -> datafusion::arrow::record_batch::RecordBatch {
    datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        std::fs::File::open(fla191_fixture(name)).unwrap(),
    )
    .unwrap()
    .build()
    .unwrap()
    .next()
    .unwrap()
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla191_legacy_nonnull_proof_is_per_file_ephemeral_and_conservative() {
    use rust_olap::segment_query::Segment;
    use rust_olap::star_tree::builder::StarTreeIndex;
    for cube in [false, true] {
        for (raw_file, legacy_file, expected_index, expected_count) in [
            (
                "raw-nonnull-required-schema.parquet",
                "legacy-nonnull",
                true,
                2,
            ),
            (
                "raw-nonnull-nullable-schema.parquet",
                "legacy-nonnull",
                true,
                2,
            ),
            (
                "raw-nonnull-unknown-statistics.parquet",
                "legacy-nonnull",
                false,
                2,
            ),
            ("raw.parquet", "legacy", false, 1),
        ] {
            let root = tempfile::tempdir().unwrap();
            std::fs::copy(fla191_fixture(raw_file), root.path().join("data.parquet")).unwrap();
            let filename = if cube {
                rust_olap::cube_index::CUBE_INDEX_FILENAME
            } else {
                rust_olap::star_tree::optimizer::STAR_TREE_INDEX_FILENAME
            };
            let legacy = format!(
                "{legacy_file}-{}",
                if cube {
                    "cube.parquet"
                } else {
                    "star-tree.idx"
                }
            );
            std::fs::copy(fla191_fixture(&legacy), root.path().join(filename)).unwrap();
            let config = fla191_config();
            let segment = Arc::new(
                rust_olap::parquet_segment::ParquetSegment::with_cube_config(
                    root.path().to_owned(),
                    fla191_read_raw(raw_file).schema(),
                    (!cube).then(|| config.clone()),
                    cube.then_some(config),
                    None,
                    2,
                ),
            );
            let request = fla191_request("duration_ms");
            assert!(
                !segment.can_use_index(&request),
                "capability check must be conservative and perform no lazy IO before prepare"
            );
            Arc::clone(&segment)
                .prepare_scan_provider(&request)
                .await
                .unwrap();
            assert_eq!(
                segment.can_use_index(&request),
                expected_index,
                "cube={cube}, raw={raw_file}: schema-required or exact zero metadata permits this file only; unknown/positive must scan"
            );
            assert_eq!(
                fla90_scalar_i64(&[segment.query_async(&request).await.unwrap()]),
                expected_count
            );
            if !cube && expected_index {
                let index = StarTreeIndex::read_from(&root.path().join(filename)).unwrap();
                assert!(
                    fla191_star_count(&index, "duration_ms").is_err(),
                    "source proof must not mutate a legacy artifact's persistent certification"
                );
                let rewritten = root.path().join("rewritten.idx");
                fla191_materialize_legacy(index)
                    .write_to(&rewritten)
                    .unwrap();
                assert!(
                    fla191_star_count(
                        &StarTreeIndex::read_from(&rewritten).unwrap(),
                        "duration_ms"
                    )
                    .is_err()
                );
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla191_mixed_legacy_files_do_not_share_nonnull_proof() {
    for managed in [false, true] {
        let mut builder = OptimizationTestHarness::builder()
            .table("t", "country,device,browser,page_url,duration_ms,session\nUS,mobile,Chrome,/a,10,a\nUS,mobile,Chrome,/b,20,b\n")
            .extra_segment(FLA191_SEALED).star_tree_config(fla191_config());
        if managed {
            builder = builder.managed();
        }
        let h = builder.build().await;
        let ids: Vec<_> = h
            .catalog
            .read()
            .unwrap()
            .get_table("t")
            .unwrap()
            .segments()
            .iter()
            .map(|segment| segment.id.clone())
            .collect();
        for (id, fixture) in ids
            .iter()
            .zip(["legacy-nonnull-star-tree.idx", "legacy-star-tree.idx"])
        {
            std::fs::copy(
                fla191_fixture(fixture),
                h._tmp
                    .path()
                    .join("data/tables/t")
                    .join(id)
                    .join(rust_olap::star_tree::optimizer::STAR_TREE_INDEX_FILENAME),
            )
            .unwrap();
        }
        let sql = "SELECT COUNT(duration_ms),COUNT(*),SUM(duration_ms) FROM t WHERE country = 'US'";
        let path = h.query_path(sql).await;
        assert_eq!(path.path, QueryPath::SegmentQuery);
        assert_eq!(
            (path.indexed_segments, path.scan_segments),
            (1, 1),
            "one proven nonnull file cannot bless its nullable sibling: {path:?}"
        );
        assert_eq!(
            fla189_rows(&h.execute_sql(sql).await),
            vec![vec!["3", "4", "40"]]
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla191_selected_cube_input_owns_generation_across_cache_refresh() {
    use rust_olap::segment_query::Segment;
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join(rust_olap::cube_index::CUBE_INDEX_FILENAME);
    let config = fla191_config();
    let cube =
        rust_olap::cube_index::CubeIndexBuilder::build(&[fla191_raw_batch()], &config).unwrap();
    fla191_write_cube(&path, &cube);
    std::fs::copy(
        fla191_fixture("raw.parquet"),
        root.path().join("data.parquet"),
    )
    .unwrap();
    let segment = Arc::new(
        rust_olap::parquet_segment::ParquetSegment::with_cube_config(
            root.path().to_owned(),
            fla191_raw_batch().schema(),
            None,
            Some(config.clone()),
            None,
            2,
        ),
    );
    let request = fla191_request("duration_ms");
    Arc::clone(&segment)
        .prepare_scan_provider(&request)
        .await
        .unwrap();
    let old = segment.cube_index_info(&request).unwrap();
    assert!(
        !old.leases.is_empty(),
        "selected immutable cube must own its lifetime, not borrow cache ownership"
    );
    let replacement = root.path().join("replacement.parquet");
    let cube = rust_olap::cube_index::CubeIndexBuilder::build(
        &[fla191_read_raw("raw-nonnull-nullable-schema.parquet")],
        &config,
    )
    .unwrap();
    fla191_write_cube(&replacement, &cube);
    std::fs::rename(replacement, &path).unwrap();
    Arc::clone(&segment)
        .prepare_scan_provider(&request)
        .await
        .unwrap();
    let current = segment.cube_index_info(&request).unwrap();
    assert_ne!(
        old.path, current.path,
        "each selected input must name its exact leased generation"
    );
    assert_eq!(
        fla90_scalar_i64(&[rust_olap::cube_index::CubeQuerier::query(
            &current.path,
            &request,
            &current.dimensions
        )
        .unwrap()]),
        2
    );
    drop(current);
    drop(segment);
    assert_eq!(
        fla90_scalar_i64(&[rust_olap::cube_index::CubeQuerier::query(
            &old.path,
            &request,
            &old.dimensions
        )
        .unwrap()]),
        1,
        "cache refresh and segment drop must not retire another plan's old selected cube lease"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla191_logical_null_counts_match_datafusion_in_both_indexes() {
    use datafusion::arrow::array::{ArrayRef, DictionaryArray, Int8Array, NullArray, StringArray};
    use datafusion::arrow::datatypes::{Field, Int8Type, Schema};
    use rust_olap::star_tree::builder::{StarTreeBuilder, StarTreeIndex};
    let dictionary = DictionaryArray::<Int8Type>::try_new(
        Int8Array::from(vec![0_i8, 1_i8]),
        Arc::new(StringArray::from(vec![Some("a"), None])),
    )
    .unwrap();
    let null_key_dictionary = DictionaryArray::<Int8Type>::try_new(
        Int8Array::from(vec![Some(0_i8), None]),
        Arc::new(StringArray::from(vec!["a", "b"])),
    )
    .unwrap();
    let variants: Vec<(&str, ArrayRef, i64)> = vec![
        ("NullArray", Arc::new(NullArray::new(2)), 0),
        ("DictionaryNullValue", Arc::new(dictionary), 1),
        ("DictionaryNullKey", Arc::new(null_key_dictionary), 1),
    ];
    let config = StarTreeConfig {
        dimensions_split_order: vec!["country".to_owned()],
        metric_aggregations: vec![
            MetricAggregation {
                column: "value".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
        ],
        max_leaf_records: 1,
    };
    let mut evidence = Vec::new();
    let root = tempfile::tempdir().unwrap();
    for (label, values, expected) in variants {
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "country",
                datafusion::arrow::datatypes::DataType::Utf8,
                false,
            ),
            Field::new("value", values.data_type().clone(), true),
        ]));
        let batch = datafusion::arrow::record_batch::RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec!["US", "US"])), values],
        )
        .unwrap();
        let raw = SessionContext::new();
        raw.register_batch("raw", batch.clone()).unwrap();
        let oracle = fla189_rows(
            &raw.sql("SELECT COUNT(value),COUNT(*) FROM raw")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap(),
        );
        let index = StarTreeBuilder::build(&[batch.clone()], &config).unwrap();
        let path = root.path().join(format!("{label}.idx"));
        index.write_to(&path).unwrap();
        let index = StarTreeIndex::read_from(&path).unwrap();
        let star = fla189_rows(&[rust_olap::star_tree::query::StarTreeQuerier::new(&index)
            .query(
                &[],
                &[],
                &[],
                &[],
                &[
                    ("value".to_owned(), AggregationFunction::Count),
                    ("*".to_owned(), AggregationFunction::Count),
                ],
            )
            .unwrap()]);
        let cube = rust_olap::cube_index::CubeIndexBuilder::build(&[batch], &config).unwrap();
        let path = root.path().join(format!("{label}.parquet"));
        fla191_write_cube(&path, &cube);
        let mut request = fla191_request("value");
        request
            .aggregates
            .push(rust_olap::segment_query::AggregateExpr {
                column: "*".to_owned(),
                function: rust_olap::segment_query::AggFunction::Count,
            });
        let cube = fla189_rows(&[rust_olap::cube_index::CubeQuerier::query(
            &path,
            &request,
            &config.dimensions_split_order,
        )
        .unwrap()]);
        println!(
            "FLA191 logical NULL literal label={label} expected_count={expected} raw={oracle:?} indexed_star={star:?} indexed_cube={cube:?}"
        );
        evidence.push((label, expected, oracle, star, cube));
    }
    // Collect all three literal variants and both engines before any result assertion,
    // so one physical-null bug cannot hide the other indexed engine's evidence.
    for (label, expected, oracle, star, cube) in evidence {
        assert_eq!(
            oracle,
            vec![vec![expected.to_string(), "2".to_owned()]],
            "DataFusion logical-null oracle for {label}"
        );
        assert_eq!(
            star, oracle,
            "persisted star-tree must count logical non-NULL values for {label}"
        );
        assert_eq!(
            cube, oracle,
            "persisted cube must count logical non-NULL values for {label}"
        );
    }
}

fn fla189_fixture_file_hashes(h: &OptimizationTestHarness) -> Vec<(String, Option<String>)> {
    use sha2::{Digest, Sha256};
    let ids: Vec<_> = h
        .catalog
        .read()
        .unwrap()
        .get_table("events")
        .unwrap()
        .segments()
        .iter()
        .map(|segment| segment.id.clone())
        .collect();
    let mut files = Vec::new();
    for id in ids {
        for name in [
            "data.parquet",
            rust_olap::star_tree::optimizer::STAR_TREE_INDEX_FILENAME,
            "valid_docs.bitmap",
            "metadata.json",
        ] {
            let path = h
                ._tmp
                .path()
                .join("data/tables/events")
                .join(&id)
                .join(name);
            let hash = path
                .exists()
                .then(|| format!("{:x}", Sha256::digest(std::fs::read(path).unwrap())));
            files.push((format!("{id}/{name}"), hash));
        }
    }
    files.sort();
    files
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla189_controlled_same_fixture_raw_index_ab() {
    use rust_olap::managed_query::ManagedQuery;
    use rust_olap::query_exec::{QUERY_STATS, QueryStatsSlot};
    let h = fla189_harness(FLA189_HOT, true, false).await;
    let config = h
        .catalog
        .read()
        .unwrap()
        .get_table("events")
        .unwrap()
        .star_tree_config()
        .unwrap()
        .clone();
    let files_before = fla189_fixture_file_hashes(&h);
    let source = h.mutable_segment.as_ref().unwrap();
    let hot_before = fla189_rows(&source.snapshot().unwrap());
    assert_eq!(source.num_rows(), 2);
    println!(
        "FLA189 serial fixture identity {}",
        serde_json::json!({
            "files_sha256_or_absent": files_before,
            "hot_rows": source.num_rows(),
            "hot_snapshot": hot_before,
            "control": "same immutable files and hot rows; only in-memory catalog eligibility changes outside the clock",
        })
    );
    let sql = "SELECT event_hour AS time_bucket,event_type,COUNT(*) AS value FROM events WHERE event_hour >= '2026-10-29 13' GROUP BY time_bucket,event_type ORDER BY time_bucket ASC,event_type ASC LIMIT 480";
    // One warm-up per path, then four pairs with alternating order. All runs
    // retain the same files, hot rows and physical indexes; only eligibility
    // changes in this test's in-memory catalog, outside the timed interval.
    let runs = [
        (true, false),
        (true, true),
        (false, false),
        (false, true),
        (false, true),
        (false, false),
        (false, false),
        (false, true),
        (false, true),
        (false, false),
    ];
    let mut samples = Vec::new();
    for (ordinal, (warmup, indexed)) in runs.into_iter().enumerate() {
        {
            let mut catalog = h.catalog.write().unwrap();
            if indexed {
                catalog
                    .set_star_tree_config("events", config.clone())
                    .unwrap();
            } else {
                catalog.clear_star_tree_config("events").unwrap();
            }
        }
        let sample = QUERY_STATS.scope(QueryStatsSlot::default(), async {
            let started = std::time::Instant::now();
            let query = ManagedQuery::begin(&h.ctx, None).await.unwrap();
            let plan = query.plan(query.sql(sql).await.unwrap()).await.unwrap();
            let plan_us = started.elapsed().as_micros();
            let path = extract_query_path(&plan);
            let execution_started = std::time::Instant::now();
            // Execute exactly the plan whose typed path was inspected. Do not
            // call execute_sql(), which would admit and plan another query.
            let batches = datafusion::physical_plan::collect(plan, query.ctx.task_ctx()).await.unwrap();
            let execute_us = execution_started.elapsed().as_micros();
            let total_us = started.elapsed().as_micros();
            let stats = QUERY_STATS.with(QueryStatsSlot::snapshot).unwrap();
            assert_eq!(fla189_rows(&batches), vec![
                vec!["2026-10-29 13", "click", "2"], vec!["2026-10-29 13", "view", "1"],
                vec!["2026-10-29 14", "click", "1"], vec!["2026-10-29 14", "view", "2"],
                vec!["2026-10-29 15", "click", "1"],
            ]);
            let count: i64 = batches.iter().map(|batch| {
                let counts = batch.column(2).as_any().downcast_ref::<datafusion::arrow::array::Int64Array>().unwrap();
                (0..counts.len()).map(|row| counts.value(row)).sum::<i64>()
            }).sum();
            assert_eq!(count, 7, "sealed and hot contributions must both be present in each path");
            if indexed {
                assert_eq!(path.path, QueryPath::SegmentQuery);
                assert_eq!((path.indexed_segments, path.scan_segments, path.total_segments), (2, 1, 3));
                let actual = stats.as_ref().expect("indexed execution must publish its actual work statistics");
                assert_eq!((actual.segments_indexed, actual.segments_total), (2, 3));
            } else {
                assert_eq!(path.path, QueryPath::DataFusionScan);
                assert!(stats.is_none(), "raw DataFusion has no SegmentQuery statistics; absence is not measured zero work");
            }
            println!("FLA189 serial fixture sample {}", serde_json::json!({
                "ordinal": ordinal, "warmup": warmup, "indexed": indexed,
                "plan_us": plan_us, "execute_us": execute_us, "total_us": total_us,
                "typed_path": if indexed { "SegmentQuery" } else { "DataFusionScan" },
                "planned_indexed_segments": path.indexed_segments, "planned_scan_segments": path.scan_segments,
                "captured_hot_rows": 2, "result_count": count, "runtime_stats": stats,
            }));
            (indexed, plan_us, execute_us, total_us)
        }).await;
        if !warmup {
            samples.push(sample);
        }
    }
    h.catalog
        .write()
        .unwrap()
        .set_star_tree_config("events", config)
        .unwrap();
    assert_eq!(source.num_rows(), 2);
    assert_eq!(fla189_rows(&source.snapshot().unwrap()), hot_before);
    assert_eq!(
        fla189_fixture_file_hashes(&h),
        files_before,
        "eligibility controls must not rebuild indexes or change files, validity, or sealed membership"
    );
    for indexed in [false, true] {
        let selected: Vec<_> = samples
            .iter()
            .filter(|sample| sample.0 == indexed)
            .collect();
        assert_eq!(selected.len(), 4);
        for (label, position) in [("plan_us", 1), ("execute_us", 2), ("total_us", 3)] {
            let mut values: Vec<_> = selected
                .iter()
                .map(|sample| match position {
                    1 => sample.1,
                    2 => sample.2,
                    _ => sample.3,
                })
                .collect();
            values.sort_unstable();
            println!(
                "FLA189 serial fixture summary {}",
                serde_json::json!({
                    "indexed": indexed, "measurement": label, "samples": values,
                    "median": (values[1] + values[2]) / 2, "min": values[0], "max": values[3],
                    "scope": "default-profile local same-fixture diagnostics; no speed threshold or production latency claim",
                })
            );
        }
    }
}
