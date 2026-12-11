//! Shared-provider snapshot and mixed index/fallback regression tests.
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::Result as DataFusionResult;
use datafusion::logical_expr::{Expr, TableType};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use parquet::arrow::ArrowWriter;
use roaring::RoaringBitmap;

mod common;

use rust_olap::bitmap_registry::{
    BitmapRegistry, get_bitmap, new_bitmap_registry, register_bitmap,
};
use rust_olap::catalog::Catalog;
use rust_olap::index_cache::StarTreeIndexCache;
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
use rust_olap::parquet_segment::ParquetSegment;
use rust_olap::query_exec::{SegmentQueryPlanner, execute_scan_query_public};
use rust_olap::query_path::{QueryPath, extract_query_path};
use rust_olap::segment_query::{AggFunction, AggregateExpr, AggregationRequest, reaggregate};
use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};
use rust_olap::table_provider::SegmentTable;

fn catalog_schema(catalog: &Arc<RwLock<Catalog>>) -> SchemaRef {
    Arc::clone(
        catalog
            .read()
            .unwrap()
            .get_table("events")
            .unwrap()
            .schema(),
    )
}

fn integer_result(batch: &RecordBatch, column: usize) -> i64 {
    batch
        .column(column)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

#[derive(Debug)]
struct InvalidateAfterScan {
    inner: SegmentTable,
    registry: BitmapRegistry,
    segment: String,
    scans: AtomicUsize,
    projections: std::sync::Mutex<Vec<Option<Vec<usize>>>>,
}

fn publish_invalidation(
    registry: &BitmapRegistry,
    table: &str,
    segment: &str,
    docs: impl IntoIterator<Item = u32>,
) {
    let mut invalidations = std::collections::HashMap::new();
    invalidations.insert(segment.to_owned(), docs.into_iter().collect());
    rust_olap::bitmap_registry::invalidate_rows(registry, table, &invalidations).unwrap();
}

#[async_trait::async_trait]
impl TableProvider for InvalidateAfterScan {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        self.projections.lock().unwrap().push(projection.cloned());
        // Production captures a frozen publication snapshot before scanning.
        let admitted = self
            .inner
            .publication_snapshot()
            .expect("validity registry poisoned");
        let captured = admitted.scan(state, projection, filters, limit).await?;
        if self.scans.fetch_add(1, Ordering::SeqCst) == 0 {
            // The writer publishes a new generation after this scan captured
            // the one it started with.
            publish_invalidation(&self.registry, "events", &self.segment, [1]);
        }
        Ok(captured)
    }
}

fn write_wide_mixed_fixture(directory: &Path) -> Arc<Schema> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("unused_wide", DataType::Utf8, false),
    ]));
    let wide_payload = "unused".repeat(8192);
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(Int64Array::from(vec![10, 20])),
            Arc::new(datafusion::arrow::array::StringArray::from(vec![
                wide_payload.clone(),
                wide_payload,
            ])),
        ],
    )
    .unwrap();
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create(directory.join("data.parquet")).unwrap(),
        Arc::clone(&schema),
        None,
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    schema
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_sum_hll_share_one_captured_storage_visibility_snapshot() {
    let tmp = tempfile::tempdir().unwrap();
    let directory = tmp.path().join("tables/events/segment");
    std::fs::create_dir_all(&directory).unwrap();
    let schema = write_wide_mixed_fixture(&directory);
    let registry = new_bitmap_registry();
    register_bitmap(&registry, "events", "segment", (0u32..2).collect()).unwrap();
    let bitmap = get_bitmap(&registry, "events", "segment").unwrap();
    let segment = Arc::new(ParquetSegment::with_index_cache_and_location(
        directory.clone(),
        Arc::clone(&schema),
        None,
        Some(Arc::clone(&bitmap)),
        2,
        Arc::new(StarTreeIndexCache::new(0)),
        None,
        None,
        None,
        directory
            .join("data.parquet")
            .to_string_lossy()
            .into_owned(),
        std::fs::metadata(directory.join("data.parquet")).map_or(0, |m| m.len()),
    ));
    let inner = SegmentTable::new(
        schema,
        vec![Arc::clone(&segment)],
        Arc::new(ParquetMetadataCache::new(16)),
    )
    .with_validity_source(Arc::clone(&registry), "events".to_owned());
    let provider = Arc::new(InvalidateAfterScan {
        inner,
        registry: Arc::clone(&registry),
        segment: "segment".to_owned(),
        scans: AtomicUsize::new(0),
        projections: std::sync::Mutex::new(Vec::new()),
    });
    let ctx = SessionContext::new();
    ctx.register_table("events", Arc::clone(&provider) as Arc<dyn TableProvider>)
        .unwrap();
    let request = AggregationRequest {
        group_by: vec![],
        aggregates: vec![
            AggregateExpr {
                column: "v".to_owned(),
                function: AggFunction::Sum,
            },
            AggregateExpr {
                column: "id".to_owned(),
                function: AggFunction::DistinctCountHll,
            },
        ],
        predicates: vec![],
        range_predicates: vec![],
        exclusion_predicates: vec![],
        in_predicates: vec![],
    };
    let raw = execute_scan_query_public(&ctx, "events", &request)
        .await
        .unwrap();
    let merged = reaggregate(&[raw], &request).unwrap();
    let result = rust_olap::segment_query::finalize_hll_columns(&merged, &request).unwrap();
    assert_eq!(
        integer_result(&result, 0),
        30,
        "SUM must use the first captured validity bitmap"
    );
    assert_eq!(
        integer_result(&result, 1),
        2,
        "HLL must agree with SUM even though validity changed between planning and execution"
    );
    assert_eq!(
        get_bitmap(&registry, "events", "segment").unwrap().len(),
        1,
        "the writer published the invalidation after storage planning"
    );
    let projections = provider.projections.lock().unwrap();
    assert_eq!(projections.len(), 1);
    let mut physical = projections[0]
        .clone()
        .expect("needed-column projection reaches storage");
    drop(projections);
    physical.sort_unstable();
    assert_eq!(
        physical,
        vec![0, 1],
        "unused wide physical column is never requested"
    );
    assert_eq!(
        provider.scans.load(Ordering::SeqCst),
        1,
        "both operator streams reuse one storage plan"
    );
    assert_eq!(
        segment.native_scan_count(),
        1,
        "actual common native provider plans exactly once"
    );
}

async fn add_csv_segment(
    catalog: &Arc<RwLock<Catalog>>,
    root: &Path,
    name: &str,
    rows: &str,
) -> String {
    let csv = root.join(format!("{name}.csv"));
    std::fs::write(&csv, rows).unwrap();
    let (schema, metadata) = common::seal_test_segment(
        &*common::local_warehouse_sink(root).await,
        root,
        "events",
        &csv,
        None,
        Default::default(),
        Default::default(),
    )
    .await;
    let id = metadata.id.clone();
    let mut catalog = catalog.write().unwrap();
    if catalog.get_table("events").is_none() {
        catalog.create_table("events", schema).unwrap();
    }
    catalog.add_segment("events", metadata).unwrap();
    id
}

/// The sealed data file of segment `id`, as the catalog records it.
fn sealed_data_file(catalog: &Arc<RwLock<Catalog>>, id: &str) -> String {
    sealed_metadata(catalog, id).parquet_location
}

fn sealed_metadata(
    catalog: &Arc<RwLock<Catalog>>,
    id: &str,
) -> rust_olap::catalog::SegmentMetadata {
    catalog
        .read()
        .unwrap()
        .get_table("events")
        .unwrap()
        .segments()
        .iter()
        .find(|segment| segment.id == id)
        .cloned()
        .expect("sealed segment in the catalog")
}

/// A segment over the sealed data file of `id`, its indexes loading from the
/// segment directory through `star_tree_cache`.
fn sealed_segment(
    catalog: &Arc<RwLock<Catalog>>,
    root: &Path,
    id: &str,
    schema: SchemaRef,
    star_tree: Option<StarTreeConfig>,
    bitmap: Option<Arc<RoaringBitmap>>,
    star_tree_cache: Arc<StarTreeIndexCache>,
) -> ParquetSegment {
    let metadata = sealed_metadata(catalog, id);
    let location = metadata.parquet_location;
    let size = std::fs::metadata(&location).unwrap().len();
    ParquetSegment::with_index_cache_and_location(
        root.join("tables/events").join(id),
        schema,
        star_tree,
        bitmap,
        metadata.row_count,
        star_tree_cache,
        None,
        None,
        None,
        location,
        size,
    )
}

fn indexed_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec!["id".to_owned()],
        metric_aggregations: vec![MetricAggregation {
            column: "v".to_owned(),
            functions: vec![AggregationFunction::Sum],
        }],
        max_leaf_records: 1,
    }
}

async fn mixed_index_fixture() -> (
    tempfile::TempDir,
    SessionContext,
    BitmapRegistry,
    std::path::PathBuf,
    Arc<rust_olap::column_cache::DecodedColumnCache>,
    Arc<RwLock<Catalog>>,
) {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let cache = Arc::new(rust_olap::column_cache::DecodedColumnCache::new(
        4 * 1024 * 1024,
    ));
    let catalog = Arc::new(RwLock::new(Catalog::new(root)));
    let indexed = add_csv_segment(&catalog, root, "indexed", "id,v\na,10\nb,20\n").await;
    let fallback = add_csv_segment(&catalog, root, "fallback", "id,v\nc,30\nd,40\n").await;
    let config = indexed_config();
    catalog
        .write()
        .unwrap()
        .apply_config("events", |s| s.star_tree = Some(config.clone()))
        .unwrap();
    common::build_star_tree_for_sealed_segment(
        &catalog,
        &root.join("tables/events").join(&indexed),
        &config,
        None,
    )
    .await;
    let registry = new_bitmap_registry();
    register_bitmap(&registry, "events", &indexed, (0u32..2).collect()).unwrap();
    let bitmap = get_bitmap(&registry, "events", &indexed).unwrap();
    let schema = catalog_schema(&catalog);
    let segments = vec![
        Arc::new(sealed_segment(
            &catalog,
            root,
            &indexed,
            Arc::clone(&schema),
            Some(config.clone()),
            Some(Arc::clone(&bitmap)),
            Arc::new(StarTreeIndexCache::new(1 << 20)),
        )),
        Arc::new(sealed_segment(
            &catalog,
            root,
            &fallback,
            Arc::clone(&schema),
            Some(config),
            None,
            Arc::new(StarTreeIndexCache::new(0)),
        )),
    ];
    let planner_sink = common::planner_sink(&root);
    let planner = SegmentQueryPlanner::new(
        Arc::clone(&catalog),
        root.to_owned(),
        Arc::new(StarTreeIndexCache::new(1 << 20)),
        None,
        None,
        None,
        Arc::clone(&planner_sink),
    )
    .with_bitmap_registry(Arc::clone(&registry))
    .with_column_cache(Arc::clone(&cache));
    let mut parts = rust_olap::session::SessionParts::new(
        StarTreeOptimizer::new(Arc::clone(&catalog)),
        StarTreeQueryPlanner {
            extension_planners: vec![Arc::new(planner)],
        },
        Arc::clone(&planner_sink),
    );
    parts.config = rust_olap::default_session_config().with_extension(Arc::clone(&cache));
    let ctx = rust_olap::session::build_session(parts).expect("build FlareDB session");
    ctx.register_table(
        "events",
        Arc::new(SegmentTable::new(
            schema,
            segments,
            Arc::new(ParquetMetadataCache::new(16)),
        )),
    )
    .unwrap();
    let directory = root.join("tables/events").join(indexed);
    (tmp, ctx, registry, directory, cache, catalog)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn late_validity_publication_does_not_change_the_started_plan() {
    let (_tmp, ctx, registry, directory, cache, _catalog) = mixed_index_fixture().await;
    let indexed_id = directory.file_name().unwrap().to_str().unwrap().to_owned();
    let plan = ctx
        .sql("SELECT SUM(v) FROM events")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let path = extract_query_path(&plan);
    assert_eq!(
        path.path,
        QueryPath::SegmentQuery,
        "real configured optimizer must rewrite aggregation"
    );
    assert_eq!(
        path.indexed_segments, 1,
        "indexed A must be classified before invalidation"
    );
    assert_eq!(
        path.scan_segments, 1,
        "unindexed B must enter prepared batched fallback"
    );
    publish_invalidation(&registry, "events", &indexed_id, [1]);
    let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .unwrap();
    assert_eq!(
        integer_result(&batches[0], 0),
        100,
        "the started plan keeps its all-live generation: index A30 plus fallback B70"
    );
    assert_eq!(
        cache.stats().decoded_rows,
        2,
        "only the unindexed segment decodes rows for the started plan"
    );
    let fresh = ctx
        .sql("SELECT SUM(v) FROM events")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        integer_result(&fresh[0], 0),
        80,
        "fresh admission observes invalidation"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_old_object_never_uses_replacement_sidecar_row_positions() {
    use object_store::ObjectStoreExt as _;
    use object_store::memory::InMemory;
    use object_store::path::Path as ObjectPath;
    use rust_olap::index_cache::InvertedIndexCache;
    use rust_olap::inverted_index::build_and_write;

    let tmp = tempfile::tempdir().unwrap();
    let directory = tmp.path().join("tables/events/segment");
    std::fs::create_dir_all(&directory).unwrap();
    let schema = schema();
    let batch = |ids: Vec<i64>, values: Vec<i64>| {
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(Int64Array::from(values)),
            ],
        )
        .unwrap()
    };
    let original = batch(vec![1, 2], vec![10, 20]);
    let mut writer = ArrowWriter::try_new(Vec::new(), Arc::clone(&schema), None).unwrap();
    writer.write(&original).unwrap();
    let bytes = writer.into_inner().unwrap();
    let size = u64::try_from(bytes.len()).unwrap();
    build_and_write(&directory, &[original], &["id".to_owned()]).unwrap();
    let inverted_cache = Arc::new(InvertedIndexCache::new(1 << 20));
    let segment = Arc::new(ParquetSegment::with_index_cache_and_location(
        directory.clone(),
        Arc::clone(&schema),
        None,
        None,
        2,
        Arc::new(StarTreeIndexCache::new(1 << 20)),
        Some(Arc::clone(&inverted_cache)),
        None,
        None,
        "s3://generation-test/original.parquet".to_owned(),
        size,
    ));
    let store = InMemory::new();
    store
        .put(&ObjectPath::from("original.parquet"), bytes.into())
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.runtime_env().register_object_store(
        &url::Url::parse("s3://generation-test/").unwrap(),
        Arc::new(store),
    );
    rust_olap::file_lifetime::with_local_mutation(|| {
        std::fs::rename(&directory, directory.with_extension("old"))?;
        std::fs::create_dir_all(&directory)?;
        build_and_write(
            &directory,
            &[batch(vec![2, 1], vec![200, 100])],
            &["id".to_owned()],
        )
    })
    .unwrap();
    ctx.register_table("events", segment.scan_provider())
        .unwrap();
    let rows = ctx
        .sql("SELECT v FROM events WHERE id = 1")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert_eq!(
        rows[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        10
    );
    assert_eq!(segment.native_scan_count(), 1);
    assert_eq!(
        inverted_cache.entry_count(),
        0,
        "replacement index must never load into old generation"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catalog_constructor_binds_bitmap_before_generation_publication_can_advance() {
    use datafusion::catalog::SchemaProvider as _;
    use rust_olap::index_cache::{BloomFilterCache, InvertedIndexCache};
    use rust_olap::schema_provider::OlapSchema;

    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let catalog = Arc::new(RwLock::new(Catalog::new(root)));
    let id = add_csv_segment(&catalog, root, "original", "id,v\na,10\nb,20\n").await;
    let registry = new_bitmap_registry();
    register_bitmap(&registry, "events", &id, std::iter::once(1).collect()).unwrap();
    let storage = Arc::new(
        OlapSchema::new(
            Arc::clone(&catalog),
            Arc::new(InvertedIndexCache::new(1 << 20)),
            Arc::new(BloomFilterCache::new(1 << 20)),
            None,
            Arc::new(ParquetMetadataCache::new(16)),
        )
        .with_bitmap_registry(Arc::clone(&registry)),
    );
    let handle = tokio::runtime::Handle::current();
    let old_provider = tokio::task::block_in_place(|| {
        let paused_bitmap_lookup = registry.write().unwrap();
        std::thread::scope(|scope| {
            let storage = Arc::clone(&storage);
            let constructor =
                scope.spawn(move || handle.block_on(storage.table("events")).unwrap().unwrap());
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            loop {
                if catalog.try_write().is_err() {
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "constructor must retain catalog generation while bitmap lookup is paused"
                );
                std::thread::yield_now();
            }
            drop(paused_bitmap_lookup);
            constructor.join().unwrap()
        })
    });
    let data_file = std::path::PathBuf::from(sealed_data_file(&catalog, &id));
    let schema = old_provider.schema();
    let replacement = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(datafusion::arrow::array::StringArray::from(vec!["b"])),
            Arc::new(Int64Array::from(vec![20])),
        ],
    )
    .unwrap();
    {
        let mut catalog = catalog.write().unwrap();
        rust_olap::file_lifetime::with_local_mutation(|| {
            std::fs::rename(&data_file, data_file.with_extension("old"))?;
            let file = data_file.clone();
            let mut writer = ArrowWriter::try_new(std::fs::File::create(&file)?, schema, None)?;
            writer.write(&replacement)?;
            writer.close()?;
            let mut metadata = catalog.get_table("events").unwrap().segments()[0].clone();
            metadata.row_count = 1;
            metadata.size_bytes = std::fs::metadata(file)?.len();
            catalog.remove_segment("events", &id)?;
            catalog.add_segment("events", metadata)?;
            register_bitmap(&registry, "events", &id, std::iter::once(0).collect())
        })
        .unwrap();
    }
    let ctx = SessionContext::new();
    ctx.register_table("old", old_provider).unwrap();
    let error = ctx
        .sql("SELECT v FROM old")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap_err();
    assert!(error.to_string().contains("generation changed"), "{error}");
    ctx.register_table("fresh", storage.table("events").await.unwrap().unwrap())
        .unwrap();
    let rows = ctx
        .sql("SELECT v FROM fresh")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert_eq!(
        integer_result(&rows[0], 0),
        20,
        "refreshed generation pairs new row positions with its new bitmap"
    );
}

async fn uncached_index_change_uses_admitted_generation(replace: bool) {
    let (tmp, ctx, registry, directory, cache, catalog) = mixed_index_fixture().await;
    let indexed_id = directory.file_name().unwrap().to_str().unwrap().to_owned();
    let plan = ctx
        .sql("SELECT SUM(v) FROM events")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    assert_eq!(extract_query_path(&plan).indexed_segments, 1);
    assert_eq!(cache.stats().decoded_rows, 0);
    let request = AggregationRequest {
        group_by: vec![],
        aggregates: vec![AggregateExpr {
            column: "v".to_owned(),
            function: AggFunction::Sum,
        }],
        predicates: vec![],
        range_predicates: vec![],
        exclusion_predicates: vec![],
        in_predicates: vec![],
    };
    let guard = sealed_segment(
        &catalog,
        tmp.path(),
        directory.file_name().unwrap().to_str().unwrap(),
        Arc::new(
            ctx.table("events")
                .await
                .unwrap()
                .schema()
                .as_arrow()
                .clone(),
        ),
        Some(indexed_config()),
        get_bitmap(&registry, "events", &indexed_id),
        Arc::new(StarTreeIndexCache::new(0)),
    );
    assert!(rust_olap::segment_query::Segment::can_use_index(
        &guard, &request
    ));
    assert!(rust_olap::segment_query::Segment::index_storage_available(
        &guard, &request
    ));
    if replace {
        let retired = directory.with_extension("retired");
        std::fs::rename(&directory, &retired).unwrap();
        std::fs::create_dir(&directory).unwrap();
        // The old plan must use its admitted data, even when the current path
        // now has a valid index for an unrelated generation.
        let config = indexed_config();
        common::build_star_tree_for_sealed_segment(&catalog, &directory, &config, None).await;
        std::fs::remove_dir_all(retired).unwrap();
    } else {
        std::fs::remove_file(
            directory.join(rust_olap::star_tree::optimizer::STAR_TREE_INDEX_FILENAME),
        )
        .unwrap();
    }
    assert!(!rust_olap::segment_query::Segment::index_storage_available(
        &guard, &request
    ));
    assert!(
        rust_olap::segment_query::Segment::query_prepared_index(&guard, &request).is_err(),
        "mutation between index classification and acquisition must not reopen live raw data"
    );
    assert_eq!(
        get_bitmap(&registry, "events", &indexed_id).unwrap().len(),
        2,
        "no validity mutation triggers fallback"
    );
    let rows = datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .unwrap();
    assert_eq!(integer_result(&rows[0], 0), 100);
    assert_eq!(
        cache.stats().decoded_rows,
        4,
        "index failure executes both admitted raw scans"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn uncached_index_removal_after_planning_uses_admitted_raw_fallback() {
    uncached_index_change_uses_admitted_generation(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sidecar_directory_replacement_after_planning_uses_admitted_raw_fallback() {
    uncached_index_change_uses_admitted_generation(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unchanged_genuine_index_stays_indexed_after_raw_admission() {
    let (_tmp, ctx, _registry, _directory, cache, _catalog) = mixed_index_fixture().await;
    let plan = ctx
        .sql("SELECT SUM(v) FROM events")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    assert_eq!(extract_query_path(&plan).indexed_segments, 1);
    assert_eq!(cache.stats().decoded_rows, 0);
    let rows = datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .unwrap();
    assert_eq!(integer_result(&rows[0], 0), 100);
    assert_eq!(
        cache.stats().decoded_rows,
        2,
        "only the unindexed segment decodes rows"
    );
}

struct RemoteIndexedFixture {
    _temporary: tempfile::TempDir,
    ctx: SessionContext,
    registry: BitmapRegistry,
    segment_id: String,
    location: String,
    retirement_key: String,
    decoded: Arc<rust_olap::column_cache::DecodedColumnCache>,
}

async fn publish_remote_fixture(
    catalog: &Arc<RwLock<Catalog>>,
    id: &str,
) -> (
    Arc<rust_olap::object_storage::ObjectStorageConfig>,
    String,
    u64,
) {
    use object_store::ObjectStoreExt as _;
    use object_store::path::Path as ObjectPath;

    let data_file = sealed_data_file(catalog, id);
    let bytes = std::fs::read(&data_file).unwrap();
    let size = u64::try_from(bytes.len()).unwrap();
    let config = Arc::new(rust_olap::object_storage::ObjectStorageConfig {
        endpoint: rust_olap::object_storage::IN_MEMORY_ENDPOINT.to_owned(),
        bucket: format!("native-admission-{}", ulid::Ulid::new()),
        access_key_id: "test".to_owned(),
        secret_access_key: "test".to_owned(),
        region: "us-east-1".to_owned(),
        allow_http: true,
    });
    let location = format!("s3://{}/immutable.parquet", config.bucket);
    rust_olap::object_storage::build_object_store(&config)
        .unwrap()
        .put(&ObjectPath::from("immutable.parquet"), bytes.into())
        .await
        .unwrap();
    std::fs::remove_file(&data_file).unwrap();
    {
        let mut catalog = catalog.write().unwrap();
        let mut metadata = catalog.get_table("events").unwrap().segments()[0].clone();
        metadata.parquet_location = location.clone();
        catalog.remove_segment("events", id).unwrap();
        catalog.add_segment("events", metadata).unwrap();
    }
    (config, location, size)
}

async fn remote_indexed_fixture() -> RemoteIndexedFixture {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path();
    let catalog = Arc::new(RwLock::new(Catalog::new(root)));
    let id = add_csv_segment(&catalog, root, "remote", "id,v\na,10\nb,20\n").await;
    let directory = root.join("tables/events").join(&id);
    let index = indexed_config();
    catalog
        .write()
        .unwrap()
        .apply_config("events", |s| s.star_tree = Some(index.clone()))
        .unwrap();
    common::build_star_tree_for_sealed_segment(&catalog, &directory, &index, None).await;
    let (config, location, size) = publish_remote_fixture(&catalog, &id).await;
    let authority = rust_olap::file_lifetime::remote_store_config_authority(&config).unwrap();
    let retirement_key = rust_olap::file_lifetime::scoped_remote_key(&authority, &location);
    let registry = new_bitmap_registry();
    register_bitmap(&registry, "events", &id, (0u32..2).collect()).unwrap();
    let bitmap = get_bitmap(&registry, "events", &id).unwrap();
    let decoded = Arc::new(rust_olap::column_cache::DecodedColumnCache::new(
        4 * 1024 * 1024,
    ));
    let planner_sink = common::planner_sink(&root);
    let planner = SegmentQueryPlanner::new(
        Arc::clone(&catalog),
        root.to_owned(),
        Arc::new(StarTreeIndexCache::new(1 << 20)),
        None,
        None,
        None,
        Arc::clone(&planner_sink),
    )
    .with_bitmap_registry(Arc::clone(&registry))
    .with_column_cache(Arc::clone(&decoded))
    .with_object_store_config(Arc::clone(&config));
    let mut parts = rust_olap::session::SessionParts::new(
        StarTreeOptimizer::new(Arc::clone(&catalog)),
        StarTreeQueryPlanner {
            extension_planners: vec![Arc::new(planner)],
        },
        Arc::clone(&planner_sink),
    );
    parts.config = rust_olap::default_session_config().with_extension(Arc::clone(&decoded));
    parts.object_store = Some(config.clone());
    let ctx = rust_olap::session::build_session(parts).expect("build FlareDB session");
    let schema = catalog_schema(&catalog);
    let segment = Arc::new(
        ParquetSegment::with_index_cache_and_location(
            directory,
            Arc::clone(&schema),
            Some(index),
            Some(Arc::clone(&bitmap)),
            2,
            Arc::new(StarTreeIndexCache::new(1 << 20)),
            None,
            None,
            None,
            location.clone(),
            size,
        )
        .with_object_store_config(config),
    );
    ctx.register_table(
        "events",
        Arc::new(SegmentTable::new(
            schema,
            vec![segment],
            Arc::new(ParquetMetadataCache::new(16)),
        )),
    )
    .unwrap();
    RemoteIndexedFixture {
        _temporary: temporary,
        ctx,
        registry,
        segment_id: id,
        location,
        retirement_key,
        decoded,
    }
}

async fn assert_native_remote_retirement(location: &str, expected: bool) {
    let location = location.to_owned();
    tokio::task::spawn_blocking(move || {
        assert_eq!(
            rust_olap::file_lifetime::try_retire_remote(&location).unwrap(),
            expected
        );
        if expected {
            rust_olap::file_lifetime::finish_remote_retirement(&location).unwrap();
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalidated_remote_plan_reads_the_admitted_object_before_retirement() {
    use futures::TryStreamExt as _;

    for cancel in [false, true] {
        let fixture = remote_indexed_fixture().await;
        // Publish the invalidation before planning: the captured generation
        // cannot use the star-tree, so execution must scan the admitted remote
        // object and the retirement accounting covers that read.
        publish_invalidation(&fixture.registry, "events", &fixture.segment_id, [1]);
        let plan = fixture
            .ctx
            .sql("SELECT SUM(v) FROM events")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        assert_eq!(extract_query_path(&plan).path, QueryPath::SegmentQuery);
        assert_eq!(extract_query_path(&plan).indexed_segments, 0);
        assert_eq!(extract_query_path(&plan).scan_segments, 1);
        assert_native_remote_retirement(&fixture.retirement_key, false).await;
        let mut stream =
            datafusion::physical_plan::execute_stream(Arc::clone(&plan), fixture.ctx.task_ctx())
                .unwrap();
        drop(plan);
        assert_native_remote_retirement(&fixture.retirement_key, false).await;
        if cancel {
            drop(stream);
        } else {
            let batch = stream.try_next().await.unwrap().unwrap();
            assert_eq!(integer_result(&batch, 0), 10);
            assert_eq!(
                fixture.decoded.stats().decoded_rows,
                0,
                "a validity row selection scans selectively instead of reusing complete cached columns"
            );
            assert!(stream.try_next().await.unwrap().is_none());
            assert_native_remote_retirement(&fixture.retirement_key, true).await;
            assert!(stream.try_next().await.unwrap().is_none());
            continue;
        }
        assert_native_remote_retirement(&fixture.retirement_key, true).await;
    }
}

#[derive(Debug)]
struct PausedNativeStore {
    inner: Arc<dyn object_store::ObjectStore>,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    cancelled: Arc<tokio::sync::Notify>,
    reads: AtomicUsize,
    completed: AtomicUsize,
}

struct CancelPendingNativeRead(Arc<tokio::sync::Notify>);
impl Drop for CancelPendingNativeRead {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

impl std::fmt::Display for PausedNativeStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("PausedNativeStore")
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for PausedNativeStore {
    async fn put_opts(
        &self,
        path: &object_store::path::Path,
        payload: object_store::PutPayload,
        options: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(path, payload, options).await
    }
    async fn put_multipart_opts(
        &self,
        path: &object_store::path::Path,
        options: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(path, options).await
    }
    async fn get_opts(
        &self,
        path: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if !options.head {
            self.reads.fetch_add(1, Ordering::SeqCst);
            let _cancelled = CancelPendingNativeRead(Arc::clone(&self.cancelled));
            self.entered.notify_one();
            self.release.notified().await;
            self.completed.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.get_opts(path, options).await
    }
    fn delete_stream(
        &self,
        paths: futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>> {
        self.inner.delete_stream(paths)
    }
    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_active_native_aggregate_cancels_pending_remote_io_and_releases_admission() {
    use futures::TryStreamExt as _;

    let fixture = remote_indexed_fixture().await;
    // The captured generation cannot use the index, so execution must read the
    // remote object that this test pauses.
    publish_invalidation(&fixture.registry, "events", &fixture.segment_id, [1]);
    let plan = fixture
        .ctx
        .sql("SELECT SUM(v) FROM events")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let mut authority = url::Url::parse(&fixture.location).unwrap();
    authority.set_path("/");
    let store = Arc::new(PausedNativeStore {
        inner: fixture
            .ctx
            .runtime_env()
            .object_store(
                datafusion::execution::object_store::ObjectStoreUrl::parse(authority.as_str())
                    .unwrap(),
            )
            .unwrap(),
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
        cancelled: Arc::new(tokio::sync::Notify::new()),
        reads: AtomicUsize::new(0),
        completed: AtomicUsize::new(0),
    });
    fixture.ctx.runtime_env().register_object_store(
        &authority,
        Arc::clone(&store) as Arc<dyn object_store::ObjectStore>,
    );
    let mut stream =
        datafusion::physical_plan::execute_stream(Arc::clone(&plan), fixture.ctx.task_ctx())
            .unwrap();
    drop(plan);
    let entered = store.entered.notified();
    tokio::pin!(entered);
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        tokio::select! {
            () = &mut entered => {},
            result = stream.try_next() => panic!("aggregate completed before the paused GET: {result:?}"),
        }
    }).await.expect("actual remote GET must begin");
    assert_native_remote_retirement(&fixture.retirement_key, false).await;
    assert!(store.reads.load(Ordering::SeqCst) > 0);
    drop(stream);
    tokio::time::timeout(
        std::time::Duration::from_secs(3),
        store.cancelled.notified(),
    )
    .await
    .expect("dropping operator must drop the active storage future");
    assert_native_remote_retirement(&fixture.retirement_key, true).await;
    let reads = store.reads.load(Ordering::SeqCst);
    store.release.notify_waiters();
    tokio::task::yield_now().await;
    assert_eq!(
        store.completed.load(Ordering::SeqCst),
        0,
        "cancelled GET must never resume"
    );
    assert_eq!(
        store.reads.load(Ordering::SeqCst),
        reads,
        "cancelled operator starts no further reads"
    );
}

fn mutable_upsert_batch(schema: SchemaRef, id: &str, value: i64) -> RecordBatch {
    let ids = datafusion::arrow::compute::cast(
        &datafusion::arrow::array::StringArray::from(vec![id]),
        schema.field(0).data_type(),
    )
    .unwrap();
    RecordBatch::try_new(schema, vec![ids, Arc::new(Int64Array::from(vec![value]))]).unwrap()
}

async fn mutable_sealed_upsert_fixture() -> (
    tempfile::TempDir,
    SessionContext,
    Arc<rust_olap::ingestion::mutable_segment::MutableSegment>,
    BitmapRegistry,
    String,
) {
    use rust_olap::ingestion::mutable_segment::MutableSegment;
    use rust_olap::ingestion::mutable_table_provider::MutableTableProvider;
    use std::collections::HashMap;

    let temporary = tempfile::tempdir().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::new(temporary.path())));
    let sealed = add_csv_segment(&catalog, temporary.path(), "sealed", "id,v\nkey,10\n").await;
    catalog
        .write()
        .unwrap()
        .apply_config("events", |s| {
            s.upsert = Some(rust_olap::upsert::UpsertConfig {
                mode: rust_olap::upsert::UpsertMode::Full,
                primary_key_columns: vec!["id".to_owned()],
                comparison_column: None,
                max_entries: None,
            })
        })
        .unwrap();
    let schema = catalog_schema(&catalog);
    let registry = new_bitmap_registry();
    register_bitmap(&registry, "events", &sealed, std::iter::once(0).collect()).unwrap();
    let bitmap = get_bitmap(&registry, "events", &sealed).unwrap();
    let mutable = Arc::new(MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0));
    mutable
        .append(mutable_upsert_batch(Arc::clone(&schema), "other", 1), 1)
        .unwrap();
    let list = Arc::new(RwLock::new(vec![Arc::clone(&mutable)]));
    let mutable_registry = Arc::new(RwLock::new(HashMap::from([(
        "events".to_owned(),
        Arc::clone(&list),
    )])));
    let planner_sink = common::planner_sink(&temporary.path());
    let planner = SegmentQueryPlanner::new(
        Arc::clone(&catalog),
        temporary.path().to_owned(),
        Arc::new(StarTreeIndexCache::new(0)),
        None,
        None,
        None,
        Arc::clone(&planner_sink),
    )
    .with_bitmap_registry(Arc::clone(&registry))
    .with_mutable_segments(mutable_registry);
    let parts = rust_olap::session::SessionParts::new(
        StarTreeOptimizer::new(Arc::clone(&catalog)),
        StarTreeQueryPlanner {
            extension_planners: vec![Arc::new(planner)],
        },
        Arc::clone(&planner_sink),
    );
    let ctx = rust_olap::session::build_session(parts).expect("build FlareDB session");
    let immutable = Arc::new(sealed_segment(
        &catalog,
        temporary.path(),
        &sealed,
        Arc::clone(&schema),
        None,
        Some(Arc::clone(&bitmap)),
        Arc::new(StarTreeIndexCache::new(0)),
    ));
    let metadata = Arc::new(ParquetMetadataCache::new(16));
    let provider = MutableTableProvider::new(
        Arc::clone(&schema),
        Arc::new(
            SegmentTable::new(schema, vec![immutable], Arc::clone(&metadata))
                .with_validity_source(Arc::clone(&registry), "events".to_owned()),
        ),
        list,
        metadata,
    )
    .unwrap();
    ctx.register_table("events", Arc::new(provider)).unwrap();
    (temporary, ctx, mutable, registry, sealed)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admitted_mutable_and_sealed_snapshot_survives_completed_primary_key_replacement() {
    let (_temporary, ctx, mutable, registry, sealed_id) = mutable_sealed_upsert_fixture().await;
    let sql = "SELECT SUM(v), COUNT(*), DISTINCTCOUNTHLL(id) FROM events";
    let old = ctx
        .sql(sql)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    assert_eq!(extract_query_path(&old).path, QueryPath::SegmentQuery);
    assert_eq!(extract_query_path(&old).total_segments, 2);
    let schema = ctx.table_provider("events").await.unwrap().schema();
    // Finish both storage operations before resuming the prepared query. These
    // are the native append and immutable invalidation operations used by ingestion.
    rust_olap::file_lifetime::with_local_mutation(|| {
        mutable.append(mutable_upsert_batch(Arc::clone(&schema), "key", 20), 2)?;
        Ok(())
    })
    .unwrap();
    publish_invalidation(&registry, "events", &sealed_id, [0]);
    assert_eq!(mutable.num_rows(), 2);
    assert!(
        get_bitmap(&registry, "events", &sealed_id)
            .unwrap()
            .is_empty()
    );
    let old_rows = datafusion::physical_plan::collect(old, ctx.task_ctx())
        .await
        .unwrap();
    assert_eq!(
        integer_result(&old_rows[0], 0),
        11,
        "old admission retains sealed10 plus mutable1"
    );
    assert_eq!(
        integer_result(&old_rows[0], 1),
        2,
        "COUNT uses the same two admitted records"
    );
    assert_eq!(
        integer_result(&old_rows[0], 2),
        2,
        "HLL agrees with SUM and COUNT visibility"
    );
    let fresh = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    assert_eq!(
        integer_result(&fresh[0], 0),
        21,
        "fresh admission sees replacement20 plus unrelated1"
    );
    assert_eq!(integer_result(&fresh[0], 1), 2);
    assert_eq!(integer_result(&fresh[0], 2), 2);
}
