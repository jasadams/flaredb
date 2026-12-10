//! FLA-110 acceptance tests: S3-backed segments against an in-process shared
//! in-memory object store ([`rust_olap::object_storage::IN_MEMORY_ENDPOINT`]).
//!
//! (A restart that rebuilds remote segments from Iceberg is covered by
//! `fla231_restart_from_iceberg_e2e`.)

use std::path::Path;
use std::sync::{Arc, RwLock};

use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::prelude::*;
use tempfile::TempDir;

use rust_olap::bitmap_registry::{self, BitmapRegistry};
use rust_olap::catalog::Catalog;
use rust_olap::object_storage::ObjectStorageConfig;
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
use rust_olap::query_exec::SegmentQueryPlanner;
use rust_olap::schema_provider::OlapSchema;
use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};

mod common;
use common::{in_memory_s3_config, s3_events_batch, s3_events_schema};

// ─── Fixtures ──────────────────────────────────────────────────────────────
//
// The S3 events schema/batch live in `tests/common` (shared with
// `tests/plan_baseline.rs`, FLA-194 finding 8).

// ─── Session wiring (mirrors recovery.rs / main.rs) ──────────────────────────

fn build_session(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    bitmaps: &BitmapRegistry,
    config: &Arc<ObjectStorageConfig>,
) -> SessionContext {
    let inverted_cache = Arc::new(rust_olap::index_cache::InvertedIndexCache::new(
        64 * 1024 * 1024,
    ));
    let bloom_cache = Arc::new(rust_olap::index_cache::BloomFilterCache::new(
        32 * 1024 * 1024,
    ));
    let pq_cache = Arc::new(ParquetMetadataCache::new(256));

    let olap_schema = OlapSchema::new(
        Arc::clone(catalog),
        Arc::clone(&inverted_cache),
        Arc::clone(&bloom_cache),
        None,
        Arc::clone(&pq_cache),
    )
    .with_object_store_config(Some(Arc::clone(config)));

    let optimizer = StarTreeOptimizer::new(Arc::clone(catalog));
    let index_cache = Arc::new(rust_olap::index_cache::StarTreeIndexCache::new(
        64 * 1024 * 1024,
    ));
    let planner_sink = common::planner_sink(&data_dir);
    let segment_query_planner = SegmentQueryPlanner::new(
        Arc::clone(catalog),
        data_dir.to_path_buf(),
        index_cache,
        Some(inverted_cache),
        Some(bloom_cache),
        None,
        Arc::clone(&planner_sink),
    )
    .with_bitmap_registry(Arc::clone(bitmaps))
    .with_object_store_config(Arc::clone(config));

    let query_planner = StarTreeQueryPlanner {
        extension_planners: vec![Arc::new(segment_query_planner)],
    };
    let mut parts =
        rust_olap::session::SessionParts::new(optimizer, query_planner, Arc::clone(&planner_sink));
    parts.object_store = Some(config.clone());
    let ctx = rust_olap::session::build_session(parts).expect("build FlareDB session");
    ctx.catalog("datafusion")
        .expect("default catalog")
        .register_schema("public", Arc::new(olap_schema))
        .expect("register schema");
    ctx
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla189_managed_remote_sealed_index_and_admitted_hot() {
    use rust_olap::ingestion::{
        mutable_segment::MutableSegment, mutable_table_provider::MutableTableProvider,
    };
    use rust_olap::query_path::{QueryPath, extract_query_path};
    use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
    let tmp = TempDir::new().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::new(tmp.path())));
    let schema = s3_events_schema();
    let config = in_memory_s3_config("fla189-managed-indexed-hot");
    let index = StarTreeConfig {
        dimensions_split_order: vec!["country".into()],
        metric_aggregations: vec![MetricAggregation {
            column: "*".into(),
            functions: vec![AggregationFunction::Count],
        }],
        max_leaf_records: 1,
    };
    {
        let mut cat = catalog.write().unwrap();
        cat.create_table("events", Arc::clone(&schema)).unwrap();
        cat.apply_config("events", |s| s.star_tree = Some(index.clone()))
            .unwrap();
    }
    let sink = common::s3_warehouse_sink(tmp.path(), &config, "warehouse").await;
    let metadata = common::seal_with(
        &sink,
        common::SealSpec::new(
            tmp.path(),
            "events",
            Arc::clone(&schema),
            vec![s3_events_batch(0, 8)],
            0,
            7,
        )
        .indexes(rust_olap::ingestion::flush::SealIndexConfig {
            star_tree: Some(&index),
            ..Default::default()
        }),
    )
    .await;
    assert!(!metadata.parquet_location.is_empty());
    assert!(
        !tmp.path()
            .join("tables/events")
            .join(&metadata.id)
            .join("data.parquet")
            .exists(),
        "remote fixture must not have local raw Parquet"
    );
    {
        let mut cat = catalog.write().unwrap();
        cat.add_segment("events", metadata).unwrap();
    }
    let bitmaps = bitmap_registry::new_bitmap_registry();
    let ctx = build_session(&catalog, tmp.path(), &bitmaps, &config);
    let source = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 8));
    source.append(s3_events_batch(8, 4), 11).unwrap();
    let cache = Arc::new(ParquetMetadataCache::new(0));
    let empty = Arc::new(rust_olap::table_provider::SegmentTable::new(
        Arc::clone(&schema),
        Vec::new(),
        Arc::clone(&cache),
    ));
    let provider = Arc::new(
        MutableTableProvider::new(
            Arc::clone(&schema),
            empty,
            Arc::new(RwLock::new(vec![Arc::clone(&source)])),
            cache,
        )
        .unwrap()
        .with_object_store_config(Some(Arc::clone(&config))),
    );
    provider
        .refresh_immutable_from_catalog(&catalog, "events")
        .unwrap();
    ctx.register_table("public.events", provider).unwrap();
    let query = rust_olap::managed_query::ManagedQuery::begin(&ctx, None)
        .await
        .unwrap();
    let sql = "SELECT country,COUNT(*) FROM events GROUP BY country ORDER BY country";
    let df = query.sql(sql).await.unwrap();
    source.append(s3_events_batch(12, 4), 15).unwrap();
    let plan = query.plan(df).await.unwrap();
    let path = extract_query_path(&plan);
    assert_eq!(path.path, QueryPath::SegmentQuery);
    assert_eq!(
        path.indexed_segments, 1,
        "remote sealed contribution must use its local star-tree index: {path:?}"
    );
    let batches = datafusion::physical_plan::collect(plan, query.ctx.task_ctx())
        .await
        .unwrap();
    let rows: Vec<(String, i64)> = batches
        .iter()
        .flat_map(|batch| {
            let countries = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let counts = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            (0..batch.num_rows())
                .map(|row| (countries.value(row).to_owned(), counts.value(row)))
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(
        rows,
        vec![
            ("BR".into(), 3),
            ("DE".into(), 3),
            ("JP".into(), 3),
            ("US".into(), 3)
        ],
        "captured hot contributes one row per country and later append is invisible"
    );
    assert_eq!(
        rust_olap::managed_query::ManagedQuery::begin(&ctx, None)
            .await
            .unwrap()
            .collect("SELECT COUNT(*) FROM events")
            .await
            .unwrap()[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        16
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fla191_managed_remote_legacy_count_falls_back_and_rebuilt_count_indexes() {
    use rust_olap::ingestion::{
        mutable_segment::MutableSegment, mutable_table_provider::MutableTableProvider,
    };
    use rust_olap::query_path::{QueryPath, extract_query_path};
    use rust_olap::star_tree::config::StarTreeConfig;
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fla191");
    let batch = datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        std::fs::File::open(fixtures.join("raw.parquet")).unwrap(),
    )
    .unwrap()
    .build()
    .unwrap()
    .next()
    .unwrap()
    .unwrap();
    let index: StarTreeConfig =
        serde_json::from_slice(&std::fs::read(fixtures.join("config.json")).unwrap()).unwrap();
    for legacy in [true, false] {
        let tmp = TempDir::new().unwrap();
        let catalog = Arc::new(RwLock::new(Catalog::new(tmp.path())));
        let schema = batch.schema();
        let config = in_memory_s3_config(if legacy {
            "fla191-legacy-nullable-count"
        } else {
            "fla191-rebuilt-nullable-count"
        });
        {
            let mut cat = catalog.write().unwrap();
            cat.create_table("events", Arc::clone(&schema)).unwrap();
            cat.apply_config("events", |s| s.star_tree = Some(index.clone()))
                .unwrap();
        }
        let sink = common::s3_warehouse_sink(tmp.path(), &config, "warehouse").await;
        let metadata = common::seal_with(
            &sink,
            common::SealSpec::new(
                tmp.path(),
                "events",
                Arc::clone(&schema),
                vec![batch.clone()],
                0,
                1,
            )
            .indexes(rust_olap::ingestion::flush::SealIndexConfig {
                star_tree: Some(&index),
                ..Default::default()
            }),
        )
        .await;
        let directory = tmp.path().join("tables/events").join(&metadata.id);
        assert!(!metadata.parquet_location.is_empty());
        assert!(
            !directory.join("data.parquet").exists(),
            "COUNT fallback must use shared S3 raw reader, no local copy"
        );
        if legacy {
            std::fs::copy(
                fixtures.join("legacy-star-tree.idx"),
                directory.join(rust_olap::star_tree::optimizer::STAR_TREE_INDEX_FILENAME),
            )
            .unwrap();
        }
        {
            let mut cat = catalog.write().unwrap();
            cat.add_segment("events", metadata).unwrap();
        }
        let bitmaps = bitmap_registry::new_bitmap_registry();
        let ctx = build_session(&catalog, tmp.path(), &bitmaps, &config);
        let source = Arc::new(MutableSegment::new(Arc::clone(&schema), 0, 2));
        let mut columns = batch.columns().to_vec();
        columns[4] = Arc::new(Int64Array::from(vec![Some(20), None]));
        columns[5] = Arc::new(StringArray::from(vec!["a", "b"]));
        source
            .append(
                RecordBatch::try_new(Arc::clone(&schema), columns).unwrap(),
                3,
            )
            .unwrap();
        let cache = Arc::new(ParquetMetadataCache::new(0));
        let empty = Arc::new(rust_olap::table_provider::SegmentTable::new(
            Arc::clone(&schema),
            Vec::new(),
            Arc::clone(&cache),
        ));
        let provider = Arc::new(
            MutableTableProvider::new(
                Arc::clone(&schema),
                empty,
                Arc::new(RwLock::new(vec![Arc::clone(&source)])),
                cache,
            )
            .unwrap()
            .with_object_store_config(Some(Arc::clone(&config))),
        );
        provider
            .refresh_immutable_from_catalog(&catalog, "events")
            .unwrap();
        ctx.register_table("public.events", provider).unwrap();
        let query = rust_olap::managed_query::ManagedQuery::begin(&ctx, None)
            .await
            .unwrap();
        let sql =
            "SELECT COUNT(duration_ms),COUNT(*),SUM(duration_ms) FROM events WHERE country = 'US'";
        let df = query.sql(sql).await.unwrap();
        source.append(batch.slice(0, 1), 4).unwrap();
        let plan = query.plan(df).await.unwrap();
        let path = extract_query_path(&plan);
        assert_eq!(path.path, QueryPath::SegmentQuery);
        assert_eq!(
            path.indexed_segments,
            usize::from(!legacy),
            "legacy nullable COUNT must use shared S3 fallback and rebuilt COUNT must really use its index: legacy={legacy}, {path:?}"
        );
        let results = datafusion::physical_plan::collect(plan, query.ctx.task_ctx())
            .await
            .unwrap();
        assert_eq!(results.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        let row = results.iter().find(|batch| batch.num_rows() > 0).unwrap();
        let values: Vec<_> = (0..3)
            .map(|column| {
                row.column(column)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0)
            })
            .collect();
        assert_eq!(
            values,
            vec![2, 4, 30],
            "admitted hot NULLs and remote sealed NULLs must be excluded without observing later append"
        );
    }
}
