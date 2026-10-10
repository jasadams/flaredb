//! Authoritative cold-key updates through real Parquet, validity, and SQL plans.
use std::path::Path;
use std::sync::{Arc, RwLock};

use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use rust_olap::bitmap_registry::{self, BitmapRegistry};
use rust_olap::catalog::Catalog;
use rust_olap::ingestion::flush::flush_batches;
use rust_olap::ingestion::mutable_segment::MutableSegment;
use rust_olap::query_exec::SegmentQueryPlanner;
use rust_olap::query_path::{QueryPath, extract_query_path};
use rust_olap::schema_provider::OlapSchema;
use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};
use rust_olap::upsert::manager::{PartitionUpsertManager, SegmentRef, SourcePosition};
use rust_olap::upsert::store::StoreConfig;
use rust_olap::upsert::{UpsertConfig, UpsertMode};

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tenant", DataType::Utf8, true),
        Field::new("category", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]))
}
fn batch(ids: &[i64], values: &[i64]) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(
                ids.iter()
                    .map(|id| {
                        if id % 3 == 0 {
                            None
                        } else {
                            Some("tenant|with/separators")
                        }
                    })
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                ids.iter()
                    .map(|id| if id % 2 == 0 { "even" } else { "odd" })
                    .collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(values.to_vec())),
        ],
    )
    .expect("typed batch")
}
fn ingest(
    manager: &mut PartitionUpsertManager,
    source: &Arc<MutableSegment>,
    rows: &RecordBatch,
    offset: i64,
    registry: &BitmapRegistry,
) {
    manager
        .prepare_append(source, source.partition(), rows)
        .expect("preappend validation");
    let first = source.append(rows.clone(), offset).expect("append");
    for row in 0..rows.num_rows() {
        let row_id = u32::try_from(row).expect("row extent");
        manager
            .apply_row(
                rows,
                row,
                source,
                first + row_id,
                SourcePosition {
                    partition: source.partition(),
                    offset,
                    row: row_id,
                },
                |old| {
                    match &old.segment_ref {
                        SegmentRef::Mutable(segment) => segment.invalidate_row(old.doc_id)?,
                        SegmentRef::Immutable { segment_id } => {
                            let bitmaps = registry.read().expect("registry");
                            bitmaps
                                .get("profiles")
                                .expect("table")
                                .get(segment_id.as_str())
                                .expect("segment")
                                .write()
                                .expect("bitmap")
                                .remove(old.doc_id);
                        }
                    }
                    Ok(())
                },
            )
            .expect("authoritative update");
    }
}
async fn seal(
    manager: &mut PartitionUpsertManager,
    source: &Arc<MutableSegment>,
    catalog: &Arc<RwLock<Catalog>>,
    registry: &BitmapRegistry,
    directory: &Path,
) -> String {
    let offset = source.latest_offset();
    let id = format!("profiles__p{}__o{offset}", source.partition());
    manager
        .begin_seal(source, &id)
        .expect("previsibility durable ordering");
    let (rows, _) = source.freeze_capture().expect("capture");
    let indexes = vec!["category".to_owned(), "tenant".to_owned()];
    let metadata = flush_batches(
        rows,
        "profiles",
        directory,
        schema(),
        None,
        Some(&indexes),
        None,
        None,
        Some("id"),
        None,
        source.partition(),
        offset,
        None,
    )
    .await
    .expect("write Parquet and indexes")
    .expect("nonempty segment");
    assert_eq!(metadata.id, id);
    let segment_dir = directory.join("tables/profiles").join(&id);
    manager
        .rebuild_from_segments(&[(id.clone(), segment_dir)])
        .expect("stream sorted locations");
    bitmap_registry::register_bitmap(
        registry,
        "profiles",
        &id,
        manager
            .segment_valid_doc_ids(&id)
            .expect("current ownership mask"),
    )
    .expect("register mask");
    {
        let mut catalog = catalog.write().expect("catalog");
        catalog
            .add_segment("profiles", metadata)
            .expect("publish segment");
        catalog.save().expect("durable catalog");
    }
    for (segment_id, bitmap) in registry
        .read()
        .expect("registry")
        .get("profiles")
        .expect("table")
        .iter()
    {
        let file = std::fs::File::create(
            directory
                .join("tables/profiles")
                .join(segment_id.as_str())
                .join("valid_docs.bitmap"),
        )
        .expect("bitmap file");
        bitmap
            .read()
            .expect("bitmap")
            .serialize_into(&file)
            .expect("persist mask");
        file.sync_all().expect("durable validity");
    }
    manager
        .commit_coverage(source.partition(), offset)
        .expect("published prefix");
    source.drop_flushed().expect("retire captured rows");
    manager
        .complete_seal(source, &id)
        .expect("complete capture");
    id
}
fn session(
    catalog: &Arc<RwLock<Catalog>>,
    registry: &BitmapRegistry,
    directory: &Path,
) -> SessionContext {
    let inverted = Arc::new(rust_olap::index_cache::InvertedIndexCache::new(1024 * 1024));
    let bloom = Arc::new(rust_olap::index_cache::BloomFilterCache::new(1024 * 1024));
    let metadata = Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0));
    let schema_provider = OlapSchema::new(
        Arc::clone(catalog),
        Arc::clone(&inverted),
        Arc::clone(&bloom),
        None,
        metadata,
    )
    .with_bitmap_registry(Arc::clone(registry));
    let planner = SegmentQueryPlanner::new(
        Arc::clone(catalog),
        directory.to_path_buf(),
        Arc::new(rust_olap::index_cache::StarTreeIndexCache::new(0)),
        Some(inverted),
        Some(bloom),
        None,
    )
    .with_bitmap_registry(Arc::clone(registry));
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_optimizer_rule(Arc::new(StarTreeOptimizer::new(Arc::clone(catalog))))
        .with_query_planner(Arc::new(StarTreeQueryPlanner {
            extension_planners: vec![Arc::new(planner)],
        }))
        .build();
    let ctx = SessionContext::new_with_state(state);
    ctx.catalog("datafusion")
        .expect("catalog")
        .register_schema("public", Arc::new(schema_provider))
        .expect("schema");
    ctx
}
async fn scalar_query(ctx: &SessionContext, sql: &str, expected: i64, path: QueryPath) {
    let frame = ctx.sql(sql).await.expect("SQL");
    let plan = frame.create_physical_plan().await.expect("physical plan");
    let info = extract_query_path(&plan);
    assert_eq!(info.path, path, "typed plan path for {sql}");
    if path == QueryPath::InvertedCount {
        assert_eq!(info.scan_segments, 0);
        assert_eq!(info.indexed_segments, 2);
    } else if path == QueryPath::SegmentQuery {
        assert_eq!(
            info.scan_segments, 2,
            "upsert SUM must read validity-filtered values"
        );
    }
    let output = datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .expect("execute");
    let values = output[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("Int64 scalar");
    assert_eq!(values.value(0), expected, "deduplicated result for {sql}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tiny_cache_composite_cold_update_after_restart_preserves_typed_sql_paths() {
    let directory = tempfile::tempdir().expect("directory");
    let catalog = Arc::new(RwLock::new(
        Catalog::load(directory.path()).expect("catalog"),
    ));
    {
        let mut catalog = catalog.write().expect("catalog");
        catalog
            .create_table_with_config(
                "profiles",
                schema(),
                None,
                Some(UpsertConfig {
                    mode: UpsertMode::Full,
                    primary_key_columns: vec!["id".into(), "tenant".into()],
                    comparison_column: None,
                    max_entries: Some(1),
                }),
            )
            .expect("table");
        catalog
            .set_inverted_index_columns("profiles", vec!["category".into(), "tenant".into()])
            .expect("indexes");
        catalog.save().expect("save");
    }
    let registry = bitmap_registry::new_bitmap_registry();
    let config = StoreConfig {
        cache_bytes: 1024,
        page_cache_bytes: 4096,
        rebuild_batch_bytes: 4096,
        max_key_bytes: 256,
        max_mutable_segments: 4,
    };
    let path = directory.path().join("tables/profiles/primary_keys.redb");
    let mut manager = PartitionUpsertManager::open(
        vec!["id".into(), "tenant".into()],
        None,
        &path,
        config,
        None,
    )
    .expect("manager");
    let source = Arc::new(MutableSegment::new_with_upsert(schema(), 0, 0));
    let ids = (0..200).collect::<Vec<i64>>();
    let values = ids.iter().map(|id| id + 100).collect::<Vec<_>>();
    ingest(&mut manager, &source, &batch(&ids, &values), 10, &registry);
    let old_id = seal(&mut manager, &source, &catalog, &registry, directory.path()).await;
    assert!(manager.cache_stats().expect("stats").evictions > 0);
    drop(manager);
    let mut manager = PartitionUpsertManager::open(
        vec!["id".into(), "tenant".into()],
        None,
        &path,
        config,
        None,
    )
    .expect("restart");
    manager.begin_rebuild().expect("discard mutable locations");
    manager
        .rebuild_from_segments(&[(
            old_id.clone(),
            directory.path().join("tables/profiles").join(&old_id),
        )])
        .expect("bounded recovery");
    manager
        .finish_rebuild()
        .expect("complete selected physical rebuild");
    let update = batch(&[0], &[10_000]);
    let old = manager
        .lookup(
            &manager
                .key(&update, 0)
                .expect("complete composite identity"),
        )
        .expect("cold disk lookup")
        .expect("old row");
    assert!(matches!(old.segment_ref, SegmentRef::Immutable { .. }));
    ingest(&mut manager, &source, &update, 11, &registry);
    seal(&mut manager, &source, &catalog, &registry, directory.path()).await;
    assert_eq!(manager.len().expect("cardinality"), 200);
    assert!(manager.cache_stats().expect("stats").bytes <= config.cache_bytes);
    let ctx = session(&catalog, &registry, directory.path());
    scalar_query(
        &ctx,
        "SELECT COUNT(*) FROM profiles",
        200,
        QueryPath::MetadataOnly,
    )
    .await;
    scalar_query(
        &ctx,
        "SELECT COUNT(*) FROM profiles WHERE category = 'even'",
        100,
        QueryPath::InvertedCount,
    )
    .await;
    scalar_query(
        &ctx,
        "SELECT SUM(value) FROM profiles WHERE category = 'even'",
        29_800,
        QueryPath::SegmentQuery,
    )
    .await;
    let output = ctx
        .sql("SELECT id, tenant, value FROM profiles WHERE id = 0 AND tenant IS NULL")
        .await
        .expect("typed null predicate")
        .collect()
        .await
        .expect("scan");
    assert_eq!(output.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert_eq!(
        output[0]
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("value")
            .value(0),
        10_000
    );
}
