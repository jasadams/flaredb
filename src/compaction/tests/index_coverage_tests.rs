use super::*;
use crate::catalog::BloomFilterColumnConfig;
use crate::index_cache::{
    BloomFilterCache, InvertedIndexCache, RangeIndexCache, StarTreeIndexCache,
};
use crate::query_exec::SegmentQueryPlanner;
use crate::query_path::{QueryPath, extract_query_path};
use crate::schema_provider::OlapSchema;
use crate::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;

fn bloom_config() -> Vec<BloomFilterColumnConfig> {
    vec![BloomFilterColumnConfig {
        column: "id".to_owned(),
        fpp: 0.01,
        ndv: Some(4),
    }]
}

fn configure(catalog: &mut Catalog) {
    catalog
        .set_inverted_index_columns("users", vec!["name".to_owned()])
        .unwrap();
    catalog
        .set_range_index_columns("users", vec!["id".to_owned()])
        .unwrap();
    catalog
        .set_bloom_filter_columns("users", bloom_config())
        .unwrap();
    catalog.save().unwrap();
}

fn session(
    catalog: &Arc<RwLock<Catalog>>,
    root: &Path,
    bitmaps: &BitmapRegistry,
    remote: Option<&ObjectStorageConfig>,
) -> (
    SessionContext,
    Arc<InvertedIndexCache>,
    Arc<RangeIndexCache>,
) {
    let inverted = Arc::new(InvertedIndexCache::new(1024 * 1024));
    let range = Arc::new(RangeIndexCache::new(1024 * 1024));
    let bloom = Arc::new(BloomFilterCache::new(1024 * 1024));
    let mut schema = OlapSchema::new(
        Arc::clone(catalog),
        Arc::clone(&inverted),
        Arc::clone(&bloom),
        Some(Arc::clone(&range)),
        Arc::new(ParquetMetadataCache::new(0)),
    )
    .with_bitmap_registry(Arc::clone(bitmaps));
    let mut planner = SegmentQueryPlanner::new(
        Arc::clone(catalog),
        root.to_path_buf(),
        Arc::new(StarTreeIndexCache::new(1024 * 1024)),
        Some(Arc::clone(&inverted)),
        Some(bloom),
        Some(Arc::clone(&range)),
    )
    .with_bitmap_registry(Arc::clone(bitmaps));
    if let Some(config) = remote {
        planner = planner.with_object_store_config(Arc::new(config.clone()));
        schema = schema.with_object_store_config(Some(Arc::new(config.clone())));
    }
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_optimizer_rule(Arc::new(StarTreeOptimizer::new(Arc::clone(catalog))))
        .with_query_planner(Arc::new(StarTreeQueryPlanner {
            extension_planners: vec![Arc::new(planner)],
        }))
        .build();
    let context = SessionContext::new_with_state(state);
    context
        .catalog("datafusion")
        .unwrap()
        .register_schema("public", Arc::new(schema))
        .unwrap();
    (context, inverted, range)
}

async fn assert_indexed_count(context: &SessionContext, sql: &str, expected: i64) {
    let dataframe = context.sql(sql).await.unwrap();
    let plan = dataframe.create_physical_plan().await.unwrap();
    let path = extract_query_path(&plan);
    assert_eq!(path.path, QueryPath::InvertedCount, "{sql}");
    // The absent fixture tenant prunes the sole file before COUNT executes.
    // Its typed COUNT path reports zero selected segments truthfully.
    assert_eq!(path.indexed_segments, usize::from(expected != 0));
    assert_eq!(path.scan_segments, 0);
    let batches = datafusion::physical_plan::collect(plan, context.task_ctx())
        .await
        .unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    let counts = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(counts.value(0), expected, "{sql}");
}

fn assert_artifacts(catalog: &Arc<RwLock<Catalog>>, directory: &Path, segment: &str) {
    let catalog = catalog.read().unwrap();
    let table = catalog.get_table("users").unwrap();
    let metadata = table
        .segments()
        .iter()
        .find(|entry| entry.id == segment)
        .unwrap();
    assert_eq!(metadata.row_count, 2);
    assert_eq!(metadata.invalid_row_count, Some(0));
    assert_eq!(
        metadata.inverted_index_hash,
        Some(crate::catalog::compute_inverted_index_hash(&[
            "name".to_owned()
        ]))
    );
    assert_eq!(
        metadata.range_index_hash,
        Some(crate::catalog::compute_range_index_hash(&["id".to_owned()]))
    );
    assert_eq!(
        metadata.bloom_filter_hash,
        Some(crate::catalog::compute_bloom_filter_hash(&bloom_config()))
    );
    assert!(
        metadata.index_config_hash.is_none(),
        "upsert tables must not gain star-tree coverage"
    );
    let mut file = std::fs::File::open(directory.join("inverted.idx")).unwrap();
    let index = crate::inverted_index::InvertedIndex::read_from(&mut file).unwrap();
    assert_eq!(
        index
            .lookup("name", "tenant-a")
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![0]
    );
    assert_eq!(
        index
            .lookup("name", "tenant-b")
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![1]
    );
    assert!(index.lookup("name", "dead").is_none());
    let mut file = std::fs::File::open(directory.join("range_id.idx")).unwrap();
    let range = crate::range_bitmap::RangeBitmap::deserialize(&mut file).unwrap();
    assert_eq!(range.eq(2).iter().collect::<Vec<_>>(), vec![0]);
    assert_eq!(range.eq(4).iter().collect::<Vec<_>>(), vec![1]);
    let validity = ParquetSegment::load_bitmap(directory).unwrap().unwrap();
    assert_eq!(validity.iter().collect::<Vec<_>>(), vec![0, 1]);
}

fn assert_bloom_bytes(bytes: bytes::Bytes) {
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
    let metadata = reader.metadata();
    assert_eq!(metadata.file_metadata().num_rows(), 2);
    assert!(
        metadata
            .row_groups()
            .iter()
            .all(|group| group.column(0).bloom_filter_offset().is_some())
    );
}

struct LocalFixture {
    root: TempDir,
    catalog: Arc<RwLock<Catalog>>,
    bitmaps: BitmapRegistry,
    pk: PkIndexRegistry,
    providers: TableProviderRegistry,
    metadata: ParquetMetadataCache,
    deferred: DeferredDeleteQueue,
}

impl LocalFixture {
    fn new() -> Self {
        let root = TempDir::new().unwrap();
        let directory = write_test_segment(
            root.path(),
            "users",
            "indexed",
            &[1, 2, 3, 4],
            &["dead", "tenant-a", "dead", "tenant-b"],
            &[0, 1, 2, 3],
        );
        let (_, batches) = read_parquet_batches(&directory.join("data.parquet")).unwrap();
        crate::inverted_index::build_and_write(&directory, &batches, &["name".to_owned()]).unwrap();
        let mut catalog = Catalog::load(root.path()).unwrap();
        catalog
            .create_table_with_config("users", test_schema(), None, Some(test_upsert_config()))
            .unwrap();
        configure(&mut catalog);
        let mut metadata = segment_with_invalids("indexed", Utc::now(), 4, Some(2));
        // Matching hashes deliberately coexist with missing range artifacts and
        // old row-position inverted bitmaps. Compaction must build real artifacts.
        metadata.inverted_index_hash = Some(crate::catalog::compute_inverted_index_hash(&[
            "name".to_owned()
        ]));
        metadata.range_index_hash =
            Some(crate::catalog::compute_range_index_hash(&["id".to_owned()]));
        catalog.add_segment("users", metadata).unwrap();
        catalog.save().unwrap();
        let bitmaps = crate::bitmap_registry::new_bitmap_registry();
        crate::bitmap_registry::register_bitmap(
            &bitmaps,
            "users",
            "indexed",
            [1, 3].into_iter().collect(),
        )
        .unwrap();
        Self {
            root,
            catalog: Arc::new(RwLock::new(catalog)),
            bitmaps,
            pk: crate::upsert::new_pk_index_registry(),
            providers: crate::ingestion::mutable_table_provider::new_table_provider_registry(),
            metadata: ParquetMetadataCache::new(0),
            deferred: test_deferred_queue(),
        }
    }

    fn directory(&self) -> PathBuf {
        self.root.path().join("tables/users/indexed")
    }

    fn context(&self) -> CompactionContext<'_> {
        CompactionContext {
            catalog: &self.catalog,
            data_dir: self.root.path(),
            bitmap_registry: &self.bitmaps,
            pk_index_registry: &self.pk,
            provider_registry: &self.providers,
            parquet_metadata_cache: &self.metadata,
            decoded_column_cache: None,
            object_store_config: None,
            deferred_deletes: &self.deferred,
            orphan_grace: Duration::ZERO,
            retirement_mode: RetirementMode::Unmanaged,
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_compaction_restores_real_index_paths_and_new_doc_ids() {
    let fixture = LocalFixture::new();
    let before = std::fs::read(fixture.directory().join("data.parquet")).unwrap();
    tokio::task::block_in_place(|| compact_segment(&fixture.context(), "users", "indexed"))
        .unwrap();
    let after = std::fs::read(fixture.directory().join("data.parquet")).unwrap();
    assert_ne!(before, after);
    assert_bloom_bytes(after.into());
    let (context, inverted, range) = session(
        &fixture.catalog,
        fixture.root.path(),
        &fixture.bitmaps,
        None,
    );
    assert_indexed_count(
        &context,
        "SELECT COUNT(*) FROM users WHERE name = 'tenant-a'",
        1,
    )
    .await;
    assert!(
        inverted.miss_count() > 0,
        "execution must load the compacted inverted index"
    );
    assert_indexed_count(&context, "SELECT COUNT(*) FROM users WHERE id >= 3", 1).await;
    assert!(
        range.miss_count() > 0,
        "execution must load the compacted range index"
    );
    assert_artifacts(&fixture.catalog, &fixture.directory(), "indexed");
    // Restart uses the persisted truth, without a rebuild job or config reset.
    let recovered = Arc::new(RwLock::new(Catalog::load(fixture.root.path()).unwrap()));
    let (context, _, _) = session(&recovered, fixture.root.path(), &fixture.bitmaps, None);
    assert_indexed_count(
        &context,
        "SELECT COUNT(*) FROM users WHERE name = 'tenant-b'",
        1,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_compaction_restores_indexes_bound_to_new_object() {
    let fixture = tokio::task::block_in_place(RemoteRewriteFixture::new);
    {
        let mut catalog = fixture.catalog.write().unwrap();
        configure(&mut catalog);
    }
    let original = fixture.config.segment_url("users", "remote");
    tokio::task::block_in_place(|| compact_segment(&fixture.context(), "users", "remote")).unwrap();
    let location = fixture
        .catalog
        .read()
        .unwrap()
        .get_table("users")
        .unwrap()
        .segments()[0]
        .parquet_location
        .clone()
        .unwrap();
    assert_ne!(location, original);
    assert!(
        !fixture.directory().join("data.parquet").exists(),
        "remote compaction must retain the single remote raw-data copy"
    );
    let catalog = fixture.catalog.read().unwrap();
    let metadata = &catalog.get_table("users").unwrap().segments()[0];
    assert_eq!(
        metadata.inverted_index_hash,
        Some(crate::catalog::compute_inverted_index_hash(&[
            "name".to_owned()
        ]))
    );
    assert_eq!(
        metadata.range_index_hash,
        Some(crate::catalog::compute_range_index_hash(&["id".to_owned()]))
    );
    assert_eq!(
        metadata.bloom_filter_hash,
        Some(crate::catalog::compute_bloom_filter_hash(&bloom_config()))
    );
    drop(catalog);
    let store = crate::object_storage::build_object_store(&fixture.config).unwrap();
    let key = crate::object_storage::key_from_s3_url(&location, &fixture.config.bucket).unwrap();
    let bytes = store
        .get(&object_store::path::Path::from(key))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_bloom_bytes(bytes);
    let (context, inverted, range) = session(
        &fixture.catalog,
        fixture.root.path(),
        &fixture.bitmaps,
        Some(&fixture.config),
    );
    assert_indexed_count(&context, "SELECT COUNT(*) FROM users WHERE name = 'b'", 1).await;
    assert!(inverted.miss_count() > 0);
    assert_indexed_count(&context, "SELECT COUNT(*) FROM users WHERE id >= 3", 1).await;
    assert!(range.miss_count() > 0);
}

#[test]
fn changed_config_aborts_staged_index_publication_then_retries() {
    let fixture = LocalFixture::new();
    let directory = fixture.directory();
    let staging = directory.with_extension("compacting");
    let backup = directory.with_extension("old");
    let original = std::fs::read(directory.join("data.parquet")).unwrap();
    let (bitmap, rows, size, indexes) =
        stage_live_rows(&fixture.context(), "users", "indexed", &directory, &staging)
            .unwrap()
            .unwrap();
    fixture
        .catalog
        .write()
        .unwrap()
        .set_inverted_index_columns("users", vec!["id".to_owned()])
        .unwrap();
    let staged = StagedRewrite {
        segment_dir: &directory,
        staging_dir: &staging,
        backup_dir: &backup,
        bitmap_snapshot: &bitmap,
        live_row_count: rows,
        new_size: size,
        remote: None,
        indexes: &indexes,
    };
    assert!(!commit_segment_rewrite(&fixture.context(), "users", "indexed", &staged).unwrap());
    assert_eq!(
        std::fs::read(directory.join("data.parquet")).unwrap(),
        original
    );
    assert!(!staging.exists());
    compact_segment(&fixture.context(), "users", "indexed").unwrap();
    let mut file = std::fs::File::open(directory.join("inverted.idx")).unwrap();
    let index = crate::inverted_index::InvertedIndex::read_from(&mut file).unwrap();
    assert_eq!(
        index.lookup("id", "2").unwrap().iter().collect::<Vec<_>>(),
        vec![0]
    );
    assert_eq!(index.indexed_columns(), vec!["id"]);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn append_only_star_tree_is_rebuilt_from_compacted_rows() {
    use crate::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
    let fixture = LocalFixture::new();
    let config = StarTreeConfig {
        dimensions_split_order: vec!["name".to_owned()],
        metric_aggregations: vec![MetricAggregation {
            column: "id".to_owned(),
            functions: vec![AggregationFunction::Sum],
        }],
        max_leaf_records: 1,
    };
    // A legacy append-only segment with a validity bitmap is eligible for
    // direct native compaction; catalog invariants forbid star-tree+upsert.
    let mut catalog = Catalog::load(fixture.root.path()).unwrap();
    catalog.drop_table("users").unwrap();
    catalog
        .create_table_with_config("users", test_schema(), Some(config.clone()), None)
        .unwrap();
    configure(&mut catalog);
    catalog
        .add_segment(
            "users",
            segment_with_invalids("indexed", Utc::now(), 4, Some(2)),
        )
        .unwrap();
    catalog.save().unwrap();
    *fixture.catalog.write().unwrap() = catalog;
    tokio::task::block_in_place(|| compact_segment(&fixture.context(), "users", "indexed"))
        .unwrap();
    let catalog = fixture.catalog.read().unwrap();
    let metadata = &catalog.get_table("users").unwrap().segments()[0];
    assert_eq!(metadata.index_config_hash, Some(config.config_hash()));
    assert_eq!(
        metadata.index_size_bytes,
        Some(
            std::fs::metadata(fixture.directory().join("startree.idx"))
                .unwrap()
                .len()
        )
    );
    assert!(metadata.indexed_at.is_some());
    drop(catalog);
    let (context, _, _) = session(
        &fixture.catalog,
        fixture.root.path(),
        &fixture.bitmaps,
        None,
    );
    let plan = context
        .sql("SELECT name, SUM(id) AS total FROM users GROUP BY name ORDER BY name")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let path = extract_query_path(&plan);
    assert_eq!(path.path, QueryPath::SegmentQuery);
    assert_eq!(path.indexed_segments, 1);
    assert_eq!(path.scan_segments, 0);
    let batches = datafusion::physical_plan::collect(plan, context.task_ctx())
        .await
        .unwrap();
    let values: Vec<(String, i64)> = batches
        .iter()
        .flat_map(|batch| {
            let names = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let sums = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            (0..batch.num_rows())
                .map(|row| (names.value(row).to_owned(), sums.value(row)))
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(
        values,
        vec![("tenant-a".to_owned(), 2), ("tenant-b".to_owned(), 4)]
    );
}

#[test]
fn failed_index_build_cannot_publish_partial_generation_and_retry_restores_coverage() {
    let fixture = LocalFixture::new();
    let path = fixture.directory().join("data.parquet");
    let original = std::fs::read(&path).unwrap();
    let old_index = std::fs::read(fixture.directory().join("inverted.idx")).unwrap();
    let old_catalog = std::fs::read(fixture.root.path().join("catalog.json")).unwrap();
    // Simulate an older segment missing a subsequently configured column.
    let schema = Arc::new(Schema::new(vec![Field::new("name", DataType::Utf8, true)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(StringArray::from(vec![
            "dead", "tenant-a", "dead", "tenant-b",
        ]))],
    )
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let incompatible = std::fs::read(&path).unwrap();
    assert!(compact_segment(&fixture.context(), "users", "indexed").is_err());
    assert_eq!(std::fs::read(&path).unwrap(), incompatible);
    assert_eq!(
        std::fs::read(fixture.directory().join("inverted.idx")).unwrap(),
        old_index
    );
    assert_eq!(
        std::fs::read(fixture.root.path().join("catalog.json")).unwrap(),
        old_catalog
    );
    assert_eq!(
        crate::bitmap_registry::get_bitmap(&fixture.bitmaps, "users", "indexed")
            .unwrap()
            .read()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![1, 3]
    );
    std::fs::write(&path, original).unwrap();
    compact_segment(&fixture.context(), "users", "indexed").unwrap();
    assert_artifacts(&fixture.catalog, &fixture.directory(), "indexed");
}

#[test]
fn publication_failure_keeps_indexes_bound_to_the_durable_row_generation() {
    for failures in [1, 3, 2] {
        let fixture = LocalFixture::new();
        let directory = fixture.directory();
        let staging = directory.with_extension("compacting");
        let backup = directory.with_extension("old");
        let original_data = std::fs::read(directory.join("data.parquet")).unwrap();
        let original_index = std::fs::read(directory.join("inverted.idx")).unwrap();
        let (bitmap, rows, size, indexes) =
            stage_live_rows(&fixture.context(), "users", "indexed", &directory, &staging)
                .unwrap()
                .unwrap();
        let staged = StagedRewrite {
            segment_dir: &directory,
            staging_dir: &staging,
            backup_dir: &backup,
            bitmap_snapshot: &bitmap,
            live_row_count: rows,
            new_size: size,
            remote: None,
            indexes: &indexes,
        };
        let error = crate::catalog::with_directory_sync_failures(failures, || {
            swap_segment_and_live_state(
                &fixture.catalog,
                "users",
                "indexed",
                &fixture.bitmaps,
                &staged,
            )
        })
        .unwrap_err();
        assert_eq!(
            error.is::<crate::catalog::CatalogPublicationUncertain>(),
            failures != 1
        );
        if failures == 3 {
            assert!(Catalog::load(fixture.root.path()).is_err());
            assert_artifacts(&fixture.catalog, &directory, "indexed");
            continue;
        }
        let restarted = Arc::new(RwLock::new(Catalog::load(fixture.root.path()).unwrap()));
        if failures == 1 {
            assert_eq!(
                std::fs::read(directory.join("data.parquet")).unwrap(),
                original_data
            );
            assert_eq!(
                std::fs::read(directory.join("inverted.idx")).unwrap(),
                original_index
            );
            assert_eq!(
                restarted
                    .read()
                    .unwrap()
                    .get_table("users")
                    .unwrap()
                    .segments()[0]
                    .row_count,
                4
            );
        } else {
            assert_artifacts(&restarted, &directory, "indexed");
        }
    }
}

#[test]
fn uncertain_compaction_keeps_same_process_pk_locations_in_the_new_doc_space() {
    use crate::upsert::manager::{PartitionUpsertManager, SegmentRef};
    for failures in [1, 3, 2] {
        let fixture = LocalFixture::new();
        let mut manager = PartitionUpsertManager::new(vec!["id".to_owned()]);
        manager
            .rebuild_from_segments(&[("indexed".to_owned(), fixture.directory())])
            .unwrap();
        let manager = Arc::new(Mutex::new(manager));
        fixture
            .pk
            .write()
            .unwrap()
            .insert("users".to_owned(), Arc::clone(&manager));
        let error = crate::catalog::with_directory_sync_failures(failures, || {
            compact_segment(&fixture.context(), "users", "indexed")
        })
        .unwrap_err();
        assert_eq!(
            error.is::<crate::catalog::CatalogPublicationUncertain>(),
            failures != 1
        );
        let batch = RecordBatch::try_new(
            test_schema(),
            vec![
                Arc::new(Int64Array::from(vec![2])),
                Arc::new(StringArray::from(vec!["new"])),
            ],
        )
        .unwrap();
        let mut manager = manager.lock().unwrap();
        let key = manager.hash_primary_key(&batch, 0).unwrap();
        let previous = manager
            .add_record(
                key,
                SegmentRef::Immutable {
                    segment_id: "replacement".to_owned(),
                },
                0,
            )
            .unwrap();
        assert_eq!(previous.doc_id, if failures == 1 { 1 } else { 0 });
        if failures != 1 {
            assert!(
                fixture
                    .catalog
                    .read()
                    .unwrap()
                    .ensure_publication_ready()
                    .is_err()
            );
            assert_eq!(
                *crate::bitmap_registry::get_bitmap(&fixture.bitmaps, "users", "indexed")
                    .unwrap()
                    .read()
                    .unwrap(),
                [0, 1].into_iter().collect()
            );
        }
    }
}

#[test]
fn missing_physical_bloom_column_cannot_stamp_coverage() {
    let fixture = LocalFixture::new();
    fixture
        .catalog
        .write()
        .unwrap()
        .set_range_index_columns("users", Vec::new())
        .unwrap();
    fixture.catalog.read().unwrap().save().unwrap();
    let path = fixture.directory().join("data.parquet");
    let schema = Arc::new(Schema::new(vec![Field::new("name", DataType::Utf8, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(StringArray::from(vec![
            "dead", "tenant-a", "dead", "tenant-b",
        ]))],
    )
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let original_data = std::fs::read(&path).unwrap();
    let original_catalog = std::fs::read(fixture.root.path().join("catalog.json")).unwrap();
    assert!(compact_segment(&fixture.context(), "users", "indexed").is_err());
    assert_eq!(std::fs::read(&path).unwrap(), original_data);
    assert_eq!(
        std::fs::read(fixture.root.path().join("catalog.json")).unwrap(),
        original_catalog
    );
}

#[test]
fn missing_physical_inverted_column_cannot_stamp_coverage() {
    let fixture = LocalFixture::new();
    let path = fixture.directory().join("data.parquet");
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1, 2, 3, 4]))],
    )
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let original_data = std::fs::read(&path).unwrap();
    let original_index = std::fs::read(fixture.directory().join("inverted.idx")).unwrap();
    let original_catalog = std::fs::read(fixture.root.path().join("catalog.json")).unwrap();
    assert!(compact_segment(&fixture.context(), "users", "indexed").is_err());
    assert_eq!(std::fs::read(&path).unwrap(), original_data);
    assert_eq!(
        std::fs::read(fixture.directory().join("inverted.idx")).unwrap(),
        original_index
    );
    assert_eq!(
        std::fs::read(fixture.root.path().join("catalog.json")).unwrap(),
        original_catalog
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn canceled_staging_recovery_keeps_old_index_then_restores_new_coverage() {
    let fixture = LocalFixture::new();
    let directory = fixture.directory();
    let staging = directory.with_extension("compacting");
    let old_data = std::fs::read(directory.join("data.parquet")).unwrap();
    let old_index = std::fs::read(directory.join("inverted.idx")).unwrap();
    let staged = tokio::task::block_in_place(|| {
        stage_live_rows(&fixture.context(), "users", "indexed", &directory, &staging)
    })
    .unwrap()
    .unwrap();
    assert!(staging.join("inverted.idx").exists());
    drop(staged); // Cancellation before attachment: only private staging exists.
    recover_incomplete_compactions(fixture.root.path());
    assert!(!staging.exists());
    assert_eq!(
        std::fs::read(directory.join("data.parquet")).unwrap(),
        old_data
    );
    assert_eq!(
        std::fs::read(directory.join("inverted.idx")).unwrap(),
        old_index
    );
    let (context, _, _) = session(
        &fixture.catalog,
        fixture.root.path(),
        &fixture.bitmaps,
        None,
    );
    assert_indexed_count(
        &context,
        "SELECT COUNT(*) FROM users WHERE name = 'tenant-b'",
        1,
    )
    .await;
    tokio::task::block_in_place(|| compact_segment(&fixture.context(), "users", "indexed"))
        .unwrap();
    assert_artifacts(&fixture.catalog, &directory, "indexed");
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn indexed_compaction_retries_upsert_conflict_and_preserves_captured_count() {
    use crate::upsert::manager::{PartitionUpsertManager, SegmentRef};
    let fixture = LocalFixture::new();
    let directory = fixture.directory();
    let mut manager = PartitionUpsertManager::new(vec!["id".to_owned()]);
    manager
        .rebuild_from_segments(&[("indexed".to_owned(), directory.clone())])
        .unwrap();
    let manager = Arc::new(Mutex::new(manager));
    fixture
        .pk
        .write()
        .unwrap()
        .insert("users".to_owned(), Arc::clone(&manager));
    let (context, _, _) = session(
        &fixture.catalog,
        fixture.root.path(),
        &fixture.bitmaps,
        None,
    );
    let captured = context
        .sql("SELECT COUNT(*) FROM users WHERE name = 'tenant-b'")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    assert_eq!(extract_query_path(&captured).path, QueryPath::InvertedCount);
    let staging = directory.with_extension("compacting");
    let backup = directory.with_extension("old");
    let (bitmap, rows, size, indexes) = tokio::task::block_in_place(|| {
        stage_live_rows(&fixture.context(), "users", "indexed", &directory, &staging)
    })
    .unwrap()
    .unwrap();
    // Deterministic interleaving: ingestion wins after staging but before
    // compaction's manager+catalog critical section.
    let replacement = RecordBatch::try_new(
        test_schema(),
        vec![
            Arc::new(Int64Array::from(vec![4])),
            Arc::new(StringArray::from(vec!["new"])),
        ],
    )
    .unwrap();
    {
        let mut manager = manager.lock().unwrap();
        let key = manager.hash_primary_key(&replacement, 0).unwrap();
        let old = manager
            .add_record(
                key,
                SegmentRef::Immutable {
                    segment_id: "replacement".to_owned(),
                },
                0,
            )
            .unwrap();
        assert_eq!(old.doc_id, 3);
        crate::bitmap_registry::get_bitmap(&fixture.bitmaps, "users", "indexed")
            .unwrap()
            .write()
            .unwrap()
            .remove(old.doc_id);
    }
    let staged = StagedRewrite {
        segment_dir: &directory,
        staging_dir: &staging,
        backup_dir: &backup,
        bitmap_snapshot: &bitmap,
        live_row_count: rows,
        new_size: size,
        remote: None,
        indexes: &indexes,
    };
    assert!(
        !tokio::task::block_in_place(|| commit_segment_rewrite(
            &fixture.context(),
            "users",
            "indexed",
            &staged
        ))
        .unwrap()
    );
    assert!(!staging.exists());
    tokio::task::block_in_place(|| compact_segment(&fixture.context(), "users", "indexed"))
        .unwrap();
    // The captured result is frozen before the invalidation and rewrite.
    let old = datafusion::physical_plan::collect(captured, context.task_ctx())
        .await
        .unwrap();
    assert_eq!(
        old[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        1
    );
    let (fresh, inverted, _) = session(
        &fixture.catalog,
        fixture.root.path(),
        &fixture.bitmaps,
        None,
    );
    assert_indexed_count(
        &fresh,
        "SELECT COUNT(*) FROM users WHERE name = 'tenant-b'",
        0,
    )
    .await;
    assert_indexed_count(
        &fresh,
        "SELECT COUNT(*) FROM users WHERE name = 'tenant-a'",
        1,
    )
    .await;
    assert!(inverted.miss_count() > 0);
    let replacement = RecordBatch::try_new(
        test_schema(),
        vec![
            Arc::new(Int64Array::from(vec![2])),
            Arc::new(StringArray::from(vec!["new"])),
        ],
    )
    .unwrap();
    let mut manager = manager.lock().unwrap();
    let key = manager.hash_primary_key(&replacement, 0).unwrap();
    let old = manager
        .add_record(
            key,
            SegmentRef::Immutable {
                segment_id: "replacement".to_owned(),
            },
            1,
        )
        .unwrap();
    assert!(
        matches!(&old.segment_ref, SegmentRef::Immutable { segment_id } if segment_id == "indexed")
    );
    assert_eq!(
        old.doc_id, 0,
        "authoritative PK index must use the newly compacted row positions"
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_bloom_job_versions_data_and_refreshes_registered_live_provider() {
    remote_bloom_rewrite_case(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn managed_remote_bloom_journals_both_generations_and_preserves_captured_reader() {
    remote_bloom_rewrite_case(true).await;
}

async fn admitted_remote_provider_session(
    fixture: &RemoteRewriteFixture,
    provider: &Arc<crate::ingestion::mutable_table_provider::MutableTableProvider>,
) -> crate::managed_query::ManagedQuery {
    use datafusion::catalog::SchemaProvider as _;
    let schema = OlapSchema::new(
        Arc::clone(&fixture.catalog),
        Arc::new(InvertedIndexCache::new(1024 * 1024)),
        Arc::new(BloomFilterCache::new(1024 * 1024)),
        Some(Arc::new(RangeIndexCache::new(1024 * 1024))),
        Arc::new(ParquetMetadataCache::new(0)),
    )
    .with_bitmap_registry(Arc::clone(&fixture.bitmaps))
    .with_object_store_config(Some(Arc::new(fixture.config.clone())));
    schema
        .register_table("users".to_owned(), Arc::clone(provider) as _)
        .unwrap();
    let context = SessionContext::new_with_config(crate::default_session_config());
    crate::register_s3_object_store(&context, &fixture.config).unwrap();
    context
        .catalog("datafusion")
        .unwrap()
        .register_schema("public", Arc::new(schema))
        .unwrap();
    crate::managed_query::ManagedQuery::begin(&context, Some(Duration::from_secs(30)))
        .await
        .unwrap()
}

async fn remote_bloom_rewrite_case(managed: bool) {
    use crate::ingestion::mutable_table_provider::{MutableTableProvider, register_table_provider};
    use crate::table_provider::SegmentTable;
    let fixture = tokio::task::block_in_place(RemoteRewriteFixture::new);
    fixture
        .catalog
        .write()
        .unwrap()
        .set_bloom_filter_columns("users", bloom_config())
        .unwrap();
    let policy =
        crate::read_lifetime::ReaderPolicy::production_defaults("indexer-managed-test".to_owned())
            .unwrap();
    if managed {
        fixture
            .catalog
            .write()
            .unwrap()
            .set_reader_policy(&policy)
            .unwrap();
        tokio::task::block_in_place(|| {
            crate::reader_retirement::install_writer_gate(
                fixture.root.path(),
                policy.clone(),
                true,
                Arc::new(crate::reader_retirement::NativeRetirementAuthority {
                    data_dir: fixture.root.path().to_path_buf(),
                    policy: policy.clone(),
                    owned: None,
                    native_remote: true,
                }),
            )
            .unwrap();
        });
    }
    fixture.catalog.read().unwrap().save().unwrap();
    let original_location = fixture.metadata().parquet_location.unwrap();
    let (_, source_batches) =
        crate::object_storage::read_record_batches(&fixture.config, &original_location, None)
            .await
            .unwrap();
    let source_bitmap = crate::bitmap_registry::get_bitmap(&fixture.bitmaps, "users", "remote")
        .unwrap()
        .read()
        .unwrap()
        .clone();
    let mut manager = crate::upsert::manager::PartitionUpsertManager::new(vec!["id".to_owned()]);
    manager
        .rebuild_segment_index_from_batches("remote", &source_batches, Some(&source_bitmap))
        .unwrap();
    assert_eq!(
        manager.len(),
        2,
        "use the authoritative live PK rows for managed admission"
    );
    fixture
        .pk
        .write()
        .unwrap()
        .insert("users".to_owned(), Arc::new(Mutex::new(manager)));
    let metadata_cache = Arc::new(ParquetMetadataCache::new(0));
    let provider = Arc::new(
        MutableTableProvider::new(
            test_schema(),
            Arc::new(SegmentTable::new(
                test_schema(),
                Vec::new(),
                Arc::clone(&metadata_cache),
            )),
            Arc::new(RwLock::new(Vec::new())),
            metadata_cache,
        )
        .unwrap()
        .with_object_store_config(Some(Arc::new(fixture.config.clone())))
        .with_bitmap_registry(Arc::clone(&fixture.bitmaps))
        .with_upsert_registry(Arc::clone(&fixture.pk)),
    );
    provider
        .refresh_immutable_from_catalog(&fixture.catalog, "users")
        .unwrap();
    register_table_provider(&fixture.providers, "users", Arc::clone(&provider)).unwrap();
    let context = admitted_remote_provider_session(&fixture, &provider).await;
    let original = fixture.metadata().parquet_location.unwrap();
    let original_key =
        crate::object_storage::key_from_s3_url(&original, &fixture.config.bucket).unwrap();
    let store = crate::object_storage::build_object_store(&fixture.config).unwrap();
    let original_bytes = store
        .get(&object_store::path::Path::from(original_key))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let authority = crate::file_lifetime::remote_store_config_authority(&fixture.config).unwrap();
    let lease = crate::file_lifetime::acquire_remote(&crate::file_lifetime::scoped_remote_key(
        &authority, &original,
    ))
    .unwrap();
    let captured = context
        .plan(
            context
                .sql("SELECT id FROM users ORDER BY id")
                .await
                .unwrap(),
        )
        .await
        .unwrap();
    let mut indexer = crate::indexer::BackgroundIndexer::new(
        Arc::clone(&fixture.catalog),
        fixture.root.path().to_path_buf(),
    )
    .with_object_store_config(Some(Arc::new(fixture.config.clone())))
    .with_provider_registry(Arc::clone(&fixture.providers));
    indexer.submit(vec![crate::indexer::IndexJob {
        table_name: "users".to_owned(),
        segment_id: "remote".to_owned(),
        action: crate::indexer::IndexAction::BloomFilter {
            configs: bloom_config(),
            config_hash: crate::catalog::compute_bloom_filter_hash(&bloom_config()),
        },
    }]);
    indexer.start();
    indexer.shutdown().await;
    assert_eq!(indexer.status().completed, 1);
    let published = fixture.metadata();
    let location = published.parquet_location.unwrap();
    assert_ne!(location, original);
    assert_eq!(
        published.bloom_filter_hash,
        Some(crate::catalog::compute_bloom_filter_hash(&bloom_config()))
    );
    if managed {
        use sha2::{Digest as _, Sha256};
        let journal =
            crate::reader_retirement::RetirementCatalog::open(fixture.root.path(), policy, true)
                .unwrap();
        for identity in [&original, &location] {
            let root_id = format!("{:x}", Sha256::digest(identity.as_bytes()));
            assert!(
                crate::reader_retirement::writer_root_exists(fixture.root.path(), &root_id)
                    .unwrap()
            );
            let root = journal.get(&root_id).unwrap().unwrap();
            assert_eq!(root.identity, *identity);
            assert_eq!(root.objects, vec![identity.clone()]);
            assert_eq!(
                root.table_uuid,
                fixture
                    .catalog
                    .read()
                    .unwrap()
                    .get_table("users")
                    .unwrap()
                    .table_uuid()
            );
        }
        assert!(
            !crate::file_lifetime::try_retire_remote(&crate::file_lifetime::scoped_remote_key(
                &authority, &original
            ))
            .unwrap(),
            "captured predecessor lease must veto physical retirement"
        );
    }
    let new_key =
        crate::object_storage::key_from_s3_url(&location, &fixture.config.bucket).unwrap();
    let new_bytes = store
        .get(&object_store::path::Path::from(new_key))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(new_bytes).unwrap();
    assert_eq!(reader.metadata().file_metadata().num_rows(), 4);
    assert!(
        reader
            .metadata()
            .row_groups()
            .iter()
            .all(|group| group.column(0).bloom_filter_offset().is_some())
    );
    assert_eq!(
        store
            .get(&object_store::path::Path::from(original_key))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap(),
        original_bytes
    );
    {
        let _publication = provider.publication_fence().lock().unwrap();
        let catalog = fixture.catalog.read().unwrap();
        let selected = provider
            .validate_published_catalog_unfenced(catalog.get_table("users").unwrap())
            .unwrap();
        assert!(
            selected.contains("remote"),
            "registered provider must reference the new catalog object"
        );
    }
    let old = context
        .lifetime
        .run(datafusion::physical_plan::collect(
            captured,
            context.ctx.task_ctx(),
        ))
        .await
        .unwrap()
        .unwrap();
    let fresh_context = admitted_remote_provider_session(&fixture, &provider).await;
    let fresh = fresh_context
        .collect("SELECT id FROM users ORDER BY id")
        .await
        .unwrap();
    for batches in [old, fresh] {
        let values: Vec<i64> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(values, vec![2, 4]);
    }
    assert!(!fixture.directory().join("data.parquet").exists());
    drop(lease);
}
