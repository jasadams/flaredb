use super::*;
use object_store::ObjectStoreExt as _;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use std::sync::{Mutex, RwLock};

fn context(root: &std::path::Path, history: usize) -> LoopContext {
    context_with_allocator(root, history, None)
}

fn context_with_allocator(
    root: &std::path::Path,
    history: usize,
    allocator: Option<Arc<dyn crate::bitmap_registry::BitmapAllocator>>,
) -> LoopContext {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]));
    let mut catalog = Catalog::load(root).unwrap();
    catalog
        .create_table_with_config(
            "events",
            Arc::clone(&schema),
            None,
            Some(crate::upsert::UpsertConfig {
                mode: crate::upsert::UpsertMode::Full,
                primary_key_columns: vec!["id".to_owned()],
                comparison_column: None,
                max_entries: None,
            }),
        )
        .unwrap();
    let bitmaps = crate::bitmap_registry::new_bitmap_registry();
    if let Some(allocator) = allocator {
        crate::bitmap_registry::configure_bitmap_allocator(&bitmaps, allocator).unwrap();
    }
    let mut manager = PartitionUpsertManager::new(vec!["id".to_owned()]).unwrap();
    for index in 0..history {
        let id = format!("history-{index}");
        catalog
            .add_segment(
                "events",
                crate::catalog::SegmentMetadata {
                    id: id.clone(),
                    row_count: 10,
                    size_bytes: 100,
                    created_at: Utc::now(),
                    index_config_hash: None,
                    index_size_bytes: None,
                    indexed_at: None,
                    invalid_row_count: None,
                    inverted_index_hash: None,
                    bloom_filter_hash: None,
                    range_index_hash: None,
                    parquet_location: Some(format!("s3://history/{id}")),
                },
            )
            .unwrap();
        crate::bitmap_registry::register_durable_bitmap(&bitmaps, "events", &id, (0..10).collect())
            .unwrap();
        let key_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![i64::try_from(index).unwrap()])),
                Arc::new(Int64Array::from(vec![0])),
            ],
        )
        .unwrap();
        manager
            .index_segment_batches(&id, &[key_batch], None)
            .unwrap();
    }
    catalog.save().unwrap();
    let catalog = Arc::new(RwLock::new(catalog));
    let mutable = Arc::new(MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0));
    let cache = Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0));
    let table = Arc::new(crate::table_provider::SegmentTable::new(
        Arc::clone(&schema),
        vec![],
        Arc::clone(&cache),
    ));
    let provider = Arc::new(
        super::super::mutable_table_provider::MutableTableProvider::new(
            Arc::clone(&schema),
            table,
            Arc::new(RwLock::new(vec![Arc::clone(&mutable)])),
            cache,
        )
        .with_bitmap_registry(Arc::clone(&bitmaps)),
    );
    provider
        .refresh_immutable_from_catalog(&catalog, "events")
        .unwrap();
    LoopContext {
        pending_seal: tokio::sync::Mutex::new(None),
        loop_running: AtomicBool::new(false),
        loop_stopped: tokio::sync::Notify::new(),
        mutation_coordinator: super::super::mutation_coordination::TableMutationCoordinator::new(
            2, None,
        )
        .unwrap(),
        flush_requests: tokio::sync::Mutex::new(tokio::sync::mpsc::channel(1).1),
        worker_memory_pool: None,
        _kafka_prefetch_grant: None,
        seal_limiter: Arc::new(SealLimiter::new(1).unwrap()),
        shutdown: Arc::new(AtomicBool::new(false)),
        stats: Arc::new(IngestionStats::new()),
        config: IngestionConfig::new(
            String::new(),
            "events".to_owned(),
            "events".to_owned(),
            "test".to_owned(),
        ),
        schema: Arc::clone(&schema),
        deser_schema: schema,
        mutable_segment: mutable,
        catalog,
        data_dir: root.to_path_buf(),
        partition: 0,
        table_provider: provider,
        transforms: None,
        upsert_manager: Some(Arc::new(Mutex::new(manager))),
        health_registry: Arc::new(RwLock::new(std::collections::HashMap::new())),
        memory_pressure: Arc::new(AtomicU8::new(0)),
        segments_registry: Arc::new(RwLock::new(std::collections::HashMap::new())),
        bitmap_registry: bitmaps,
        object_store_config: None,
        iceberg_sink: None,
        validity_store: None,
    }
}

async fn append(ctx: &LoopContext, ids: Vec<i64>, values: Vec<i64>, offset: i64) {
    let gate = crate::bitmap_registry::publication_lock(&ctx.bitmap_registry, "events").unwrap();
    let _mutation = gate.lock().await;
    let batch = RecordBatch::try_new(
        Arc::clone(&ctx.schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(values)),
        ],
    )
    .unwrap();
    let mut prepared = validate_upsert(ctx, &batch).await.unwrap();
    let (first_row, activation) = ctx
        .mutable_segment
        .append_unpublished(&batch, offset)
        .unwrap();
    prepared.activation_scratch = activation;
    IngestionTask::process_upsert_batch(
        ctx.upsert_manager.as_ref().unwrap(),
        UpsertBatch {
            batch: &batch,
            start_row: first_row,
            source: SourcePosition {
                partition: ctx.partition,
                offset,
                row: 0,
            },
        },
        &ctx.mutable_segment,
        &ctx.bitmap_registry,
        "events",
        prepared,
        Arc::clone(&ctx.table_provider),
    )
    .await
    .unwrap();
}

async fn validate_upsert(ctx: &LoopContext, batch: &RecordBatch) -> Result<PreparedUpsert> {
    IngestionTask::validate_upsert_batch(
        Arc::clone(ctx.upsert_manager.as_ref().unwrap()),
        Arc::clone(&ctx.mutable_segment),
        ctx.partition,
        batch.clone(),
        Arc::clone(&ctx.bitmap_registry),
        "events".to_owned(),
    )
    .await
}

#[derive(Debug, Default)]
struct DenyResident {
    denied: AtomicBool,
    denied_attempts: std::sync::atomic::AtomicUsize,
    transient_attempts: std::sync::atomic::AtomicUsize,
}

impl crate::bitmap_registry::BitmapAllocator for DenyResident {
    fn reserve(&self, _: usize) -> Result<Box<dyn std::fmt::Debug + Send + Sync>> {
        if self.denied.load(Ordering::Acquire) {
            self.denied_attempts.fetch_add(1, Ordering::Relaxed);
            anyhow::bail!("resident admission denied by fixture");
        }
        Ok(Box::new(()))
    }

    fn reserve_transient(&self, _: usize) -> Result<Box<dyn std::fmt::Debug + Send + Sync>> {
        self.transient_attempts.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(()))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disk_upsert_admission_denial_precedes_mutation_and_funded_updates_progress() {
    let temporary = tempfile::tempdir().unwrap();
    let policy = Arc::new(DenyResident::default());
    let ctx = context_with_allocator(temporary.path(), 0, Some(policy.clone()));
    append(&ctx, vec![1], vec![10], 1).await;
    IngestionTask::flush_segment(&ctx).await.unwrap();
    let old = crate::bitmap_registry::get_bitmap(&ctx.bitmap_registry, "events", "events__p0__o1")
        .unwrap();
    let manager = ctx.upsert_manager.as_ref().unwrap();
    let batch = RecordBatch::try_new(
        Arc::clone(&ctx.schema),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Int64Array::from(vec![20])),
        ],
    )
    .unwrap();
    let gate = crate::bitmap_registry::publication_lock(&ctx.bitmap_registry, "events").unwrap();
    let _mutation = gate.lock().await;
    policy.denied.store(true, Ordering::Release);
    let denied = validate_upsert(&ctx, &batch).await.unwrap_err();
    assert!(denied.to_string().contains("resident admission denied"));
    assert_eq!(ctx.mutable_segment.num_rows(), 0);
    assert!(!manager.lock().unwrap().has_unresolved_updates().unwrap());
    assert!(old.read().unwrap().contains(0));
    assert_eq!(visible_values(ctx.table_provider.clone()).await, [10]);

    policy.denied.store(false, Ordering::Release);
    let mut prepared = validate_upsert(&ctx, &batch).await.unwrap();
    policy.denied.store(true, Ordering::Release);
    let (start_row, activation) = ctx.mutable_segment.append_unpublished(&batch, 2).unwrap();
    prepared.activation_scratch = activation;
    assert!(!ctx.mutable_segment.is_row_valid(start_row).unwrap());
    assert_eq!(visible_values(ctx.table_provider.clone()).await, [10]);
    IngestionTask::process_upsert_batch(
        manager,
        UpsertBatch {
            batch: &batch,
            start_row,
            source: SourcePosition {
                partition: ctx.partition,
                offset: 2,
                row: 0,
            },
        },
        &ctx.mutable_segment,
        &ctx.bitmap_registry,
        "events",
        prepared,
        Arc::clone(&ctx.table_provider),
    )
    .await
    .unwrap();
    assert!(!manager.lock().unwrap().has_unresolved_updates().unwrap());
    assert!(ctx.mutable_segment.is_row_valid(start_row).unwrap());
    assert!(!old.read().unwrap().contains(0));
    assert_eq!(visible_values(ctx.table_provider.clone()).await, [20]);
    let captured = crate::bitmap_registry::capture_validity(
        &ctx.bitmap_registry,
        "events",
        None,
        Some(ctx.partition),
    )
    .unwrap();
    assert_eq!(captured.len(), 1);
    assert_eq!(captured[0].segment_id, "events__p0__o1");
    assert!(!captured[0].bitmap.contains(0));
    crate::bitmap_registry::acknowledge_validity(&ctx.bitmap_registry, "events", &captured)
        .unwrap();
    assert!(
        crate::bitmap_registry::capture_validity(
            &ctx.bitmap_registry,
            "events",
            None,
            Some(ctx.partition),
        )
        .unwrap()
        .is_empty()
    );
    assert_eq!(policy.denied_attempts.load(Ordering::Relaxed), 1);
    assert!(policy.transient_attempts.load(Ordering::Relaxed) > 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fully_superseded_mutable_capture_retires_without_checkpointing() {
    let temporary = tempfile::tempdir().unwrap();
    let mut first = context(temporary.path(), 0);
    let other_root = tempfile::tempdir().unwrap();
    let second = second_partition_context(&mut first, other_root.path());
    let provider = Arc::clone(&first.table_provider);
    append(&first, vec![1], vec![10], 1).await;
    append(&second, vec![1], vec![20], 1).await;
    assert_eq!(first.mutable_segment.num_rows(), 1);
    assert!(!first.mutable_segment.is_row_valid(0).unwrap());
    assert_eq!(visible_values(provider.clone()).await, [20]);
    IngestionTask::flush_segment(&first).await.unwrap();
    assert_eq!(first.mutable_segment.num_rows(), 0);
    let manager = first.upsert_manager.as_ref().unwrap();
    assert!(!manager.lock().unwrap().is_sealing(&first.mutable_segment));
    assert!(!manager.lock().unwrap().has_unresolved_updates().unwrap());
    assert!(
        first
            .catalog
            .read()
            .unwrap()
            .get_table("events")
            .unwrap()
            .segments()
            .is_empty()
    );
    let checkpoint = OffsetCheckpoint::load(
        &temporary.path().join("tables/events/offsets.json"),
        "events",
    )
    .unwrap();
    assert_eq!(checkpoint.get(0), None);
    assert_eq!(checkpoint.get(1), None);
    assert_eq!(visible_values(provider.clone()).await, [20]);
    append(&first, vec![2], vec![30], 2).await;
    assert_eq!(first.mutable_segment.num_rows(), 1);
    assert!(first.mutable_segment.is_row_valid(0).unwrap());
    assert!(!manager.lock().unwrap().is_sealing(&first.mutable_segment));
    assert_eq!(visible_values(provider).await, [20, 30]);
}

fn second_partition_context(first: &mut LoopContext, root: &std::path::Path) -> LoopContext {
    let mut second = context(root, 0);
    second.partition = 1;
    second.mutable_segment = Arc::new(MutableSegment::new_with_upsert(
        Arc::clone(&first.schema),
        1,
        0,
    ));
    second.mutation_coordinator = Arc::clone(&first.mutation_coordinator);
    second.seal_limiter = Arc::clone(&first.seal_limiter);
    second.upsert_manager = first.upsert_manager.clone();
    second.catalog = Arc::clone(&first.catalog);
    second.bitmap_registry = Arc::clone(&first.bitmap_registry);
    second.data_dir = first.data_dir.clone();
    let cache = Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0));
    let cold = Arc::new(crate::table_provider::SegmentTable::new(
        Arc::clone(&first.schema),
        vec![],
        Arc::clone(&cache),
    ));
    let provider = Arc::new(
        super::super::mutable_table_provider::MutableTableProvider::new(
            Arc::clone(&first.schema),
            cold,
            Arc::new(RwLock::new(vec![
                Arc::clone(&first.mutable_segment),
                Arc::clone(&second.mutable_segment),
            ])),
            cache,
        )
        .with_bitmap_registry(Arc::clone(&first.bitmap_registry)),
    );
    provider
        .refresh_immutable_from_catalog(&first.catalog, "events")
        .unwrap();
    first.table_provider = Arc::clone(&provider);
    second.table_provider = provider;
    second
}

async fn visible_values(provider: Arc<dyn datafusion::catalog::TableProvider>) -> Vec<i64> {
    let query =
        datafusion::prelude::SessionContext::new_with_config(crate::default_session_config());
    query.register_table("events", provider).unwrap();
    let batches = query
        .sql("SELECT value FROM events ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect()
}

async fn memory_sink(root: &std::path::Path) -> Arc<crate::iceberg_sink::IcebergSink> {
    use iceberg::CatalogBuilder;
    use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
    std::fs::create_dir_all(root).unwrap();
    let catalog = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(iceberg::io::LocalFsStorageFactory))
        .load(
            "owned",
            std::collections::HashMap::from([(
                MEMORY_CATALOG_WAREHOUSE.to_owned(),
                root.to_str().unwrap().to_owned(),
            )]),
        )
        .await
        .unwrap();
    Arc::new(crate::iceberg_sink::IcebergSink::with_catalog(
        Arc::new(catalog),
        "flaredb",
    ))
}

fn shared_config() -> Arc<crate::object_storage::ObjectStorageConfig> {
    Arc::new(crate::object_storage::ObjectStorageConfig {
        endpoint: "memory://".to_owned(),
        bucket: uuid::Uuid::new_v4().to_string(),
        access_key_id: String::new(),
        secret_access_key: String::new(),
        region: "us-east-1".to_owned(),
        allow_http: true,
    })
}

async fn replica_values(
    sink: &crate::iceberg_sink::IcebergSink,
    shared: Arc<crate::object_storage::ObjectStorageConfig>,
    schema: datafusion::arrow::datatypes::SchemaRef,
) -> Vec<i64> {
    let registry = crate::iceberg_startree::IcebergStarTreeRegistry::new();
    registry.set_index_store(shared, "indexes").unwrap();
    let replica_bitmaps = crate::bitmap_registry::new_bitmap_registry();
    let replica_root = tempfile::tempdir().unwrap();
    let replica = sink
        .hydrate_replica_catalog(&registry, &replica_bitmaps, replica_root.path())
        .await
        .unwrap();
    let cache = Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0));
    let cold = Arc::new(crate::table_provider::SegmentTable::new(
        Arc::clone(&schema),
        vec![],
        Arc::clone(&cache),
    ));
    let provider = Arc::new(
        super::super::mutable_table_provider::MutableTableProvider::new(
            schema,
            cold,
            Arc::new(RwLock::new(vec![])),
            cache,
        )
        .with_bitmap_registry(replica_bitmaps),
    );
    provider
        .refresh_immutable_from_catalog(&Arc::new(RwLock::new(replica)), "events")
        .unwrap();
    visible_values(provider).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_m3_seals_bind_replacements_and_validity_to_same_snapshot() {
    let temporary = tempfile::tempdir().unwrap();
    let mut ctx = context(temporary.path(), 0);
    ctx.iceberg_sink = Some(memory_sink(&temporary.path().join("warehouse")).await);
    let shared = shared_config();
    ctx.validity_store = Some((Arc::clone(&shared), Arc::from("indexes")));
    append(&ctx, vec![1, 2], vec![10, 20], 1).await;
    IngestionTask::flush_segment(&ctx).await.unwrap();
    assert_eq!(
        visible_values(
            Arc::clone(&ctx.table_provider) as Arc<dyn datafusion::catalog::TableProvider>
        )
        .await,
        [10, 20]
    );
    let sink = ctx.iceberg_sink.as_ref().unwrap();
    let old_entries = sink
        .snapshot_validity_entries("events", &shared)
        .await
        .unwrap();
    append(&ctx, vec![1], vec![30], 2).await;
    // Writer sees its hot replacement; a replica still pins the first committed generation.
    assert_eq!(
        visible_values(
            Arc::clone(&ctx.table_provider) as Arc<dyn datafusion::catalog::TableProvider>
        )
        .await,
        [30, 20]
    );
    assert_eq!(
        crate::shared_validity::fetch_snapshot_entry(&shared, &old_entries["events__p0__o1"])
            .await
            .unwrap()
            .len(),
        2
    );
    IngestionTask::flush_segment(&ctx).await.unwrap();
    assert_eq!(
        visible_values(
            Arc::clone(&ctx.table_provider) as Arc<dyn datafusion::catalog::TableProvider>
        )
        .await,
        [30, 20]
    );
    let entries = sink
        .snapshot_validity_entries("events", &shared)
        .await
        .unwrap();
    assert_eq!(
        crate::shared_validity::fetch_snapshot_entry(&shared, &entries["events__p0__o1"])
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        crate::shared_validity::fetch_snapshot_entry(&shared, &old_entries["events__p0__o1"])
            .await
            .unwrap()
            .len(),
        2,
        "retained generation stays reproducible"
    );
    assert_eq!(
        replica_values(sink, shared, Arc::clone(&ctx.schema)).await,
        [30, 20]
    );
    let checkpoint = OffsetCheckpoint::load(
        &temporary.path().join("tables/events/offsets.json"),
        "events",
    )
    .unwrap();
    assert_eq!(checkpoint.get(0), Some(2));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "run executable in an enforced 512MiB cgroup; records finalization separately"]
async fn growing_history_fixed_ram_finalization_benchmark() {
    for history in [100, 1000, 10_000] {
        let temporary = tempfile::tempdir().unwrap();
        let ctx = context(temporary.path(), history);
        let checkpoint = std::fs::read(temporary.path().join("catalog.json")).unwrap();
        let mut samples = Vec::new();
        for seal in 0..16_i64 {
            append(
                &ctx,
                (0..64).map(|row| 1_000_000 + seal * 64 + row).collect(),
                (0..64).collect(),
                seal,
            )
            .await;
            let identity =
                crate::bitmap_registry::get_bitmap(&ctx.bitmap_registry, "events", "history-0")
                    .unwrap();
            {
                let mut bitmap = identity.write().unwrap();
                bitmap.remove(u32::try_from(seal % 10).unwrap());
                crate::bitmap_registry::mark_dirty(
                    &ctx.bitmap_registry,
                    "events",
                    "history-0",
                    &identity,
                )
                .unwrap();
            }
            std::fs::create_dir_all(temporary.path().join("tables/events/history-0")).unwrap();
            let (frozen, offset) = ctx.mutable_segment.freeze_capture().unwrap();
            IngestionTask::prepare_pk_capture(&ctx, frozen.is_empty(), offset)
                .await
                .unwrap();
            let meta = super::super::flush::flush_batches(
                frozen,
                "events",
                temporary.path(),
                Arc::clone(&ctx.schema),
                None,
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
            let counters = crate::bitmap_registry::work_counters(&ctx.bitmap_registry);
            let visits = ctx
                .upsert_manager
                .as_ref()
                .unwrap()
                .lock()
                .unwrap()
                .indexed_rows_visited();
            let updates = ctx.table_provider.descriptor_update_count();
            let started = std::time::Instant::now();
            IngestionTask::finalize_committed_segment(&ctx, meta, offset, None, None)
                .await
                .unwrap();
            samples.push(started.elapsed().as_secs_f64());
            let after = crate::bitmap_registry::work_counters(&ctx.bitmap_registry);
            assert_eq!((after.0 - counters.0, after.1 - counters.1), (1, 4));
            assert_eq!(
                ctx.upsert_manager
                    .as_ref()
                    .unwrap()
                    .lock()
                    .unwrap()
                    .indexed_rows_visited()
                    - visits,
                // Disk remap records source/target identity in O(1); the
                // retirement reader visits only the 64 newly sealed rows.
                64
            );
            assert_eq!(ctx.table_provider.descriptor_update_count() - updates, 1);
        }
        assert_eq!(
            checkpoint,
            std::fs::read(temporary.path().join("catalog.json")).unwrap(),
            "normal seals must not rewrite historical catalog descriptors"
        );
        samples.sort_by(f64::total_cmp);
        println!(
            "FLA148 history={history} samples={} median_finalization_ms={} max_finalization_ms={} bitmap_clones_per_seal=1 bitmap_writes_per_seal=4 pk_indexed_rows_per_seal=64 provider_updates_per_seal=1",
            samples.len(),
            samples[samples.len() / 2] * 1000.0,
            samples[samples.len() - 1] * 1000.0
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn another_partitions_hot_replacement_is_excluded_from_sealed_validity() {
    let temporary = tempfile::tempdir().unwrap();
    let mut first = context(temporary.path(), 0);
    let other_root = tempfile::tempdir().unwrap();
    let mut second = context(other_root.path(), 0);
    second.partition = 1;
    second.mutable_segment = Arc::new(MutableSegment::new_with_upsert(
        Arc::clone(&second.schema),
        1,
        0,
    ));
    second.catalog = Arc::clone(&first.catalog);
    second.data_dir = first.data_dir.clone();
    second.bitmap_registry = Arc::clone(&first.bitmap_registry);
    let cache = Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0));
    let cold = Arc::new(crate::table_provider::SegmentTable::new(
        Arc::clone(&first.schema),
        vec![],
        Arc::clone(&cache),
    ));
    let provider = Arc::new(
        super::super::mutable_table_provider::MutableTableProvider::new(
            Arc::clone(&first.schema),
            cold,
            Arc::new(RwLock::new(vec![
                Arc::clone(&first.mutable_segment),
                Arc::clone(&second.mutable_segment),
            ])),
            cache,
        )
        .with_bitmap_registry(Arc::clone(&first.bitmap_registry)),
    );
    first.table_provider = Arc::clone(&provider);
    second.table_provider = provider;
    let sink = memory_sink(&temporary.path().join("warehouse")).await;
    first.iceberg_sink = Some(Arc::clone(&sink));
    second.iceberg_sink = Some(Arc::clone(&sink));
    let shared = shared_config();
    first.validity_store = Some((Arc::clone(&shared), Arc::from("indexes")));
    second.validity_store = Some((Arc::clone(&shared), Arc::from("indexes")));
    append(&first, vec![1], vec![10], 1).await;
    IngestionTask::flush_segment(&first).await.unwrap();
    append(&second, vec![2], vec![20], 1).await;
    IngestionTask::flush_segment(&second).await.unwrap();
    append(&second, vec![2], vec![21], 2).await;
    append(&first, vec![1], vec![11], 2).await;
    IngestionTask::flush_segment(&first).await.unwrap();
    let entries = sink
        .snapshot_validity_entries("events", &shared)
        .await
        .unwrap();
    assert_eq!(
        crate::shared_validity::fetch_snapshot_entry(&shared, &entries["events__p0__o1"])
            .await
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        crate::shared_validity::fetch_snapshot_entry(&shared, &entries["events__p1__o1"])
            .await
            .unwrap()
            .len(),
        1,
        "B's old committed row remains visible until B's replacement commit"
    );
    assert_eq!(
        replica_values(&sink, Arc::clone(&shared), Arc::clone(&first.schema)).await,
        [11, 20],
        "replica must retain B's old row while B's replacement is only mutable"
    );
    IngestionTask::flush_segment(&second).await.unwrap();
    let entries = sink
        .snapshot_validity_entries("events", &shared)
        .await
        .unwrap();
    assert_eq!(
        crate::shared_validity::fetch_snapshot_entry(&shared, &entries["events__p1__o1"])
            .await
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        visible_values(
            Arc::clone(&first.table_provider) as Arc<dyn datafusion::catalog::TableProvider>
        )
        .await,
        [11, 21]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manifest_upload_failure_cannot_advance_iceberg_or_local_watermark() {
    let temporary = tempfile::tempdir().unwrap();
    let mut ctx = context(temporary.path(), 0);
    ctx.iceberg_sink = Some(memory_sink(&temporary.path().join("warehouse")).await);
    let shared = shared_config();
    ctx.validity_store = Some((shared, Arc::from("indexes")));
    append(&ctx, vec![1], vec![10], 1).await;
    IngestionTask::flush_segment(&ctx).await.unwrap();
    append(&ctx, vec![1], vec![20], 2).await;
    let (frozen, offset) = ctx.mutable_segment.freeze_capture().unwrap();
    let (_, delta) = IngestionTask::prepare_snapshot_validity(&ctx, true, offset, 1)
        .await
        .unwrap()
        .unwrap();
    let rejected = delta.rejecting_manifest_upload();
    let sink = ctx.iceberg_sink.as_ref().unwrap();
    let watermark = crate::iceberg_sink::OffsetWatermark::new("events", vec![(0, 2)]);
    let commit = crate::iceberg_sink::SegmentCommit {
        table: "events",
        arrow_schema: ctx.schema.as_ref(),
        batches: &frozen,
        segment_id: "events__p0__o2",
        watermark: &watermark,
        schema_id: 0,
        write_config: crate::iceberg_sink::SegmentWriteConfig::default(),
    };
    assert!(
        sink.commit_segment_with_validity(commit, Some(&rejected))
            .await
            .is_err()
    );
    assert_eq!(
        sink.current_watermark("events").await.unwrap().offsets,
        [(0, 1)]
    );
    assert_eq!(
        OffsetCheckpoint::load(
            &temporary.path().join("tables/events/offsets.json"),
            "events"
        )
        .unwrap()
        .get(0),
        Some(1)
    );
    assert_eq!(
        ctx.mutable_segment.num_rows(),
        1,
        "failed seal retains captured replacement"
    );
    IngestionTask::flush_segment(&ctx).await.unwrap();
    assert_eq!(
        sink.current_watermark("events").await.unwrap().offsets,
        [(0, 2)]
    );
    assert_eq!(
        visible_values(
            Arc::clone(&ctx.table_provider) as Arc<dyn datafusion::catalog::TableProvider>
        )
        .await,
        [20]
    );
}

#[path = "seal_fault_catalog.rs"]
mod seal_fault_catalog;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lost_success_response_then_head_advance_does_not_duplicate_retry() {
    use iceberg::CatalogBuilder;
    use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
    let temporary = tempfile::tempdir().unwrap();
    let mut ctx = context(temporary.path(), 0);
    let warehouse = temporary.path().join("warehouse");
    std::fs::create_dir_all(&warehouse).unwrap();
    let catalog = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(iceberg::io::LocalFsStorageFactory))
        .load(
            "owned",
            std::collections::HashMap::from([(
                MEMORY_CATALOG_WAREHOUSE.to_owned(),
                warehouse.to_str().unwrap().to_owned(),
            )]),
        )
        .await
        .unwrap();
    let faults = Arc::new(seal_fault_catalog::LostCommitResponse {
        inner: Arc::new(catalog),
        fail_next: AtomicBool::new(false),
    });
    let sink = Arc::new(crate::iceberg_sink::IcebergSink::with_catalog(
        faults.clone(),
        "flaredb",
    ));
    ctx.iceberg_sink = Some(Arc::clone(&sink));
    ctx.validity_store = Some((shared_config(), Arc::from("indexes")));
    append(&ctx, vec![1], vec![10], 1).await;
    IngestionTask::flush_segment(&ctx).await.unwrap();
    append(&ctx, vec![1], vec![20], 2).await;
    faults.fail_next.store(true, Ordering::SeqCst);
    let (frozen, offset) = ctx.mutable_segment.freeze_capture().unwrap();
    let (_, delta) = IngestionTask::prepare_snapshot_validity(&ctx, true, offset, 1)
        .await
        .unwrap()
        .unwrap();
    let watermark = crate::iceberg_sink::OffsetWatermark::new("events", vec![(0, 2)]);
    assert!(
        sink.commit_segment_with_validity(
            crate::iceberg_sink::SegmentCommit {
                table: "events",
                arrow_schema: ctx.schema.as_ref(),
                batches: &frozen,
                segment_id: "events__p0__o2",
                watermark: &watermark,
                schema_id: 0,
                write_config: crate::iceberg_sink::SegmentWriteConfig::default(),
            },
            Some(&delta)
        )
        .await
        .is_err()
    );
    assert_eq!(
        sink.current_watermark("events").await.unwrap().offsets,
        [(0, 2)]
    );
    assert_eq!(ctx.mutable_segment.num_rows(), 1);
    // An independent writer advances the head past the ambiguous segment.
    let later = RecordBatch::try_new(
        Arc::clone(&ctx.schema),
        vec![
            Arc::new(Int64Array::from(vec![9])),
            Arc::new(Int64Array::from(vec![90])),
        ],
    )
    .unwrap();
    let later_watermark = crate::iceberg_sink::OffsetWatermark::new("events", vec![(0, 2), (1, 1)]);
    let independent =
        crate::iceberg_sink::IcebergSink::with_catalog(faults.inner.clone(), "flaredb");
    independent
        .commit_segment(crate::iceberg_sink::SegmentCommit {
            table: "events",
            arrow_schema: ctx.schema.as_ref(),
            batches: &[later],
            segment_id: "events__p1__o1",
            watermark: &later_watermark,
            schema_id: 0,
            write_config: crate::iceberg_sink::SegmentWriteConfig::default(),
        })
        .await
        .unwrap()
        .unwrap();
    let before = sink.committed_data_files("events").await.unwrap().len();
    IngestionTask::flush_segment(&ctx).await.unwrap();
    let after = sink.committed_data_files("events").await.unwrap();
    assert_eq!(
        after.len(),
        before,
        "retry must not append a second copy after another writer advances head"
    );
    assert_eq!(
        after
            .iter()
            .filter(|file| file.segment_id == "events__p0__o2")
            .count(),
        1
    );
    assert_eq!(ctx.mutable_segment.num_rows(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn thousand_clean_segments_stage_only_dirty_old_and_new_shared_blobs() {
    use futures::TryStreamExt;
    let temporary = tempfile::tempdir().unwrap();
    let mut ctx = context(temporary.path(), 1000);
    ctx.iceberg_sink = Some(memory_sink(&temporary.path().join("warehouse")).await);
    let shared = shared_config();
    ctx.validity_store = Some((Arc::clone(&shared), Arc::from("indexes")));
    // Stage a real captured producer window: one accepted replacement changes
    // history-0 and the other 63 rows introduce new keys outside cold history.
    let ids = std::iter::once(0).chain(1000..1063).collect();
    append(&ctx, ids, vec![1; 64], 1).await;
    let (frozen, offset) = ctx.mutable_segment.freeze_capture().unwrap();
    assert_eq!(offset, 1);
    assert_eq!(frozen.iter().map(RecordBatch::num_rows).sum::<usize>(), 64);
    std::fs::create_dir_all(temporary.path().join("tables/events/history-0")).unwrap();
    let (captured, delta) = IngestionTask::prepare_snapshot_validity(&ctx, true, 1, 64)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(captured.len(), 1);
    assert_eq!(captured[0].segment_id, "history-0");
    let manifest = delta
        .write_manifest(None, None, "events__p0__o1", "s3://new/object")
        .await
        .unwrap();
    let entries = crate::shared_validity::resolve_snapshot_validity(&shared, &manifest)
        .await
        .unwrap();
    assert_eq!(entries.len(), 2);
    assert!(entries.contains_key("history-0"));
    assert!(entries.contains_key("events__p0__o1"));
    let store = crate::object_storage::build_object_store(&shared).unwrap();
    let objects: Vec<_> = store.list(None).try_collect().await.unwrap();
    assert_eq!(
        objects
            .iter()
            .filter(|object| object.location.as_ref().contains("/bitmaps/"))
            .count(),
        2
    );
    assert_eq!(
        objects.len(),
        3,
        "two immutable bitmaps and one delta manifest; zero unchanged publications"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_restart_retains_other_partitions_unsealed_replacement_row() {
    let temporary = tempfile::tempdir().unwrap();
    let first = context(temporary.path(), 0);
    let other_root = tempfile::tempdir().unwrap();
    let mut second = context(other_root.path(), 0);
    second.partition = 1;
    second.mutable_segment = Arc::new(MutableSegment::new_with_upsert(
        Arc::clone(&second.schema),
        1,
        0,
    ));
    second.catalog = Arc::clone(&first.catalog);
    second.data_dir = first.data_dir.clone();
    second.bitmap_registry = Arc::clone(&first.bitmap_registry);
    append(&first, vec![1], vec![10], 1).await;
    IngestionTask::flush_segment(&first).await.unwrap();
    append(&second, vec![2], vec![20], 1).await;
    IngestionTask::flush_segment(&second).await.unwrap();
    append(&second, vec![2], vec![21], 2).await;
    append(&first, vec![1], vec![11], 2).await;
    IngestionTask::flush_segment(&first).await.unwrap();
    let checkpoint = OffsetCheckpoint::load(
        &temporary.path().join("tables/events/offsets.json"),
        "events",
    )
    .unwrap();
    assert_eq!(checkpoint.get(0), Some(2));
    assert_eq!(checkpoint.get(1), Some(1));
    assert_eq!(
        local_restart_values(temporary.path(), Arc::clone(&first.schema)).await,
        [11, 20],
        "uncommitted B replacement must not hide its durable old row after restart"
    );
    // Startup reconciliation may checkpoint corrected invalid-row counts. A
    // restarted writer must adopt that recovered epoch; retaining the previous
    // Catalog alongside a second startup writer is not a process restart.
    *first.catalog.write().unwrap() = Catalog::load(temporary.path()).unwrap();
    IngestionTask::flush_segment(&second).await.unwrap();
    assert_eq!(
        local_restart_values(temporary.path(), Arc::clone(&first.schema)).await,
        [11, 21]
    );
}

async fn local_restart_values(
    root: &std::path::Path,
    schema: datafusion::arrow::datatypes::SchemaRef,
) -> Vec<i64> {
    let cache = Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0));
    let cold = Arc::new(crate::table_provider::SegmentTable::new(
        Arc::clone(&schema),
        vec![],
        Arc::clone(&cache),
    ));
    let provider = Arc::new(
        super::super::mutable_table_provider::MutableTableProvider::new(
            schema,
            cold,
            Arc::new(RwLock::new(vec![])),
            cache,
        ),
    );
    provider
        .refresh_immutable_from_catalog(
            &Arc::new(RwLock::new(Catalog::load(root).unwrap())),
            "events",
        )
        .unwrap();
    visible_values(provider).await
}

#[test]
fn independent_owner_invalidation_preserves_uncovered_rows() {
    let temporary = tempfile::tempdir().unwrap();
    let ctx = context(temporary.path(), 1);
    std::fs::create_dir_all(temporary.path().join("tables/events/history-0")).unwrap();
    IngestionTask::invalidate_immutable_row(&ctx.bitmap_registry, "events", "history-0", 0, 7)
        .unwrap();
    let first = crate::bitmap_registry::flush_partition_bitmaps(
        &ctx.bitmap_registry,
        &ctx.catalog,
        temporary.path(),
        "events",
        7,
    )
    .unwrap();
    IngestionTask::invalidate_immutable_row(&ctx.bitmap_registry, "events", "history-0", 1, 8)
        .unwrap();
    let second = crate::bitmap_registry::flush_partition_bitmaps(
        &ctx.bitmap_registry,
        &ctx.catalog,
        temporary.path(),
        "events",
        7,
    )
    .unwrap();
    assert!(second[0].generation > first[0].generation);
    assert!(second[0].bitmap.contains(1));
    assert!(!second[0].bitmap.contains(0));
}

#[test]
fn concurrent_bitmap_replacement_waits_for_production_invalidation_generation() {
    let temporary = tempfile::tempdir().unwrap();
    let ctx = context(temporary.path(), 1);
    let bitmap =
        crate::bitmap_registry::get_bitmap(&ctx.bitmap_registry, "events", "history-0").unwrap();
    let held = bitmap.write().unwrap();
    let registry = Arc::clone(&ctx.bitmap_registry);
    let invalidation = std::thread::spawn(move || {
        IngestionTask::invalidate_immutable_row(&registry, "events", "history-0", 0, 7)
    });
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        if ctx.bitmap_registry.try_write().is_err() {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "production invalidation never acquired registry guard"
        );
        std::thread::yield_now();
    }
    let registry = Arc::clone(&ctx.bitmap_registry);
    let (published, observed) = std::sync::mpsc::channel();
    let replacement = std::thread::spawn(move || {
        let result = crate::bitmap_registry::register_bitmap(
            &registry,
            "events",
            "history-0",
            (0..10).collect(),
        );
        published.send(result).unwrap();
    });
    assert!(observed.try_recv().is_err());
    drop(held);
    invalidation.join().unwrap().unwrap();
    replacement.join().unwrap();
    let error = observed.recv().unwrap().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("cannot overwrite pending replacements")
    );
    let current =
        crate::bitmap_registry::get_bitmap(&ctx.bitmap_registry, "events", "history-0").unwrap();
    assert!(Arc::ptr_eq(&bitmap, &current));
    assert!(!current.read().unwrap().contains(0));
    assert!(
        crate::bitmap_registry::has_pending_replacement(
            &ctx.bitmap_registry,
            "events",
            "history-0"
        )
        .unwrap()
    );
    let directory = temporary.path().join("tables/events/history-0");
    std::fs::create_dir_all(&directory).unwrap();
    let captured = crate::bitmap_registry::flush_partition_bitmaps(
        &ctx.bitmap_registry,
        &ctx.catalog,
        temporary.path(),
        "events",
        7,
    )
    .unwrap();
    assert_eq!(captured.len(), 1);
    assert!(!captured[0].bitmap.contains(0));
    assert_eq!(captured[0].bitmap.len(), 9);
    // A maintenance replacement becomes admissible only after the exact
    // pending owner generation has crossed its committed boundary.
    let durable = roaring::RoaringBitmap::deserialize_from(
        std::fs::File::open(directory.join("valid_docs.bitmap")).unwrap(),
    )
    .unwrap();
    assert_eq!(durable, **captured[0].bitmap);
    crate::bitmap_registry::acknowledge_durable_validity(
        &ctx.bitmap_registry,
        temporary.path(),
        "events",
        &captured,
    )
    .unwrap();
    assert!(
        !crate::bitmap_registry::has_pending_replacement(
            &ctx.bitmap_registry,
            "events",
            "history-0",
        )
        .unwrap()
    );
    crate::bitmap_registry::register_bitmap(
        &ctx.bitmap_registry,
        "events",
        "history-0",
        (0..10).collect(),
    )
    .unwrap();
    let replacement =
        crate::bitmap_registry::get_bitmap(&ctx.bitmap_registry, "events", "history-0").unwrap();
    assert!(!Arc::ptr_eq(&bitmap, &replacement));
    assert!(replacement.read().unwrap().contains(0));
    assert!(
        !bitmap.read().unwrap().contains(0),
        "pinned original identity retains its invalidation"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn committed_baseline_survives_compatibility_failure_and_other_owner_retry() {
    let temporary = tempfile::tempdir().unwrap();
    let mut first = context(temporary.path(), 0);
    let sink = memory_sink(&temporary.path().join("warehouse")).await;
    let shared = shared_config();
    first.iceberg_sink = Some(Arc::clone(&sink));
    first.validity_store = Some((Arc::clone(&shared), Arc::from("indexes")));
    append(&first, vec![1, 2], vec![10, 20], 1).await;
    IngestionTask::flush_segment(&first).await.unwrap();
    let other_root = tempfile::tempdir().unwrap();
    let mut second = context(other_root.path(), 0);
    second.partition = 1;
    second.mutable_segment = Arc::new(MutableSegment::new_with_upsert(
        Arc::clone(&first.schema),
        1,
        0,
    ));
    second.catalog = Arc::clone(&first.catalog);
    second.data_dir = first.data_dir.clone();
    second.bitmap_registry = Arc::clone(&first.bitmap_registry);
    second.mutation_coordinator = Arc::clone(&first.mutation_coordinator);
    second.seal_limiter = Arc::clone(&first.seal_limiter);
    second.upsert_manager = first.upsert_manager.clone();
    second.iceberg_sink = Some(Arc::clone(&sink));
    second.validity_store = first.validity_store.clone();
    append(&second, vec![2], vec![21], 1).await;
    append(&first, vec![1], vec![11], 2).await;
    let blocked = temporary
        .path()
        .join("tables/events/events__p0__o1/valid_docs.bitmap.restore.tmp");
    std::fs::create_dir(&blocked).unwrap();
    assert!(IngestionTask::flush_segment(&first).await.is_err());
    assert_eq!(
        replica_values(&sink, Arc::clone(&shared), Arc::clone(&first.schema)).await,
        [11, 20]
    );
    assert_eq!(first.mutable_segment.num_rows(), 1);
    assert_eq!(
        OffsetCheckpoint::load(
            &temporary.path().join("tables/events/offsets.json"),
            "events"
        )
        .unwrap()
        .get(0),
        Some(1)
    );
    assert!(
        IngestionTask::flush_segment(&second).await.is_err(),
        "compatibility retry retains the original seal fence"
    );
    let before = sink.committed_data_files("events").await.unwrap().len();
    std::fs::remove_dir(blocked).unwrap();
    IngestionTask::flush_segment(&first).await.unwrap();
    assert_eq!(
        sink.committed_data_files("events").await.unwrap().len(),
        before,
        "retry must not duplicate the committed data"
    );
    IngestionTask::flush_segment(&second).await.unwrap();
    assert_eq!(
        replica_values(&sink, shared, Arc::clone(&first.schema)).await,
        [11, 21]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_shared_versions_precede_offsets_and_recover_all_failure_boundaries() {
    let temporary = tempfile::tempdir().unwrap();
    let mut ctx = context(temporary.path(), 0);
    let shared = shared_config();
    ctx.validity_store = Some((Arc::clone(&shared), Arc::from("indexes")));
    append(&ctx, vec![1, 2], vec![10, 20], 1).await;
    IngestionTask::flush_segment(&ctx).await.unwrap();
    append(&ctx, vec![1], vec![11], 2).await;
    crate::shared_validity::fail_local_stage_after(&shared, 1);
    assert!(IngestionTask::flush_segment(&ctx).await.is_err());
    assert!(
        ctx.catalog
            .read()
            .unwrap()
            .get_table("events")
            .unwrap()
            .segment("events__p0__o2")
            .is_none()
    );
    assert_eq!(
        local_restart_values(temporary.path(), Arc::clone(&ctx.schema)).await,
        [10, 20]
    );
    ctx.catalog.read().unwrap().fail_next_descriptor_sync();
    assert!(IngestionTask::flush_segment(&ctx).await.is_err());
    assert_eq!(
        OffsetCheckpoint::load(
            &temporary.path().join("tables/events/offsets.json"),
            "events"
        )
        .unwrap()
        .get(0),
        Some(1)
    );
    let blocked = temporary
        .path()
        .join("tables/events/events__p0__o1/valid_docs.bitmap.restore.tmp");
    std::fs::create_dir(&blocked).unwrap();
    assert!(IngestionTask::flush_segment(&ctx).await.is_err());
    assert_eq!(
        ctx.catalog
            .read()
            .unwrap()
            .get_table("events")
            .unwrap()
            .committed_offsets()
            .get(&0),
        Some(&2)
    );
    assert_eq!(
        OffsetCheckpoint::load(
            &temporary.path().join("tables/events/offsets.json"),
            "events"
        )
        .unwrap()
        .get(0),
        Some(1)
    );
    std::fs::remove_dir(blocked).unwrap();
    assert_eq!(
        local_restart_values(temporary.path(), Arc::clone(&ctx.schema)).await,
        [11, 20]
    );
    IngestionTask::flush_segment(&ctx).await.unwrap();
    assert_eq!(
        OffsetCheckpoint::load(
            &temporary.path().join("tables/events/offsets.json"),
            "events"
        )
        .unwrap()
        .get(0),
        Some(2)
    );
    let recovered = Catalog::load(temporary.path()).unwrap();
    let reference = recovered
        .get_table("events")
        .unwrap()
        .committed_validity()
        .get("events__p0__o1")
        .unwrap();
    let bytes = std::fs::metadata(temporary.path().join(&reference.bitmap_relative_path))
        .unwrap()
        .len();
    crate::shared_validity::validate_local_reference(Some(&shared), reference, bytes, None)
        .await
        .unwrap();
    assert!(
        crate::shared_validity::validate_local_reference(None, reference, bytes, None)
            .await
            .is_err()
    );
    let incompatible = shared_config();
    assert!(
        crate::shared_validity::validate_local_reference(
            Some(&incompatible),
            reference,
            bytes,
            None
        )
        .await
        .is_err()
    );
    let store = crate::object_storage::build_object_store(&shared).unwrap();
    let key =
        object_store::path::Path::from(reference.shared.as_ref().unwrap().bitmap_key.as_str());
    store.delete(&key).await.unwrap();
    assert!(
        crate::shared_validity::validate_local_reference(Some(&shared), reference, bytes, None)
            .await
            .is_err(),
        "missing required shared version must prevent accepting the durable offset"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn canceled_upsert_waiter_retains_admission_until_blocking_job_finishes() {
    #[derive(Debug)]
    struct JobGrant(Arc<tokio::sync::Notify>, Arc<AtomicBool>);
    impl Drop for JobGrant {
        fn drop(&mut self) {
            self.1.store(true, Ordering::Release);
            self.0.notify_one();
        }
    }
    let temporary = tempfile::tempdir().unwrap();
    let ctx = context(temporary.path(), 0);
    let manager = ctx.upsert_manager.as_ref().unwrap();
    let guard = manager.lock().unwrap();
    let finished = Arc::new(tokio::sync::Notify::new());
    let released = Arc::new(AtomicBool::new(false));
    let batch = RecordBatch::new_empty(Arc::clone(&ctx.schema));
    let prepared = PreparedUpsert {
        activation_scratch: None,
        invalidations: Vec::new(),
        working_grants: vec![Some(Box::new(JobGrant(finished.clone(), released.clone())))],
    };
    let mut waiting = Box::pin(IngestionTask::process_upsert_batch(
        manager,
        UpsertBatch {
            batch: &batch,
            start_row: 0,
            source: SourcePosition {
                partition: 0,
                offset: 1,
                row: 0,
            },
        },
        &ctx.mutable_segment,
        &ctx.bitmap_registry,
        "events",
        prepared,
        Arc::clone(&ctx.table_provider),
    ));
    assert!(matches!(
        futures::poll!(&mut waiting),
        std::task::Poll::Pending
    ));
    drop(waiting);
    assert!(
        !released.load(Ordering::Acquire),
        "blocking job still owns complete preflight admission after async cancellation"
    );
    drop(guard);
    tokio::time::timeout(Duration::from_secs(5), finished.notified())
        .await
        .unwrap();
    assert!(released.load(Ordering::Acquire));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partition_mismatch_rejects_before_append_or_disk_intent() {
    let temporary = tempfile::tempdir().unwrap();
    let mut ctx = context(temporary.path(), 0);
    ctx.partition = 1;
    let batch = RecordBatch::try_new(
        Arc::clone(&ctx.schema),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Int64Array::from(vec![20])),
        ],
    )
    .unwrap();
    let error = validate_upsert(&ctx, &batch).await.unwrap_err();
    assert!(error.to_string().contains("source partition differs"));
    assert_eq!(ctx.mutable_segment.num_rows(), 0);
    assert!(
        !ctx.upsert_manager
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .has_unresolved_updates()
            .unwrap()
    );
    assert!(visible_values(ctx.table_provider.clone()).await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transferred_ancestor_failure_blocks_both_seals_until_funded_exact_retry() {
    let temporary = tempfile::tempdir().unwrap();
    let policy = Arc::new(DenyResident::default());
    let mut first = context_with_allocator(temporary.path(), 0, Some(policy.clone()));
    append(&first, vec![1], vec![10], 1).await;
    IngestionTask::flush_segment(&first).await.unwrap();
    append(&first, vec![1], vec![20], 2).await;
    let other_root = tempfile::tempdir().unwrap();
    let second = second_partition_context(&mut first, other_root.path());
    let provider = Arc::clone(&first.table_provider);
    let batch = RecordBatch::try_new(
        Arc::clone(&first.schema),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Int64Array::from(vec![30])),
        ],
    )
    .unwrap();
    let gate = crate::bitmap_registry::publication_lock(&first.bitmap_registry, "events").unwrap();
    let mutation = gate.lock().await;
    let mut prepared = validate_upsert(&second, &batch).await.unwrap();
    let (candidate, activation) = second
        .mutable_segment
        .append_unpublished(&batch, 1)
        .unwrap();
    prepared.activation_scratch = activation;
    let source = SourcePosition {
        partition: 1,
        offset: 1,
        row: 0,
    };
    {
        let mut manager = first.upsert_manager.as_ref().unwrap().lock().unwrap();
        let failed = manager.apply_row(
            &batch,
            0,
            &second.mutable_segment,
            candidate,
            source,
            |old| match &old.segment_ref {
                SegmentRef::Immutable { segment_id } => IngestionTask::invalidate_immutable_row(
                    &first.bitmap_registry,
                    "events",
                    segment_id,
                    old.doc_id,
                    second.partition,
                ),
                SegmentRef::Mutable(_) => anyhow::bail!("injected mutable withdrawal failure"),
            },
        );
        assert!(failed.is_err());
        assert!(manager.has_unresolved_updates().unwrap());
    }
    drop(mutation);
    assert!(first.mutable_segment.is_row_valid(0).unwrap());
    assert!(!second.mutable_segment.is_row_valid(candidate).unwrap());
    assert_eq!(visible_values(provider.clone()).await, [20]);
    assert!(IngestionTask::flush_segment(&first).await.is_err());
    assert!(IngestionTask::flush_segment(&second).await.is_err());
    assert!(
        !first
            .upsert_manager
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .is_sealing(&first.mutable_segment)
    );
    assert!(
        !first
            .upsert_manager
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .is_sealing(&second.mutable_segment)
    );
    assert_eq!(first.mutable_segment.num_rows(), 1);
    assert_eq!(second.mutable_segment.num_rows(), 1);
    policy.denied.store(true, Ordering::Release);
    let _mutation = gate.lock().await;
    IngestionTask::process_upsert_batch(
        first.upsert_manager.as_ref().unwrap(),
        UpsertBatch {
            batch: &batch,
            start_row: candidate,
            source,
        },
        &second.mutable_segment,
        &first.bitmap_registry,
        "events",
        prepared,
        Arc::clone(&second.table_provider),
    )
    .await
    .unwrap();
    assert!(
        !first
            .upsert_manager
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .has_unresolved_updates()
            .unwrap()
    );
    assert!(!first.mutable_segment.is_row_valid(0).unwrap());
    assert!(second.mutable_segment.is_row_valid(candidate).unwrap());
    assert_eq!(visible_values(provider).await, [30]);
    let captured =
        crate::bitmap_registry::capture_validity(&first.bitmap_registry, "events", None, Some(1))
            .unwrap();
    assert_eq!(captured.len(), 1);
    assert_eq!(captured[0].segment_id, "events__p0__o1");
    assert!(!captured[0].bitmap.contains(0));
    crate::bitmap_registry::acknowledge_validity(&first.bitmap_registry, "events", &captured)
        .unwrap();
    assert_eq!(policy.denied_attempts.load(Ordering::Relaxed), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_seal_resumes_checkpoint_after_source_retirement() {
    let temporary = tempfile::tempdir().unwrap();
    let ctx = context(temporary.path(), 0);
    append(&ctx, vec![1, 2], vec![10, 20], 7).await;
    let offsets = temporary.path().join("tables/events/offsets.json");
    std::fs::create_dir_all(&offsets).unwrap();
    assert!(IngestionTask::flush_segment(&ctx).await.is_err());
    assert_eq!(ctx.mutable_segment.num_rows(), 0);
    assert_eq!(visible_values(ctx.table_provider.clone()).await, [10, 20]);
    let metadata = {
        let pending = ctx.pending_seal.lock().await;
        let pending = pending.as_ref().unwrap();
        assert!(
            pending
                .progress
                .contains(super::super::pending_seal::SealStep::ProviderPublication)
        );
        assert!(
            !pending
                .progress
                .contains(super::super::pending_seal::SealStep::Checkpoint)
        );
        assert_eq!(pending.offset, 7);
        assert!(
            pending
                .captured
                .as_ref()
                .unwrap()
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>()
                > 0
        );
        pending.metadata.as_ref().unwrap().clone()
    };
    assert!(
        ctx.upsert_manager
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .is_sealing(&ctx.mutable_segment)
    );
    let path = temporary
        .path()
        .join("tables/events")
        .join(&metadata.id)
        .join("data.parquet");
    let original = std::fs::read(&path).unwrap();
    std::fs::remove_dir(&offsets).unwrap();
    IngestionTask::flush_segment(&ctx).await.unwrap();
    assert!(ctx.pending_seal.lock().await.is_none());
    assert_eq!(std::fs::read(path).unwrap(), original);
    assert_eq!(
        ctx.catalog
            .read()
            .unwrap()
            .get_table("events")
            .unwrap()
            .segments()
            .len(),
        1
    );
    assert_eq!(
        OffsetCheckpoint::load(&offsets, "events").unwrap().get(0),
        Some(7)
    );
    assert!(
        !ctx.upsert_manager
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .is_sealing(&ctx.mutable_segment)
    );
    assert_eq!(ctx.stats.flushes.load(Ordering::Relaxed), 1);
    append(&ctx, vec![1], vec![30], 8).await;
    // SQL orders by id: the updated id=1 precedes unchanged id=2.
    assert_eq!(visible_values(ctx.table_provider.clone()).await, [30, 20]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_pk_capture_retains_pending_intent_and_retries_same_source() {
    let temporary = tempfile::tempdir().unwrap();
    let ctx = context(temporary.path(), 0);
    append(&ctx, vec![1], vec![10], 7).await;
    let manager = ctx.upsert_manager.as_ref().unwrap();
    let held = manager.lock().unwrap();
    let mut attempt = Box::pin(IngestionTask::flush_segment(&ctx));
    assert!(futures::poll!(attempt.as_mut()).is_pending());
    drop(attempt);
    {
        let pending = ctx.pending_seal.try_lock().unwrap();
        let pending = pending.as_ref().unwrap();
        assert_eq!(pending.offset, 7);
        assert!(pending.fence.is_some());
        assert!(pending.captured.is_none());
        assert!(
            !pending
                .progress
                .contains(super::super::pending_seal::SealStep::PkPrepared)
        );
    }
    assert_eq!(ctx.mutable_segment.num_rows(), 1);
    drop(held);
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        IngestionTask::flush_segment(&ctx),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(ctx.pending_seal.lock().await.is_none());
    assert_eq!(ctx.mutable_segment.num_rows(), 0);
    assert_eq!(visible_values(ctx.table_provider.clone()).await, [10]);
    assert!(!manager.lock().unwrap().is_sealing(&ctx.mutable_segment));
}

type EmptyRetirementPause = (
    usize,
    tokio::sync::oneshot::Sender<()>,
    std::sync::mpsc::Receiver<()>,
);
static EMPTY_RETIREMENT_PAUSE: std::sync::OnceLock<Mutex<Option<EmptyRetirementPause>>> =
    std::sync::OnceLock::new();

pub(super) fn take_empty_retirement_pause(
    source: &Arc<MutableSegment>,
) -> Option<(
    tokio::sync::oneshot::Sender<()>,
    std::sync::mpsc::Receiver<()>,
)> {
    let mut pause = EMPTY_RETIREMENT_PAUSE
        .get_or_init(|| Mutex::new(None))
        .lock()
        .unwrap();
    if pause
        .as_ref()
        .is_some_and(|(pointer, _, _)| *pointer == Arc::as_ptr(source).addr())
    {
        pause.take().map(|(_, started, release)| (started, release))
    } else {
        None
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_empty_retirement_retries_after_owner_was_removed() {
    let temporary = tempfile::tempdir().unwrap();
    let mut first = context(temporary.path(), 0);
    let second_root = tempfile::tempdir().unwrap();
    let second = second_partition_context(&mut first, second_root.path());
    append(&first, vec![1], vec![10], 7).await;
    append(&second, vec![1], vec![20], 8).await;
    let first = Arc::new(first);
    let (started, started_rx) = tokio::sync::oneshot::channel();
    let (release, release_rx) = std::sync::mpsc::channel();
    *EMPTY_RETIREMENT_PAUSE
        .get_or_init(|| Mutex::new(None))
        .lock()
        .unwrap() = Some((
        Arc::as_ptr(&first.mutable_segment).addr(),
        started,
        release_rx,
    ));
    let attempt_context = Arc::clone(&first);
    let attempt = tokio::spawn(async move { IngestionTask::flush_segment(&attempt_context).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), started_rx)
        .await
        .unwrap()
        .unwrap();
    attempt.abort();
    assert!(attempt.await.unwrap_err().is_cancelled());
    assert_eq!(first.mutable_segment.num_rows(), 0);
    assert!(
        !first
            .upsert_manager
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .is_sealing(&first.mutable_segment)
    );
    {
        let pending = first.pending_seal.lock().await;
        let pending = pending.as_ref().unwrap();
        assert!(pending.had_rows);
        assert!(pending.captured.as_ref().unwrap().is_empty());
        assert!(pending.fence.is_some());
    }
    let retry_context = Arc::clone(&first);
    let mut retry = tokio::spawn(async move { IngestionTask::flush_segment(&retry_context).await });
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(20), &mut retry)
            .await
            .is_err()
    );
    release.send(()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), retry)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(first.pending_seal.lock().await.is_none());
    let offsets = temporary.path().join("tables/events/offsets.json");
    assert_eq!(
        OffsetCheckpoint::load(&offsets, "events").unwrap().get(0),
        None
    );
    assert_eq!(first.stats.flushes.load(Ordering::Relaxed), 0);
    append(&first, vec![2], vec![30], 9).await;
    assert_eq!(visible_values(first.table_provider.clone()).await, [20, 30]);
}

fn configured_pressure_context(
    root: &std::path::Path,
    pool: &Arc<crate::cache_memory_pool::SharedCacheMemoryPool>,
) -> LoopContext {
    let mut ctx = context(root, 0);
    crate::bitmap_registry::configure_memory(&ctx.bitmap_registry, Arc::clone(pool)).unwrap();
    let mutable = Arc::new(
        MutableSegment::new_with_upsert(Arc::clone(&ctx.schema), 0, 0)
            .with_worker_memory(Arc::clone(pool), 2 << 20)
            .unwrap(),
    );
    mutable
        .configure_validity_registry(Arc::clone(&ctx.bitmap_registry), "events")
        .unwrap();
    let cache = Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0));
    cache.configure_memory(Arc::clone(pool)).unwrap();
    let table = Arc::new(crate::table_provider::SegmentTable::new(
        Arc::clone(&ctx.schema),
        vec![],
        Arc::clone(&cache),
    ));
    ctx.table_provider = Arc::new(
        super::super::mutable_table_provider::MutableTableProvider::new(
            Arc::clone(&ctx.schema),
            table,
            Arc::new(RwLock::new(vec![Arc::clone(&mutable)])),
            cache,
        )
        .with_bitmap_registry(Arc::clone(&ctx.bitmap_registry)),
    );
    let pk_memory: Arc<dyn crate::upsert::store::PkMemoryBudget> = Arc::new(
        crate::upsert::store::SharedPkMemoryBudget::new(Arc::clone(pool)),
    );
    ctx.upsert_manager = Some(Arc::new(Mutex::new(
        PartitionUpsertManager::new_with_options(
            vec!["id".to_owned()],
            None,
            crate::upsert::store::StoreConfig {
                cache_bytes: 64 << 10,
                page_cache_bytes: 1 << 20,
                rebuild_batch_bytes: 64 << 10,
                max_key_bytes: 1024,
                max_mutable_segments: 2,
            },
            Some(&pk_memory),
        )
        .unwrap(),
    )));
    ctx.mutable_segment = mutable;
    ctx.mutation_coordinator =
        super::super::mutation_coordination::TableMutationCoordinator::new(2, Some(pool)).unwrap();
    ctx.seal_limiter = Arc::new(SealLimiter::with_memory(1, Arc::clone(pool)).unwrap());
    ctx.worker_memory_pool = Some(Arc::clone(pool));
    ctx
}

async fn configured_seal_with_full_normal_lane(checkpoint_failure: bool) {
    use crate::cache_memory_pool::{SharedCacheMemoryPool, WorkerMemoryKind};

    let temporary = tempfile::tempdir().unwrap();
    // Declare a separate seal lane; filling normal reservations cannot consume it.
    let pool = Arc::new(SharedCacheMemoryPool::with_policy(128 << 20, 0, 96 << 20).unwrap());
    let ctx = configured_pressure_context(temporary.path(), &pool);
    append(&ctx, vec![1, 2], vec![10, 20], 7).await;
    let key_batch = RecordBatch::try_new(
        Arc::clone(&ctx.schema),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Int64Array::from(vec![10])),
        ],
    )
    .unwrap();
    let key = ctx
        .upsert_manager
        .as_ref()
        .unwrap()
        .lock()
        .unwrap()
        .key(&key_batch, 0)
        .unwrap();
    let offsets = temporary.path().join("tables/events/offsets.json");
    if checkpoint_failure {
        std::fs::create_dir_all(&offsets).unwrap();
    }
    // This occurs AFTER append admitted the target bitmap, registry installation
    // and captured-buffer representation. A late ordinary admission must fail.
    let filler = pool
        .try_reserve(WorkerMemoryKind::QueryScratch, pool.available_bytes())
        .unwrap();
    assert_eq!(pool.available_bytes(), 0);
    assert!(
        pool.try_reserve(WorkerMemoryKind::ResidentMetadata, 1)
            .is_err()
    );
    let first = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        IngestionTask::flush_segment(&ctx),
    )
    .await
    .expect("configured seal must progress without ordinary capacity");
    let mut retry_filler = None;
    if checkpoint_failure {
        assert!(first.is_err());
        {
            let pending = ctx.pending_seal.lock().await;
            let pending = pending.as_ref().unwrap();
            assert!(
                pending
                    .progress
                    .contains(super::super::pending_seal::SealStep::ProviderPublication)
            );
            assert!(
                !pending
                    .progress
                    .contains(super::super::pending_seal::SealStep::Checkpoint)
            );
            assert_eq!(pending.offset, 7);
        }
        // Keep the same full-normal reservation during retry. Source retirement
        // does not excuse reconstructing prepaid targets or registry ownership.
        std::fs::remove_dir(&offsets).unwrap();
        retry_filler = Some(
            pool.try_reserve(WorkerMemoryKind::QueryScratch, pool.available_bytes())
                .unwrap(),
        );
        assert_eq!(pool.available_bytes(), 0);
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            IngestionTask::flush_segment(&ctx),
        )
        .await
        .expect("checkpoint retry must retain its original admitted seal state")
        .unwrap();
    } else {
        first.unwrap();
    }
    assert!(ctx.pending_seal.lock().await.is_none());
    assert_eq!(ctx.mutable_segment.num_rows(), 0);
    assert_eq!(
        OffsetCheckpoint::load(&offsets, "events").unwrap().get(0),
        Some(7)
    );
    let segment_id = {
        let catalog = ctx.catalog.read().unwrap();
        let table = catalog.get_table("events").unwrap();
        assert_eq!(table.segments().len(), 1);
        let segment = &table.segments()[0];
        assert_eq!(segment.row_count, 2);
        let reference = table.committed_validity().get(&segment.id).unwrap();
        assert!(
            temporary
                .path()
                .join(&reference.bitmap_relative_path)
                .is_file()
        );
        segment.id.clone()
    };
    let bitmap =
        crate::bitmap_registry::get_bitmap(&ctx.bitmap_registry, "events", &segment_id).unwrap();
    assert_eq!(bitmap.read().unwrap().len(), 2);
    let manager = ctx.upsert_manager.as_ref().unwrap().lock().unwrap();
    assert!(!manager.is_sealing(&ctx.mutable_segment));
    let location = manager.lookup(&key).unwrap().unwrap();
    assert!(matches!(
        location.segment_ref,
        crate::upsert::manager::SegmentRef::Immutable { segment_id: ref id } if id == &segment_id
    ));
    assert_eq!(location.doc_id, 0);
    drop(manager);
    // Query planning has its own ordinary grant and must not bypass admission.
    // Release simulated query occupancy only after seal/PK/checkpoint assertions.
    drop(retry_filler);
    drop(filler);
    assert_eq!(visible_values(ctx.table_provider.clone()).await, [10, 20]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn configured_upsert_seal_progresses_with_full_normal_lane() {
    configured_seal_with_full_normal_lane(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn configured_upsert_checkpoint_retry_retains_full_normal_lane_ownership() {
    configured_seal_with_full_normal_lane(true).await;
}
