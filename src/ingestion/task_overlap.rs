//! Production ingestion/compaction overlap without a broker or scheduler timing.
use super::acceptance::{local_runtime, pipeline};
use super::*;
use crate::compaction::{BackgroundCompactionTask, CompactionPolicy};
use datafusion::arrow::array::Int64Array;
use datafusion::prelude::SessionContext;
use std::sync::RwLock;

fn append(ctx: &LoopContext, city: &str, value: i64, offset: i64) {
    let payload = format!(r#"{{"city":"{city}","country":"US","population":{value}}}"#);
    IngestionTask::process_record(ctx, payload.as_bytes(), offset).unwrap();
}

async fn values(session: &SessionContext) -> Vec<i64> {
    let batches = session
        .sql("SELECT population FROM overlap ORDER BY population")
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
                .to_vec()
        })
        .collect()
}

fn compactor(ctx: &LoopContext) -> BackgroundCompactionTask {
    let providers = super::super::mutable_table_provider::new_table_provider_registry();
    super::super::mutable_table_provider::register_table_provider(
        &providers,
        "overlap",
        Arc::clone(&ctx.table_provider),
    )
    .unwrap();
    let indexes = crate::upsert::new_pk_index_registry();
    indexes.write().unwrap().insert(
        "overlap".to_owned(),
        Arc::clone(ctx.upsert_manager.as_ref().unwrap()),
    );
    BackgroundCompactionTask::new(
        Arc::clone(&ctx.catalog),
        ctx.data_dir.clone(),
        Arc::clone(&ctx.bitmap_registry),
        indexes,
        providers,
        Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    )
    .with_policy(CompactionPolicy {
        min_segment_age: Duration::ZERO,
        min_invalid_rows: 1,
        min_invalid_ratio: 0.0,
        scan_interval: Duration::from_secs(1),
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn frozen_seal_and_failed_checkpoint_overlap_real_compaction_rewrite() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::load(dir.path()).unwrap()));
    let runtime = local_runtime(4 * 1024 * 1024);
    let source = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        "unused:9092",
        "fixture",
        "overlap",
        &[0],
        None,
        false,
        true,
    );
    let contexts = std::mem::take(&mut *runtime.pending.lock().unwrap());
    let ctx = &contexts[0];
    append(ctx, "same", 1, 0);
    append(ctx, "other", 10, 1);
    IngestionTask::flush_segment(ctx).await.unwrap();
    let session = SessionContext::new();
    session
        .register_table("overlap", source.provider.clone())
        .unwrap();
    assert_eq!(values(&session).await, [1, 10]);
    let old_id = catalog
        .read()
        .unwrap()
        .get_table("overlap")
        .unwrap()
        .segments()[0]
        .id
        .clone();
    append(ctx, "same", 2, 2);
    assert_eq!(values(&session).await, [2, 10]);
    let child = ctx.mutable_segment.snapshot_projected(None).unwrap()[0]
        .column(0)
        .clone();
    let barrier = Arc::new(PersistenceBarrier::new());
    *ctx.persistence_barrier.lock().unwrap() = Some(Arc::clone(&barrier));
    let entered = barrier.entered.notified();
    let checkpoint = dir.path().join("tables/overlap/offsets.json");
    std::fs::remove_file(&checkpoint).unwrap();
    std::fs::create_dir(&checkpoint).unwrap();
    let compaction = compactor(ctx);
    let flush = IngestionTask::flush_segment(ctx);
    let overlap = async {
        tokio::time::timeout(Duration::from_secs(10), entered)
            .await
            .unwrap();
        assert_eq!(ctx.stats.durable_offset(), 1);
        assert_eq!(values(&session).await, [2, 10]);
        assert!(
            runtime.budget.try_component_snapshot().unwrap().components
                [crate::memory_budget::AllocationClass::FrozenInput as usize]
                .used
                > 0
        );
        compaction.run_test_pass();
        assert_eq!(
            catalog
                .read()
                .unwrap()
                .get_table("overlap")
                .unwrap()
                .segments()
                .iter()
                .find(|segment| segment.id == old_id)
                .unwrap()
                .row_count,
            1
        );
        assert_eq!(values(&session).await, [2, 10]);
        barrier.release.add_permits(1);
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(flush, overlap)
    })
    .await
    .unwrap();
    assert!(result.is_err());
    assert_eq!(ctx.stats.durable_offset(), 1);
    // The sealed catalog identity is pending: every compaction refresh must
    // exclude it until checkpoint and mutable retirement publish together.
    compaction.run_test_pass();
    source
        .provider
        .refresh_immutable_from_catalog(&catalog, "overlap")
        .unwrap();
    assert_eq!(
        source
            .provider
            .published_segment_ids_unfenced()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(values(&session).await, [2, 10]);
    std::fs::remove_dir(&checkpoint).unwrap();
    IngestionTask::flush_segment(ctx).await.unwrap();
    assert_eq!(ctx.stats.durable_offset(), 2);
    assert_eq!(values(&session).await, [2, 10]);
    assert_eq!(
        OffsetCheckpoint::load(&checkpoint, "fixture")
            .unwrap()
            .get(0),
        Some(2)
    );
    assert_eq!(child.len(), 1);
    assert!(
        runtime.budget.try_component_snapshot().unwrap().components
            [crate::memory_budget::AllocationClass::RetiredInput as usize]
            .used
            > 0
    );
    let budget = runtime.budget.clone();
    drop(child);
    drop(session);
    drop(compaction);
    drop(contexts);
    drop(source);
    drop(runtime);
    assert_eq!(budget.try_snapshot().unwrap().used, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn immutable_winner_survives_each_unpublished_upsert_fault_and_old_reader() {
    for point in 1..=3 {
        let dir = tempfile::tempdir().unwrap();
        let catalog = Arc::new(RwLock::new(Catalog::load(dir.path()).unwrap()));
        let runtime = local_runtime(4 * 1024 * 1024);
        let source = pipeline(
            &runtime,
            &catalog,
            dir.path(),
            "unused:9092",
            "fixture",
            "overlap",
            &[0],
            None,
            false,
            true,
        );
        let contexts = std::mem::take(&mut *runtime.pending.lock().unwrap());
        let ctx = &contexts[0];
        append(ctx, "same", 1, 0);
        IngestionTask::flush_segment(ctx).await.unwrap();
        let session = SessionContext::new();
        session
            .register_table("overlap", source.provider.clone())
            .unwrap();
        let old_plan = session
            .sql("SELECT population FROM overlap")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        ctx.fail_point.store(point, Ordering::Relaxed);
        assert!(
            IngestionTask::process_record(
                ctx,
                br#"{"city":"same","country":"US","population":2}"#,
                1
            )
            .is_err()
        );
        assert_eq!(values(&session).await, [1]);
        assert_eq!(ctx.stats.durable_offset(), 0);
        assert_eq!(ctx.mutable_segment.num_rows(), 0);
        let first = br#"{"city":"same","country":"US","population":1}"#;
        let batch = deserialize_json_batch(&[first.as_slice()], &ctx.deser_schema)
            .unwrap()
            .0;
        let manager = ctx.upsert_manager.as_ref().unwrap().lock().unwrap();
        let winner = manager
            .lookup(manager.hash_primary_key(&batch, 0).unwrap())
            .unwrap();
        assert!(matches!(&winner.segment_ref, SegmentRef::Immutable { .. }));
        assert_eq!(winner.doc_id, 0);
        drop(manager);
        ctx.fail_point.store(0, Ordering::Relaxed);
        append(ctx, "same", 2, 1);
        assert_eq!(values(&session).await, [2]);
        let old = datafusion::physical_plan::collect(old_plan, session.task_ctx())
            .await
            .unwrap();
        assert_eq!(
            old[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values(),
            &[1]
        );
        IngestionTask::flush_segment(ctx).await.unwrap();
        assert_eq!(values(&session).await, [2]);
        assert_eq!(ctx.stats.durable_offset(), 1);
        let budget = runtime.budget.clone();
        drop(old);
        drop(session);
        drop(contexts);
        drop(source);
        drop(runtime);
        assert_eq!(budget.try_snapshot().unwrap().used, 0);
    }
}
