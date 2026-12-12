//! Production ingestion overlap without a broker or scheduler timing.
use super::acceptance::{local_runtime, pipeline};
use super::*;
use crate::upsert::manager::SegmentRef;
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn immutable_winner_survives_each_unpublished_upsert_fault_and_old_reader() {
    for point in 1..=3 {
        let dir = tempfile::tempdir().unwrap();
        let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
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
        assert_eq!(ctx.mutable_segment().unwrap().num_rows(), 0);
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

/// A table configured with a range index gets `range_<column>.{generation}.idx` and its
/// hash recorded at seal, built from the rows the seal commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flush_builds_the_range_index_the_table_configures() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
    let runtime = local_runtime(4 * 1024 * 1024);
    let source = pipeline(
        &runtime,
        &catalog,
        dir.path(),
        "unused:9092",
        "fixture",
        "ranged",
        &[0],
        None,
        false,
        false,
    );
    let columns = vec!["population".to_owned()];
    catalog
        .write()
        .unwrap()
        .apply_config("ranged", |s| s.range_columns = Some(columns.clone()))
        .unwrap();
    let contexts = std::mem::take(&mut *runtime.pending.lock().unwrap());
    let ctx = &contexts[0];
    append(ctx, "a", 5, 0);
    append(ctx, "b", 1, 1);
    IngestionTask::flush_segment(ctx).await.unwrap();

    let segment = catalog
        .read()
        .unwrap()
        .get_table("ranged")
        .unwrap()
        .segments()[0]
        .clone();
    assert_eq!(
        segment
            .indexes
            .config_hash(crate::index_state::SidecarKind::Range),
        Some(crate::catalog::compute_range_index_hash(&columns).as_str())
    );
    let range_state = segment
        .indexes
        .range
        .as_ref()
        .expect("the seal records the range index");
    let index = dir
        .path()
        .join("tables/ranged")
        .join(&segment.id)
        .join(&range_state.files[0]);
    assert!(index.exists(), "seal must build {}", index.display());
    drop(source);
}
