//! `DataFusion` 55's dynamic `TopK` pruning must survive the decoded-cache adapter.

use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_plan::{ExecutionPlan, collect, displayable};
use datafusion::prelude::SessionContext;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::properties::WriterProperties;
use rust_olap::cached_parquet_source::CachedParquetSource;
use rust_olap::column_cache::DecodedColumnCache;
use rust_olap::index_cache::StarTreeIndexCache;
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
use rust_olap::parquet_segment::ParquetSegment;
use rust_olap::table_provider::SegmentTable;

const ROW_GROUPS: usize = 64;
const ROWS_PER_GROUP: usize = 128;
const SQL: &str = "SELECT id, value FROM events ORDER BY id LIMIT 10";

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

fn write_crafted_parquet(directory: &Path, parity: i64) -> Arc<ParquetSegment> {
    std::fs::create_dir_all(directory).unwrap();
    let path = directory.join("data.parquet");
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(ROWS_PER_GROUP))
        .build();
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create(&path).unwrap(),
        schema(),
        Some(properties),
    )
    .unwrap();
    // The files overlap (even/odd IDs), rows within groups are reversed, and
    // group ranges alternate low/high. Concatenation cannot produce the TopK.
    for position in 0..ROW_GROUPS {
        let group = if position % 2 == 0 {
            position / 2
        } else {
            ROW_GROUPS - 1 - position / 2
        };
        let ids: Vec<_> = (group * ROWS_PER_GROUP..(group + 1) * ROWS_PER_GROUP)
            .rev()
            .map(|row| i64::try_from(row).unwrap() * 2 + parity)
            .collect();
        let values: Vec<_> = ids.iter().map(|id| id * 17 + 3).collect();
        writer
            .write(
                &RecordBatch::try_new(
                    schema(),
                    vec![
                        Arc::new(Int64Array::from(ids)),
                        Arc::new(Int64Array::from(values)),
                    ],
                )
                .unwrap(),
            )
            .unwrap();
    }
    writer.close().unwrap();
    let reader =
        ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(path).unwrap()).unwrap();
    assert_eq!(reader.metadata().num_row_groups(), ROW_GROUPS);
    Arc::new(ParquetSegment::with_index_cache_and_location(
        directory.to_owned(),
        schema(),
        None,
        None,
        ROW_GROUPS * ROWS_PER_GROUP,
        Arc::new(StarTreeIndexCache::new(0)),
        None,
        None,
        None,
        directory
            .join("data.parquet")
            .to_string_lossy()
            .into_owned(),
        std::fs::metadata(directory.join("data.parquet")).map_or(0, |m| m.len()),
    ))
}

fn context(
    segments: &[Arc<ParquetSegment>],
    cache: &Arc<DecodedColumnCache>,
    dynamic_filters: bool,
    sort_pushdown: bool,
) -> SessionContext {
    let config = rust_olap::default_session_config()
        .with_target_partitions(1)
        .with_batch_size(64)
        .set_bool(
            "datafusion.optimizer.enable_dynamic_filter_pushdown",
            dynamic_filters,
        )
        .set_bool("datafusion.optimizer.enable_sort_pushdown", sort_pushdown)
        .set_bool(
            "datafusion.execution.enable_file_stream_work_stealing",
            false,
        )
        .with_extension(Arc::clone(cache));
    let ctx = SessionContext::new_with_config(config);
    ctx.register_table(
        "events",
        Arc::new(SegmentTable::new(
            schema(),
            segments.to_vec(),
            Arc::new(ParquetMetadataCache::new(64)),
        )),
    )
    .unwrap();
    ctx
}

async fn execute_topk(ctx: &SessionContext) -> (Arc<dyn ExecutionPlan>, Vec<(i64, i64)>) {
    let plan = ctx
        .sql(SQL)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let batches = collect(Arc::clone(&plan), ctx.task_ctx()).await.unwrap();
    let rows = batches
        .iter()
        .flat_map(|batch| {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let values = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            ids.values()
                .iter()
                .copied()
                .zip(values.values().iter().copied())
        })
        .collect();
    (plan, rows)
}

fn metric_total(plan: &dyn ExecutionPlan, name: &str) -> usize {
    let own = plan
        .metrics()
        .and_then(|metrics| metrics.sum_by_name(name))
        .map_or(0, |metric| metric.as_usize());
    own + plan
        .children()
        .iter()
        .map(|child| metric_total(child.as_ref(), name))
        .sum::<usize>()
}

fn has_cached_scan(plan: &dyn ExecutionPlan) -> bool {
    plan.downcast_ref::<DataSourceExec>().is_some_and(|scan| {
        scan.downcast_to_file_source::<CachedParquetSource>()
            .is_some()
    }) || plan
        .children()
        .iter()
        .any(|child| has_cached_scan(child.as_ref()))
}

#[tokio::test]
async fn warm_cache_preserves_topk_dynamic_filter_and_runtime_row_group_pruning() {
    let tmp = tempfile::tempdir().unwrap();
    let segments = vec![
        write_crafted_parquet(&tmp.path().join("even"), 0),
        write_crafted_parquet(&tmp.path().join("odd"), 1),
    ];
    // A zero-budget control cannot serve decoded columns: both this scan and
    // the predicate-bearing scans below read Parquet, making bytes comparable.
    let control = context(
        &segments,
        &Arc::new(DecodedColumnCache::new(0)),
        false,
        false,
    );
    let (control_plan, control_rows) = execute_topk(&control).await;
    let expected: Vec<_> = (0..10).map(|id| (id, id * 17 + 3)).collect();
    assert_eq!(control_rows, expected);
    assert_eq!(
        metric_total(control_plan.as_ref(), "row_groups_pruned_dynamic_filter"),
        0
    );
    let control_bytes = metric_total(control_plan.as_ref(), "bytes_scanned");
    assert!(control_bytes > 0, "control must physically read all groups");

    for sort_pushdown in [false, true] {
        let cache = Arc::new(DecodedColumnCache::new(8 * 1024 * 1024));
        let ctx = context(&segments, &cache, true, sort_pushdown);
        for _ in 0..2 {
            let batches = ctx
                .sql("SELECT id, value FROM events")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            assert_eq!(
                batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
                2 * ROW_GROUPS * ROWS_PER_GROUP
            );
        }
        let warmed = cache.stats();
        assert_eq!(
            warmed.entries, 4,
            "both columns of both files must be cached"
        );
        assert!(
            warmed.hits > 0,
            "the second full scan must use the warm cache"
        );
        let (plan, rows) = execute_topk(&ctx).await;
        assert_eq!(rows, expected, "sort pushdown={sort_pushdown}");
        assert!(
            displayable(plan.as_ref())
                .indent(true)
                .to_string()
                .contains("DynamicFilter [")
        );
        if !sort_pushdown {
            assert!(
                has_cached_scan(plan.as_ref()),
                "test must exercise the cache adapter's filter hooks"
            );
        }
        assert!(
            metric_total(plan.as_ref(), "row_groups_pruned_dynamic_filter") > 0,
            "the tightened TopK threshold must prune unread groups; sort pushdown={sort_pushdown}"
        );
        let bytes = metric_total(plan.as_ref(), "bytes_scanned");
        assert!(
            bytes > 0 && bytes < control_bytes,
            "dynamic pruning must reduce physical reads: {bytes} vs {control_bytes}; sort pushdown={sort_pushdown}"
        );
        assert_eq!(
            cache.stats().hits,
            warmed.hits,
            "selective scans must bypass complete-column cache reads"
        );
        assert_eq!(
            cache.stats().entries,
            warmed.entries,
            "selective results must never replace complete cached columns"
        );
    }
}

fn assert_parquet_filter_options(plan: &dyn ExecutionPlan, reorder: bool) -> usize {
    use datafusion::datasource::physical_plan::{FileSource, ParquetSource};

    let mut scans = 0;
    if let Some(exec) = plan.downcast_ref::<DataSourceExec>() {
        // Sort negotiation keeps the actual inner Parquet source (behind the
        // adapter that reserves its reads), retaining the options from
        // SegmentTable and physical filter pushdown.
        let (_, adapter) = exec
            .downcast_to_file_source::<CachedParquetSource>()
            .expect("sorted fixture must expose its adapter");
        let source = adapter
            .inner_source()
            .downcast_ref::<ParquetSource>()
            .expect("sorted fixture must expose its typed Parquet source");
        let options = &source.table_parquet_options().global;
        assert_eq!(options.reorder_filters, reorder);
        assert!(
            options.pushdown_filters,
            "optimizer must enable row filtering"
        );
        assert!(options.enable_page_index);
        assert!(!options.bloom_filter_on_read, "preserve FLA-132");
        assert!(source.filter().is_some());
        scans += 1;
    }
    scans
        + plan
            .children()
            .iter()
            .map(|child| assert_parquet_filter_options(child.as_ref(), reorder))
            .sum::<usize>()
}

#[tokio::test]
async fn segment_scan_reorders_multiple_filters_from_session() {
    let tmp = tempfile::tempdir().unwrap();
    let segments = vec![write_crafted_parquet(&tmp.path().join("even"), 0)];
    for reorder in [true, false] {
        let ctx = SessionContext::new_with_config(
            rust_olap::default_session_config()
                .with_target_partitions(1)
                .set_bool("datafusion.execution.parquet.reorder_filters", reorder),
        );
        ctx.register_table(
            "events",
            Arc::new(SegmentTable::new(
                schema(),
                segments.clone(),
                Arc::new(ParquetMetadataCache::new(64)),
            )),
        )
        .unwrap();
        let plan = ctx.sql(
            "SELECT id, value FROM events WHERE id >= 0 AND value >= 139 AND value < 241 ORDER BY id",
        ).await.unwrap().create_physical_plan().await.unwrap();
        assert!(assert_parquet_filter_options(plan.as_ref(), reorder) > 0);
        let batches = collect(plan, ctx.task_ctx()).await.unwrap();
        let ids: Vec<_> = batches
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
            .collect();
        assert_eq!(ids, vec![8, 10, 12], "reorder={reorder}");
    }
}
