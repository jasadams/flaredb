//! FLA-18: exercise decoded column caching through real native SQL scans.
mod common;

use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::{Arc, RwLock};

use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::SessionContext;
use object_store::ObjectStoreExt;
use object_store::path::Path as ObjectPath;
use parquet::arrow::ArrowWriter;
use roaring::RoaringBitmap;
use rust_olap::cache_memory_pool::SharedCacheMemoryPool;
use rust_olap::column_cache::DecodedColumnCache;
use rust_olap::index_cache::StarTreeIndexCache;
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
use rust_olap::parquet_segment::ParquetSegment;
use rust_olap::segment_query::{
    AggFunction, AggregateExpr, AggregationRequest, EqualityPredicate, RangePredicate, Segment,
};
use rust_olap::table_provider::SegmentTable;

#[path = "../src/repl/commands/table.rs"]
#[allow(dead_code, clippy::redundant_pub_crate)]
mod production_table_commands;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
        Field::new("label", DataType::Utf8, true),
    ]))
}

fn write_file(directory: &Path, start: i64) -> u64 {
    std::fs::create_dir_all(directory).unwrap();
    let batch = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(vec![start, start + 1, start + 2])),
            Arc::new(Int64Array::from(vec![
                start * 10,
                start * 10 + 1,
                start * 10 + 2,
            ])),
            Arc::new(StringArray::from(vec![Some("a"), None, Some("b")])),
        ],
    )
    .unwrap();
    let path = directory.join("data.parquet");
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    std::fs::metadata(path).unwrap().len()
}

fn local_segment(directory: &Path, bitmap: Option<Arc<RoaringBitmap>>) -> Arc<ParquetSegment> {
    local_segment_with_rows(directory, bitmap, 3)
}

fn local_segment_with_rows(
    directory: &Path,
    bitmap: Option<Arc<RoaringBitmap>>,
    row_count: usize,
) -> Arc<ParquetSegment> {
    Arc::new(ParquetSegment::with_index_cache_and_location(
        directory.to_owned(),
        schema(),
        None,
        bitmap,
        row_count,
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

fn context(segments: Vec<Arc<ParquetSegment>>, cache: &Arc<DecodedColumnCache>) -> SessionContext {
    context_with_partitions(segments, cache, 4)
}

fn context_with_partitions(
    segments: Vec<Arc<ParquetSegment>>,
    cache: &Arc<DecodedColumnCache>,
    partitions: usize,
) -> SessionContext {
    let config = rust_olap::default_session_config()
        .with_target_partitions(partitions)
        .with_extension(Arc::clone(cache));
    let ctx = cache.memory_pool().map_or_else(
        || SessionContext::new_with_config(config.clone()),
        |pool| {
            let runtime = RuntimeEnvBuilder::new()
                .with_memory_pool(pool)
                .build_arc()
                .unwrap();
            SessionContext::new_with_config_rt(config.clone(), runtime)
        },
    );
    ctx.register_table(
        "events",
        Arc::new(SegmentTable::new(
            schema(),
            segments,
            Arc::new(ParquetMetadataCache::new(64)),
        )),
    )
    .unwrap();
    ctx
}

async fn rows(ctx: &SessionContext, sql: &str) -> Vec<Vec<String>> {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    batch_rows(&batches)
}

fn shared_cache(limit: usize) -> (Arc<DecodedColumnCache>, Arc<SharedCacheMemoryPool>) {
    let pool = Arc::new(SharedCacheMemoryPool::new(limit));
    let cache = DecodedColumnCache::with_memory_pool(limit, Arc::clone(&pool), NonZeroUsize::MIN);
    (cache, pool)
}

#[tokio::test]
async fn query_memory_pressure_reclaims_idle_sql_cache_and_allows_refill() {
    let tmp = tempfile::tempdir().unwrap();
    write_file(tmp.path(), 1);
    let (cache, pool) = shared_cache(64 * 1024);
    let ctx = context(vec![local_segment(tmp.path(), None)], &cache);
    let expected = rows(&ctx, "SELECT value FROM events").await;
    assert_eq!(cache.stats().entries, 1);
    assert!(
        pool.reserved() > 0,
        "decoded SQL buffers must use the shared pool"
    );
    let initial = cache.stats();

    // Exercise the same reservation interface used by DataFusion operators.
    let operator_pool: Arc<dyn MemoryPool> = Arc::clone(&pool) as Arc<dyn MemoryPool>;
    let query = MemoryConsumer::new("pressure-test-query").register(&operator_pool);
    query.try_grow(pool.limit_bytes()).unwrap();
    assert_eq!(
        cache.stats().entries,
        0,
        "query admission must reclaim idle cached data"
    );
    assert_eq!(cache.stats().bytes, 0);
    assert!(cache.stats().evictions > initial.evictions);
    assert_eq!(pool.reserved(), pool.limit_bytes());
    query.free();
    assert_eq!(pool.reserved(), 0);

    assert_eq!(rows(&ctx, "SELECT value FROM events").await, expected);
    assert!(
        cache.stats().misses > initial.misses,
        "evicted SQL data must be decoded again"
    );
    assert_eq!(cache.stats().entries, 1);
    assert!(pool.reserved() <= pool.limit_bytes());
}

#[tokio::test]
async fn sql_array_slice_keeps_shared_reservation_until_last_owner_drops() {
    let tmp = tempfile::tempdir().unwrap();
    write_file(tmp.path(), 1);
    let (cache, pool) = shared_cache(64 * 1024);
    let ctx = context(vec![local_segment(tmp.path(), None)], &cache);
    let batches = ctx
        .sql("SELECT value FROM events")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let slice = batches[0].column(0).slice(1, 1);
    let reserved = pool.reserved();
    assert!(reserved > 0);
    let location = std::fs::canonicalize(tmp.path().join("data.parquet")).unwrap();
    cache.invalidate_location(&location.to_string_lossy());
    assert_eq!(cache.stats().entries, 0);
    drop(batches);
    assert_eq!(
        pool.reserved(),
        reserved,
        "a query's Arrow slice still pins its backing allocation"
    );

    let operator_pool: Arc<dyn MemoryPool> = Arc::clone(&pool) as Arc<dyn MemoryPool>;
    let query = MemoryConsumer::new("pinned-pressure-test-query").register(&operator_pool);
    assert!(
        query.try_grow(pool.limit_bytes()).is_err(),
        "eviction cannot reclaim a live query's buffers"
    );
    assert_eq!(
        pool.reserved(),
        reserved,
        "failed admission must not charge extra memory"
    );
    assert_eq!(array_value_to_string(&slice, 0).unwrap(), "11");
    drop(slice);
    assert_eq!(
        pool.reserved(),
        0,
        "last Arrow buffer owner releases the shared reservation"
    );
    query.try_grow(pool.limit_bytes()).unwrap();
    query.free();
}

#[tokio::test]
async fn native_scan_streams_correctly_when_full_file_cache_fill_cannot_fit() {
    let tmp = tempfile::tempdir().unwrap();
    write_file(tmp.path(), 1);
    let (cache, pool) = shared_cache(1);
    let ctx = context(vec![local_segment(tmp.path(), None)], &cache);
    assert_eq!(
        rows(&ctx, "SELECT value FROM events").await,
        vec![
            vec!["10".to_owned()],
            vec!["11".to_owned()],
            vec!["12".to_owned()]
        ],
    );
    assert!(
        cache.stats().misses > 0,
        "the decoded-cache path must attempt admission"
    );
    assert_eq!(cache.stats().entries, 0);
    assert_eq!(cache.stats().bytes, 0);
    assert_eq!(
        pool.reserved(),
        0,
        "failed full-file admission must release partial reservations"
    );
}

#[tokio::test]
async fn legacy_selective_aggregation_uses_shared_query_memory_pool() {
    let tmp = tempfile::tempdir().unwrap();
    write_file(tmp.path(), 1);
    let (cache, pool) = shared_cache(1024 * 1024);
    let segment = ParquetSegment::new(
        tmp.path().to_owned(),
        tmp.path()
            .join("data.parquet")
            .to_string_lossy()
            .into_owned(),
        schema(),
        None,
        None,
        3,
    )
    .with_column_cache(Arc::clone(&cache));
    let mut request = sum_request();
    request.group_by.push("label".to_owned());
    request.predicates.push(EqualityPredicate {
        column: "id".to_owned(),
        value: "1".to_owned(),
    });
    assert_eq!(
        batch_rows(&[segment.query_async(&request).await.unwrap()]),
        vec![vec!["a".to_owned(), "10".to_owned()]],
    );
    assert!(
        cache.stats().misses > 0,
        "aggregation attempts complete physical-column caching"
    );
    assert_eq!(
        cache.stats().entries,
        0,
        "grouped operator reclaims idle cache workspace"
    );
    assert!(
        cache.stats().evictions > 0,
        "shared query pool must reclaim cached columns"
    );
    assert_eq!(
        cache.stats().decoded_rows,
        3,
        "predicate must not truncate cached rows"
    );
    assert_eq!(pool.reserved(), 0);

    let operator_pool: Arc<dyn MemoryPool> = Arc::clone(&pool) as Arc<dyn MemoryPool>;
    let concurrent_query = MemoryConsumer::new("concurrent-query").register(&operator_pool);
    concurrent_query.try_grow(pool.limit_bytes()).unwrap();
    let error = segment.query_async(&request).await.unwrap_err();
    assert!(
        error.chain().any(|cause| {
            cause
                .downcast_ref::<datafusion::common::DataFusionError>()
                .is_some_and(|error| {
                    matches!(
                        error.find_root(),
                        datafusion::common::DataFusionError::ResourcesExhausted(_)
                    )
                })
        }),
        "legacy aggregation must report resource exhaustion from the shared query pool",
    );
    assert_eq!(pool.reserved(), pool.limit_bytes());
    concurrent_query.free();
    assert_eq!(
        batch_rows(&[segment.query_async(&request).await.unwrap()]),
        vec![vec!["a".to_owned(), "10".to_owned()]],
    );
    assert_eq!(pool.reserved(), 0);
}

fn write_pressure_file(directory: &Path, row_count: usize, group_count: usize) {
    let batch = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(
                (0..row_count)
                    .map(|row| i64::try_from(row % group_count).unwrap())
                    .collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                (0..row_count)
                    .map(|row| i64::try_from(row).unwrap())
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(vec![None::<&str>; row_count])),
        ],
    )
    .unwrap();
    let path = directory.join("data.parquet");
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

#[tokio::test]
async fn near_full_warm_projection_yields_memory_to_real_grouped_sql() {
    const ROWS: usize = 7 * 8192;
    const GROUPS: usize = 2048;
    const LIMIT: usize = 936 * 1024;
    let tmp = tempfile::tempdir().unwrap();
    write_pressure_file(tmp.path(), ROWS, GROUPS);
    let segment = local_segment_with_rows(tmp.path(), None, ROWS);
    let baseline_pool = Arc::new(SharedCacheMemoryPool::new(LIMIT));
    let baseline_cache =
        DecodedColumnCache::with_memory_pool(0, Arc::clone(&baseline_pool), NonZeroUsize::MIN);
    let baseline = context_with_partitions(vec![Arc::clone(&segment)], &baseline_cache, 1);
    let sql = "SELECT id, SUM(value) AS total FROM events GROUP BY id";
    let expected = rows(&baseline, sql).await;
    assert_eq!(
        expected.len(),
        GROUPS,
        "the baseline must complete every group within the shared budget"
    );
    assert_eq!(baseline_pool.reserved(), 0);

    let (cache, pool) = shared_cache(LIMIT);
    let enabled = context_with_partitions(vec![segment], &cache, 1);
    let warm = enabled
        .sql("SELECT id, value FROM events")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(warm.iter().map(RecordBatch::num_rows).sum::<usize>(), ROWS);
    assert!(
        warm.len() > 1,
        "pressure must occur after multiple physical batch chunks are cached"
    );
    drop(warm);
    assert_eq!(cache.stats().entries, 2);
    assert!(
        pool.reserved() > LIMIT * 9 / 10,
        "warm projection must occupy nearly all the managed budget"
    );
    let before = cache.stats();
    assert_eq!(
        rows(&enabled, sql).await,
        expected,
        "query operators must reclaim cache memory and resume any evicted scan remainder"
    );
    let after = cache.stats();
    assert!(
        after.hits > before.hits,
        "the query must begin from the warmed projection"
    );
    assert!(
        after.evictions > before.evictions,
        "actual GROUP BY workspace must reclaim idle cached buffers"
    );
    assert!(after.entries < before.entries);
    assert!(
        pool.reserved() < LIMIT * 9 / 10,
        "completed operators must release workspace and evicted idle buffers"
    );
    assert!(
        pool.peak_reserved_bytes() <= LIMIT,
        "managed cache and operator reservations must fit the shared budget together"
    );

    let refill_before = cache.stats();
    let refill = enabled
        .sql("SELECT id, value FROM events")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        refill.iter().map(RecordBatch::num_rows).sum::<usize>(),
        ROWS
    );
    drop(refill);
    assert!(
        cache.stats().misses > refill_before.misses,
        "subsequent scans must refill the evicted columns"
    );
    assert_eq!(cache.stats().entries, 2);
    assert!(pool.peak_reserved_bytes() <= LIMIT);
}

fn batch_rows(batches: &[RecordBatch]) -> Vec<Vec<String>> {
    let mut rows = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .map(|column| array_value_to_string(column, row).unwrap())
                    .collect(),
            );
        }
    }
    rows.sort();
    rows
}

fn sum_request() -> AggregationRequest {
    AggregationRequest {
        group_by: vec![],
        aggregates: vec![AggregateExpr {
            column: "value".to_owned(),
            function: AggFunction::Sum,
        }],
        predicates: vec![],
        range_predicates: vec![],
        exclusion_predicates: vec![],
        in_predicates: vec![],
    }
}

#[tokio::test]
async fn oversized_local_legacy_sum_streams_with_cache_enabled() {
    const ROWS: usize = 7 * 8192;
    const LIMIT: usize = 64 * 1024;
    let tmp = tempfile::tempdir().unwrap();
    write_pressure_file(tmp.path(), ROWS, 2048);
    let request = sum_request();
    let baseline_pool = Arc::new(SharedCacheMemoryPool::new(LIMIT));
    let baseline_cache =
        DecodedColumnCache::with_memory_pool(0, Arc::clone(&baseline_pool), NonZeroUsize::MIN);
    let baseline = ParquetSegment::new(
        tmp.path().to_owned(),
        tmp.path()
            .join("data.parquet")
            .to_string_lossy()
            .into_owned(),
        schema(),
        None,
        None,
        ROWS,
    )
    .with_column_cache(baseline_cache);
    let expected = batch_rows(&[baseline.query_async(&request).await.unwrap()]);
    assert_eq!(baseline_pool.reserved(), 0);

    let (cache, pool) = shared_cache(LIMIT);
    let enabled = ParquetSegment::new(
        tmp.path().to_owned(),
        tmp.path()
            .join("data.parquet")
            .to_string_lossy()
            .into_owned(),
        schema(),
        None,
        None,
        ROWS,
    )
    .with_column_cache(Arc::clone(&cache));
    assert_eq!(
        batch_rows(&[enabled.query_async(&request).await.unwrap()]),
        expected
    );
    let stats = cache.stats();
    assert!(
        stats.misses > 0,
        "the fallback must attempt the cache-aware scan path"
    );
    assert_eq!(
        stats.entries, 0,
        "a projected file larger than the pool must decline retention"
    );
    assert_eq!(stats.bytes, 0);
    assert_eq!(
        pool.reserved(),
        0,
        "failed cache admission must release the partial fill"
    );
    assert!(pool.peak_reserved_bytes() <= LIMIT);
}

#[tokio::test]
async fn legacy_segment_fallback_reuses_raw_columns_and_filters_correctly() {
    let tmp = tempfile::tempdir().unwrap();
    write_file(tmp.path(), 1);
    let cache = Arc::new(DecodedColumnCache::new(1 << 20));
    let enabled = ParquetSegment::new(
        tmp.path().to_owned(),
        tmp.path()
            .join("data.parquet")
            .to_string_lossy()
            .into_owned(),
        schema(),
        None,
        None,
        3,
    )
    .with_column_cache(Arc::clone(&cache));
    let disabled = ParquetSegment::new(
        tmp.path().to_owned(),
        tmp.path()
            .join("data.parquet")
            .to_string_lossy()
            .into_owned(),
        schema(),
        None,
        None,
        3,
    );
    let request = sum_request();
    let cold = enabled.query_async(&request).await.unwrap();
    assert_eq!(
        batch_rows(&[cold]),
        batch_rows(&[disabled.query_async(&request).await.unwrap()])
    );
    assert_eq!(
        cache.stats().misses,
        1,
        "legacy fallback must fill the physical value column"
    );
    let before = cache.stats();
    let warm = enabled.query_async(&request).await.unwrap();
    assert_eq!(batch_rows(&[warm]), vec![vec!["33".to_owned()]]);
    assert_eq!(cache.stats().misses, before.misses);
    assert!(cache.stats().hits > before.hits);

    let mut filtered = request.clone();
    filtered.predicates.push(EqualityPredicate {
        column: "label".to_owned(),
        value: "a".to_owned(),
    });
    assert_eq!(
        batch_rows(&[enabled.query_async(&filtered).await.unwrap()]),
        batch_rows(&[disabled.query_async(&filtered).await.unwrap()])
    );
    assert_eq!(
        batch_rows(&[enabled.query_async(&request).await.unwrap()]),
        vec![vec!["33".to_owned()]],
        "filtered queries must never replace raw columns with filtered rows"
    );
    let mut ranged = request.clone();
    ranged.range_predicates.push(RangePredicate {
        column: "id".to_owned(),
        lower: Some("2".to_owned()),
        lower_inclusive: true,
        upper: None,
        upper_inclusive: false,
    });
    assert_eq!(
        batch_rows(&[enabled.query_async(&ranged).await.unwrap()]),
        vec![vec!["23".to_owned()]]
    );
}

#[tokio::test]
async fn legacy_segment_validity_selection_bypasses_warm_raw_columns() {
    let tmp = tempfile::tempdir().unwrap();
    write_file(tmp.path(), 1);
    let cache = Arc::new(DecodedColumnCache::new(1 << 20));
    let raw = ParquetSegment::new(
        tmp.path().to_owned(),
        tmp.path()
            .join("data.parquet")
            .to_string_lossy()
            .into_owned(),
        schema(),
        None,
        None,
        3,
    )
    .with_column_cache(Arc::clone(&cache));
    let request = sum_request();
    assert_eq!(
        batch_rows(&[raw.query_async(&request).await.unwrap()]),
        vec![vec!["33".to_owned()]]
    );
    assert_eq!(cache.stats().misses, 1);
    let bitmap: Arc<RoaringBitmap> = Arc::new((0u32..3).collect::<RoaringBitmap>());
    let validity_segment = ParquetSegment::with_index_cache_and_location(
        tmp.path().to_owned(),
        schema(),
        None,
        Some(Arc::clone(&bitmap)),
        3,
        Arc::new(StarTreeIndexCache::new(0)),
        None,
        None,
        None,
        tmp.path()
            .join("data.parquet")
            .to_string_lossy()
            .into_owned(),
        std::fs::metadata(tmp.path().join("data.parquet")).map_or(0, |m| m.len()),
    )
    .with_column_cache(Arc::clone(&cache));
    let validity_disabled = ParquetSegment::with_index_cache_and_location(
        tmp.path().to_owned(),
        schema(),
        None,
        Some(Arc::clone(&bitmap)),
        3,
        Arc::new(StarTreeIndexCache::new(0)),
        None,
        None,
        None,
        tmp.path()
            .join("data.parquet")
            .to_string_lossy()
            .into_owned(),
        std::fs::metadata(tmp.path().join("data.parquet")).map_or(0, |m| m.len()),
    );
    assert_eq!(
        batch_rows(&[validity_segment.query_async(&request).await.unwrap()]),
        vec![vec!["33".to_owned()]]
    );
    // A writer publishes a new generation; the next query binds it.
    let invalidated: Arc<RoaringBitmap> =
        Arc::new((0u32..3).filter(|doc| *doc != 1).collect::<RoaringBitmap>());
    let validity_segment = validity_segment.with_validity(Some(Arc::clone(&invalidated)));
    let validity_disabled = validity_disabled.with_validity(Some(Arc::clone(&invalidated)));
    let before_invalidated_scan = cache.stats();
    assert_eq!(
        batch_rows(&[validity_segment.query_async(&request).await.unwrap()]),
        vec![vec!["22".to_owned()]]
    );
    assert_eq!(
        batch_rows(&[validity_disabled.query_async(&request).await.unwrap()]),
        vec![vec!["22".to_owned()]]
    );
    assert_eq!(cache.stats().misses, before_invalidated_scan.misses);
    assert_eq!(
        cache.stats().hits,
        before_invalidated_scan.hits,
        "partial validity selection must bypass complete physical column cache"
    );
}

#[tokio::test]
async fn native_sql_reuses_columns_across_scans_and_projections() {
    let tmp = tempfile::tempdir().unwrap();
    let mut segments = Vec::new();
    for i in 0..2 {
        let dir = tmp.path().join(i.to_string());
        write_file(&dir, i * 3 + 1);
        segments.push(local_segment(&dir, None));
    }
    let cache = Arc::new(DecodedColumnCache::new(1 << 20));
    let enabled = context(segments.clone(), &cache);
    let disabled_cache = Arc::new(DecodedColumnCache::new(0));
    let disabled = context(segments, &disabled_cache);
    let sql = "SELECT id FROM events";
    assert_eq!(rows(&enabled, sql).await, rows(&disabled, sql).await);
    let cold = cache.stats();
    assert_eq!(cold.misses, 2, "one physical column per segment");
    assert_eq!(cold.entries, 2);
    assert_eq!(rows(&enabled, sql).await, rows(&disabled, sql).await);
    let warm = cache.stats();
    assert_eq!(warm.misses, cold.misses);
    assert!(warm.hits > cold.hits);
    let different = "SELECT label, id FROM events";
    assert_eq!(
        rows(&enabled, different).await,
        rows(&disabled, different).await
    );
    let expanded = cache.stats();
    assert_eq!(expanded.misses, warm.misses + 2, "only label is missing");
    assert!(
        expanded.hits >= warm.hits + 2,
        "id shared by both projections"
    );
    for sql in [
        "SELECT label, SUM(value) FROM events GROUP BY label",
        "SELECT COUNT(*) FROM events",
        "SELECT value FROM events WHERE id >= 3",
        "SELECT id FROM events ORDER BY id DESC LIMIT 2",
    ] {
        assert_eq!(
            rows(&enabled, sql).await,
            rows(&disabled, sql).await,
            "{sql}"
        );
    }
    assert_eq!(disabled_cache.stats().entries, 0);
}

#[tokio::test]
async fn predicates_and_limits_bypass_retention() {
    let tmp = tempfile::tempdir().unwrap();
    write_file(tmp.path(), 1);
    let cache = Arc::new(DecodedColumnCache::new(1 << 20));
    let ctx = context(vec![local_segment(tmp.path(), None)], &cache);
    assert_eq!(
        rows(&ctx, "SELECT value FROM events WHERE id = 2").await,
        vec![vec!["11".to_owned()]]
    );
    assert_eq!(
        cache.stats().misses,
        0,
        "filtered data must never enter raw cache"
    );
    assert_eq!(
        rows(&ctx, "SELECT value FROM events LIMIT 1").await.len(),
        1
    );
    assert_eq!(
        cache.stats().misses,
        0,
        "truncated data must never enter raw cache"
    );
    assert_eq!(cache.stats().entries, 0);
}

#[tokio::test]
async fn concurrent_native_queries_share_one_fill_per_file_column() {
    let tmp = tempfile::tempdir().unwrap();
    let segments: Vec<_> = (0..2)
        .map(|index| {
            let directory = tmp.path().join(index.to_string());
            write_file(&directory, index * 3 + 1);
            local_segment(&directory, None)
        })
        .collect();
    let cache = Arc::new(DecodedColumnCache::new(1 << 20));
    let ctx = Arc::new(context(segments, &cache));
    let barrier = Arc::new(tokio::sync::Barrier::new(8));
    let tasks: Vec<_> = (0..8)
        .map(|_| {
            let ctx = Arc::clone(&ctx);
            let barrier = Arc::clone(&barrier);
            tokio::spawn(async move {
                barrier.wait().await;
                rows(&ctx, "SELECT id FROM events").await
            })
        })
        .collect();
    let expected: Vec<_> = (1..7).map(|id| vec![id.to_string()]).collect();
    for task in tasks {
        assert_eq!(task.await.unwrap(), expected);
    }
    assert_eq!(
        cache.stats().misses,
        2,
        "concurrent queries must coalesce each file fill"
    );
    assert_eq!(cache.stats().entries, 2);
    assert!(
        cache.stats().hits >= 14,
        "the other seven queries reuse both columns"
    );
    assert!(cache.stats().bytes <= cache.budget_bytes());
}

#[tokio::test]
async fn separate_projection_fills_preserve_alignment_across_physical_row_groups() {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::file::properties::WriterProperties;

    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("data.parquet");
    let ids = vec![11, 3, 27, 8, 19, 5, 33, 2, 41];
    let values: Vec<_> = ids.iter().map(|id| id * 100 + 7).collect();
    let batch = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(values)),
            Arc::new(StringArray::from(vec!["row"; 9])),
        ],
    )
    .unwrap();
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(2))
        .build();
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create(&path).unwrap(),
        schema(),
        Some(properties),
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let reader =
        ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&path).unwrap()).unwrap();
    assert!(
        reader.metadata().num_row_groups() > 1,
        "fixture must exercise multiple physical row groups"
    );
    let segment = Arc::new(ParquetSegment::with_index_cache_and_location(
        tmp.path().to_owned(),
        schema(),
        None,
        None,
        9,
        Arc::new(StarTreeIndexCache::new(0)),
        None,
        None,
        None,
        tmp.path()
            .join("data.parquet")
            .to_string_lossy()
            .into_owned(),
        std::fs::metadata(tmp.path().join("data.parquet")).map_or(0, |m| m.len()),
    ));
    let cache = Arc::new(DecodedColumnCache::new(1 << 20));
    let ctx = context(vec![segment], &cache);
    assert_eq!(rows(&ctx, "SELECT id FROM events").await.len(), 9);
    assert_eq!(cache.stats().misses, 1);
    // A later fill must align each value with the id in its physical row,
    // even when DataFusion emits row-group morsels and continuations.
    let combined = rows(&ctx, "SELECT value, id FROM events").await;
    let mut expected: Vec<_> = [11, 3, 27, 8, 19, 5, 33, 2, 41]
        .into_iter()
        .map(|id| vec![(id * 100 + 7).to_string(), id.to_string()])
        .collect();
    expected.sort();
    assert_eq!(
        combined, expected,
        "every physical row group must appear exactly once"
    );
    assert_eq!(cache.stats().misses, 2);
    assert!(cache.stats().hits > 0);
    for row in &combined {
        let value: i64 = row[0].parse().unwrap();
        let id: i64 = row[1].parse().unwrap();
        assert_eq!(value, id * 100 + 7);
    }
    let before = cache.stats();
    assert_eq!(rows(&ctx, "SELECT value, id FROM events").await, combined);
    assert_eq!(cache.stats().misses, before.misses);
    assert!(cache.stats().hits > before.hits);
}

#[tokio::test]
async fn warm_raw_columns_do_not_hide_new_upsert_invalidations() {
    let tmp = tempfile::tempdir().unwrap();
    write_file(tmp.path(), 1);
    let bitmap: Arc<RoaringBitmap> = Arc::new((0u32..3).collect::<RoaringBitmap>());
    let cache = Arc::new(DecodedColumnCache::new(1 << 20));
    let raw = context(vec![local_segment(tmp.path(), None)], &cache);
    assert_eq!(rows(&raw, "SELECT id FROM events").await.len(), 3);
    assert!(
        cache.stats().entries > 0,
        "warm the same immutable file's raw columns"
    );
    let ctx = context(vec![local_segment(tmp.path(), Some(bitmap))], &cache);
    assert_eq!(rows(&ctx, "SELECT id FROM events").await.len(), 3);
    let before = cache.stats();
    // A writer publishes a new generation; the next query binds it while the
    // decoded column cache still holds the same file's raw columns.
    let invalidated: Arc<RoaringBitmap> =
        Arc::new((0u32..3).filter(|doc| *doc != 1).collect::<RoaringBitmap>());
    let ctx = context(vec![local_segment(tmp.path(), Some(invalidated))], &cache);
    assert_eq!(
        rows(&ctx, "SELECT id FROM events").await,
        vec![vec!["1".to_owned()], vec!["3".to_owned()]]
    );
    assert_eq!(
        cache.stats().misses,
        before.misses,
        "validity access plan bypasses raw cache"
    );
    assert_eq!(cache.stats().hits, before.hits);
}

#[tokio::test]
async fn replacement_at_same_local_path_cannot_reuse_stale_columns() {
    let tmp = tempfile::tempdir().unwrap();
    write_file(tmp.path(), 1);
    let cache = Arc::new(DecodedColumnCache::new(1 << 20));
    let ctx = context(vec![local_segment(tmp.path(), None)], &cache);
    assert_eq!(
        rows(&ctx, "SELECT id FROM events").await[0],
        vec!["1".to_owned()]
    );
    let misses = cache.stats().misses;
    write_file(tmp.path(), 7);
    // Force distinct identity without relying on filesystem timestamp resolution.
    let file = std::fs::File::open(tmp.path().join("data.parquet")).unwrap();
    file.set_times(
        std::fs::FileTimes::new()
            .set_modified(std::time::SystemTime::now() + std::time::Duration::from_secs(2)),
    )
    .unwrap();
    let replacement = context(vec![local_segment(tmp.path(), None)], &cache);
    assert_eq!(
        rows(&replacement, "SELECT id FROM events").await,
        vec![
            vec!["7".to_owned()],
            vec!["8".to_owned()],
            vec!["9".to_owned()]
        ]
    );
    assert_eq!(cache.stats().misses, misses + 1);
}

#[tokio::test]
async fn byte_range_reader_bypasses_complete_column_cache() {
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::physical_plan::{FileScanConfigBuilder, FileSource, ParquetSource};
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::execution::object_store::ObjectStoreUrl;
    use rust_olap::cached_parquet_source::CachedParquetSource;

    let tmp = tempfile::tempdir().unwrap();
    let size = write_file(tmp.path(), 1);
    let cache = Arc::new(DecodedColumnCache::new(1 << 20));
    let raw: Arc<dyn FileSource> = ParquetSource::new(schema()).with_batch_size(8192);
    let source = CachedParquetSource::new(raw, Arc::clone(&cache), "file:///".to_owned());
    let file = PartitionedFile::new(
        tmp.path()
            .join("data.parquet")
            .to_string_lossy()
            .into_owned(),
        size,
    )
    .with_range(0, i64::try_from(size).unwrap());
    let config =
        FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source.clone()))
            .with_file(file.clone())
            .build();
    // Execute through the current morsel scan API instead of its deprecated
    // per-file opener API; the explicit byte range must still bypass caching.
    let ctx = SessionContext::new();
    let result = datafusion::physical_plan::collect(
        DataSourceExec::from_data_source(config),
        ctx.task_ctx(),
    )
    .await
    .unwrap();
    assert_eq!(result.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
    assert_eq!(cache.stats().misses, 0);
    assert_eq!(cache.stats().entries, 0);
}

#[tokio::test]
async fn warm_remote_scan_reads_no_parquet_bytes_and_isolates_bucket_identity() {
    let tmp = tempfile::tempdir().unwrap();
    let cache = Arc::new(DecodedColumnCache::new(1 << 20));
    let mut segments = Vec::new();
    let mut stores = Vec::new();
    for (bucket, start) in [("cache-a", 1), ("cache-b", 7)] {
        let directory = tmp.path().join(bucket);
        write_file(&directory, start);
        let bytes = std::fs::read(directory.join("data.parquet")).unwrap();
        let len = bytes.len() as u64;
        let store = Arc::new(common::CountingObjectStore::in_memory());
        store
            .put(&ObjectPath::from("same/data.parquet"), bytes.into())
            .await
            .unwrap();
        // There is no local data file for the scan to fall back to.
        std::fs::remove_file(directory.join("data.parquet")).unwrap();
        segments.push(Arc::new(ParquetSegment::with_index_cache_and_location(
            directory,
            schema(),
            None,
            None,
            3,
            Arc::new(StarTreeIndexCache::new(0)),
            None,
            None,
            None,
            format!("s3://{bucket}/same/data.parquet"),
            len,
        )));
        stores.push((bucket, store));
    }
    let ctx = context(segments, &cache);
    for (bucket, store) in &stores {
        ctx.runtime_env().register_object_store(
            &url::Url::parse(&format!("s3://{bucket}/")).unwrap(),
            store.clone(),
        );
    }
    let cold = rows(&ctx, "SELECT id FROM events").await;
    assert_eq!(cold.len(), 6);
    assert!(
        cold.contains(&vec!["7".to_owned()]),
        "bucket-qualified identity"
    );
    assert_eq!(cache.stats().misses, 2);
    let reads: Vec<_> = stores.iter().map(|(_, store)| store.reads()).collect();
    assert!(reads.iter().all(|count| *count > 0));
    let misses = cache.stats().misses;
    assert_eq!(rows(&ctx, "SELECT id FROM events").await, cold);
    assert_eq!(cache.stats().misses, misses);
    assert!(cache.stats().hits >= 2);
    for ((_, store), reads) in stores.iter().zip(reads) {
        assert_eq!(
            store.reads(),
            reads,
            "warm remote scan may HEAD identity but must read zero Parquet bytes"
        );
    }
}

#[tokio::test]
async fn same_remote_key_replacement_refreshes_decoded_data_and_footer_together() {
    let tmp = tempfile::tempdir().unwrap();
    let size = write_file(tmp.path(), 1);
    let store = Arc::new(common::CountingObjectStore::in_memory());
    let key = ObjectPath::from("same/data.parquet");
    store
        .put(
            &key,
            std::fs::read(tmp.path().join("data.parquet"))
                .unwrap()
                .into(),
        )
        .await
        .unwrap();
    std::fs::remove_file(tmp.path().join("data.parquet")).unwrap();
    let segment = Arc::new(ParquetSegment::with_index_cache_and_location(
        tmp.path().to_owned(),
        schema(),
        None,
        None,
        3,
        Arc::new(StarTreeIndexCache::new(0)),
        None,
        None,
        None,
        "s3://replace-bucket/same/data.parquet".to_owned(),
        size,
    ));
    let cache = Arc::new(DecodedColumnCache::new(1 << 20));
    let ctx = context(vec![segment], &cache);
    ctx.runtime_env().register_object_store(
        &url::Url::parse("s3://replace-bucket/").unwrap(),
        store.clone(),
    );
    assert_eq!(rows(&ctx, "SELECT id FROM events").await.len(), 3);
    let before = cache.stats();

    // Change row count and page offsets, while retaining URL and declared schema.
    // A fresh decoded key paired with the old immutable footer is still wrong.
    let batch = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(vec![101, 102, 103, 104, 105, 106])),
            Arc::new(Int64Array::from(vec![10, 20, 30, 40, 50, 60])),
            Arc::new(StringArray::from(vec!["replacement"; 6])),
        ],
    )
    .unwrap();
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    store.put(&key, bytes.into()).await.unwrap();
    let expected: Vec<_> = (101..107).map(|id| vec![id.to_string()]).collect();
    assert_eq!(rows(&ctx, "SELECT id FROM events").await, expected);
    assert_eq!(cache.stats().misses, before.misses + 1);
    let reads = store.reads();
    let misses = cache.stats().misses;
    assert_eq!(rows(&ctx, "SELECT id FROM events").await, expected);
    assert_eq!(cache.stats().misses, misses);
    assert_eq!(
        store.reads(),
        reads,
        "replacement is warm after its first new-version read"
    );
}

#[tokio::test]
async fn sql_and_raw_aggregation_plan_the_same_native_segment_and_share_decoded_columns() {
    let tmp = tempfile::tempdir().unwrap();
    let directory = tmp.path().join("tables/events/segment");
    write_file(&directory, 1);
    let cache = Arc::new(DecodedColumnCache::new(1 << 20));
    let segment = Arc::new(
        ParquetSegment::new(
            directory.clone(),
            directory
                .join("data.parquet")
                .to_string_lossy()
                .into_owned(),
            schema(),
            None,
            None,
            3,
        )
        .with_column_cache(Arc::clone(&cache)),
    );
    let ctx = context(vec![Arc::clone(&segment)], &cache);
    assert_eq!(segment.native_scan_count(), 0);
    assert_eq!(
        rows(&ctx, "SELECT value FROM events").await,
        vec![
            vec!["10".to_owned()],
            vec!["11".to_owned()],
            vec!["12".to_owned()]
        ]
    );
    assert_eq!(
        segment.native_scan_count(),
        1,
        "row SQL uses shared native provider"
    );
    let before = cache.stats();
    assert_eq!(
        batch_rows(&[segment.query_async(&sum_request()).await.unwrap()]),
        vec![vec!["33".to_owned()]]
    );
    assert_eq!(
        segment.native_scan_count(),
        2,
        "raw aggregation uses the same provider handle"
    );
    assert!(
        cache.stats().hits > before.hits,
        "SQL-populated decoded columns reach aggregation"
    );
    assert_eq!(cache.stats().misses, before.misses);
}

fn retirement_policy() -> rust_olap::read_lifetime::ReaderPolicy {
    rust_olap::read_lifetime::ReaderPolicy::new("decoded-retirement".into(), 1000, 4000).unwrap()
}
#[derive(Debug, Default)]
struct RetirementReaderClock(std::sync::atomic::AtomicU64);
impl rust_olap::read_lifetime::ReaderClock for RetirementReaderClock {
    fn now_ns(&self) -> Result<u64, rust_olap::read_lifetime::ReadLifetimeError> {
        Ok(self.0.load(Ordering::SeqCst))
    }
}
fn retirement_lifetime() -> (
    Arc<rust_olap::read_lifetime::ReadLifetime>,
    Arc<RetirementReaderClock>,
) {
    let clock = Arc::new(RetirementReaderClock::default());
    let lifetime = rust_olap::read_lifetime::ReadLifetime::with_clock(
        std::time::Duration::from_millis(retirement_policy().max_query_ms),
        clock.clone(),
    )
    .unwrap();
    (lifetime, clock)
}

fn retirement_catalog(
    data_dir: &Path,
    directory: &Path,
    rows: usize,
) -> rust_olap::catalog::Catalog {
    use rust_olap::catalog::{Catalog, SegmentMetadata};
    let mut catalog = Catalog::new(data_dir);
    catalog.set_reader_policy(&retirement_policy()).unwrap();
    if catalog.get_table("events").is_some() {
        return catalog;
    }
    catalog.create_table("events", schema()).unwrap();
    catalog
        .add_segment(
            "events",
            SegmentMetadata {
                id: "segment".to_owned(),
                row_count: rows,
                size_bytes: std::fs::metadata(directory.join("data.parquet"))
                    .unwrap()
                    .len(),
                parquet_location: directory
                    .join("data.parquet")
                    .to_string_lossy()
                    .into_owned(),
                indexes: Default::default(),
            },
        )
        .unwrap();
    catalog
}

async fn apply_production_retirement(
    data_dir: &Path,
    directory: &Path,
    mutation: &str,
    rows: usize,
    cache: Arc<DecodedColumnCache>,
) -> Arc<RwLock<rust_olap::catalog::Catalog>> {
    let catalog = retirement_catalog(data_dir, directory, rows);
    let catalog = Arc::new(RwLock::new(catalog));
    let sink = common::local_warehouse_sink(data_dir).await;
    rust_olap::reader_retirement::install_writer_gate(
        data_dir,
        retirement_policy(),
        true,
        Arc::new(rust_olap::reader_retirement::NativeRetirementAuthority {
            data_dir: data_dir.to_owned(),
            policy: retirement_policy(),
            owned: Arc::new(rust_olap::owned_retirement::OwnedRetirementAuthority {
                sink: Arc::clone(&sink),
                policy: retirement_policy(),
            }),
        }),
    )
    .unwrap();
    match mutation {
        "drop" => {
            production_table_commands::handle_drop(
                &catalog,
                data_dir,
                "events",
                Some(&cache),
                &sink,
                &rust_olap::health::new_recovery_registry(),
            )
            .await
            .unwrap();
            assert!(catalog.read().unwrap().get_table("events").is_none());
            assert!(!directory.exists());
        }
        _ => panic!("unknown retirement"),
    }
    let journal =
        rust_olap::reader_retirement::RetirementCatalog::open(data_dir, retirement_policy(), true)
            .unwrap();
    for root in journal.roots() {
        for object in root.unwrap().objects {
            assert!(
                Path::new(&object).exists(),
                "retirement archive/source must survive admission: {object}"
            );
        }
    }
    catalog
}

async fn finish_production_retirement(
    data_dir: &Path,
    catalog: Arc<RwLock<rust_olap::catalog::Catalog>>,
    cache: &Arc<DecodedColumnCache>,
    original: &Path,
    mutation: &str,
) {
    use rust_olap::reader_retirement::collect_writer_roots;
    // The collector runs on a blocking thread in production.
    tokio::task::block_in_place(|| {
        collect_writer_roots(data_dir, &catalog.write().unwrap(), 64, |_| {
            anyhow::bail!("physical cleanup before full production hold")
        })
    })
    .unwrap();
    let held =
        rust_olap::reader_retirement::RetirementCatalog::open(data_dir, retirement_policy(), true)
            .unwrap();
    for root in held.roots() {
        for object in root.unwrap().objects {
            assert!(
                Path::new(&object).exists(),
                "source/archive must remain present before H: {object}"
            );
        }
    }
    tokio::time::sleep(std::time::Duration::from_millis(
        retirement_policy().retirement_hold_ms + 50,
    ))
    .await;
    let identity = original.join("data.parquet").to_string_lossy().into_owned();
    let mut deleted = 0;
    for _ in 0..8 {
        deleted += tokio::task::block_in_place(|| {
            collect_writer_roots(data_dir, &catalog.write().unwrap(), 64, |object| {
                let path = Path::new(object);
                if path.is_dir() {
                    std::fs::remove_dir_all(path)?;
                } else if path.exists() {
                    std::fs::remove_file(path)?;
                }
                cache.invalidate_location(&identity);
                Ok(())
            })
        })
        .unwrap();
    }
    assert!(
        deleted > 0,
        "production collector must reclaim eligible {mutation} roots"
    );
    let journal =
        rust_olap::reader_retirement::RetirementCatalog::open(data_dir, retirement_policy(), true)
            .unwrap();
    for root in journal.roots() {
        let root = root.unwrap();
        if root.state == rust_olap::reader_retirement::RetirementState::Done {
            for object in root.objects {
                assert!(!Path::new(&object).exists());
            }
        }
    }
    assert_eq!(
        cache.stats().entries,
        0,
        "retired original decoded cache must be invalidated"
    );
}

async fn resumed_warm_scan_survives_file_mutation(mutation: &str) {
    use futures::StreamExt as _;

    const ROWS: usize = 5 * 8192;
    let tmp = tempfile::tempdir().unwrap();
    let directory = tmp.path().join("tables/events/segment");
    std::fs::create_dir_all(&directory).unwrap();
    write_pressure_file(&directory, ROWS, ROWS);
    let (cache, pool) = shared_cache(2 * 1024 * 1024);
    let segment = local_segment_with_rows(&directory, None, ROWS);
    let ctx = context_with_partitions(vec![Arc::clone(&segment)], &cache, 1);
    let warm = rows(&ctx, "SELECT value FROM events").await;
    assert_eq!(warm.len(), ROWS);
    let (lifetime, reader_clock) = retirement_lifetime();
    let ctx = SessionContext::new_with_config_rt(
        ctx.copied_config().with_extension(Arc::clone(&lifetime)),
        ctx.runtime_env(),
    );
    assert!(
        Arc::ptr_eq(
            &ctx.copied_config()
                .get_extension::<DecodedColumnCache>()
                .unwrap(),
            &cache
        ),
        "admitted reader uses the same decoded cache and shared runtime pool"
    );
    let native = rust_olap::schema_provider::OlapSchema::new(
        Arc::new(RwLock::new(retirement_catalog(
            tmp.path(),
            &directory,
            ROWS,
        ))),
        Arc::new(rust_olap::index_cache::InvertedIndexCache::new(0)),
        Arc::new(rust_olap::index_cache::BloomFilterCache::new(0)),
        None,
        Arc::new(ParquetMetadataCache::new(16)),
    );
    let sink = common::local_warehouse_sink(tmp.path()).await;
    let admitted = native
        .admit_native(
            "events",
            Arc::clone(&lifetime),
            std::time::Duration::from_millis(1000),
            sink,
        )
        .await
        .unwrap()
        .unwrap();
    let provider = admitted.provider;
    drop(admitted.local_leases);
    drop(admitted.segment_cache);
    let plan = provider
        .scan(&ctx.state(), Some(&vec![1]), &[], None)
        .await
        .unwrap();
    let before = cache.stats();
    let mut stream = plan.execute(0, ctx.task_ctx()).unwrap();
    let first = stream.next().await.unwrap().unwrap();
    let emitted = first.num_rows();
    assert!(emitted < ROWS, "warm scan must yield more than one batch");
    assert!(
        cache.stats().hits > before.hits,
        "first batch actually uses warm decoded data"
    );
    drop(first);
    let operator_pool: Arc<dyn MemoryPool> = Arc::clone(&pool) as Arc<dyn MemoryPool>;
    let pressure = MemoryConsumer::new("lease-resumption-test").register(&operator_pool);
    pressure.try_grow(pool.limit_bytes()).unwrap();
    assert_eq!(
        cache.stats().entries,
        0,
        "all future decoded columns must be reclaimable"
    );
    pressure.free();
    let retired_catalog =
        apply_production_retirement(tmp.path(), &directory, mutation, ROWS, Arc::clone(&cache))
            .await;
    lifetime
        .check()
        .expect("original reader remains within injected Q after logical retirement");
    let mut next_value = i64::try_from(emitted).unwrap();
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for value in values.values() {
            assert_eq!(
                *value, next_value,
                "resumed immutable generation must preserve original rows after {mutation}"
            );
            next_value += 1;
        }
    }
    assert_eq!(
        usize::try_from(next_value).unwrap(),
        ROWS,
        "no rows lost after {mutation}"
    );
    drop(stream);
    drop(plan);
    drop(provider);
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        let aliases = std::fs::read_dir(tmp.path().join(".flaredb-scan-leases"))
            .unwrap()
            .flat_map(|entry| std::fs::read_dir(entry.unwrap().path()).unwrap())
            .count();
        if aliases == 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "completion must retire query-scoped leased files"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    reader_clock.0.store(1_000_000_000, Ordering::SeqCst);
    assert_eq!(
        lifetime.check(),
        Err(rust_olap::read_lifetime::ReadLifetimeError::DeadlineExceeded)
    );
    finish_production_retirement(tmp.path(), retired_catalog, &cache, &directory, mutation).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn warm_evicted_scan_resumes_after_drop_removes_table_directory() {
    resumed_warm_scan_survives_file_mutation("drop").await;
}

fn assert_interleaved_hll_oracle(merged: &RecordBatch, request: &AggregationRequest) {
    let mut expected_sketch = rust_olap::hll::HyperLogLog::new(rust_olap::hll::DEFAULT_LOG2M);
    for id in 0..9 {
        expected_sketch.insert_value(&id.to_string());
    }
    let actual_sketch = merged
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::BinaryArray>()
        .unwrap();
    assert_eq!(
        actual_sketch.value(0),
        expected_sketch.serialize(),
        "merging file sketches must retain every input hash"
    );
    let result = rust_olap::segment_query::finalize_hll_columns(merged, request).unwrap();
    assert_eq!(
        batch_rows(&[result]),
        vec![vec![expected_sketch.count().to_string()]],
        "HLL finalization must match the directly constructed oracle"
    );
}

#[tokio::test]
async fn interleaved_native_files_preserve_projection_predicate_order_limit_and_hll_fallback() {
    const FILES: usize = 3;
    let tmp = tempfile::tempdir().unwrap();
    let cache = Arc::new(DecodedColumnCache::new(1 << 20));
    let mut segments = Vec::new();
    for file in 0..FILES {
        let directory = tmp.path().join(format!("tables/events/segment-{file}"));
        std::fs::create_dir_all(&directory).unwrap();
        let values: Vec<i64> = (0..3)
            .map(|row| i64::try_from(file + row * FILES).unwrap())
            .collect();
        let batch = RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from(values.clone())),
                Arc::new(Int64Array::from(values)),
                Arc::new(StringArray::from(vec!["a", "b", "a"])),
            ],
        )
        .unwrap();
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(directory.join("data.parquet")).unwrap(),
            schema(),
            None,
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        segments.push(Arc::new(
            ParquetSegment::new(
                directory.clone(),
                directory
                    .join("data.parquet")
                    .to_string_lossy()
                    .into_owned(),
                schema(),
                None,
                None,
                3,
            )
            .with_column_cache(Arc::clone(&cache)),
        ));
    }
    let ctx = context(segments.clone(), &cache);
    let sql = "SELECT value FROM events WHERE id >= 2 ORDER BY value DESC LIMIT 4";
    let output = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let values: Vec<i64> = output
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
    assert_eq!(
        values,
        vec![8, 7, 6, 5],
        "global ordering and LIMIT must merge interleaved files"
    );
    assert!(
        segments
            .iter()
            .all(|segment| segment.native_scan_count() == 1)
    );
    assert_eq!(
        rows(&ctx, "SELECT COUNT(DISTINCT id) FROM events").await,
        vec![vec!["9".to_owned()]]
    );
    let request = AggregationRequest {
        aggregates: vec![AggregateExpr {
            column: "id".to_owned(),
            function: AggFunction::DistinctCountHll,
        }],
        ..sum_request()
    };
    let before: Vec<u64> = segments
        .iter()
        .map(|segment| segment.native_scan_count())
        .collect();
    let mut outputs = Vec::new();
    for segment in &segments {
        outputs.push(segment.query_async(&request).await.unwrap());
    }
    let merged = rust_olap::segment_query::reaggregate(&outputs, &request).unwrap();
    assert_eq!(
        merged.column(0).data_type(),
        &DataType::Binary,
        "fallback returns mergeable sketches"
    );
    assert_interleaved_hll_oracle(&merged, &request);
    for (segment, previous) in segments.iter().zip(before) {
        assert_eq!(
            segment.native_scan_count(),
            previous + 1,
            "HLL raw fallback uses common native provider"
        );
    }
}

async fn optimized_retirement_context(
    data_dir: &Path,
    directory: &Path,
    row_count: usize,
    cache: &Arc<DecodedColumnCache>,
    base: &SessionContext,
    lifetime: Arc<rust_olap::read_lifetime::ReadLifetime>,
) -> (SessionContext, rust_olap::bitmap_registry::BitmapRegistry) {
    use rust_olap::query_exec::SegmentQueryPlanner;
    use rust_olap::star_tree::optimizer::{StarTreeOptimizer, StarTreeQueryPlanner};

    let catalog = Arc::new(RwLock::new(retirement_catalog(
        data_dir, directory, row_count,
    )));
    catalog
        .write()
        .unwrap()
        .apply_config("events", |s| s.star_tree = Some(retirement_index_config()))
        .unwrap();
    let registry = rust_olap::bitmap_registry::new_bitmap_registry();
    rust_olap::bitmap_registry::register_bitmap(
        &registry,
        "events",
        "segment",
        (0..u32::try_from(row_count).unwrap()).collect(),
    )
    .unwrap();
    let bitmap = rust_olap::bitmap_registry::get_bitmap(&registry, "events", "segment").unwrap();
    let planner_sink = common::planner_sink(&data_dir);
    let planner = SegmentQueryPlanner::new(
        Arc::clone(&catalog),
        data_dir.to_owned(),
        Arc::new(StarTreeIndexCache::new(0)),
        None,
        None,
        None,
        Arc::clone(&planner_sink),
    )
    .with_column_cache(Arc::clone(cache))
    .with_bitmap_registry(Arc::clone(&registry));
    let storage = rust_olap::schema_provider::OlapSchema::new(
        Arc::clone(&catalog),
        Arc::new(rust_olap::index_cache::InvertedIndexCache::new(0)),
        Arc::new(rust_olap::index_cache::BloomFilterCache::new(0)),
        None,
        Arc::new(ParquetMetadataCache::new(16)),
    )
    .with_bitmap_registry(Arc::clone(&registry));
    let sink = common::local_warehouse_sink(data_dir).await;
    let admitted = Arc::new(
        storage
            .admit_native(
                "events",
                Arc::clone(&lifetime),
                std::time::Duration::from_millis(1000),
                sink,
            )
            .await
            .unwrap()
            .unwrap(),
    );
    let views = Arc::new(rust_olap::managed_query::NativeAdmittedViews::default());
    views
        .tables
        .lock()
        .await
        .insert("events".into(), Arc::clone(&admitted));
    let mut parts = rust_olap::session::SessionParts::new(
        StarTreeOptimizer::new(catalog),
        StarTreeQueryPlanner {
            extension_planners: vec![Arc::new(planner)],
        },
        Arc::clone(&planner_sink),
    );
    parts.config = base
        .copied_config()
        .with_extension(lifetime)
        .with_extension(views);
    parts.runtime_env = Some(base.runtime_env());
    let ctx = rust_olap::session::build_session(parts).expect("build FlareDB session");
    ctx.register_table("events", Arc::clone(&admitted.provider))
        .unwrap();
    (ctx, registry)
}

async fn wait_for_scan_alias_cleanup(root: &Path) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        let aliases = std::fs::read_dir(root.join(".flaredb-scan-leases"))
            .unwrap()
            .flat_map(|entry| std::fs::read_dir(entry.unwrap().path()).unwrap())
            .count();
        if aliases == 0 {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "admitted plan aliases must retire"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}

async fn admitted_segment_query_survives_production_mutation(
    mutation: &str,
    cancel: bool,
    indexed: bool,
) {
    use futures::TryStreamExt as _;
    use rust_olap::query_path::{QueryPath, extract_query_path};

    const ROWS: usize = 5 * 8192;
    let temporary = tempfile::tempdir().unwrap();
    let directory = temporary.path().join("tables/events/segment");
    std::fs::create_dir_all(&directory).unwrap();
    write_retirement_pressure_file(&directory, ROWS);
    let (cache, pool) = shared_cache(2 * 1024 * 1024);
    let base = context_with_partitions(
        vec![local_segment_with_rows(&directory, None, ROWS)],
        &cache,
        1,
    );
    assert_eq!(rows(&base, "SELECT value FROM events").await.len(), ROWS);
    if indexed {
        let batches = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            std::fs::File::open(directory.join("data.parquet")).unwrap(),
        )
        .unwrap()
        .build()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
        rust_olap::segment::build_star_tree_from_batches(
            &directory,
            batches,
            &retirement_index_config(),
            None,
        )
        .unwrap();
    }
    let (lifetime, reader_clock) = retirement_lifetime();
    let (ctx, registry) = optimized_retirement_context(
        temporary.path(),
        &directory,
        ROWS,
        &cache,
        &base,
        Arc::clone(&lifetime),
    )
    .await;
    let plan = ctx
        .sql("SELECT SUM(value) FROM events")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    assert_eq!(extract_query_path(&plan).path, QueryPath::SegmentQuery);
    assert_eq!(
        extract_query_path(&plan).indexed_segments,
        usize::from(indexed)
    );
    if indexed {
        // A writer publishes the last row as invalid after this plan captured
        // its all-live generation.
        let mut invalidations = std::collections::HashMap::new();
        invalidations.insert(
            "segment".to_owned(),
            std::iter::once(u32::try_from(ROWS - 1).unwrap()).collect(),
        );
        rust_olap::bitmap_registry::invalidate_rows(&registry, "events", &invalidations).unwrap();
    }
    let operator_pool: Arc<dyn MemoryPool> = Arc::clone(&pool) as Arc<dyn MemoryPool>;
    let pressure = MemoryConsumer::new("paused-segment-query-eviction").register(&operator_pool);
    pressure.try_grow(pool.limit_bytes()).unwrap();
    assert_eq!(
        cache.stats().entries,
        0,
        "warm columns evicted before optimized execution"
    );
    pressure.free();
    let retired_catalog = apply_production_retirement(
        temporary.path(),
        &directory,
        mutation,
        ROWS,
        Arc::clone(&cache),
    )
    .await;
    lifetime
        .check()
        .expect("original optimized admission remains within injected Q");
    let mut stream =
        datafusion::physical_plan::execute_stream(Arc::clone(&plan), ctx.task_ctx()).unwrap();
    drop(plan);
    if cancel {
        drop(stream);
        drop(ctx);
        wait_for_scan_alias_cleanup(temporary.path()).await;
        lifetime.cancel();
        reader_clock.0.store(1_000_000_000, Ordering::SeqCst);
        assert!(
            lifetime.check().is_err(),
            "cancelled admission stays terminal"
        );
        finish_production_retirement(
            temporary.path(),
            retired_catalog,
            &cache,
            &directory,
            mutation,
        )
        .await;
        return;
    }
    let result = stream.try_next().await.unwrap().unwrap();
    let sum = result
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0);
    let row_count = i64::try_from(ROWS).unwrap();
    assert_eq!(
        sum,
        row_count * (row_count - 1) / 2,
        "admitted original rows survive {mutation}"
    );
    assert!(stream.try_next().await.unwrap().is_none());
    // An exhausted stream must release leases without requiring its destruction.
    drop(ctx);
    wait_for_scan_alias_cleanup(temporary.path()).await;
    assert!(stream.try_next().await.unwrap().is_none());
    reader_clock.0.store(1_000_000_000, Ordering::SeqCst);
    assert_eq!(
        lifetime.check(),
        Err(rust_olap::read_lifetime::ReadLifetimeError::DeadlineExceeded)
    );
    finish_production_retirement(
        temporary.path(),
        retired_catalog,
        &cache,
        &directory,
        mutation,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn paused_segment_query_admission_survives_drop_and_cache_eviction() {
    admitted_segment_query_survives_production_mutation("drop", false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unpolled_segment_query_cancellation_releases_admitted_dropped_files() {
    admitted_segment_query_survives_production_mutation("drop", true, false).await;
}

fn write_retirement_pressure_file(directory: &Path, row_count: usize) {
    let positions = (0..row_count)
        .map(|row| i64::try_from(row).unwrap())
        .collect::<Vec<_>>();
    let batch = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(positions.clone())),
            Arc::new(Int64Array::from(positions)),
            Arc::new(StringArray::from(vec!["sealed"; row_count])),
        ],
    )
    .unwrap();
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create(directory.join("data.parquet")).unwrap(),
        schema(),
        None,
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

fn retirement_index_config() -> rust_olap::star_tree::config::StarTreeConfig {
    use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
    StarTreeConfig {
        dimensions_split_order: vec!["label".to_owned()],
        metric_aggregations: vec![MetricAggregation {
            column: "value".to_owned(),
            functions: vec![AggregationFunction::Sum],
        }],
        max_leaf_records: 1024,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn initially_indexed_plan_falls_back_to_admission_after_invalidation_and_production_mutation()
{
    admitted_segment_query_survives_production_mutation("drop", false, true).await;
}

/// FLA-202 fixtures: `FILES` segments of two `Int64` columns (about 512 KiB
/// decoded per file) under `root`, one directory each.
const FLA202_ROWS: usize = 4 * 8192;
/// Fits three files and a little more, not four.
const FLA202_LIMIT: usize = 1700 * 1024;
const FLA202_SUM: &str = "SELECT SUM(id), SUM(value) FROM events";

fn fla202_segments(root: &Path, files: usize) -> Vec<Arc<ParquetSegment>> {
    (0..files)
        .map(|file| {
            let dir = root.join(file.to_string());
            std::fs::create_dir_all(&dir).unwrap();
            write_pressure_file(&dir, FLA202_ROWS, 64);
            local_segment_with_rows(&dir, None, FLA202_ROWS)
        })
        .collect()
}

fn fla202_context(
    tables: Vec<(&str, Vec<Arc<ParquetSegment>>)>,
    cache: &Arc<DecodedColumnCache>,
) -> SessionContext {
    fla202_context_with_partitions(tables, cache, 1)
}

fn fla202_context_with_partitions(
    tables: Vec<(&str, Vec<Arc<ParquetSegment>>)>,
    cache: &Arc<DecodedColumnCache>,
    partitions: usize,
) -> SessionContext {
    let config = rust_olap::default_session_config()
        .with_target_partitions(partitions)
        .with_extension(Arc::clone(cache));
    let pool = cache.memory_pool().expect("shared pool");
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(pool)
        .build_arc()
        .unwrap();
    let ctx = SessionContext::new_with_config_rt(config, runtime);
    for (name, segments) in tables {
        ctx.register_table(
            name,
            Arc::new(SegmentTable::new(
                schema(),
                segments,
                Arc::new(ParquetMetadataCache::new(64)),
            )),
        )
        .unwrap();
    }
    ctx
}

/// Run one scan and return how much the cache changed during it.
async fn fla202_run(
    ctx: &SessionContext,
    cache: &DecodedColumnCache,
    sql: &str,
    expected: &[Vec<String>],
) -> (
    rust_olap::column_cache::ColumnCacheStats,
    rust_olap::column_cache::ColumnCacheStats,
) {
    let before = cache.stats();
    assert_eq!(rows(ctx, sql).await, expected, "{sql}");
    (before, cache.stats())
}

async fn fla202_expected(segments: &[Arc<ParquetSegment>], sql: &str) -> Vec<Vec<String>> {
    let uncached = Arc::new(DecodedColumnCache::new(0));
    rows(
        &context_with_partitions(segments.to_vec(), &uncached, 1),
        sql,
    )
    .await
}

/// FLA-202: a scan larger than the cache must not decode and discard the whole
/// table on every run. Q46 (`SELECT ... ORDER BY event_time DESC LIMIT 100`
/// over 19 segments) did exactly that under a 6 GiB container limit: the shared
/// pool stayed at its limit while every run evicted and re-decoded all columns
/// (a hit rate near zero), and the process grew by hundreds of MiB per run until
/// the kernel killed it.
async fn scan_larger_than_cache_keeps_a_stable_subset(budget: usize, pool_limit: usize) {
    let tmp = tempfile::tempdir().unwrap();
    let segments = fla202_segments(tmp.path(), 6);
    let expected = fla202_expected(&segments, FLA202_SUM).await;
    let pool = Arc::new(SharedCacheMemoryPool::new(pool_limit));
    let cache = DecodedColumnCache::with_memory_pool(budget, Arc::clone(&pool), NonZeroUsize::MIN);
    let ctx = fla202_context(vec![("events", segments)], &cache);
    for run in 0..5 {
        let (before, after) = fla202_run(&ctx, &cache, FLA202_SUM, &expected).await;
        assert_eq!(
            after.evictions, 0,
            "run {run}: an equally popular fill must not evict a cached column"
        );
        assert!(
            after.bytes > 0 && after.bytes <= budget,
            "run {run}: the cache must hold a non-empty subset within its budget"
        );
        assert!(
            pool.peak_reserved_bytes() <= pool_limit,
            "run {run}: pool reservations must stay within the shared limit"
        );
        if run == 0 {
            assert!(after.decoded_rows > before.decoded_rows);
        } else {
            assert_eq!(
                after.decoded_rows, before.decoded_rows,
                "run {run}: refused fills decode nothing in the cache, and the \
                 retained subset is not decoded again"
            );
            assert!(after.hits > before.hits, "run {run}: the subset must hit");
        }
    }
}

#[tokio::test]
async fn scan_larger_than_cache_retains_a_stable_subset_instead_of_churning() {
    scan_larger_than_cache_keeps_a_stable_subset(FLA202_LIMIT, FLA202_LIMIT).await;
}

#[tokio::test]
async fn scan_larger_than_a_cache_budget_below_the_pool_limit_never_decodes_then_drops() {
    // The retention budget is the binding limit; the pool has plenty of room.
    scan_larger_than_cache_keeps_a_stable_subset(FLA202_LIMIT, FLA202_LIMIT * 4).await;
}

/// FLA-202: the stable subset must not freeze the cache. When the working set
/// changes, the new hot table is admitted and the idle entries leave.
#[tokio::test]
async fn working_set_change_caches_the_new_hot_table_and_evicts_the_idle_one() {
    let tmp = tempfile::tempdir().unwrap();
    let table_a = fla202_segments(&tmp.path().join("a"), 3);
    let table_b = fla202_segments(&tmp.path().join("b"), 3);
    let sum_a = "SELECT SUM(id), SUM(value) FROM a";
    let sum_b = "SELECT SUM(id), SUM(value) FROM b";
    let expected_a = fla202_expected(&table_a, FLA202_SUM).await;
    let expected_b = fla202_expected(&table_b, FLA202_SUM).await;
    let pool = Arc::new(SharedCacheMemoryPool::new(FLA202_LIMIT));
    let cache =
        DecodedColumnCache::with_memory_pool(FLA202_LIMIT, Arc::clone(&pool), NonZeroUsize::MIN);
    let ctx = fla202_context(vec![("a", table_a), ("b", table_b)], &cache);

    for _ in 0..3 {
        fla202_run(&ctx, &cache, sum_a, &expected_a).await;
    }
    assert_eq!(cache.stats().entries, 6, "table A fills the cache");
    assert_eq!(cache.stats().evictions, 0);

    let mut runs_until_cached = None;
    for run in 1..=8 {
        let (before, after) = fla202_run(&ctx, &cache, sum_b, &expected_b).await;
        if after.misses == before.misses && after.decoded_rows == before.decoded_rows {
            runs_until_cached = Some(run);
            break;
        }
    }
    let runs_until_cached = runs_until_cached.expect("the new hot table must become cached");
    assert!(
        runs_until_cached > 1,
        "a first access must not displace a table that was read three times"
    );
    assert_eq!(
        cache.stats().evictions,
        6,
        "every idle entry of table A was displaced"
    );
    assert_eq!(cache.stats().entries, 6, "only table B remains cached");
    assert!(cache.stats().bytes <= FLA202_LIMIT);
    assert!(pool.peak_reserved_bytes() <= FLA202_LIMIT);
}

/// FLA-202: entries whose file was rewritten (new size and modification time,
/// so a new key) are never read again; they must age out for the new version.
#[tokio::test]
async fn entries_of_a_rewritten_file_are_displaced_by_its_new_version() {
    let tmp = tempfile::tempdir().unwrap();
    let before_rewrite = fla202_segments(tmp.path(), 3);
    let expected = fla202_expected(&before_rewrite, FLA202_SUM).await;
    let pool = Arc::new(SharedCacheMemoryPool::new(FLA202_LIMIT));
    let cache =
        DecodedColumnCache::with_memory_pool(FLA202_LIMIT, Arc::clone(&pool), NonZeroUsize::MIN);
    let ctx = fla202_context(vec![("events", before_rewrite)], &cache);
    for _ in 0..3 {
        fla202_run(&ctx, &cache, FLA202_SUM, &expected).await;
    }
    assert_eq!(cache.stats().entries, 6);

    // Rewrite every file in place with different content and a later mtime.
    for file in 0..3 {
        let dir = tmp.path().join(file.to_string());
        write_pressure_file(&dir, FLA202_ROWS, 32);
        std::fs::File::open(dir.join("data.parquet"))
            .unwrap()
            .set_times(
                std::fs::FileTimes::new()
                    .set_modified(std::time::SystemTime::now() + std::time::Duration::from_secs(2)),
            )
            .unwrap();
    }
    let after_rewrite: Vec<_> = (0..3)
        .map(|file| local_segment_with_rows(&tmp.path().join(file.to_string()), None, FLA202_ROWS))
        .collect();
    let expected = fla202_expected(&after_rewrite, FLA202_SUM).await;
    let rewritten = fla202_context(vec![("events", after_rewrite)], &cache);
    let mut cached = false;
    for _ in 0..8 {
        let (before, after) = fla202_run(&rewritten, &cache, FLA202_SUM, &expected).await;
        if after.misses == before.misses && after.decoded_rows == before.decoded_rows {
            cached = true;
            break;
        }
    }
    assert!(cached, "the new version must become cached");
    assert_eq!(
        cache.stats().evictions,
        6,
        "all stale entries were displaced"
    );
    assert_eq!(cache.stats().entries, 6);
    assert!(pool.peak_reserved_bytes() <= FLA202_LIMIT);
}

/// A file whose `label` column is `width` bytes per row and unique per row.
fn write_wide_file(directory: &Path, rows: usize, width: usize) -> Arc<ParquetSegment> {
    std::fs::create_dir_all(directory).unwrap();
    let ids: Vec<i64> = (0..rows).map(|row| i64::try_from(row).unwrap()).collect();
    let labels: Vec<String> = (0..rows).map(|row| format!("{row:0>width$}")).collect();
    let batch = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(labels)),
        ],
    )
    .unwrap();
    let path = directory.join("data.parquet");
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    local_segment_with_rows(directory, None, rows)
}

/// FLA-202: a wide column among narrow cached ones. Sizing a fill from the
/// average cached column let a file with a 1.6 MB string column pass as ~0.5 MB:
/// it was decoded, then dropped for lack of room, and streamed again, every run.
/// The size now comes from the file's own Parquet metadata, so the fill is
/// refused before decoding.
#[tokio::test]
async fn wide_column_that_cannot_be_admitted_is_refused_before_decoding() {
    const LIMIT: usize = 2400 * 1024;
    let tmp = tempfile::tempdir().unwrap();
    let narrow = fla202_segments(&tmp.path().join("narrow"), 3);
    let wide = vec![write_wide_file(&tmp.path().join("wide"), 8192, 200)];
    let sum_narrow = "SELECT SUM(id), SUM(value) FROM narrow";
    let sum_wide = "SELECT SUM(id), SUM(length(label)) FROM wide";
    let expected_narrow = fla202_expected(&narrow, FLA202_SUM).await;
    let expected_wide = {
        let uncached = Arc::new(DecodedColumnCache::new(0));
        let ctx = context_with_partitions(wide.clone(), &uncached, 1);
        rows(&ctx, "SELECT SUM(id), SUM(length(label)) FROM events").await
    };
    // The retention budget binds; the pool has room for the wide fill.
    let pool = Arc::new(SharedCacheMemoryPool::new(LIMIT * 4));
    let cache = DecodedColumnCache::with_memory_pool(LIMIT, Arc::clone(&pool), NonZeroUsize::MIN);
    let ctx = fla202_context(vec![("narrow", narrow), ("wide", wide)], &cache);
    for _ in 0..3 {
        fla202_run(&ctx, &cache, sum_narrow, &expected_narrow).await;
    }
    assert_eq!(cache.stats().entries, 6, "the narrow table is cached");
    for run in 0..3 {
        let (before, after) = fla202_run(&ctx, &cache, sum_wide, &expected_wide).await;
        assert_eq!(
            after.decoded_rows, before.decoded_rows,
            "run {run}: a refused wide fill must not be decoded and dropped"
        );
        assert_eq!(after.evictions, 0, "run {run}");
    }
    assert_eq!(cache.stats().entries, 6);
}

/// FLA-202: one file too big for the budget must not poison the cache for
/// small files. With a cache-wide average as the size estimate, a half-inserted
/// big file left a large average and every later fill was refused forever.
#[tokio::test]
async fn a_file_larger_than_the_budget_does_not_freeze_admission_of_small_ones() {
    // The big file's two Int64 columns are 256 KiB each: 512 KiB against 400 KiB.
    const LIMIT: usize = 400 * 1024;
    let tmp = tempfile::tempdir().unwrap();
    let big = fla202_segments(&tmp.path().join("big"), 1);
    let small_dir = tmp.path().join("small");
    std::fs::create_dir_all(&small_dir).unwrap();
    write_pressure_file(&small_dir, 1024, 8);
    let small = vec![local_segment_with_rows(&small_dir, None, 1024)];
    let sum_big = "SELECT SUM(id), SUM(value) FROM big";
    let sum_small = "SELECT SUM(id), SUM(value) FROM small";
    let expected_big = fla202_expected(&big, FLA202_SUM).await;
    let expected_small = fla202_expected(&small, FLA202_SUM).await;
    let pool = Arc::new(SharedCacheMemoryPool::new(LIMIT * 4));
    let cache = DecodedColumnCache::with_memory_pool(LIMIT, Arc::clone(&pool), NonZeroUsize::MIN);
    let ctx = fla202_context(vec![("big", big), ("small", small)], &cache);
    for run in 0..2 {
        let (before, after) = fla202_run(&ctx, &cache, sum_big, &expected_big).await;
        assert_eq!(
            after.decoded_rows, before.decoded_rows,
            "run {run}: a file larger than the budget is refused, not decoded and dropped"
        );
    }
    assert_eq!(cache.stats().entries, 0);
    fla202_run(&ctx, &cache, sum_small, &expected_small).await;
    assert_eq!(
        cache.stats().entries,
        2,
        "the small file is admitted after the big one was refused"
    );
    let (before, after) = fla202_run(&ctx, &cache, sum_small, &expected_small).await;
    assert!(after.hits > before.hits);
    assert_eq!(after.decoded_rows, before.decoded_rows);
}

/// FLA-202: many partitions fill concurrently. Each admitted fill is granted
/// room that the next one sees as taken, so nothing is decoded only to be
/// dropped and no entry is evicted for a fill that does not happen.
#[tokio::test]
async fn concurrent_fills_are_granted_room_that_others_see_as_taken() {
    const FILES: usize = 8;
    let tmp = tempfile::tempdir().unwrap();
    let segments = fla202_segments(tmp.path(), FILES);
    let expected = fla202_expected(&segments, FLA202_SUM).await;
    // The retention budget binds; the pool has room for every file.
    let pool = Arc::new(SharedCacheMemoryPool::new(FLA202_LIMIT * 8));
    let cache = DecodedColumnCache::with_memory_pool(
        FLA202_LIMIT,
        Arc::clone(&pool),
        NonZeroUsize::new(4).unwrap(),
    );
    let ctx = fla202_context_with_partitions(vec![("events", segments)], &cache, 4);
    let rows_per_file = u64::try_from(FLA202_ROWS).unwrap();
    for run in 0..4 {
        let (before, after) = fla202_run(&ctx, &cache, FLA202_SUM, &expected).await;
        assert_eq!(after.evictions, 0, "run {run}");
        assert!(after.bytes <= FLA202_LIMIT, "run {run}");
        assert!(pool.peak_reserved_bytes() <= FLA202_LIMIT * 8, "run {run}");
        if run == 0 {
            let cached_files = u64::try_from(after.entries / 2).unwrap();
            assert_eq!(
                after.decoded_rows - before.decoded_rows,
                cached_files * rows_per_file,
                "the first run decodes exactly the files it keeps"
            );
            assert!(cached_files >= 1);
        } else {
            assert_eq!(after.decoded_rows, before.decoded_rows, "run {run}");
        }
    }
}

/// A file whose `label` column is dictionary encoded: `distinct` values of
/// `width` bytes each, so its pages hold only the dictionary and small indices.
fn write_dictionary_file(
    directory: &Path,
    rows: usize,
    distinct: usize,
    width: usize,
    statistics: bool,
) -> Arc<ParquetSegment> {
    use parquet::file::properties::{EnabledStatistics, WriterProperties};

    std::fs::create_dir_all(directory).unwrap();
    let ids: Vec<i64> = (0..rows).map(|row| i64::try_from(row).unwrap()).collect();
    let labels: Vec<String> = (0..rows)
        .map(|row| format!("{:0>width$}", row % distinct))
        .collect();
    let batch = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(labels)),
        ],
    )
    .unwrap();
    let properties = WriterProperties::builder()
        .set_statistics_enabled(if statistics {
            EnabledStatistics::Chunk
        } else {
            EnabledStatistics::None
        })
        .build();
    let path = directory.join("data.parquet");
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create(&path).unwrap(),
        schema(),
        Some(properties),
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    local_segment_with_rows(directory, None, rows)
}

/// FLA-202: a low-cardinality string column (event_type, device_type, browser,
/// country in Q46) is dictionary encoded, so its pages are tiny and a footer
/// estimate undercounts it, while the decoded column is large. With the
/// retention budget equal to the pool limit (the default `auto`), the pool
/// refuses the fill part way through. The size must still be learned from that
/// one decode, and later runs must be refused before decoding anything.
#[tokio::test]
async fn dictionary_encoded_strings_are_measured_once_when_the_pool_refuses_them() {
    // Decoded: 32768 rows x (60 + 4) bytes = 2 MiB for the label column alone.
    const LIMIT: usize = 1024 * 1024;
    let tmp = tempfile::tempdir().unwrap();
    let dictionary = vec![write_dictionary_file(
        &tmp.path().join("d"),
        FLA202_ROWS,
        8,
        60,
        false,
    )];
    let sql = "SELECT SUM(id), SUM(length(label)) FROM d";
    let expected = {
        let uncached = Arc::new(DecodedColumnCache::new(0));
        let ctx = context_with_partitions(dictionary.clone(), &uncached, 1);
        rows(&ctx, "SELECT SUM(id), SUM(length(label)) FROM events").await
    };
    let pool = Arc::new(SharedCacheMemoryPool::new(LIMIT));
    let cache = DecodedColumnCache::with_memory_pool(LIMIT, Arc::clone(&pool), NonZeroUsize::MIN);
    let ctx = fla202_context(vec![("d", dictionary)], &cache);
    let rows_per_file = u64::try_from(FLA202_ROWS).unwrap();
    for run in 0..4 {
        let (before, after) = fla202_run(&ctx, &cache, sql, &expected).await;
        let decoded = after.decoded_rows - before.decoded_rows;
        if run == 0 {
            assert_eq!(
                decoded, rows_per_file,
                "the first run decodes the file once"
            );
        } else {
            assert_eq!(
                decoded, 0,
                "run {run}: the measured size refuses the fill before it decodes"
            );
        }
        assert!(
            pool.peak_reserved_bytes() <= LIMIT,
            "run {run}: the pool limit holds"
        );
    }
    assert_eq!(cache.stats().entries, 0);
}

/// The same column with chunk statistics is sized from the footer alone: the
/// fill is refused before the first decode.
#[tokio::test]
async fn dictionary_encoded_strings_with_statistics_are_sized_from_the_footer() {
    const LIMIT: usize = 1024 * 1024;
    let tmp = tempfile::tempdir().unwrap();
    let dictionary = vec![write_dictionary_file(
        &tmp.path().join("d"),
        FLA202_ROWS,
        8,
        60,
        true,
    )];
    let sql = "SELECT SUM(id), SUM(length(label)) FROM d";
    let expected = {
        let uncached = Arc::new(DecodedColumnCache::new(0));
        let ctx = context_with_partitions(dictionary.clone(), &uncached, 1);
        rows(&ctx, "SELECT SUM(id), SUM(length(label)) FROM events").await
    };
    let pool = Arc::new(SharedCacheMemoryPool::new(LIMIT));
    let cache = DecodedColumnCache::with_memory_pool(LIMIT, Arc::clone(&pool), NonZeroUsize::MIN);
    let ctx = fla202_context(vec![("d", dictionary)], &cache);
    for run in 0..3 {
        let (before, after) = fla202_run(&ctx, &cache, sql, &expected).await;
        assert_eq!(
            after.decoded_rows, before.decoded_rows,
            "run {run}: sized from the footer, refused before any decode"
        );
    }
}

/// FLA-202: sizing a fill reads the file's footer. For a remote object that
/// must reuse the identity the scan already verified with one HEAD, not add a
/// request of its own.
#[tokio::test]
async fn cold_remote_fill_estimates_without_an_extra_object_store_request() {
    let tmp = tempfile::tempdir().unwrap();
    let directory = tmp.path().join("bucket");
    write_file(&directory, 1);
    let bytes = std::fs::read(directory.join("data.parquet")).unwrap();
    let len = bytes.len() as u64;
    let store = Arc::new(common::CountingObjectStore::in_memory());
    store
        .put(&ObjectPath::from("one/data.parquet"), bytes.into())
        .await
        .unwrap();
    std::fs::remove_file(directory.join("data.parquet")).unwrap();
    let segment = Arc::new(ParquetSegment::with_index_cache_and_location(
        directory,
        schema(),
        None,
        None,
        3,
        Arc::new(StarTreeIndexCache::new(0)),
        None,
        None,
        None,
        "s3://bucket/one/data.parquet".to_owned(),
        len,
    ));
    let cache = Arc::new(DecodedColumnCache::new(1 << 20));
    let ctx = context(vec![segment], &cache);
    ctx.runtime_env()
        .register_object_store(&url::Url::parse("s3://bucket/").unwrap(), store.clone());
    assert_eq!(rows(&ctx, "SELECT id FROM events").await.len(), 3);
    assert_eq!(cache.stats().misses, 1, "a cold cached fill");
    assert_eq!(
        store.heads(),
        1,
        "one HEAD verifies the object; sizing the fill must not repeat it"
    );
}
