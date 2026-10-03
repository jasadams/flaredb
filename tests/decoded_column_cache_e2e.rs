//! FLA-18: exercise decoded column caching through real native SQL scans.
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};

use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::SessionContext;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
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

fn local_segment(
    directory: &Path,
    bitmap: Option<Arc<RwLock<RoaringBitmap>>>,
) -> Arc<ParquetSegment> {
    local_segment_with_rows(directory, bitmap, 3)
}

fn local_segment_with_rows(
    directory: &Path,
    bitmap: Option<Arc<RwLock<RoaringBitmap>>>,
    row_count: usize,
) -> Arc<ParquetSegment> {
    Arc::new(ParquetSegment::with_index_cache(
        directory.to_owned(),
        schema(),
        None,
        None,
        bitmap,
        row_count,
        Arc::new(StarTreeIndexCache::new(0)),
        None,
        None,
        None,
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
    let segment = ParquetSegment::new(tmp.path().to_owned(), schema(), None, None, 3)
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
    assert_eq!(
        cache.stats().misses,
        0,
        "selective legacy scans must bypass full-column caching"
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
    let baseline = ParquetSegment::new(tmp.path().to_owned(), schema(), None, None, ROWS)
        .with_column_cache(baseline_cache);
    let expected = batch_rows(&[baseline.query_async(&request).await.unwrap()]);
    assert_eq!(baseline_pool.reserved(), 0);

    let (cache, pool) = shared_cache(LIMIT);
    let enabled = ParquetSegment::new(tmp.path().to_owned(), schema(), None, None, ROWS)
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
    let enabled = ParquetSegment::new(tmp.path().to_owned(), schema(), None, None, 3)
        .with_column_cache(Arc::clone(&cache));
    let disabled = ParquetSegment::new(tmp.path().to_owned(), schema(), None, None, 3);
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
    let raw = ParquetSegment::new(tmp.path().to_owned(), schema(), None, None, 3)
        .with_column_cache(Arc::clone(&cache));
    let request = sum_request();
    assert_eq!(
        batch_rows(&[raw.query_async(&request).await.unwrap()]),
        vec![vec!["33".to_owned()]]
    );
    assert_eq!(cache.stats().misses, 1);
    let bitmap = Arc::new(RwLock::new((0u32..3).collect::<RoaringBitmap>()));
    let validity_segment = ParquetSegment::with_index_cache(
        tmp.path().to_owned(),
        schema(),
        None,
        None,
        Some(Arc::clone(&bitmap)),
        3,
        Arc::new(StarTreeIndexCache::new(0)),
        None,
        None,
        None,
    )
    .with_column_cache(Arc::clone(&cache));
    let validity_disabled = ParquetSegment::with_index_cache(
        tmp.path().to_owned(),
        schema(),
        None,
        None,
        Some(Arc::clone(&bitmap)),
        3,
        Arc::new(StarTreeIndexCache::new(0)),
        None,
        None,
        None,
    );
    assert_eq!(
        batch_rows(&[validity_segment.query_async(&request).await.unwrap()]),
        vec![vec!["33".to_owned()]]
    );
    bitmap.write().unwrap().remove(1);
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
    let segment = Arc::new(ParquetSegment::with_index_cache(
        tmp.path().to_owned(),
        schema(),
        None,
        None,
        None,
        9,
        Arc::new(StarTreeIndexCache::new(0)),
        None,
        None,
        None,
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
    let bitmap = Arc::new(RwLock::new((0u32..3).collect::<RoaringBitmap>()));
    let cache = Arc::new(DecodedColumnCache::new(1 << 20));
    let raw = context(vec![local_segment(tmp.path(), None)], &cache);
    assert_eq!(rows(&raw, "SELECT id FROM events").await.len(), 3);
    assert!(
        cache.stats().entries > 0,
        "warm the same immutable file's raw columns"
    );
    let ctx = context(
        vec![local_segment(tmp.path(), Some(Arc::clone(&bitmap)))],
        &cache,
    );
    assert_eq!(rows(&ctx, "SELECT id FROM events").await.len(), 3);
    let before = cache.stats();
    bitmap.write().unwrap().remove(1);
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

#[derive(Debug, Default)]
struct CountingStore {
    inner: InMemory,
    reads: AtomicUsize,
    heads: AtomicUsize,
}
impl std::fmt::Display for CountingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CountingStore")
    }
}
#[async_trait::async_trait]
impl ObjectStore for CountingStore {
    async fn put_opts(
        &self,
        path: &ObjectPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(path, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        path: &ObjectPath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, opts).await
    }
    async fn get_opts(
        &self,
        path: &ObjectPath,
        opts: GetOptions,
    ) -> object_store::Result<GetResult> {
        if opts.head {
            self.heads.fetch_add(1, Ordering::Relaxed);
        } else {
            self.reads.fetch_add(1, Ordering::Relaxed);
        }
        self.inner.get_opts(path, opts).await
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
        self.inner.delete_stream(paths)
    }
    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        opts: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, opts).await
    }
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
        let store = Arc::new(CountingStore::default());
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
            None,
            3,
            Arc::new(StarTreeIndexCache::new(0)),
            None,
            None,
            None,
            Some(format!("s3://{bucket}/same/data.parquet")),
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
    let reads: Vec<_> = stores
        .iter()
        .map(|(_, store)| store.reads.load(Ordering::Relaxed))
        .collect();
    assert!(reads.iter().all(|count| *count > 0));
    let misses = cache.stats().misses;
    assert_eq!(rows(&ctx, "SELECT id FROM events").await, cold);
    assert_eq!(cache.stats().misses, misses);
    assert!(cache.stats().hits >= 2);
    for ((_, store), reads) in stores.iter().zip(reads) {
        assert_eq!(
            store.reads.load(Ordering::Relaxed),
            reads,
            "warm remote scan may HEAD identity but must read zero Parquet bytes"
        );
    }
}

#[tokio::test]
async fn same_remote_key_replacement_refreshes_decoded_data_and_footer_together() {
    let tmp = tempfile::tempdir().unwrap();
    let size = write_file(tmp.path(), 1);
    let store = Arc::new(CountingStore::default());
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
        None,
        3,
        Arc::new(StarTreeIndexCache::new(0)),
        None,
        None,
        None,
        Some("s3://replace-bucket/same/data.parquet".to_owned()),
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
    let reads = store.reads.load(Ordering::Relaxed);
    let misses = cache.stats().misses;
    assert_eq!(rows(&ctx, "SELECT id FROM events").await, expected);
    assert_eq!(cache.stats().misses, misses);
    assert_eq!(
        store.reads.load(Ordering::Relaxed),
        reads,
        "replacement is warm after its first new-version read"
    );
}
