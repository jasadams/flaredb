//! Selective aggregation keeps cached physical columns complete and unfiltered.
use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::prelude::SessionContext;
use parquet::arrow::ArrowWriter;
use roaring::RoaringBitmap;
use rust_olap::column_cache::DecodedColumnCache;
use rust_olap::index_cache::StarTreeIndexCache;
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
use rust_olap::parquet_segment::ParquetSegment;
use rust_olap::query_exec::ScanExecutionContext;
use rust_olap::segment_query::{AggFunction, AggregateExpr, AggregationRequest, EqualityPredicate};

use crate::common;

fn write_fixture(directory: &Path) -> Arc<Schema> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("label", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
        Field::new("device", DataType::Utf8, false),
        Field::new("unused", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec!["a", "b", "a", "b"])),
            Arc::new(Int64Array::from(vec![10, 20, 30, 40])),
            Arc::new(StringArray::from(vec!["x", "x", "y", "z"])),
            Arc::new(StringArray::from(vec!["wide".repeat(4096); 4])),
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

async fn fixture(
    remote: bool,
    partial: bool,
) -> (
    tempfile::TempDir,
    ParquetSegment,
    Option<Arc<rust_olap::object_storage::ObjectStorageConfig>>,
) {
    use object_store::ObjectStoreExt as _;
    use object_store::path::Path as ObjectPath;

    let temporary = tempfile::tempdir().unwrap();
    let schema = write_fixture(temporary.path());
    let bitmap = partial.then(|| [0, 1, 3].into_iter().collect::<RoaringBitmap>());
    if !remote {
        let segment = ParquetSegment::new(
            temporary.path().to_owned(),
            temporary
                .path()
                .join("data.parquet")
                .to_string_lossy()
                .into_owned(),
            schema,
            None,
            bitmap,
            4,
        );
        return (temporary, segment, None);
    }
    let config = common::in_memory_s3_config(&format!("selective-cache-{}", ulid::Ulid::new()));
    let bytes = std::fs::read(temporary.path().join("data.parquet")).unwrap();
    let size = u64::try_from(bytes.len()).unwrap();
    rust_olap::object_storage::build_object_store(&config)
        .unwrap()
        .put(&ObjectPath::from("immutable.parquet"), bytes.into())
        .await
        .unwrap();
    std::fs::remove_file(temporary.path().join("data.parquet")).unwrap();
    let location = format!("s3://{}/immutable.parquet", config.bucket);
    let segment = ParquetSegment::with_index_cache_and_location(
        temporary.path().to_owned(),
        schema,
        None,
        bitmap.map(Arc::new),
        4,
        Arc::new(StarTreeIndexCache::new(0)),
        None,
        None,
        None,
        location,
        size,
    )
    .with_object_store_config(Arc::clone(&config));
    (temporary, segment, Some(config))
}

fn selective_request() -> AggregationRequest {
    AggregationRequest {
        group_by: vec![],
        aggregates: vec![
            AggregateExpr {
                column: "value".to_owned(),
                function: AggFunction::Sum,
            },
            AggregateExpr {
                column: "device".to_owned(),
                function: AggFunction::DistinctCountHll,
            },
        ],
        predicates: vec![EqualityPredicate {
            column: "label".to_owned(),
            value: "a".to_owned(),
        }],
        range_predicates: vec![],
        exclusion_predicates: vec![],
        in_predicates: vec![],
    }
}

fn integer(batch: &RecordBatch, column: usize) -> i64 {
    batch
        .column(column)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

async fn finalized(
    segment: &ParquetSegment,
    execution: &ScanExecutionContext,
    request: &AggregationRequest,
) -> RecordBatch {
    // The segment's own cache, when it has one, is passed by the caller through
    // the session config's extensions.
    let cache = execution.config.get_extension::<DecodedColumnCache>();
    let metadata = execution.config.get_extension::<ParquetMetadataCache>();
    crate::common::scan_aggregate(
        segment,
        Some((execution.config.clone(), Arc::clone(&execution.runtime))),
        cache.as_ref(),
        metadata.as_ref(),
        request,
    )
    .await
    .unwrap()
}

async fn verify_selective_cache(remote: bool, partial: bool) {
    let (_temporary, source, store) = fixture(remote, partial).await;
    let cache = Arc::new(DecodedColumnCache::new(4 * 1024 * 1024));
    let metadata = Arc::new(ParquetMetadataCache::new(16));
    let cached = source
        .clone()
        .with_column_cache(Arc::clone(&cache))
        .with_metadata_cache(Arc::clone(&metadata));
    let ctx = SessionContext::new_with_config(
        rust_olap::default_session_config()
            .with_batch_size(1)
            .with_target_partitions(1)
            .with_extension(Arc::clone(&cache))
            .with_extension(Arc::clone(&metadata)),
    );
    if let Some(store) = &store {
        rust_olap::register_s3_object_store(&ctx, store).unwrap();
    }
    let execution = ScanExecutionContext {
        config: ctx.copied_config(),
        runtime: ctx.runtime_env(),
    };
    let baseline = ScanExecutionContext {
        config: rust_olap::default_session_config().with_batch_size(1),
        runtime: ctx.runtime_env(),
    };
    let request = selective_request();
    let expected = finalized(&source, &baseline, &request).await;
    let scans_before = cached.native_scan_count();
    let cold = finalized(&cached, &execution, &request).await;
    assert_eq!(cold.schema(), expected.schema());
    assert_eq!(integer(&cold, 0), if partial { 10 } else { 40 });
    assert_eq!(integer(&cold, 1), if partial { 1 } else { 2 });
    assert_eq!(integer(&cold, 0), integer(&expected, 0));
    assert_eq!(integer(&cold, 1), integer(&expected, 1));
    assert!(cached.native_scan_count() > scans_before);
    let before = cache.stats();
    let footer_misses = metadata.miss_count();
    let warm = finalized(&cached, &execution, &request).await;
    assert_eq!(metadata.miss_count(), footer_misses);
    assert_eq!(integer(&warm, 0), integer(&cold, 0));
    assert_eq!(integer(&warm, 1), integer(&cold, 1));
    if partial {
        assert_eq!(
            cache.stats().entries,
            0,
            "bitmap scans must not retain partial columns"
        );
        assert_eq!(cache.stats().hits, 0);
    } else {
        assert_eq!(
            before.entries, 3,
            "only physical predicate and aggregate columns are retained"
        );
        assert_eq!(
            before.decoded_rows, 4,
            "selectivity must not truncate cached physical rows"
        );
        assert_eq!(cache.stats().misses, before.misses);
        assert!(cache.stats().hits > before.hits);
        assert_eq!(cache.stats().decoded_rows, before.decoded_rows);
    }
    verify_group_count_and_unfiltered_sum(&cached, &execution, partial).await;
    assert_eq!(cache.stats().entries, if partial { 0 } else { 3 });
    if !partial {
        assert_eq!(cache.stats().decoded_rows, 4);
    }
}

async fn verify_group_count_and_unfiltered_sum(
    segment: &ParquetSegment,
    execution: &ScanExecutionContext,
    partial: bool,
) {
    let mut request = selective_request();
    request.group_by = vec!["label".to_owned()];
    request.aggregates = vec![AggregateExpr {
        column: "*".to_owned(),
        function: AggFunction::Count,
    }];
    let grouped = finalized(segment, execution, &request).await;
    assert_eq!(grouped.num_rows(), 1);
    assert_eq!(
        grouped
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "a"
    );
    assert_eq!(integer(&grouped, 1), if partial { 1 } else { 2 });
    request.group_by.clear();
    request.predicates.clear();
    request.aggregates = vec![AggregateExpr {
        column: "value".to_owned(),
        function: AggFunction::Sum,
    }];
    let all = finalized(segment, execution, &request).await;
    assert_eq!(
        integer(&all, 0),
        if partial { 70 } else { 100 },
        "cached columns must remain unfiltered"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_selective_aggregation_reuses_complete_columns() {
    verify_selective_cache(false, false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_selective_aggregation_reuses_complete_columns() {
    verify_selective_cache(true, false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_partial_validity_does_not_cache_filtered_columns() {
    verify_selective_cache(false, true).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_partial_validity_does_not_cache_filtered_columns() {
    verify_selective_cache(true, true).await;
}
