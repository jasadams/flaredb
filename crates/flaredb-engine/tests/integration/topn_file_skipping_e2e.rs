//! FLA-280: the scan gives `DataFusion` each file's min and max, so a top-N
//! reads the files that can hold its rows and skips the rest, and no bound it
//! is given may lose a row.
//!
//! The files are written by hand so that each case can choose what they store:
//! microsecond timestamps under a millisecond table, NaN, NULLs, overlapping
//! ranges and rows a validity bitmap hides.

use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::array::{
    Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use datafusion::arrow::compute::{cast, filter_record_batch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::datasource::MemTable;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use flaredb_engine::column_cache::DecodedColumnCache;
use flaredb_engine::index_cache::StarTreeIndexCache;
use flaredb_engine::parquet_segment::ParquetSegment;
use flaredb_engine::table_provider::FlareTable;
use object_store::{ObjectStore, ObjectStoreExt};
use roaring::RoaringBitmap;
use tempfile::TempDir;

use crate::common::{self, CountingObjectStore, ObjectLayout, ReadKind};

const ROWS: i64 = 100;

fn schema(unit: TimeUnit) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tenant", DataType::Utf8, false),
        Field::new("kind", DataType::Utf8, false),
        Field::new("at", DataType::Timestamp(unit, None), true),
        Field::new("score", DataType::Float64, true),
    ]))
}

/// The table's schema: milliseconds, while the files store microseconds.
fn declared() -> SchemaRef {
    schema(TimeUnit::Millisecond)
}

/// A table as fine as its files, so times between milliseconds reach a query.
fn microseconds() -> SchemaRef {
    schema(TimeUnit::Microsecond)
}

/// One file's rows. `micros` and `score` give row `i` its values.
fn file_rows(
    file: i64,
    micros: impl Fn(i64) -> Option<i64>,
    score: impl Fn(i64) -> Option<f64>,
) -> RecordBatch {
    RecordBatch::try_new(
        schema(TimeUnit::Microsecond),
        vec![
            Arc::new(Int64Array::from_iter_values(
                (0..ROWS).map(|i| file * ROWS + i),
            )),
            Arc::new(StringArray::from_iter_values(
                (0..ROWS).map(|i| if i % 2 == 0 { "acme" } else { "other" }),
            )),
            Arc::new(StringArray::from_iter_values((0..ROWS).map(|_| "click"))),
            Arc::new((0..ROWS).map(micros).collect::<TimestampMicrosecondArray>()),
            Arc::new((0..ROWS).map(score).collect::<Float64Array>()),
        ],
    )
    .unwrap()
}

/// Files whose time ranges do not overlap: file `f` holds the second `f`.
fn separate_files(files: i64) -> Vec<(RecordBatch, Option<RoaringBitmap>)> {
    (0..files)
        .map(|f| {
            let rows = file_rows(
                f,
                |i| Some(f * 1_000_000 + i * 1_000),
                |i| Some(f64::from(i32::try_from(i).unwrap())),
            );
            (rows, None)
        })
        .collect()
}

struct Table {
    ctx: SessionContext,
    cache: Arc<DecodedColumnCache>,
    _dir: TempDir,
}

fn write(directory: &Path, batch: &RecordBatch) -> u64 {
    std::fs::create_dir_all(directory).unwrap();
    let path = directory.join("data.parquet");
    let file = std::fs::File::create(&path).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
    std::fs::metadata(path).unwrap().len()
}

fn segment(
    declared: SchemaRef,
    directory: &Path,
    bitmap: Option<RoaringBitmap>,
    location: String,
    size: u64,
) -> ParquetSegment {
    ParquetSegment::with_index_cache_and_location(
        directory.to_owned(),
        declared,
        None,
        bitmap.map(Arc::new),
        usize::try_from(ROWS).unwrap(),
        Arc::new(StarTreeIndexCache::new(0)),
        None,
        None,
        None,
        location,
        size,
    )
}

fn session(declared: SchemaRef, segments: Vec<Arc<ParquetSegment>>, dir: TempDir) -> Table {
    let cache = Arc::new(DecodedColumnCache::new(64 << 20));
    let config = flaredb_engine::default_session_config()
        .with_target_partitions(2)
        .with_extension(Arc::clone(&cache));
    let ctx = SessionContext::new_with_config(config);
    ctx.register_table("t", Arc::new(FlareTable::new(declared, segments)))
        .unwrap();
    Table {
        ctx,
        cache,
        _dir: dir,
    }
}

/// `t` over local files, and `expected` over the rows of them that are visible.
fn local(files: &[(RecordBatch, Option<RoaringBitmap>)]) -> Table {
    local_as(&declared(), files)
}

fn local_as(declared: &SchemaRef, files: &[(RecordBatch, Option<RoaringBitmap>)]) -> Table {
    let dir = tempfile::tempdir().unwrap();
    let mut segments = Vec::new();
    let mut visible = Vec::new();
    for (number, (batch, bitmap)) in files.iter().enumerate() {
        let directory = dir.path().join(number.to_string());
        let size = write(&directory, batch);
        let location = directory
            .join("data.parquet")
            .to_string_lossy()
            .into_owned();
        segments.push(Arc::new(segment(
            Arc::clone(declared),
            &directory,
            bitmap.clone(),
            location,
            size,
        )));
        visible.push(as_declared(declared, batch, bitmap.as_ref()));
    }
    let table = session(Arc::clone(declared), segments, dir);
    let expected = MemTable::try_new(Arc::clone(declared), vec![visible]).unwrap();
    table
        .ctx
        .register_table("expected", Arc::new(expected))
        .unwrap();
    table
}

/// A file's rows as a reader of the table sees them.
fn as_declared(
    declared: &SchemaRef,
    batch: &RecordBatch,
    bitmap: Option<&RoaringBitmap>,
) -> RecordBatch {
    let columns = batch
        .columns()
        .iter()
        .zip(declared.fields())
        .map(|(column, field)| cast(column, field.data_type()).unwrap())
        .collect();
    let batch = RecordBatch::try_new(Arc::clone(declared), columns).unwrap();
    let Some(bitmap) = bitmap else { return batch };
    let keep = (0..u32::try_from(batch.num_rows()).unwrap())
        .map(|row| Some(bitmap.contains(row)))
        .collect();
    filter_record_batch(&batch, &keep).unwrap()
}

/// The answer, and how many files the scan skipped by their statistics.
async fn run(ctx: &SessionContext, sql: &str) -> (String, usize) {
    let plan = ctx
        .sql(sql)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let batches = datafusion::physical_plan::collect(Arc::clone(&plan), ctx.task_ctx())
        .await
        .unwrap();
    (
        pretty_format_batches(&batches).unwrap().to_string(),
        files_skipped(plan.as_ref()),
    )
}

fn files_skipped(plan: &dyn ExecutionPlan) -> usize {
    let here = plan
        .metrics()
        .and_then(|metrics| metrics.sum_by_name("files_ranges_pruned_statistics"))
        .map_or(0, |value| match value {
            datafusion::physical_plan::metrics::MetricValue::PruningMetrics {
                pruning_metrics,
                ..
            } => pruning_metrics.pruned(),
            other => panic!("unexpected metric {other}"),
        });
    here + plan
        .children()
        .iter()
        .map(|child| files_skipped(child.as_ref()))
        .sum::<usize>()
}

/// `sql` over `t` answers as it does over `expected`, however the files are
/// scheduled.
async fn assert_right(ctx: &SessionContext, sql: &str) {
    let (expected, _) = run(ctx, &sql.replace("FROM t", "FROM expected")).await;
    for _ in 0..5 {
        let (actual, _) = run(ctx, sql).await;
        assert_eq!(actual, expected, "{sql}");
    }
}

/// One thread, so how many files are opened before the first rows arrive does
/// not depend on scheduling.
#[tokio::test]
async fn a_top_n_reads_the_first_files_and_skips_the_rest() {
    const FILES: i64 = 24;
    let table = local(&separate_files(FILES));
    for order in ["DESC", "ASC"] {
        for filter in ["", "WHERE tenant = 'acme'"] {
            for columns in ["id, at", "*"] {
                let sql = format!("SELECT {columns} FROM t {filter} ORDER BY at {order} LIMIT 5");
                assert_right(&table.ctx, &sql).await;
                let (_, skipped) = run(&table.ctx, &sql).await;
                assert!(skipped >= 22, "{sql} skipped {skipped} of {FILES} files");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn overlaps_nulls_nan_and_sub_millisecond_times_lose_no_row() {
    let files = [
        // Before the epoch, with times between milliseconds.
        file_rows(
            0,
            |i| Some(-1_500 - i * 7),
            |i| Some(f64::from(i32::try_from(i).unwrap())),
        ),
        // Overlaps the next file, and has NULL times.
        file_rows(
            1,
            |i| (i % 9 != 0).then_some(1_000_000 + i * 1_999),
            |i| (i % 3 != 0).then_some(1.0),
        ),
        file_rows(
            2,
            |i| Some(1_100_500 + i * 2_001),
            |i| Some(if i == 7 { f64::NAN } else { 2.0 }),
        ),
        // The largest time, above the largest whole millisecond.
        file_rows(3, |i| Some(5_000_000 + i * 13), |_| Some(500.0)),
        file_rows(4, |_| None, |_| None),
    ]
    .map(|rows| (rows, None));
    let table = local(&files);
    for sql in [
        "SELECT id, at FROM t ORDER BY at DESC NULLS LAST, id LIMIT 7",
        "SELECT id, at FROM t ORDER BY at DESC, id LIMIT 7",
        "SELECT id, at FROM t ORDER BY at ASC, id LIMIT 7",
        "SELECT id, at FROM t ORDER BY at ASC NULLS FIRST, id LIMIT 7",
        "SELECT id, score FROM t ORDER BY score DESC NULLS LAST, id LIMIT 3",
        "SELECT id, score FROM t ORDER BY score ASC, id LIMIT 3",
        "SELECT id, at FROM t WHERE score > 100 ORDER BY at, id LIMIT 200",
        "SELECT id FROM t WHERE at >= to_timestamp_millis(5001) ORDER BY id",
        "SELECT MIN(at) AS a, MAX(at) AS b, MIN(score) AS c, MAX(score) AS d, COUNT(*) AS e, \
         COUNT(at) AS f FROM t",
    ] {
        assert_right(&table.ctx, sql).await;
    }
    // Reading a microsecond time as milliseconds rounds down, before the epoch
    // too, so the file's floor and ceiling bound what a query sees.
    let (earliest, _) = run(
        &table.ctx,
        "SELECT CAST(MIN(at) AS BIGINT) AS earliest FROM t",
    )
    .await;
    assert!(earliest.contains("| -3 "), "{earliest}");
}

/// The footer statistics are kept in milliseconds, so a finer file's bounds are
/// rounded outwards: a query between a bound and the value it rounds finds it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn times_between_milliseconds_are_inside_a_files_bounds() {
    let files: Vec<_> = (-2..3)
        .map(|f| {
            let rows = file_rows(f + 2, |i| Some(f * 1_000_000 + i * 1_999 + 1), |_| None);
            (rows, None)
        })
        .collect();
    let table = local_as(&microseconds(), &files);
    for sql in [
        "SELECT id, at FROM t ORDER BY at DESC LIMIT 3",
        "SELECT id, at FROM t ORDER BY at ASC LIMIT 3",
        // The first and last time of a file, and a microsecond past each.
        "SELECT id FROM t WHERE at <= to_timestamp_micros(-1999999) ORDER BY id",
        "SELECT id FROM t WHERE at >= to_timestamp_micros(2197902) ORDER BY id",
        "SELECT id FROM t WHERE at = to_timestamp_micros(197902) ORDER BY id",
        "SELECT MIN(at) AS a, MAX(at) AS b, COUNT(at) AS c FROM t",
    ] {
        assert_right(&table.ctx, sql).await;
    }
}

/// A column whose min equals its max is read as that value, so a file's hidden
/// rows must not change how many rows come back, from the cache or not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_constant_column_keeps_the_visible_rows_cached_or_not() {
    let files: Vec<_> = separate_files(3)
        .into_iter()
        .map(|(rows, _)| {
            let replaced = (0..u32::try_from(ROWS).unwrap())
                .filter(|row| row % 4 != 0)
                .collect::<RoaringBitmap>();
            (rows, Some(replaced))
        })
        .collect();
    let mut whole = separate_files(2);
    whole.extend(files.clone());
    for files in [files, whole] {
        let table = local(&files);
        let queries = [
            "SELECT kind FROM t",
            "SELECT kind, id FROM t ORDER BY id",
            "SELECT kind, COUNT(*) AS n, COUNT(kind) AS k FROM t GROUP BY kind",
            "SELECT id, kind, at FROM t ORDER BY at DESC, id LIMIT 30",
            "SELECT kind FROM t WHERE kind = 'click' ORDER BY at LIMIT 100",
        ];
        for sql in queries {
            assert_right(&table.ctx, sql).await;
        }
        let filled = table.cache.stats();
        for sql in queries {
            assert_right(&table.ctx, sql).await;
        }
        assert_eq!(table.cache.stats().misses, filled.misses, "keys are stable");
    }
}

/// Files in object storage are skipped like local ones, by footers that are
/// read once each.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn object_storage_files_are_skipped_without_extra_footer_reads() {
    const FILES: i64 = 16;
    let dir = tempfile::tempdir().unwrap();
    let bucket = "fla280";
    let config = common::in_memory_s3_config(bucket);
    for sql in [
        "SELECT id, at FROM t ORDER BY at DESC LIMIT 5",
        // A filter no index can prune with.
        "SELECT id, at FROM t WHERE kind <> 'x' ORDER BY at ASC LIMIT 5",
    ] {
        let store = Arc::new(CountingObjectStore::in_memory());
        let mut segments = Vec::new();
        let mut objects = Vec::new();
        for (number, (batch, _)) in separate_files(FILES).iter().enumerate() {
            let directory = dir.path().join(number.to_string());
            let size = write(&directory, batch);
            let bytes = std::fs::read(directory.join("data.parquet")).unwrap();
            let metadata = u64::from(u32::from_le_bytes(
                bytes[bytes.len() - 8..bytes.len() - 4].try_into().unwrap(),
            ));
            let object = format!("{number}/data.parquet");
            store.set_object_layout(
                &object,
                ObjectLayout {
                    size,
                    footer: size - 8 - metadata..size,
                    bloom: Vec::new(),
                },
            );
            store
                .put(
                    &object_store::path::Path::from(object.as_str()),
                    bytes.into(),
                )
                .await
                .unwrap();
            // Nothing local for the scan to fall back on.
            std::fs::remove_file(directory.join("data.parquet")).unwrap();
            let location = format!("s3://{bucket}/{object}");
            segments.push(Arc::new(
                segment(declared(), &directory, None, location, size)
                    .with_object_store_config(Arc::clone(&config)),
            ));
            objects.push(object);
        }
        let table = session(declared(), segments, tempfile::tempdir().unwrap());
        table.ctx.runtime_env().register_object_store(
            &url::Url::parse(&format!("s3://{bucket}/")).unwrap(),
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        );

        // Neither of these opens every file, so planning reads no footer.
        for few in ["SELECT COUNT(*) FROM t", "SELECT id FROM t LIMIT 1"] {
            table
                .ctx
                .sql(few)
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            assert_eq!(store.reads(), 0, "{few}");
        }

        let (answer, skipped) = run(&table.ctx, sql).await;
        assert!(answer.contains("| at"), "{answer}");
        assert!(skipped >= 10, "{sql} skipped {skipped} of {FILES} files");
        let footer_reads = store
            .classified_reads()
            .into_iter()
            .filter(|read| read.kind == ReadKind::Footer)
            .collect::<Vec<_>>();
        for object in &objects {
            let count = footer_reads
                .iter()
                .filter(|read| &read.object == object)
                .count();
            // The trailer, then the metadata.
            assert!(count <= 2, "{sql}: {object} footer read {count} times");
        }
    }
}
