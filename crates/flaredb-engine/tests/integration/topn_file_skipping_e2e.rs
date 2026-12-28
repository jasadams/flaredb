//! FLA-280: the scan gives `DataFusion` each file's min and max, so a top-N
//! reads the files that can hold its rows and skips the rest, and no bound it
//! is given may lose a row.
//!
//! The files are written by hand so that each case can choose what they store:
//! microsecond timestamps under a millisecond table, NaN, NULLs, overlapping
//! ranges and rows a validity bitmap hides.
//!
//! A file's matching rows (an index's, or upsert validity) become a row
//! selection when the file is opened, so a skipped file costs no footer read,
//! and no hidden row may come back however the file is opened.

use std::collections::HashSet;
use std::path::Path;
use std::sync::{Arc, RwLock};

use datafusion::arrow::array::{
    Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use datafusion::arrow::compute::{cast, filter_record_batch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::datasource::MemTable;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use datafusion_datasource_parquet::DeferredParquetAccessPlan;
use flaredb_engine::catalog::Catalog;
use flaredb_engine::column_cache::DecodedColumnCache;
use flaredb_engine::iceberg_sink::SegmentWriteConfig;
use flaredb_engine::index_cache::{InvertedIndexCache, StarTreeIndexCache};
use flaredb_engine::ingestion::flush::SealIndexConfig;
use flaredb_engine::ingestion::live_table::LiveTable;
use flaredb_engine::parquet_segment::ParquetSegment;
use flaredb_engine::table_provider::FlareTable;
use flaredb_engine::table_settings::TableSettings;
use object_store::{ObjectStore, ObjectStoreExt};
use roaring::RoaringBitmap;
use tempfile::TempDir;

use crate::common::{self, CountingObjectStore, ObjectLayout, ReadKind, WithLiveIndexCaches};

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
    write_groups(directory, batch, None)
}

fn write_groups(directory: &Path, batch: &RecordBatch, rows_per_group: Option<usize>) -> u64 {
    let groups = WriterProperties::builder()
        .set_max_row_group_row_count(rows_per_group)
        .build();
    std::fs::create_dir_all(directory).unwrap();
    let path = directory.join("data.parquet");
    let file = std::fs::File::create(&path).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(groups)).unwrap();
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
    session_over(FlareTable::new(declared, segments), dir)
}

fn session_over(provider: FlareTable, dir: TempDir) -> Table {
    let cache = Arc::new(DecodedColumnCache::new(64 << 20));
    // These files are far smaller than a real table's. DataFusion regroups a
    // scan into the target partitions only when it has more rows than a batch,
    // and splits filtered files only above a size, so both are lowered: without
    // that every file is its own partition, all opened before any row arrives.
    let config = flaredb_engine::default_session_config()
        .with_target_partitions(2)
        .with_batch_size(usize::try_from(ROWS).unwrap())
        .set_usize("datafusion.optimizer.repartition_file_min_size", 1)
        .with_extension(Arc::clone(&cache));
    let ctx = SessionContext::new_with_config(config);
    ctx.register_table("t", Arc::new(provider)).unwrap();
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
    local_grouped(declared, files, None)
}

fn local_grouped(
    declared: &SchemaRef,
    files: &[(RecordBatch, Option<RoaringBitmap>)],
    rows_per_group: Option<usize>,
) -> Table {
    let dir = tempfile::tempdir().unwrap();
    let mut segments = Vec::new();
    let mut visible = Vec::new();
    for (number, (batch, bitmap)) in files.iter().enumerate() {
        let directory = dir.path().join(number.to_string());
        let size = write_groups(&directory, batch, rows_per_group);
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
        common::pruned(plan.as_ref(), "files_ranges_pruned_statistics"),
    )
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

/// Each of the two partitions may open one file before the first rows arrive.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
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
        // One file for each partition may be opened before the first rows.
        assert!(skipped >= 14, "{sql} skipped {skipped} of {FILES} files");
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

/// The scan's files that leave their row selection to the reader, each with the
/// partition that reads it.
fn deferred_files(plan: &dyn ExecutionPlan) -> Vec<(usize, String)> {
    let mut files: Vec<_> = plan
        .children()
        .into_iter()
        .flat_map(|child| deferred_files(child.as_ref()))
        .collect();
    if let Some(config) = plan
        .downcast_ref::<DataSourceExec>()
        .and_then(|source| source.data_source().downcast_ref::<FileScanConfig>())
    {
        for (partition, group) in config.file_groups.iter().enumerate() {
            files.extend(
                group
                    .files()
                    .iter()
                    .filter(|file| file.extensions.get::<DeferredParquetAccessPlan>().is_some())
                    .map(|file| (partition, file.object_meta.location.to_string())),
            );
        }
    }
    files
}

fn splits_a_deferred_file(plan: &dyn ExecutionPlan) -> bool {
    let files = deferred_files(plan);
    files.iter().any(|(partition, location)| {
        files
            .iter()
            .any(|(other, same)| same == location && other != partition)
    })
}

/// "The latest of one tenant" through the inverted index: every file's rows are
/// looked up while planning, and only an opened file has its footer read and its
/// rows selected.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_filtered_top_n_selects_rows_only_in_the_files_it_opens() {
    const FILES: i64 = 16;
    let dir = tempfile::tempdir().unwrap();
    let sink = common::local_warehouse_sink(dir.path()).await;
    let columns = ["tenant".to_owned()];
    let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
    let mut declared = None;
    for (number, (batch, _)) in separate_files(FILES).iter().enumerate() {
        let source = dir.path().join(number.to_string());
        write(&source, batch);
        let (schema, metadata) = common::seal_test_segment(
            &sink,
            dir.path(),
            "t",
            &source.join("data.parquet"),
            None,
            SealIndexConfig {
                inverted_index_columns: Some(&columns),
                ..SealIndexConfig::default()
            },
            SegmentWriteConfig::default(),
        )
        .await;
        let mut catalog = catalog.write().unwrap();
        if number == 0 {
            let settings = TableSettings {
                inverted_columns: Some(columns.to_vec()),
                ..TableSettings::default()
            };
            catalog
                .create_table_with_settings("t", &schema, settings)
                .unwrap();
        }
        catalog.add_segment("t", metadata).unwrap();
        declared = Some(schema);
    }
    let provider = Arc::new(
        LiveTable::new(declared.unwrap(), Vec::new(), Arc::default())
            .unwrap()
            .with_live_index_caches(&Arc::new(InvertedIndexCache::new(64 << 20))),
    );
    provider.refresh_from_catalog(&catalog, "t").unwrap();
    let table = session_over(FlareTable::live(provider), dir);
    let sql = "SELECT id, tenant, at FROM t WHERE tenant = 'acme' ORDER BY at DESC LIMIT 5";
    let plan = table
        .ctx
        .sql(sql)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    assert_eq!(
        deferred_files(plan.as_ref()).len(),
        usize::try_from(FILES).unwrap(),
        "the index lists rows in every file"
    );
    let footers = table
        .ctx
        .runtime_env()
        .cache_manager
        .get_file_metadata_cache();
    assert_eq!(footers.list_entries().len(), 0, "planning reads no footer");

    let batches = datafusion::physical_plan::collect(Arc::clone(&plan), table.ctx.task_ctx())
        .await
        .unwrap();
    let answer = pretty_format_batches(&batches).unwrap().to_string();
    // File `f` holds ids from `f * ROWS`; the even ones are acme's.
    for id in (0..5).map(|row| FILES * ROWS - 2 - row * 2) {
        assert!(answer.contains(&format!("| {id} ")), "{answer}");
    }
    // Each of the two partitions may open one file before the first rows.
    let opened = footers.list_entries().len();
    assert!(
        (1..=2).contains(&opened),
        "read the footers of {opened} of {FILES} files"
    );
}

/// An upsert table's replaced rows stay hidden through a top-N and through a
/// plain `LIMIT`, which counts rows and would count a hidden one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replaced_rows_are_never_counted_by_a_limit() {
    // An odd number, so that splitting them between two partitions splits one.
    let files: Vec<_> = separate_files(5)
        .into_iter()
        .map(|(rows, _)| {
            // The first row group loses every row, the others some, and more
            // than a batch are left, so DataFusion splits the scan.
            let visible = (25..u32::try_from(ROWS).unwrap())
                .filter(|row| row % 4 != 1)
                .collect::<RoaringBitmap>();
            (rows, Some(visible))
        })
        .collect();
    let visible = 5 * files[0].1.as_ref().unwrap().len();
    // Several row groups a file, so a file split between partitions has each
    // read some of them.
    let table = local_grouped(&declared(), &files, Some(25));
    let plan = table
        .ctx
        .sql("SELECT id FROM t")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    assert!(
        splits_a_deferred_file(plan.as_ref()),
        "no file is split between partitions: {}",
        datafusion::physical_plan::displayable(plan.as_ref()).indent(true)
    );
    for sql in [
        "SELECT id, at FROM t ORDER BY at DESC LIMIT 30",
        "SELECT id, at FROM t WHERE kind = 'click' ORDER BY at ASC LIMIT 30",
    ] {
        assert_right(&table.ctx, sql).await;
    }
    let ids = ids_of(&run(&table.ctx, "SELECT id FROM expected").await.0);
    for filter in ["", "WHERE kind = 'click'"] {
        for limit in [1, 20, 60, 1000] {
            let sql = format!("SELECT id FROM t {filter} LIMIT {limit}");
            for _ in 0..5 {
                let rows = ids_of(&run(&table.ctx, &sql).await.0);
                assert_eq!(
                    u64::try_from(rows.len()).unwrap(),
                    visible.min(limit),
                    "{sql}: {rows:?}"
                );
                assert!(rows.iter().all(|id| ids.contains(id)), "{sql}: {rows:?}");
                assert_eq!(
                    rows.iter().collect::<HashSet<_>>().len(),
                    rows.len(),
                    "{sql} repeats a row: {rows:?}"
                );
            }
        }
    }
}

/// The ids in a printed one-column answer.
fn ids_of(answer: &str) -> Vec<i64> {
    answer
        .lines()
        .filter_map(|line| line.trim_matches(['|', ' ']).parse().ok())
        .collect()
}

/// A bitmap that does not fit its file is an error, not rows silently dropped:
/// found while planning when the table's own row count shows it, and otherwise
/// when the file is opened.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bitmap_past_the_end_of_its_file_fails_the_query() {
    let past_the_end: RoaringBitmap = [0, u32::try_from(ROWS).unwrap()].into_iter().collect();
    // The recorded row count: the file's own, and one too large for it.
    for recorded in [ROWS, 2 * ROWS] {
        let dir = tempfile::tempdir().unwrap();
        let size = write(dir.path(), &separate_files(1)[0].0);
        let location = dir
            .path()
            .join("data.parquet")
            .to_string_lossy()
            .into_owned();
        let segment = ParquetSegment::with_index_cache_and_location(
            dir.path().to_owned(),
            declared(),
            None,
            Some(Arc::new(past_the_end.clone())),
            usize::try_from(recorded).unwrap(),
            Arc::new(StarTreeIndexCache::new(0)),
            None,
            None,
            None,
            location,
            size,
        );
        let table = session(declared(), vec![Arc::new(segment)], dir);
        for sql in ["SELECT id FROM t", "SELECT COUNT(*) FROM t"] {
            // With the count too large, `COUNT(*)` opens no file to learn it.
            if recorded != ROWS && sql.contains("COUNT") {
                continue;
            }
            let result = match table.ctx.sql(sql).await {
                Ok(query) => query.collect().await,
                Err(error) => Err(error),
            };
            let error = result.unwrap_err().to_string();
            assert!(
                error.contains("selects row position 100 of")
                    && error.contains("data.parquet, which has 100 rows"),
                "{sql}: {error}"
            );
        }
    }
}
