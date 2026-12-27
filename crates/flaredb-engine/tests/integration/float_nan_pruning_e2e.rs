//! Parquet min/max statistics leave NaN out, so a row group holding NaN must
//! still be filtered row by row (FLA-274, apache/datafusion#15812).
//! `DataFusion` 56 skips that filter when the statistics say every row matches;
//! `vendor/datafusion-datasource-parquet` stops it for float columns.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::common;

use common::*;
use datafusion::arrow::array::{
    Array, ArrayRef, Float32Array, Float64Array, Int64Array, RecordBatch, StringArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::physical_plan::{ExecutionPlan, collect, displayable};
use datafusion::prelude::{ParquetReadOptions, SessionContext};
use flaredb_engine::table_provider::FlareTable;
use iceberg::spec::{DataContentType, DataFile, DataFileBuilder, DataFileFormat, Struct};
use iceberg::transaction::{ApplyTransactionAction as _, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter as _, IcebergWriterBuilder as _};

/// Ten rows each of 1.0, 2.0 and NaN, in one saved segment.
fn rows() -> String {
    let mut csv = "id,x\n".to_owned();
    for id in 0..30 {
        writeln!(csv, "{id},{}", ["1.0", "2.0", "NaN"][id % 3]).unwrap();
    }
    csv
}

#[tokio::test]
async fn a_range_filter_does_not_return_nan_rows() {
    let h = OptimizationTestHarness::builder()
        .table("t", &rows())
        .build()
        .await;
    for predicate in [
        "x < 5",
        "x <= 2",
        "x BETWEEN 0 AND 3",
        "x < 5 AND id >= 0",
        "x < CAST('NaN' AS DOUBLE)",
    ] {
        let sql = format!("SELECT id FROM t WHERE {predicate}");
        let found: usize = h
            .execute_sql(&sql)
            .await
            .iter()
            .map(RecordBatch::num_rows)
            .sum();
        assert_eq!(found, 20, "{predicate}");
    }
}

/// An unordered `LIMIT` reads only the row groups the statistics prove wholly
/// matching, when they hold enough rows. NaN rows must not count among them.
#[tokio::test]
async fn a_limit_after_a_float_filter_returns_that_many_matching_rows() {
    // Row group 1: 20 matching rows and 10 NaN. Row group 2: 30 matching rows
    // and one that does not match, so only group 1 looks wholly matching.
    let values: Vec<f64> = std::iter::repeat_n(1.0, 20)
        .chain(std::iter::repeat_n(f64::NAN, 10))
        .chain(std::iter::repeat_n(1.0, 29))
        .chain([100.0])
        .collect();
    let ids: Vec<i64> = (0..60).collect();
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(ids)) as ArrayRef),
        ("x", Arc::new(Float64Array::from(values)) as ArrayRef),
    ])
    .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("t.parquet");
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(30))
        .build();
    let file = std::fs::File::create(&path).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let ctx = SessionContext::new_with_config(
        flaredb_engine::default_session_config().with_target_partitions(1),
    );
    ctx.register_parquet("t", path.to_str().unwrap(), ParquetReadOptions::default())
        .await
        .unwrap();
    let batches = ctx
        .sql("SELECT x FROM t WHERE x < 5 LIMIT 25")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let found: Vec<f64> = batches
        .iter()
        .flat_map(|batch| {
            let column = batch
                .column(0)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            (0..column.len()).map(|row| column.value(row))
        })
        .collect();
    assert_eq!(found.len(), 25);
    assert!(found.iter().all(|x| *x < 5.0), "{found:?}");
}

/// A column holding one number and NaN has min = max, and the reader of the
/// source file replaced the whole column with that number. The saved file is
/// read directly: a query over it could take the same shortcut.
#[tokio::test]
async fn load_saves_the_nan_in_a_column_whose_statistics_look_constant() {
    let batch = RecordBatch::try_from_iter([
        (
            "single",
            Arc::new(Float32Array::from(vec![1.0, f32::NAN])) as ArrayRef,
        ),
        (
            "double",
            Arc::new(Float64Array::from(vec![1.0, f64::NAN])) as ArrayRef,
        ),
    ])
    .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("source.parquet");
    let file = std::fs::File::create(&path).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let h = OptimizationTestHarness::builder()
        .table("t", "")
        .source_file(path)
        .build()
        .await;
    let location = h.catalog.read().unwrap().get_table("t").unwrap().segments()[0]
        .parquet_location
        .clone();
    let saved: Vec<RecordBatch> =
        ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(location.as_str()).unwrap())
            .unwrap()
            .build()
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
    assert_eq!(saved.len(), 1);
    let single = saved[0].column(0).as_any().downcast_ref::<Float32Array>();
    let double = saved[0].column(1).as_any().downcast_ref::<Float64Array>();
    assert!(single.unwrap().value(1).is_nan(), "{saved:?}");
    assert!(double.unwrap().value(1).is_nan(), "{saved:?}");
}

// FLA-276: a filter answers the same before and after saving.

/// The rows, two per saved file or row group. `d` and `f` hold the same values.
/// `tests/fixtures/float_nan/generate.py` writes the same rows.
const GROUPS: [[Option<f64>; 2]; 9] = [
    [Some(1.0), Some(f64::NAN)],
    [Some(2.0), Some(-f64::NAN)],
    [Some(-0.0), Some(-0.0)],
    [Some(0.0), Some(0.0)],
    [Some(f64::NAN), Some(-f64::NAN)],
    [Some(f64::NAN), None],
    [None, None],
    [Some(5.0), Some(6.0)],
    [Some(200.0), Some(1.0)],
];

/// The groups of `pages.parquet`: pyarrow writes no page index for a column
/// holding a page of only NaN, so those groups are left out of it.
const PAGE_GROUPS: [usize; 7] = [0, 1, 2, 3, 6, 7, 8];

/// Filters, joins and top-N over `$table`; `$col` is a float column and `$type`
/// its SQL type.
fn queries(table: &str) -> Vec<String> {
    const NAN: &str = "CAST('NaN' AS $type)";
    let predicates = [
        "$col < 0",
        "$col <= 0",
        "$col > 0",
        "$col >= 0",
        "$col = 0",
        "$col = -0.0",
        "$col < -0.0",
        "$col <= -0.0",
        "$col > -0.0",
        "$col > 1",
        "$col >= 2",
        "$col < 1",
        "$col > 100",
        "$col >= 100",
        "$col < -100",
        "$col <> 0",
        "$col <> 1",
        "$col BETWEEN 100 AND 200",
        "$col BETWEEN -200 AND -100",
        "$col NOT BETWEEN 0 AND 5",
        "NOT ($col < 5)",
        "NOT ($col > -5)",
        "$col IN (100, 200)",
        "$col IN (1.0, 200)",
        "$col NOT IN (1)",
        "$col NOT IN (0, 1)",
        "$col = $nan",
        "$col <> $nan",
        "$col > $nan",
        "$col >= $nan",
        "$col < $nan",
        "$col <= $nan",
        "$col = -$nan",
        "$col < -$nan",
        "$col <= -$nan",
        "$col > -$nan",
        "$col IN ($nan, 200)",
        "$col IN (-$nan, 200)",
        "$col NOT IN ($nan, 1)",
        "$col = CAST(100 AS $type)",
        "$col = CAST(1 AS $type)",
        "$col IN (1.0, 2.0)",
        "$col BETWEEN 1 AND 2",
        "$col >= 1 AND $col <= 1",
        "$col > 1 AND $col < 100",
        "$col > 1 AND id < 100",
        "$col < 5 AND id >= 0",
        "$col > 100 OR $col < -100",
        "$col > 1 OR $col = 0",
        "$col = 1 OR $col = $nan",
        "$col BETWEEN 1 AND $nan",
        "$col BETWEEN -$nan AND 1",
        "$col > -$nan AND $col < 5",
        "$col > 0 AND $col <> 5",
        "NOT ($col > 1 AND $col < 100)",
    ];
    let mut shapes: Vec<String> = predicates
        .iter()
        .map(|p| format!("SELECT id FROM {table} WHERE {p}"))
        .collect();
    shapes.extend(
        [
            "SELECT COUNT(*) FROM $table WHERE NOT ($col < 5)",
            "SELECT t.id FROM $table t JOIN (VALUES ($nan), (CAST(100 AS $type))) v(k) \
             ON t.$col = v.k",
            "SELECT t.id FROM $table t JOIN (VALUES (-$nan), (CAST(200 AS $type))) v(k) \
             ON t.$col = v.k",
            "SELECT id FROM $table ORDER BY $col DESC NULLS LAST, id LIMIT 3",
            "SELECT id FROM $table ORDER BY $col ASC NULLS LAST, id LIMIT 3",
        ]
        .map(|q| q.replace("$table", table)),
    );
    [("d", "DOUBLE"), ("f", "REAL")]
        .iter()
        .flat_map(|(column, sql_type)| {
            shapes.iter().map(move |shape| {
                shape
                    .replace("$nan", NAN)
                    .replace("$col", column)
                    .replace("$type", sql_type)
            })
        })
        .collect()
}

/// The first column of every row of `sql`, sorted.
async fn ids(ctx: &SessionContext, sql: &str) -> Vec<i64> {
    let batches = ctx
        .sql(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .collect()
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut ids: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("Int64")
                .values()
                .to_vec()
        })
        .collect();
    ids.sort_unstable();
    ids
}

fn float_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("d", DataType::Float64, true),
        Field::new("f", DataType::Float32, true),
    ]))
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "the values are exact in f32"
)]
fn float_batch(groups: &[usize]) -> RecordBatch {
    let ids = groups
        .iter()
        .flat_map(|&g| [2 * g, 2 * g + 1])
        .map(|id| i64::try_from(id).expect("id"));
    let values: Vec<Option<f64>> = groups.iter().flat_map(|&g| GROUPS[g]).collect();
    RecordBatch::try_new(
        float_schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(ids)),
            Arc::new(Float64Array::from(values.clone())),
            Arc::new(Float32Array::from_iter(
                values.iter().map(|v| v.map(|v| v as f32)),
            )),
        ],
    )
    .expect("batch")
}

const ALL_GROUPS: [usize; 9] = [0, 1, 2, 3, 4, 5, 6, 7, 8];

/// What the rows of `groups` answer while they are still in memory.
async fn in_memory_answers(groups: &[usize]) -> Vec<Vec<i64>> {
    let (_tmp, ctx) = common::live_session(&float_schema(), &[vec![float_batch(groups)]]).await;
    let mut answers = Vec::new();
    for sql in queries("t") {
        answers.push(ids(&ctx, &sql).await);
    }
    answers
}

async fn assert_answers(ctx: &SessionContext, table: &str, expected: &[Vec<i64>], what: &str) {
    let mut wrong = String::new();
    for (sql, expected) in queries(table).iter().zip(expected) {
        let found = ids(ctx, sql).await;
        if found != *expected {
            writeln!(wrong, "{sql}: {found:?}, in memory {expected:?}").unwrap();
        }
    }
    assert!(wrong.is_empty(), "{what}:\n{wrong}");
}

/// Write `batch` as a file that records NaN counts.
fn write_parquet(path: &Path, batch: &RecordBatch, properties: WriterProperties) {
    let file = std::fs::File::create(path).expect("create");
    let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(properties)).expect("writer");
    writer.write(batch).expect("write");
    writer.close().expect("close");
}

fn row_groups_of_two() -> WriterProperties {
    WriterProperties::builder()
        .set_max_row_group_row_count(Some(2))
        .build()
}

fn pages_of_two() -> WriterProperties {
    WriterProperties::builder()
        .set_data_page_row_count_limit(2)
        .set_write_batch_size(2)
        .set_dictionary_enabled(false)
        .build()
}

/// A file without NaN counts, written by pyarrow.
fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/float_nan")
        .join(name)
}

/// A session serving `files`, one saved segment each, as table `t`.
fn saved_session(
    directory: &Path,
    schema: &SchemaRef,
    files: &[PathBuf],
    config: datafusion::prelude::SessionConfig,
) -> SessionContext {
    let segments = files
        .iter()
        .enumerate()
        .map(|(index, path)| {
            let rows =
                ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(path).expect("open"))
                    .expect("footer")
                    .metadata()
                    .file_metadata()
                    .num_rows();
            let metadata = flaredb_engine::catalog::SegmentMetadata {
                id: format!("s{index}"),
                row_count: usize::try_from(rows).expect("rows"),
                size_bytes: std::fs::metadata(path).expect("size").len(),
                parquet_location: path.to_str().expect("path").to_owned(),
                indexes: flaredb_engine::index_state::SegmentIndexes::default(),
            };
            Arc::new(sealed_parquet_segment(
                directory.join(&metadata.id),
                Arc::clone(schema),
                &metadata,
            ))
        })
        .collect();
    let ctx = SessionContext::new_with_config(config);
    ctx.register_table("t", Arc::new(FlareTable::new(Arc::clone(schema), segments)))
        .expect("register");
    ctx
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_float_filter_answers_the_same_before_and_after_saving() {
    let all = in_memory_answers(&ALL_GROUPS).await;
    let paged = in_memory_answers(&PAGE_GROUPS).await;
    // The order the saved answers are held to: -NaN < numbers < +NaN.
    let (_tmp, memory) =
        common::live_session(&float_schema(), &[vec![float_batch(&ALL_GROUPS)]]).await;
    for (predicate, expected) in [
        ("d > 100", vec![1, 8, 10, 16]),
        ("f < -100", vec![3, 9]),
        ("d = -CAST('NaN' AS DOUBLE)", vec![3, 9]),
        ("f = 0", vec![4, 5, 6, 7]),
    ] {
        let sql = format!("SELECT id FROM t WHERE {predicate}");
        assert_eq!(ids(&memory, &sql).await, expected, "{predicate}");
    }

    let directory = tempfile::tempdir().expect("temp dir");
    let path = |name: &str| directory.path().join(name);
    let counted: Vec<PathBuf> = ALL_GROUPS
        .iter()
        .map(|&g| {
            let file = path(&format!("group{g}.parquet"));
            write_parquet(&file, &float_batch(&[g]), WriterProperties::default());
            file
        })
        .collect();
    write_parquet(
        &path("row_groups.parquet"),
        &float_batch(&ALL_GROUPS),
        row_groups_of_two(),
    );
    write_parquet(
        &path("pages.parquet"),
        &float_batch(&PAGE_GROUPS),
        pages_of_two(),
    );
    let uncounted = ALL_GROUPS.map(|g| fixture(&format!("group{g}.parquet")));

    for (what, files, expected) in [
        ("files with NaN counts", counted, &all),
        ("files without", uncounted.to_vec(), &all),
        ("row groups with", vec![path("row_groups.parquet")], &all),
        (
            "row groups without",
            vec![fixture("row_groups.parquet")],
            &all,
        ),
        ("pages with", vec![path("pages.parquet")], &paged),
        ("pages without", vec![fixture("pages.parquet")], &paged),
    ] {
        let ctx = saved_session(
            directory.path(),
            &float_schema(),
            &files,
            flaredb_engine::default_session_config(),
        );
        assert_answers(&ctx, "t", expected, what).await;
    }
}

/// The same rows loaded into a table with each index, and into an upsert table,
/// with the saved file as `.load` writes it and as a writer without NaN counts
/// would.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_float_filter_on_an_indexed_or_upsert_table_answers_as_in_memory() {
    let expected = in_memory_answers(&ALL_GROUPS).await;
    let columns = || vec!["d".to_owned(), "f".to_owned()];
    let upsert = flaredb_engine::upsert::UpsertConfig {
        mode: flaredb_engine::upsert::UpsertMode::Full,
        primary_key_columns: vec!["id".to_owned()],
        comparison_column: None,
    };
    for index in ["inverted", "bloom", "upsert"] {
        for counted in [true, false] {
            let builder = OptimizationTestHarness::builder()
                .table("t", "")
                .source_file(fixture("row_groups.parquet"));
            let h = match index {
                "inverted" => builder.inverted_index_columns(columns()),
                "bloom" => builder.bloom_columns(columns()),
                // Replaces two rows by themselves.
                _ => builder
                    .upsert(upsert.clone())
                    .extra_segment("id,d,f\n0,1.0,1.0\n2,2.0,2.0\n"),
            }
            .build()
            .await;
            if !counted {
                replace_first_data_file(&h, &fixture("row_groups.parquet"));
            }
            let what = format!("{index}, NaN counts: {counted}");
            assert_answers(&h.ctx, "t", &expected, &what).await;
            if index == "inverted" {
                assert!(h.inverted_cache.miss_count() > 0, "{what}: index unused");
            }
        }
    }
}

/// Put `file`, holding the same rows in the same order, where the table's first
/// saved segment is. Call before the first query.
fn replace_first_data_file(h: &OptimizationTestHarness, file: &Path) {
    let mut segments = h
        .catalog
        .read()
        .expect("catalog")
        .get_table("t")
        .expect("table")
        .segments()
        .to_vec();
    let location = segments[0].parquet_location.clone();
    std::fs::copy(file, &location).expect("replace the data file");
    segments[0].size_bytes = std::fs::metadata(&location).expect("size").len();
    h.catalog
        .write()
        .expect("catalog")
        .replace_segments("t", segments)
        .expect("replace segments");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_float_filter_on_an_attached_iceberg_table_answers_as_in_memory() {
    use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
    use iceberg::{Catalog as _, CatalogBuilder as _, NamespaceIdent, TableCreation};

    let expected = in_memory_answers(&ALL_GROUPS).await;
    let directory = tempfile::tempdir().expect("temp dir");
    let catalog = Arc::new(
        MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(iceberg::io::LocalFsStorageFactory))
            .load(
                "lake",
                HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.to_owned(),
                    directory.path().to_str().expect("path").to_owned(),
                )]),
            )
            .await
            .expect("catalog"),
    );
    let namespace = NamespaceIdent::new("demo".to_owned());
    catalog
        .create_namespace(&namespace, HashMap::new())
        .await
        .expect("namespace");
    let schema = iceberg::arrow::arrow_schema_to_schema_auto_assign_ids(&float_schema())
        .expect("Iceberg schema");

    let names = [
        "files_with",
        "files_without",
        "groups_with",
        "groups_without",
    ];
    for name in names {
        let table = catalog
            .create_table(
                &namespace,
                TableCreation::builder()
                    .name(name.to_owned())
                    .schema(schema.clone())
                    .build(),
            )
            .await
            .expect("table");
        let data_files = match name {
            "files_with" => {
                let mut files = Vec::new();
                for g in ALL_GROUPS {
                    let properties = WriterProperties::default();
                    files.extend(write_data_file(&table, g, &[g], properties).await);
                }
                files
            }
            "groups_with" => write_data_file(&table, 0, &ALL_GROUPS, row_groups_of_two()).await,
            "files_without" => ALL_GROUPS
                .map(|g| existing_data_file(&fixture(&format!("group{g}.parquet")), 2))
                .to_vec(),
            _ => vec![existing_data_file(&fixture("row_groups.parquet"), 18)],
        };
        let transaction = Transaction::new(&table);
        let append = transaction.fast_append().add_data_files(data_files);
        append
            .apply(transaction)
            .expect("append")
            .commit(catalog.as_ref())
            .await
            .expect("commit");
    }

    let ctx = SessionContext::new_with_config(flaredb_engine::default_session_config());
    flaredb_engine::iceberg_attach::attach_iceberg_catalog_from_handle(&ctx, "lake", catalog)
        .await
        .expect("attach");
    for name in names {
        assert_answers(&ctx, &format!("lake.demo.{name}"), &expected, name).await;
    }
}

fn existing_data_file(path: &Path, rows: u64) -> DataFile {
    DataFileBuilder::default()
        .partition_spec_id(0)
        .content(DataContentType::Data)
        .file_path(path.to_str().expect("path").to_owned())
        .file_format(DataFileFormat::Parquet)
        .file_size_in_bytes(std::fs::metadata(path).expect("size").len())
        .record_count(rows)
        .partition(Struct::empty())
        .build()
        .expect("data file")
}

async fn write_data_file(
    table: &iceberg::table::Table,
    number: usize,
    groups: &[usize],
    properties: WriterProperties,
) -> Vec<DataFile> {
    let schema: SchemaRef = Arc::new(
        table
            .metadata()
            .current_schema()
            .as_ref()
            .try_into()
            .expect("Arrow schema"),
    );
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        ParquetWriterBuilder::new(properties, table.metadata().current_schema().clone()),
        table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata()).expect("locations"),
        DefaultFileNameGenerator::new(format!("g{number}"), None, DataFileFormat::Parquet),
    );
    let mut writer = DataFileWriterBuilder::new(rolling)
        .build(None)
        .await
        .expect("writer");
    let batch =
        RecordBatch::try_new(schema, float_batch(groups).columns().to_vec()).expect("batch");
    writer.write(batch).await.expect("write");
    writer.close().await.expect("close")
}

/// The sum of the pruning or count metric `name` over `plan`, counting what was
/// ruled out.
fn pruned(plan: &dyn ExecutionPlan, name: &str) -> usize {
    use datafusion::physical_plan::metrics::MetricValue;
    let own = plan
        .metrics()
        .and_then(|metrics| metrics.sum_by_name(name))
        .map_or(0, |metric| match metric {
            MetricValue::PruningMetrics {
                pruning_metrics, ..
            } => pruning_metrics.pruned(),
            other => other.as_usize(),
        });
    own + plan
        .children()
        .iter()
        .map(|child| pruned(child.as_ref(), name))
        .sum::<usize>()
}

async fn run(ctx: &SessionContext, sql: &str) -> (Arc<dyn ExecutionPlan>, Vec<RecordBatch>) {
    let plan = ctx
        .sql(sql)
        .await
        .expect("plan")
        .create_physical_plan()
        .await
        .expect("physical plan");
    let batches = collect(Arc::clone(&plan), ctx.task_ctx())
        .await
        .expect("execute");
    (plan, batches)
}

/// A top-N tightens its own filter as it reads, and skips row groups with it.
#[tokio::test]
async fn a_top_n_reads_a_row_group_whose_nan_sorts_first() {
    let directory = tempfile::tempdir().expect("temp dir");
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("x", DataType::Float64, false),
    ]));
    for (values, order, expected, skips) in [
        ([5.0, 6.0, 1.0, 2.0], "DESC", 1, true),
        ([5.0, 6.0, 1.0, f64::NAN], "DESC", 3, false),
        ([0.0, 0.5, 1.0, 2.0], "ASC", 0, true),
        ([0.0, 0.5, 1.0, -f64::NAN], "ASC", 3, false),
    ] {
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![0, 1, 2, 3])),
                Arc::new(Float64Array::from(values.to_vec())),
            ],
        )
        .expect("batch");
        let file = directory.path().join("top.parquet");
        write_parquet(&file, &batch, row_groups_of_two());
        let config = flaredb_engine::default_session_config()
            .with_target_partitions(1)
            .with_batch_size(2);
        let ctx = saved_session(directory.path(), &schema, &[file], config);
        let sql = format!("SELECT id FROM t ORDER BY x {order} LIMIT 1");
        let (plan, batches) = run(&ctx, &sql).await;
        let found = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id")
            .value(0);
        assert_eq!(found, expected, "{values:?} {order}");
        let shown = displayable(plan.as_ref()).indent(true).to_string();
        assert!(shown.contains("DynamicFilter ["), "{shown}");
        assert_eq!(
            pruned(plan.as_ref(), "row_groups_pruned_dynamic_filter") > 0,
            skips,
            "{values:?} {order}: {shown}"
        );
    }
}

/// Saved files without NaN are skipped as before, and so are other columns.
#[tokio::test]
async fn files_and_row_groups_without_nan_are_still_skipped() {
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("d", DataType::Float64, true),
        Field::new("s", DataType::Utf8, false),
    ]));
    let batch = |first: i64, d: [Option<f64>; 2], s: &str| {
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![first, first + 1])),
                Arc::new(Float64Array::from(d.to_vec())),
                Arc::new(StringArray::from(vec![s, s])),
            ],
        )
        .expect("batch")
    };
    let low = batch(0, [Some(5.0), Some(6.0)], "a");
    let null = batch(2, [None, None], "b");
    let high = batch(4, [Some(200.0), Some(1.0)], "c");
    let directory = tempfile::tempdir().expect("temp dir");
    let session = |files: &[PathBuf]| {
        saved_session(
            directory.path(),
            &schema,
            files,
            flaredb_engine::default_session_config(),
        )
    };

    let segments: Vec<PathBuf> = [("low", &low), ("high", &high)]
        .map(|(name, batch)| {
            let file = directory.path().join(name);
            write_parquet(&file, batch, WriterProperties::default());
            file
        })
        .to_vec();
    let ctx = session(&segments);
    for predicate in ["d > 100", "id > 3", "s = 'c'"] {
        let (plan, _) = run(&ctx, &format!("SELECT id FROM t WHERE {predicate}")).await;
        assert_eq!(
            plan.properties().output_partitioning().partition_count(),
            1,
            "{predicate}: one of the two segments is left"
        );
    }

    let all =
        datafusion::arrow::compute::concat_batches(&schema, [&low, &null, &high]).expect("concat");
    let file = directory.path().join("row_groups");
    write_parquet(&file, &all, row_groups_of_two());
    let ctx = session(&[file]);
    for predicate in ["d > 100", "id > 3", "s = 'c'"] {
        let (plan, _) = run(&ctx, &format!("SELECT id FROM t WHERE {predicate}")).await;
        assert_eq!(
            pruned(plan.as_ref(), "row_groups_pruned_statistics"),
            2,
            "{predicate}: {}",
            displayable(plan.as_ref()).indent(true)
        );
    }
}

/// No NaN passes a filter that bounds the column on both sides or names its
/// values, so that still skips saved data holding NaN.
#[tokio::test]
async fn a_filter_no_nan_passes_skips_data_holding_nan() {
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("d", DataType::Float64, false),
    ]));
    let values = vec![1.0, f64::NAN, 200.0, -f64::NAN, 5.0, f64::NAN];
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(0..6)),
            Arc::new(Float64Array::from(values)),
        ],
    )
    .expect("batch");
    let directory = tempfile::tempdir().expect("temp dir");
    let row_groups = directory.path().join("row_groups");
    write_parquet(&row_groups, &batch, row_groups_of_two());
    let pages = directory.path().join("pages");
    write_parquet(&pages, &batch, pages_of_two());
    let session = |file: &PathBuf| {
        saved_session(
            directory.path(),
            &schema,
            std::slice::from_ref(file),
            flaredb_engine::default_session_config(),
        )
    };

    for predicate in [
        "d BETWEEN 100 AND 300",
        "d > 100 AND d < 300",
        "d = 200",
        "d IN (200, 300)",
    ] {
        let sql = format!("SELECT id FROM t WHERE {predicate}");
        for (file, metric, skipped) in [
            (&row_groups, "row_groups_pruned_statistics", 2),
            (&pages, "page_index_rows_pruned", 4),
        ] {
            let ctx = session(file);
            assert_eq!(ids(&ctx, &sql).await, [2], "{predicate}");
            let (plan, _) = run(&ctx, &sql).await;
            assert_eq!(
                pruned(plan.as_ref(), metric),
                skipped,
                "{predicate}: {}",
                displayable(plan.as_ref()).indent(true)
            );
        }
    }

    // The whole-file check: no value of this file is between 300 and 400.
    let ctx = session(&row_groups);
    let (plan, _) = run(&ctx, "SELECT id FROM t WHERE d BETWEEN 300 AND 400").await;
    let shown = displayable(plan.as_ref()).indent(true).to_string();
    assert!(!shown.contains("DataSourceExec"), "{shown}");
}

/// Row groups and pages a filter skips in data that holds `NaN`, -NaN or records
/// no count.
#[tokio::test]
async fn casts_and_ors_skip_data_no_nan_of_which_passes() {
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("d", DataType::Float64, false),
        Field::new("f", DataType::Float32, false),
        Field::new("other", DataType::Int64, false),
    ]));
    // Row groups of two: (1.5, NaN), (10, -NaN), (20, 30).
    let values = [1.5, f32::NAN, 10.0, -f32::NAN, 20.0, 30.0];
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(0..6)),
            Arc::new(Float64Array::from_iter_values(values.map(f64::from))),
            Arc::new(Float32Array::from(values.to_vec())),
            Arc::new(Int64Array::from(vec![0, 1, 0, 2, 0, 0])),
        ],
    )
    .expect("batch");
    let directory = tempfile::tempdir().expect("temp dir");
    let row_groups = directory.path().join("row_groups");
    write_parquet(&row_groups, &batch, row_groups_of_two());
    let pages = directory.path().join("pages");
    write_parquet(&pages, &batch, pages_of_two());
    // pyarrow records no count, and these rows are the same ones.
    let uncounted = fixture("mixed.parquet");

    // The filter, its rows, and how many row groups of two it skips. `None`:
    // it skips no data that may hold NaN, so only the rows are asserted.
    let cases: [(&str, &[i64], Option<usize>); 11] = [
        ("f BETWEEN 1.5 AND 2.5", &[0], Some(2)),
        ("f = 1.5", &[0], Some(2)),
        ("f IN (1.5, 2.5)", &[0], Some(2)),
        ("(f > 1.25 AND f < 2.5) OR f = 40.5", &[0], Some(2)),
        ("f > 1.5", &[1, 2, 4, 5], None),
        ("(d BETWEEN 1 AND 2) OR (d BETWEEN 5 AND 6)", &[0], Some(2)),
        ("(d BETWEEN 1 AND 2) OR d > 5", &[0, 1, 2, 4, 5], None),
        ("(d BETWEEN 1 AND 2) OR other = 1", &[0, 1], None),
        (
            "(d > 1 AND other = 1) OR (d < 5 AND other = 2)",
            &[1, 3],
            None,
        ),
        ("(d > 1 OR other = 1) AND d < 2", &[0], None),
        ("d < 2 AND (d > 1 OR d = 0)", &[0], Some(2)),
    ];
    for (predicate, expected, skipped) in cases {
        let sql = format!("SELECT id FROM t WHERE {predicate}");
        for (file, metric, per_group) in [
            (&row_groups, "row_groups_pruned_statistics", 1),
            (&uncounted, "row_groups_pruned_statistics", 1),
            (&pages, "page_index_rows_pruned", 2),
        ] {
            let ctx = saved_session(
                directory.path(),
                &schema,
                std::slice::from_ref(file),
                flaredb_engine::default_session_config(),
            );
            assert_eq!(ids(&ctx, &sql).await, expected, "{predicate} {file:?}");
            let Some(skipped) = skipped else {
                continue;
            };
            let (plan, _) = run(&ctx, &sql).await;
            assert_eq!(
                pruned(plan.as_ref(), metric),
                skipped * per_group,
                "{predicate} {file:?}: {}",
                displayable(plan.as_ref()).indent(true)
            );
        }
    }

    // A file `.load` saved records field ids, which puts one more cast on the
    // column. The whole-file check does not see through casts, so the row group
    // is what is skipped.
    let source = directory.path().join("source.parquet");
    write_parquet(&source, &batch.slice(2, 2), WriterProperties::default());
    let h = OptimizationTestHarness::builder()
        .table("t", "")
        .source_file(source)
        .build()
        .await;
    let (plan, _) = run(&h.ctx, "SELECT id FROM t WHERE f BETWEEN 1.5 AND 2.5").await;
    assert_eq!(pruned(plan.as_ref(), "row_groups_pruned_statistics"), 1);
}
