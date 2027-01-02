//! A table's small files are merged by themselves (FLA-286): answers stay what
//! they are without merging, and queries keep using the indexes.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::execution::memory_pool::MemoryConsumer;
use flaredb_engine::catalog::{BloomFilterColumnConfig, SegmentMetadata};
use flaredb_engine::engine::{Engine, EngineOptions, MemoryBudget};
use flaredb_engine::ingestion::transform::{TransformConfig, TransformExpression};
use flaredb_engine::merge::MergeConfig;
use flaredb_engine::query_path::{QueryPath, QueryPathInfo, extract_query_path};
use flaredb_engine::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
use flaredb_engine::table_settings::TableSettings;

/// Rows of each loaded file.
const FILE_ROWS: i64 = 200;
const COUNTRIES: [&str; 4] = ["DE", "FR", "JP", "US"];

fn schema() -> Schema {
    Schema::new(vec![
        Field::new("at", DataType::Int64, false),
        Field::new("country", DataType::Utf8, false),
        Field::new("code", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
    ])
}

fn limit(rows: u64) -> MergeConfig {
    MergeConfig {
        max_file_rows: NonZeroU64::new(rows),
        max_file_bytes: None,
    }
}

/// Inverted, range and bloom indexes and the others asked for; merged files of
/// at most `rows`.
fn settings(sorted: bool, star_tree: bool, rows: u64) -> TableSettings {
    TableSettings {
        star_tree: star_tree.then(|| StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "amount".to_owned(),
                    functions: vec![AggregationFunction::Sum],
                },
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
            ],
            max_leaf_records: 10,
        }),
        inverted_columns: Some(vec!["country".to_owned(), "code".to_owned()]),
        range_columns: Some(vec!["amount".to_owned()]),
        bloom_columns: Some(vec![BloomFilterColumnConfig {
            column: "code".to_owned(),
            fpp: 0.01,
            ndv: None,
        }]),
        sorted_column: sorted.then(|| "at".to_owned()),
        merge: Some(limit(rows)),
        ..TableSettings::default()
    }
}

/// File `number`'s rows. Their times overlap the neighbouring files', and are
/// not in order.
fn write_csv(directory: &Path, number: i64) -> PathBuf {
    let mut csv = "at,country,code,amount\n".to_owned();
    for row in 0..FILE_ROWS {
        let at = number * 100 + (row * 37) % FILE_ROWS;
        let country = COUNTRIES[usize::try_from((row + number) % 4).unwrap()];
        writeln!(
            csv,
            "{at},{country},c{number}-{row},{}",
            (row * 7 + number) % 101
        )
        .unwrap();
    }
    let path = directory.join(format!("file{number}.csv"));
    std::fs::write(&path, csv).unwrap();
    path
}

async fn load(engine: &mut Engine, directory: &Path, table: &str, number: i64) {
    let csv = write_csv(directory, number);
    engine
        .load(csv.to_str().unwrap(), table, |_| {})
        .await
        .expect("load");
}

async fn open(directory: &Path, memory_limit: Option<usize>) -> Engine {
    let mut options = EngineOptions::new(directory.join("data"));
    options.memory_limit = memory_limit.map(|bytes| MemoryBudget {
        bytes,
        source: "test",
    });
    Engine::open(options).await.expect("open")
}

fn segments(engine: &Engine, table: &str) -> Vec<SegmentMetadata> {
    engine
        .catalog()
        .read()
        .unwrap()
        .get_table(table)
        .unwrap()
        .segments()
        .to_vec()
}

/// Wait until `table` has at most `most` files and no more merges follow.
async fn wait_for_merges(engine: &Engine, table: &str, most: usize) -> Vec<SegmentMetadata> {
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut last = Vec::new();
    let mut since = Instant::now();
    loop {
        let ids: Vec<String> = segments(engine, table).into_iter().map(|s| s.id).collect();
        if ids != last {
            last = ids;
            since = Instant::now();
        } else if last.len() <= most && since.elapsed() > Duration::from_secs(2) {
            return segments(engine, table);
        }
        assert!(
            Instant::now() < deadline,
            "'{table}' still has {} files",
            last.len()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn answer(engine: &Engine, sql: &str) -> String {
    let batches = engine
        .session()
        .sql(sql)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    pretty_format_batches(&batches).unwrap().to_string()
}

const QUERIES: [&str; 7] = [
    "SELECT country, SUM(amount) AS total, COUNT(*) FROM {t} GROUP BY country ORDER BY country",
    "SELECT COUNT(*) FROM {t} WHERE country = 'DE'",
    "SELECT COUNT(*) FROM {t} WHERE country = 'DE' AND amount > 35",
    "SELECT * FROM {t} WHERE code = 'c7-13'",
    "SELECT * FROM {t} WHERE code IN ('c0-0', 'c11-199', 'c5-77') ORDER BY code",
    "SELECT COUNT(*), SUM(amount) AS total FROM {t} WHERE at BETWEEN 350 AND 720",
    "SELECT * FROM {t} ORDER BY at, code",
];

async fn answers(engine: &Engine, table: &str) -> HashMap<&'static str, String> {
    let mut answers = HashMap::new();
    for query in QUERIES {
        answers.insert(query, answer(engine, &query.replace("{t}", table)).await);
    }
    answers
}

async fn query_path(engine: &Engine, sql: &str) -> QueryPathInfo {
    let frame = engine.session().sql(sql).await.unwrap();
    extract_query_path(&frame.create_physical_plan().await.unwrap())
}

/// The grouped query is served by the star-tree from every file or, without
/// one, the filtered count by the inverted and range indexes.
async fn assert_uses_indexes(engine: &Engine, table: &str, star_tree: bool) {
    let files = segments(engine, table).len();
    let (query, expected) = if star_tree {
        (QUERIES[0], QueryPath::SegmentQuery)
    } else {
        (QUERIES[2], QueryPath::InvertedCount)
    };
    let path = query_path(engine, &query.replace("{t}", table)).await;
    assert_eq!(path.path, expected, "{path:?}");
    assert_eq!(path.scan_segments, 0, "{path:?}");
    if star_tree {
        assert_eq!(path.indexed_segments, files, "{path:?}");
    } else {
        assert_eq!(path.total_segments, files, "{path:?}");
    }
}

/// The values of `at` in the segment's data file, in file order.
fn times_in_file(segment: &SegmentMetadata) -> Vec<i64> {
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::datatypes::Int64Type;
    use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    let file = std::fs::File::open(&segment.parquet_location).unwrap();
    ParquetRecordBatchReaderBuilder::try_new(file)
        .unwrap()
        .build()
        .unwrap()
        .flat_map(|batch| {
            let batch = batch.unwrap();
            batch
                .column_by_name("at")
                .unwrap()
                .as_primitive::<Int64Type>()
                .values()
                .to_vec()
        })
        .collect()
}

/// Files loaded into a table that merges, and the same into one that does not:
/// its limit of one row makes every file full.
async fn run(sorted: bool, star_tree: bool) {
    let directory = tempfile::tempdir().unwrap();
    let mut engine = open(directory.path(), None).await;
    for (table, rows) in [("merged", 2_000), ("plain", 1)] {
        engine
            .create_table(table, &schema(), settings(sorted, star_tree, rows))
            .await
            .expect("create the table");
    }
    for number in 0..20 {
        load(&mut engine, directory.path(), "merged", number).await;
        load(&mut engine, directory.path(), "plain", number).await;
        // Queried while files are merged.
        assert_eq!(
            answer(&engine, "SELECT COUNT(*) FROM merged").await,
            answer(&engine, "SELECT COUNT(*) FROM plain").await,
        );
    }
    let merged = wait_for_merges(&engine, "merged", 8).await;
    assert_eq!(segments(&engine, "plain").len(), 20);
    assert!(merged.iter().all(|segment| segment.row_count <= 2_000));
    assert_eq!(merged.iter().map(|s| s.row_count).sum::<usize>(), 4_000);
    assert!(merged.iter().any(|segment| segment.row_count >= 1_000));
    for segment in &merged {
        assert_eq!(segment.sorted.is_some(), sorted);
        if sorted {
            let times = times_in_file(segment);
            assert!(times.is_sorted(), "{} is not in order", segment.id);
        }
    }
    let expected = answers(&engine, "plain").await;
    assert_eq!(answers(&engine, "merged").await, expected);
    assert_uses_indexes(&engine, "merged", star_tree).await;

    // A restart reads the merged files back, with their indexes and order, and
    // goes on merging.
    engine.shutdown().await;
    drop(engine);
    let mut engine = open(directory.path(), None).await;
    let restarted = segments(&engine, "merged");
    assert_eq!(
        restarted
            .iter()
            .map(|s| (&s.id, &s.indexes, &s.sorted))
            .collect::<Vec<_>>(),
        merged
            .iter()
            .map(|s| (&s.id, &s.indexes, &s.sorted))
            .collect::<Vec<_>>(),
    );
    assert_eq!(answers(&engine, "merged").await, expected);
    for number in 20..30 {
        load(&mut engine, directory.path(), "merged", number).await;
        load(&mut engine, directory.path(), "plain", number).await;
    }
    let merged = wait_for_merges(&engine, "merged", 10).await;
    assert_eq!(merged.iter().map(|s| s.row_count).sum::<usize>(), 6_000);
    assert_eq!(
        answers(&engine, "merged").await,
        answers(&engine, "plain").await
    );
    assert_uses_indexes(&engine, "merged", star_tree).await;
    engine.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn files_of_a_sorted_table_are_merged_in_order_with_the_same_answers() {
    run(true, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn files_of_a_table_without_a_sorted_column_are_merged_with_the_same_answers() {
    run(false, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn merged_inverted_and_range_indexes_answer_a_filtered_count() {
    run(true, false).await;
}

/// A merge the memory pool refuses leaves the table as it was, and runs once
/// there is room.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_refused_memory_is_tried_again() {
    const LIMIT: usize = 1 << 30;
    let directory = tempfile::tempdir().unwrap();
    let mut engine = open(directory.path(), Some(LIMIT)).await;
    engine
        .create_table("events", &schema(), settings(true, true, 2_000))
        .await
        .unwrap();
    let pool = std::sync::Arc::clone(&engine.parts().3.memory_pool);
    let others = MemoryConsumer::new("others").register(&pool);
    others
        .try_grow(LIMIT - pool.reserved() - (100 << 10))
        .unwrap();
    for number in 0..6 {
        load(&mut engine, directory.path(), "events", number).await;
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(segments(&engine, "events").len(), 6);
    let data = directory.path().join("data");
    assert_eq!(
        data_files(&data, "events"),
        6,
        "a refused merge leaves no file"
    );
    assert_eq!(index_folders(&data, "events"), 6);

    drop(others);
    let merged = wait_for_merges(&engine, "events", 2).await;
    assert_eq!(merged.iter().map(|s| s.row_count).sum::<usize>(), 1_200);
    engine.shutdown().await;
}

/// A DROP does not wait for merges to be done, and leaves nothing behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_can_be_dropped_while_its_files_are_merged() {
    let directory = tempfile::tempdir().unwrap();
    let mut engine = open(directory.path(), None).await;
    for round in 0..3 {
        engine
            .create_table("events", &schema(), settings(true, true, 100_000))
            .await
            .unwrap();
        for number in 0..6 + round {
            load(&mut engine, directory.path(), "events", number).await;
        }
        engine.drop_table("events").await.expect("drop");
        assert!(!directory.path().join("data/tables/events").exists());
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!directory.path().join("data/tables/events").exists());
    }
    engine.shutdown().await;
}

fn data_files(data: &Path, table: &str) -> usize {
    std::fs::read_dir(data.join("warehouse/flaredb").join(table).join("data"))
        .unwrap()
        .count()
}

fn index_folders(data: &Path, table: &str) -> usize {
    std::fs::read_dir(data.join("tables").join(table))
        .unwrap()
        .count()
}

/// New limits apply to the next merge, on a table that nothing else touches.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn changed_limits_apply_to_the_next_merge() {
    let directory = tempfile::tempdir().unwrap();
    let mut engine = open(directory.path(), None).await;
    engine
        .create_table("events", &schema(), settings(true, true, 1))
        .await
        .unwrap();
    for number in 0..4 {
        load(&mut engine, directory.path(), "events", number).await;
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(segments(&engine, "events").len(), 4, "every file is full");

    engine
        .set_merge_config("events", Some(limit(800)))
        .await
        .unwrap();
    let merged = wait_for_merges(&engine, "events", 1).await;
    assert_eq!(merged[0].row_count, 800);
    engine.shutdown().await;
}

/// A merged file's columns are written as an ordinary save writes them: its
/// declared types, its derived column and its column without a dictionary.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merged_file_is_written_as_a_save_writes_it() {
    let schema = Schema::new(vec![
        Field::new(
            "at",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
        Field::new("name", DataType::Utf8, false),
        Field::new("small", DataType::UInt16, false),
        Field::new("narrow", DataType::Int32, true),
    ]);
    let directory = tempfile::tempdir().unwrap();
    let mut engine = open(directory.path(), None).await;
    for (table, rows) in [("merged", 120), ("plain", 1)] {
        let settings = TableSettings {
            sorted_column: Some("at".to_owned()),
            no_dictionary_columns: Some(vec!["name".to_owned()]),
            transforms: Some(vec![TransformConfig {
                derived_column: "prefix".to_owned(),
                expression: TransformExpression::Substr {
                    column: "name".to_owned(),
                    start: 0,
                    length: 2,
                },
            }]),
            merge: Some(limit(rows)),
            ..TableSettings::default()
        };
        engine.create_table(table, &schema, settings).await.unwrap();
    }
    for number in 0..3 {
        let mut csv = "at,name,small,narrow\n".to_owned();
        for row in 0..40 {
            writeln!(
                csv,
                "2026-03-01T00:00:{:02}.{number:03},n{}-{row},{},{}",
                (row * 7) % 40,
                row % 5,
                row + number,
                if row % 9 == 0 {
                    String::new()
                } else {
                    format!("-{row}")
                }
            )
            .unwrap();
        }
        let path = directory.path().join(format!("typed{number}.csv"));
        std::fs::write(&path, csv).unwrap();
        for table in ["merged", "plain"] {
            engine
                .load(path.to_str().unwrap(), table, |_| {})
                .await
                .unwrap();
        }
    }
    let merged = wait_for_merges(&engine, "merged", 1).await;
    let saved = segments(&engine, "plain");
    assert_eq!(shape(&merged[0]), shape(&saved[0]));
    for query in [
        "SELECT * FROM {t} ORDER BY at, name",
        "SELECT prefix, COUNT(*), SUM(small) AS s, SUM(narrow) AS n FROM {t} GROUP BY prefix ORDER BY prefix",
    ] {
        assert_eq!(
            answer(&engine, &query.replace("{t}", "merged")).await,
            answer(&engine, &query.replace("{t}", "plain")).await
        );
    }
    engine.shutdown().await;
}

/// How a segment's data file holds each column: its stored and Arrow types,
/// and whether it has a dictionary.
fn shape(segment: &SegmentMetadata) -> Vec<String> {
    use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    let file = std::fs::File::open(&segment.parquet_location).unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    let group = reader.metadata().row_group(0);
    reader
        .schema()
        .fields()
        .iter()
        .zip(group.columns())
        .map(|(field, column)| {
            format!(
                "{field:?} {:?} dictionary={}",
                column.column_type(),
                column.dictionary_page_offset().is_some()
            )
        })
        .collect()
}
