//! FLA-283: the cost per file of a query as a table gains files.
//!
//! A plain table and an upsert table, each with an inverted, a range and a bloom
//! index, are written through the write interface, one small save per file. The
//! plain table has a star-tree too; an upsert table cannot have one. Each query is timed at a small and a large file count, one at
//! a time and many at once, with every cache warm and large enough for
//! everything. The check fails when a file costs more at the large count than
//! [`MAX_COST_RATIO`] times what it costs at the small one.
//!
//! Each query also asserts its answer, that it used its index (the query path,
//! or the files and row selections its scan was planned with) and that it loads
//! no index once warm, so a number cannot come from a query that stopped using
//! its index.
//!
//! The timings depend on the machine, so this is not part of the normal run:
//!
//! Build first, then run the test binary the build names, so that the machine's
//! build lock is not held while it runs:
//!
//! ```text
//! scripts/dev-build cargo test --locked --release -p flaredb-engine \
//!     --test integration --no-run
//! target/release/deps/integration-<hash> scale_check:: --ignored --nocapture
//! ```
//!
//! Building the data is nearly all waiting on the disk (every save is synced,
//! and each commit rewrites the table's metadata, which grows with its file
//! count): about eight minutes on a macOS SSD. Point `TMPDIR` at a RAM disk to
//! bring it to about two.

use std::fmt::Write as _;
use std::sync::Arc;
use std::time::{Duration, Instant};

use datafusion::arrow::array::{Array, AsArray, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfig};
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use datafusion_datasource_parquet::DeferredParquetAccessPlan;
use flaredb_engine::catalog::BloomFilterColumnConfig;
use flaredb_engine::engine::{Engine, EngineOptions};
use flaredb_engine::query_path::{QueryPath, extract_query_path};
use flaredb_engine::star_tree::StarTreeConfig;
use flaredb_engine::star_tree::config::{AggregationFunction, MetricAggregation};
use flaredb_engine::table_settings::TableSettings;
use flaredb_engine::upsert::{UpsertConfig, UpsertMode};
use flaredb_engine::write::{PartitionWriter, SegmentLimits, TableWriter};
use tempfile::TempDir;

const SMALL: usize = 100;
const LARGE: usize = 1_000;
const ROWS_PER_FILE: usize = 200;
/// The most a file may cost at [`LARGE`] files, as a multiple of its cost at
/// [`SMALL`].
const MAX_COST_RATIO: f64 = 2.0;
const AT_ONCE: usize = 16;
const ONE_AT_A_TIME_RUNS: usize = 15;
const AT_ONCE_RUNS: usize = 5;
/// The keys of this many first files of the upsert table are each written again
/// by a later file, so that those files, and no more of them as the table grows,
/// hold replaced rows.
const REPLACED_FILES: usize = 10;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("country", DataType::Utf8, false),
        Field::new("tag", DataType::Utf8, false),
        Field::new("visitor", DataType::Utf8, false),
        Field::new("seq", DataType::Int64, false),
        Field::new("amount", DataType::Int64, false),
    ]))
}

/// File number `file`. Every file holds the whole range of `country`, `tag`,
/// `visitor` and `seq`, so no file is ruled out by its minimum and maximum.
fn batch(file: usize, upsert: bool) -> RecordBatch {
    let rows = 0..ROWS_PER_FILE;
    // The upsert table's files after the first few each replace one row of one
    // of those.
    let replaces = (upsert && (REPLACED_FILES..2 * REPLACED_FILES).contains(&file))
        .then(|| file - REPLACED_FILES);
    let keys = rows.clone().map(|row| match replaces {
        Some(earlier) if row == 0 => format!("k{earlier:05}-000"),
        _ => format!("k{file:05}-{row:03}"),
    });
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(StringArray::from_iter_values(keys)),
            Arc::new(StringArray::from_iter_values(
                rows.clone().map(|row| format!("c{}", row % 8)),
            )),
            Arc::new(StringArray::from_iter_values(
                rows.clone().map(|row| format!("t{:02}", row % 50)),
            )),
            // Even numbers only: an odd one is inside every file's range and in
            // no file.
            Arc::new(StringArray::from_iter_values(
                rows.clone().map(|row| format!("v{:05}", row * 2)),
            )),
            Arc::new(Int64Array::from_iter_values(rows.clone().map(|row| {
                i64::try_from(row * 10_000 + file).expect("small number")
            }))),
            Arc::new(Int64Array::from_iter_values(
                rows.map(|row| i64::try_from(row).expect("small number")),
            )),
        ],
    )
    .expect("the file's rows")
}

fn settings(upsert: bool) -> TableSettings {
    TableSettings {
        star_tree: (!upsert).then(|| StarTreeConfig {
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
            max_leaf_records: 100,
        }),
        inverted_columns: Some(vec!["tag".to_owned()]),
        range_columns: Some(vec!["seq".to_owned()]),
        bloom_columns: Some(vec![BloomFilterColumnConfig {
            column: "visitor".to_owned(),
            fpp: 0.001,
            ndv: Some(ROWS_PER_FILE as u64),
        }]),
        upsert: upsert.then(|| UpsertConfig {
            mode: UpsertMode::Full,
            primary_key_columns: vec!["key".to_owned()],
            comparison_column: None,
        }),
        ..TableSettings::default()
    }
}

struct Table {
    name: String,
    /// "plain" or "upserted".
    group: &'static str,
    upsert: bool,
    /// The number of files it is built to.
    target: usize,
    _writer: TableWriter,
    partition: PartitionWriter,
    files: usize,
}

impl Table {
    async fn create(engine: &mut Engine, group: &'static str, upsert: bool, target: usize) -> Self {
        let name = format!("{group}_{target}");
        engine
            .create_table(&name, &schema(), settings(upsert))
            .await
            .expect("create the table");
        let writer = engine
            .open_writer(&name, "scale-check", SegmentLimits::default())
            .await
            .expect("open the writer");
        let partition = writer
            .open_partitions(0..1)
            .expect("open the partition")
            .remove(0);
        Self {
            name,
            group,
            upsert,
            target,
            _writer: writer,
            partition,
            files: 0,
        }
    }

    /// Save one file at a time until the table has `target` of them.
    async fn fill(&mut self) {
        while self.files < self.target {
            let offset = i64::try_from(self.files).expect("small number");
            self.partition
                .write(&batch(self.files, self.upsert), offset)
                .await
                .expect("write a file's rows");
            self.partition.flush().await.expect("save the file");
            self.files += 1;
        }
    }

    /// The rows a query sees: on the upsert table, less the replaced ones.
    const fn rows(&self) -> usize {
        let written = self.files * ROWS_PER_FILE;
        if self.upsert {
            written - REPLACED_FILES
        } else {
            written
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Kind {
    StarTree,
    InvertedCount,
    InvertedScan,
    RangeCount,
    Bloom,
    Scan,
}

impl Kind {
    const ALL: [Self; 6] = [
        Self::StarTree,
        Self::InvertedCount,
        Self::InvertedScan,
        Self::RangeCount,
        Self::Bloom,
        Self::Scan,
    ];

    fn query(self, table: &str) -> String {
        match self {
            Self::StarTree => format!(
                "SELECT country, SUM(amount), COUNT(*) FROM {table} \
                 GROUP BY country ORDER BY country"
            ),
            Self::InvertedCount => format!("SELECT COUNT(*) FROM {table} WHERE tag = 't07'"),
            Self::InvertedScan => format!("SELECT SUM(amount) FROM {table} WHERE tag = 't07'"),
            // The first half of every file.
            Self::RangeCount => format!("SELECT COUNT(*) FROM {table} WHERE seq < 1000000"),
            Self::Bloom => format!("SELECT SUM(amount) FROM {table} WHERE visitor = 'v00001'"),
            Self::Scan => format!(
                "SELECT tag, SUM(amount), MAX(visitor) FROM {table} GROUP BY tag ORDER BY tag"
            ),
        }
    }

    /// Whether `table` has what the query measures.
    const fn applies_to(self, table: &Table) -> bool {
        !(matches!(self, Self::StarTree) && table.upsert)
    }

    /// The query used the index it is here to measure.
    fn assert_path(self, plan: &Arc<dyn ExecutionPlan>, table: &Table) {
        let files = table.files;
        let path = extract_query_path(plan);
        let scanned = scanned_files(plan.as_ref());
        let replaced = if table.upsert { REPLACED_FILES } else { 0 };
        match self {
            Self::StarTree => {
                assert_eq!(path.path, QueryPath::SegmentQuery, "{path:?}");
                assert_eq!(path.indexed_segments, files, "{path:?}");
            }
            Self::InvertedCount | Self::RangeCount => {
                assert_eq!(path.path, QueryPath::InvertedCount, "{path:?}");
                assert_eq!(path.indexed_segments, files, "{path:?}");
            }
            // Every file is read, each through the rows the inverted index gave.
            Self::InvertedScan => {
                assert_eq!((scanned.files, scanned.selected), (files, files));
            }
            // The bloom filters drop the files at planning; only a false
            // positive (one file in a thousand) is left.
            Self::Bloom => assert!(
                scanned.files <= files / 50,
                "{} of {files} files are read",
                scanned.files
            ),
            // Every file is read whole, bar the upsert table's replaced rows.
            Self::Scan => {
                assert_eq!((scanned.files, scanned.selected), (files, replaced));
            }
        }
    }
}

/// The data files a plan reads, and how many of them it reads through a row
/// selection.
#[derive(Default)]
struct Scanned {
    files: usize,
    selected: usize,
}

fn scanned_files(plan: &dyn ExecutionPlan) -> Scanned {
    let mut scanned = Scanned::default();
    if let Some(config) = plan
        .downcast_ref::<DataSourceExec>()
        .and_then(|exec| exec.data_source().downcast_ref::<FileScanConfig>())
    {
        for file in config.file_groups.iter().flat_map(FileGroup::files) {
            scanned.files += 1;
            scanned.selected +=
                usize::from(file.extensions.get::<DeferredParquetAccessPlan>().is_some());
        }
    }
    for child in plan.children() {
        let below = scanned_files(child.as_ref());
        scanned.files += below.files;
        scanned.selected += below.selected;
    }
    scanned
}

/// The tables of one file count, in a database of their own: an index cache is
/// shared by every table of its database, so the small count's queries must not
/// run beside the large count's cache entries.
struct Database {
    engine: Engine,
    /// A plain table, then an upsert table.
    tables: [Table; 2],
    _dir: TempDir,
}

impl Database {
    async fn open(files: usize) -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        let mut options = EngineOptions::new(dir.path().join("data"));
        options.index_cache_bytes = 4 << 30;
        options.inverted_cache_bytes = 1 << 30;
        options.bloom_cache_bytes = 1 << 30;
        let mut engine = Engine::open(options).await.expect("open a new database");
        let tables = [
            Table::create(&mut engine, "plain", false, files).await,
            Table::create(&mut engine, "upserted", true, files).await,
        ];
        Self {
            engine,
            tables,
            _dir: dir,
        }
    }

    /// Both tables at once: a save waits on the disk, and tables save side by
    /// side.
    async fn fill(&mut self) {
        futures::future::join_all(self.tables.iter_mut().map(Table::fill)).await;
    }

    /// Indexes loaded from disk so far, by cache.
    fn misses(&mut self) -> [u64; 4] {
        let state = self.engine.parts().3;
        [
            state.star_tree_cache.miss_count(),
            state.inverted_cache.miss_count(),
            state.bloom_cache.miss_count(),
            state
                .range_cache
                .as_ref()
                .expect("the engine opens a range cache")
                .miss_count(),
        ]
    }
}

async fn run(session: &SessionContext, query: &str) -> Vec<RecordBatch> {
    session
        .sql(query)
        .await
        .expect("plan the query")
        .collect()
        .await
        .expect("run the query")
}

fn median(mut samples: Vec<Duration>) -> Duration {
    samples.sort_unstable();
    samples[samples.len() / 2]
}

#[derive(Debug, Clone, Copy)]
struct Cost {
    alone: Duration,
    /// Each query's time with [`AT_ONCE`] of them running.
    at_once: Duration,
}

/// Warm every cache `kind` reads on `table` and check the answer and the path.
async fn warm(session: &SessionContext, table: &Table, kind: Kind) -> String {
    let query = kind.query(&table.name);
    check_answer(kind, table, &run(session, &query).await);
    let plan = session
        .sql(&query)
        .await
        .expect("plan the query")
        .create_physical_plan()
        .await
        .expect("physical plan");
    kind.assert_path(&plan, table);
    query
}

/// The cost of `kind` on table `table` of the small and of the large database,
/// their runs taken in turn so that a change in the machine's load falls on both.
async fn measure(databases: &mut [Database; 2], table: usize, kind: Kind) -> [Cost; 2] {
    let mut queries = Vec::new();
    for database in &*databases {
        let session = database.engine.session().clone();
        let query = warm(&session, &database.tables[table], kind).await;
        queries.push((session, query));
    }

    let misses = databases.each_mut().map(Database::misses);
    let mut alone = [Vec::new(), Vec::new()];
    for _ in 0..ONE_AT_A_TIME_RUNS {
        for ((session, query), samples) in queries.iter().zip(&mut alone) {
            let started = Instant::now();
            run(session, query).await;
            samples.push(started.elapsed());
        }
    }
    let mut at_once = [Vec::new(), Vec::new()];
    for _ in 0..AT_ONCE_RUNS {
        for ((session, query), samples) in queries.iter().zip(&mut at_once) {
            let running = (0..AT_ONCE).map(|_| {
                let (session, query) = (session.clone(), query.clone());
                tokio::spawn(async move {
                    let started = Instant::now();
                    run(&session, &query).await;
                    started.elapsed()
                })
            });
            for taken in futures::future::join_all(running).await {
                samples.push(taken.expect("the query task"));
            }
        }
    }
    assert_eq!(
        databases.each_mut().map(Database::misses),
        misses,
        "{kind:?} reloaded an index"
    );
    let [small, large] = alone;
    let [small_at_once, large_at_once] = at_once;
    [
        Cost {
            alone: median(small),
            at_once: median(small_at_once),
        },
        Cost {
            alone: median(large),
            at_once: median(large_at_once),
        },
    ]
}

/// The answer is the one the data gives, so nothing was measured that returned
/// early.
fn check_answer(kind: Kind, table: &Table, answer: &[RecordBatch]) {
    let files = table.files;
    let text = |value: usize| value.to_string();
    // A row replaced on the upsert table is row 0 of its file, and so is the row
    // that replaces it: country c0, tag t00, amount 0, below the range's bound.
    let expected: Vec<Vec<String>> = match kind {
        Kind::StarTree => (0..8)
            .map(|country| {
                let sum = files * (25 * country + 2_400);
                vec![format!("c{country}"), text(sum), text(files * 25)]
            })
            .collect(),
        Kind::InvertedCount => vec![vec![text(files * (ROWS_PER_FILE / 50))]],
        Kind::InvertedScan => vec![vec![text(files * (7 + 57 + 107 + 157))]],
        Kind::RangeCount => {
            let replaced = files * ROWS_PER_FILE - table.rows();
            vec![vec![text(files * 100 - replaced)]]
        }
        Kind::Bloom => vec![vec!["NULL".to_owned()]],
        Kind::Scan => (0..50)
            .map(|tag| {
                let sum = files * (4 * tag + 300);
                let visitor = format!("v{:05}", (tag + 150) * 2);
                vec![format!("t{tag:02}"), text(sum), visitor]
            })
            .collect(),
    };
    assert_eq!(rows_of(answer), expected, "{kind:?} on {}", table.name);
}

/// Each row of `answer` as text, NULL as `NULL`.
fn rows_of(answer: &[RecordBatch]) -> Vec<Vec<String>> {
    let mut rows = Vec::new();
    for batch in answer {
        let columns: Vec<_> = batch
            .columns()
            .iter()
            .map(|column| cast(column, &DataType::Utf8).expect("a value as text"))
            .collect();
        for row in 0..batch.num_rows() {
            rows.push(
                columns
                    .iter()
                    .map(|column| {
                        if column.is_null(row) {
                            "NULL".to_owned()
                        } else {
                            column.as_string::<i32>().value(row).to_owned()
                        }
                    })
                    .collect(),
            );
        }
    }
    rows
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "timing measurement: run explicitly with --release -- --ignored --nocapture"]
async fn the_cost_per_file_does_not_grow_with_the_file_count() {
    let started = Instant::now();
    let mut databases = [Database::open(SMALL).await, Database::open(LARGE).await];
    futures::future::join_all(databases.iter_mut().map(Database::fill)).await;
    println!("built in {:.1?}", started.elapsed());

    let mut costs = Vec::new();
    for table in 0..2 {
        for kind in Kind::ALL {
            if kind.applies_to(&databases[0].tables[table]) {
                let cost = measure(&mut databases, table, kind).await;
                costs.push((databases[0].tables[table].group, kind, cost));
            }
        }
    }

    println!(
        "{:<10}{:<15}{:>24}{:>24}{:>8}{:>24}{:>24}{:>8}",
        "table",
        "query",
        format!("alone {SMALL}: ms, us/file"),
        format!("alone {LARGE}"),
        "ratio",
        format!("{AT_ONCE} at once {SMALL}"),
        format!("{AT_ONCE} at once {LARGE}"),
        "ratio",
    );
    let mut too_slow = Vec::new();
    for (table, kind, [small, large]) in costs {
        let mut columns = String::new();
        for (label, small, large) in [
            ("alone", small.alone, large.alone),
            ("at once", small.at_once, large.at_once),
        ] {
            let per_file = |taken: Duration, files: usize| {
                taken.as_secs_f64() * 1e6 / u32::try_from(files).map_or(f64::NAN, f64::from)
            };
            let ratio = per_file(large, LARGE) / per_file(small, SMALL);
            for (taken, files) in [(small, SMALL), (large, LARGE)] {
                write!(
                    columns,
                    "{:>15.1} {:>8.1}",
                    taken.as_secs_f64() * 1e3,
                    per_file(taken, files)
                )
                .expect("write to a string");
            }
            write!(columns, "{ratio:>8.2}").expect("write to a string");
            if ratio > MAX_COST_RATIO {
                too_slow.push(format!("{table} {kind:?} {label}: {ratio:.2}"));
            }
        }
        println!("{table:<10}{:<15}{columns}", format!("{kind:?}"));
    }
    println!("total {:.1?}", started.elapsed());
    for mut database in databases {
        for table in &database.tables {
            table.partition.abandon();
        }
        database.engine.shutdown().await;
    }
    assert!(
        too_slow.is_empty(),
        "a file costs more than {MAX_COST_RATIO}x as much at {LARGE} files: {too_slow:#?}"
    );
}
