//! Indexed, partly indexed and unindexed tables answer every aggregate alike:
//! the same rows, column names and types as `DataFusion` over the same rows in
//! memory. Queries are generated from a fixed seed.
//!
//! The data holds NULLs and unsigned values, floats that are multiples of 0.25
//! (so every sum is exact in any order) and no NaN or signed zeros, whose
//! grouped `MIN`/`MAX` depend on row order in this `DataFusion` version (a
//! known limit). No condition is on a float column.

use std::collections::{BTreeMap, HashSet};
use std::fmt::Write as _;
use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, Float64Array, Int32Array, Int64Array, RecordBatch, StringViewArray, UInt64Array,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::prelude::SessionContext;
use flaredb_engine::query_exec::{QUERY_STATS, QueryStats, QueryStatsSlot};
use flaredb_engine::query_path::{QueryPath, QueryPathInfo, extract_query_path};
use flaredb_engine::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};

use crate::common::{self, OptimizationTestHarness};

/// A repeatable source of small numbers.
struct Random(u64);

impl Random {
    fn below(&mut self, bound: u64) -> u64 {
        // Knuth's MMIX linear congruential generator; the high bits are the
        // random ones.
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % bound
    }

    fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }

    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[usize::try_from(self.below(items.len() as u64)).unwrap()]
    }
}

#[derive(Debug, Clone)]
struct Row {
    id: i64,
    name: &'static str,
    d: i64,
    small: Option<i32>,
    unsigned: Option<u64>,
    float: Option<f64>,
}

const NAMES: [&str; 4] = ["a", "b", "c", "d"];

fn rows(random: &mut Random, ids: std::ops::Range<i64>) -> Vec<Row> {
    ids.map(|id| {
        let name = *random.pick(&NAMES);
        let d = i64::try_from(random.below(5)).unwrap();
        // Group `d` has no values at all for d = 4.
        let null = d == 4 || random.one_in(6);
        let value = i32::try_from(random.below(101)).unwrap() - 50;
        Row {
            id,
            name,
            d,
            small: (!null).then_some(value),
            unsigned: (!null).then(|| random.below(1000)),
            float: (!null).then(|| f64::from(value) * 0.25 + 100.0),
        }
    })
    .collect()
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8View, true),
        Field::new("d", DataType::Int64, true),
        Field::new("c_i32", DataType::Int32, true),
        Field::new("c_u64", DataType::UInt64, true),
        Field::new("c_f64", DataType::Float64, true),
    ]))
}

fn batch(rows: &[Row]) -> RecordBatch {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.id))),
        Arc::new(StringViewArray::from_iter_values(
            rows.iter().map(|r| r.name),
        )),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.d))),
        Arc::new(Int32Array::from_iter(rows.iter().map(|r| r.small))),
        Arc::new(UInt64Array::from_iter(rows.iter().map(|r| r.unsigned))),
        Arc::new(Float64Array::from_iter(rows.iter().map(|r| r.float))),
    ];
    RecordBatch::try_new(schema(), columns).unwrap()
}

fn csv(rows: &[Row]) -> String {
    let mut out = Vec::new();
    datafusion::arrow::csv::Writer::new(&mut out)
        .write(&batch(rows))
        .unwrap();
    String::from_utf8(out).unwrap()
}

fn parquet(dir: &std::path::Path, rows: &[Row]) -> std::path::PathBuf {
    let path = dir.join("rows.parquet");
    let file = std::fs::File::create(&path).unwrap();
    let mut writer =
        datafusion::parquet::arrow::ArrowWriter::try_new(file, schema(), None).unwrap();
    writer.write(&batch(rows)).unwrap();
    writer.close().unwrap();
    path
}

fn star_tree_config() -> StarTreeConfig {
    let mut metric_aggregations: Vec<MetricAggregation> = ["c_i32", "c_u64", "c_f64"]
        .iter()
        .map(|column| {
            let mut functions = vec![
                AggregationFunction::Sum,
                AggregationFunction::Min,
                AggregationFunction::Max,
                AggregationFunction::Count,
                AggregationFunction::Avg,
            ];
            if *column == "c_i32" {
                functions.push(AggregationFunction::DistinctCountHll);
            }
            MetricAggregation {
                column: (*column).to_owned(),
                functions,
            }
        })
        .collect();
    metric_aggregations.push(MetricAggregation {
        column: "*".to_owned(),
        functions: vec![AggregationFunction::Count],
    });
    StarTreeConfig {
        dimensions_split_order: vec!["name".to_owned(), "d".to_owned()],
        metric_aggregations,
        max_leaf_records: 2,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Indexes {
    /// Star-tree on both sealed segments.
    StarTree,
    /// Star-tree on the first sealed segment only.
    PartialStarTree,
    /// Inverted and range indexes, for filtered counts.
    Counting,
    None,
}

struct Table {
    harness: OptimizationTestHarness,
    _source: tempfile::TempDir,
    oracle: SessionContext,
}

/// Two sealed segments, plus rows in memory when `hot` is not empty, and the
/// `DataFusion` table of `live` to compare with.
async fn table(
    indexes: Indexes,
    first: &[Row],
    second: &[Row],
    hot: &[Row],
    live: &[Row],
    upsert: bool,
) -> Table {
    let source = tempfile::TempDir::new().unwrap();
    let mut builder = OptimizationTestHarness::builder()
        .table("t", "")
        .source_file(parquet(source.path(), first))
        .extra_segment(&csv(second));
    match indexes {
        Indexes::StarTree => builder = builder.star_tree_config(star_tree_config()),
        Indexes::PartialStarTree => {
            builder = builder
                .star_tree_config(star_tree_config())
                .skip_index_on_second_segment();
        }
        Indexes::Counting => {
            builder = builder
                .inverted_index_columns(vec!["name".to_owned()])
                .range_index_columns(vec!["d".to_owned()]);
        }
        Indexes::None => {}
    }
    if upsert {
        builder = builder.upsert(flaredb_engine::upsert::UpsertConfig {
            mode: flaredb_engine::upsert::UpsertMode::Full,
            primary_key_columns: vec!["id".to_owned()],
            comparison_column: None,
        });
        builder.upsert_mutable = true;
    }
    if !hot.is_empty() {
        builder = builder.mutable_segment_batch(batch(hot));
    }
    let oracle = common::oracle_session();
    oracle.register_udaf(flaredb_engine::udaf::distinctcounthll_udaf_owned());
    oracle.register_batch("t", batch(live)).unwrap();
    Table {
        harness: builder.build().await,
        _source: source,
        oracle,
    }
}

fn condition(random: &mut Random) -> String {
    let name = |random: &mut Random| *random.pick(&["a", "b", "c", "d", "absent"]);
    let d = random.below(6);
    match random.below(7) {
        0 => format!("name = '{}'", name(random)),
        1 => format!("name IN ('{}', '{}')", name(random), name(random)),
        2 => format!("name <> '{}'", name(random)),
        3 => format!("d = {d}"),
        4 => format!("d >= {d}"),
        5 => format!("d < {d}"),
        _ => format!("name NOT IN ('{}', '{}')", name(random), name(random)),
    }
}

fn where_clause(random: &mut Random) -> String {
    let conditions: Vec<String> = (0..random.below(3)).map(|_| condition(random)).collect();
    if conditions.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", conditions.join(" AND "))
    }
}

/// An aggregate query the star-tree covers.
fn aggregate_query(random: &mut Random) -> String {
    let aggregate = |random: &mut Random| -> String {
        match random.below(17) {
            0 => "COUNT(*)".to_owned(),
            1 => "DISTINCTCOUNTHLL(c_i32)".to_owned(),
            _ => format!(
                "{}({})",
                random.pick(&["SUM", "MIN", "MAX", "COUNT", "AVG"]),
                random.pick(&["c_i32", "c_u64", "c_f64"]),
            ),
        }
    };
    let mut aggregates: Vec<String> = Vec::new();
    for _ in 0..=random.below(3) {
        let next = aggregate(random);
        if !aggregates.contains(&next) {
            aggregates.push(next);
        }
    }
    let group = *random.pick(&["", "", "name", "d", "name, d", "d, name"]);
    let filter = where_clause(random);
    let list = aggregates.join(", ");
    if group.is_empty() {
        return format!("SELECT {list} FROM t{filter}");
    }
    let mut sql = format!("SELECT {group}, {list} FROM t{filter} GROUP BY {group}");
    // Ordered by every group column, so a limit picks the same rows anywhere.
    if random.one_in(4) {
        write!(sql, " ORDER BY {group} LIMIT {}", 1 + random.below(4)).unwrap();
    }
    sql
}

/// The result as a client sees it: columns, types and the rows, ordered.
type Answer = (Vec<(String, DataType)>, Vec<String>);

async fn answer(ctx: &SessionContext, sql: &str) -> (Answer, QueryPathInfo) {
    let frame = ctx.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    let columns = frame
        .schema()
        .fields()
        .iter()
        .map(|field| (field.name().clone(), field.data_type().clone()))
        .collect();
    let plan = frame
        .create_physical_plan()
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let path = extract_query_path(&plan);
    let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut rows = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let cells: Vec<String> = (0..batch.num_columns())
                .map(|column| {
                    if batch.column(column).is_null(row) {
                        "NULL".to_owned()
                    } else {
                        array_value_to_string(batch.column(column), row).unwrap()
                    }
                })
                .collect();
            rows.push(cells.join("|"));
        }
    }
    rows.sort();
    ((columns, rows), path)
}

async fn physical_plan(ctx: &SessionContext, sql: &str) -> String {
    let plan = ctx
        .sql(sql)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    datafusion::physical_plan::displayable(plan.as_ref())
        .indent(true)
        .to_string()
}

async fn set_partitions(ctx: &SessionContext, partitions: usize) {
    ctx.sql(&format!(
        "SET datafusion.execution.target_partitions = {partitions}"
    ))
    .await
    .unwrap();
}

async fn assert_same(table: &Table, sql: &str) -> QueryPathInfo {
    let (expected, _) = answer(&table.oracle, sql).await;
    let (actual, path) = answer(&table.harness.ctx, sql).await;
    assert_eq!(actual, expected, "{sql} ({path:?})");
    path
}

struct Fixture {
    first: Vec<Row>,
    second: Vec<Row>,
    hot: Vec<Row>,
}

impl Fixture {
    fn new() -> Self {
        let mut random = Random(268);
        Self {
            first: rows(&mut random, 0..60),
            second: rows(&mut random, 60..100),
            hot: rows(&mut random, 100..120),
        }
    }

    async fn table(&self, indexes: Indexes, hot: bool) -> Table {
        let hot: &[Row] = if hot { &self.hot } else { &[] };
        let live: Vec<Row> = [&self.first[..], &self.second, hot].concat();
        table(indexes, &self.first, &self.second, hot, &live, false).await
    }
}

async fn assert_generated_queries_match(indexes: Indexes) {
    let fixture = Fixture::new();
    for hot in [false, true] {
        let table = fixture.table(indexes, hot).await;
        for partitions in [1, 4] {
            set_partitions(&table.harness.ctx, partitions).await;
            let mut random = Random(1 + u64::from(hot));
            let mut from_index = 0;
            for _ in 0..80 {
                let sql = aggregate_query(&mut random);
                let path = assert_same(&table, &sql).await;
                from_index += usize::from(path.indexed_segments > 0);
                // A covered query over a star-tree never falls back to a plain
                // scan.
                if matches!(indexes, Indexes::StarTree | Indexes::PartialStarTree) {
                    if path.path == QueryPath::DataFusionScan {
                        // Except where the conditions contradict each other and
                        // nothing is left to read.
                        let plan = physical_plan(&table.harness.ctx, &sql).await;
                        assert!(plan.contains("EmptyExec"), "{sql}: {plan}");
                    }
                }
            }
            if matches!(indexes, Indexes::StarTree | Indexes::PartialStarTree) {
                assert!(
                    from_index > 40,
                    "the generated queries must reach the star-tree: {from_index} of 80"
                );
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn generated_aggregates_match_over_a_star_tree() {
    assert_generated_queries_match(Indexes::StarTree).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn generated_aggregates_match_over_a_partial_star_tree() {
    assert_generated_queries_match(Indexes::PartialStarTree).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn generated_aggregates_match_without_indexes() {
    assert_generated_queries_match(Indexes::None).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn generated_counts_match_over_inverted_and_range_indexes() {
    let fixture = Fixture::new();
    for hot in [false, true] {
        let table = fixture.table(Indexes::Counting, hot).await;
        let mut random = Random(7);
        let mut from_index = 0;
        for _ in 0..80 {
            let sql = format!("SELECT COUNT(*) FROM t{}", where_clause(&mut random));
            let path = assert_same(&table, &sql).await;
            from_index += usize::from(path.indexed_segments > 0);
        }
        assert!(from_index > 15, "{from_index} of 80 counted from indexes");
    }
}

/// With rows in memory, each sealed segment that has the index is still counted
/// from it, and only the rest is scanned.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn filtered_count_with_rows_in_memory_counts_sealed_segments_from_the_index() {
    let fixture = Fixture::new();
    for indexes in [Indexes::Counting, Indexes::StarTree] {
        let table = fixture.table(indexes, true).await;
        for sql in [
            "SELECT COUNT(*) FROM t WHERE name = 'a'",
            "SELECT COUNT(*) FROM t WHERE name IN ('b', 'c') AND d >= 1",
        ] {
            let path = assert_same(&table, sql).await;
            assert_eq!(path.path, QueryPath::SegmentQuery, "{sql}: {path:?}");
            assert_eq!(path.indexed_segments, 2, "{sql}: {path:?}");
            assert_eq!(path.total_segments, 3, "{sql}: {path:?}");
        }
    }
}

/// An upsert table counts from its indexes too, without the replaced rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn filtered_count_of_an_upsert_table_leaves_out_replaced_rows() {
    let mut random = Random(5);
    let first = rows(&mut random, 0..50);
    // The second segment replaces the last 20 keys of the first.
    let second = rows(&mut random, 30..70);
    let hot = rows(&mut random, 100..110);
    let live: Vec<Row> = first
        .iter()
        .chain(&second)
        .chain(&hot)
        .map(|row| (row.id, row.clone()))
        .collect::<BTreeMap<_, _>>()
        .into_values()
        .collect();
    assert_eq!(live.iter().map(|r| r.id).collect::<HashSet<_>>().len(), 80);
    for with_hot in [false, true] {
        let hot: &[Row] = if with_hot { &hot } else { &[] };
        let live: Vec<Row> = live
            .iter()
            .filter(|row| with_hot || row.id < 100)
            .cloned()
            .collect();
        let table = table(Indexes::Counting, &first, &second, hot, &live, true).await;
        for name in NAMES {
            let sql = format!("SELECT COUNT(*) FROM t WHERE name = '{name}'");
            let path = assert_same(&table, &sql).await;
            assert_eq!(path.indexed_segments, 2, "{sql}: {path:?}");
        }
        assert_same(
            &table,
            "SELECT name, COUNT(*), AVG(c_i32) FROM t GROUP BY name",
        )
        .await;
    }
}

/// Aggregates the star-tree's state cannot serve still answer, and `AVG` is
/// served by it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn average_uses_the_index_and_other_aggregate_forms_still_answer() {
    let fixture = Fixture::new();
    let table = fixture.table(Indexes::StarTree, true).await;
    for partitions in [1, 4] {
        set_partitions(&table.harness.ctx, partitions).await;
        for sql in [
            "SELECT AVG(c_i32), AVG(c_u64), AVG(c_f64) FROM t",
            "SELECT name, AVG(c_i32) FROM t GROUP BY name",
            "SELECT d, AVG(c_f64) FROM t WHERE name = 'a' GROUP BY d",
        ] {
            let path = assert_same(&table, sql).await;
            assert_eq!(path.path, QueryPath::SegmentQuery, "{sql}: {path:?}");
            assert_eq!(path.indexed_segments, 2, "{sql}: {path:?}");
        }
        for sql in [
            "SELECT name, SUM(c_i32) FILTER (WHERE d > 1) FROM t GROUP BY name",
            "SELECT COUNT(*) FILTER (WHERE d > 1) FROM t",
            "SELECT name, COUNT(DISTINCT c_i32) FROM t GROUP BY name",
            "SELECT SUM(DISTINCT c_i32) FROM t",
            "SELECT name, SUM(c_i32 ORDER BY d) FROM t GROUP BY name",
            "SELECT name, d, SUM(c_i32) FROM t GROUP BY ROLLUP (name, d)",
            "SELECT name, d, COUNT(*) FROM t GROUP BY CUBE (name, d)",
            "SELECT name, d, MAX(c_u64) FROM t GROUP BY GROUPING SETS ((name), (d))",
            "SELECT name, SUM(c_i32) AS s FROM t GROUP BY name ORDER BY s DESC, name LIMIT 2",
            "SELECT name, MAX(c_i32) AS m FROM t GROUP BY name ORDER BY m DESC, name LIMIT 2",
            "SELECT MIN(c_i32), MAX(c_i32) FROM t",
            "SELECT DISTINCT name FROM t",
            "SELECT DISTINCT name, d FROM t",
        ] {
            assert_same(&table, sql).await;
        }
        // One sort key is what DataFusion's top-K aggregation takes over. Which
        // group wins a tie is not defined; the values are.
        for sql in [
            "SELECT name, MAX(c_i32) AS m FROM t GROUP BY name ORDER BY m DESC LIMIT 2",
            "SELECT d, MIN(c_u64) AS m FROM t GROUP BY d ORDER BY m ASC LIMIT 3",
        ] {
            let values = |answer: Answer| -> Vec<String> {
                let mut values: Vec<String> = answer
                    .1
                    .iter()
                    .map(|row| row.rsplit('|').next().unwrap().to_owned())
                    .collect();
                values.sort();
                values
            };
            let (expected, _) = answer(&table.oracle, sql).await;
            let (actual, _) = answer(&table.harness.ctx, sql).await;
            assert_eq!(actual.0, expected.0, "{sql}");
            assert_eq!(values(actual), values(expected), "{sql}");
        }
        // Which values an unordered limit keeps is not defined; that there are
        // that many, all of them real, is.
        let (all, _) = answer(&table.oracle, "SELECT DISTINCT d FROM t").await;
        let (some, _) = answer(&table.harness.ctx, "SELECT DISTINCT d FROM t LIMIT 3").await;
        assert_eq!(some.1.len(), 3);
        assert!(some.1.iter().all(|row| all.1.contains(row)), "{some:?}");
    }
}

fn floats_csv(rows: &[(&str, &str)]) -> String {
    let mut csv = String::from("s,wide,narrow\n");
    for (s, value) in rows {
        writeln!(csv, "{s},{value},{value}").unwrap();
    }
    csv
}

/// Ungrouped `MIN` and `MAX` of floats order `NaN` and the two zeros totally in
/// a scan, whatever the order of the rows, and so must what a star-tree stored.
/// (Grouped answers are `DataFusion`'s grouped accumulator's, which depend on
/// row order, so none is compared here.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ungrouped_float_extremes_of_nan_and_signed_zeros_match_a_scan() {
    // NaN in the middle, last and first of its group's rows, and each zero first.
    let first = [
        ("g1", "1.0"),
        ("g1", "NaN"),
        ("g1", "5.0"),
        ("g2", "5.0"),
        ("g2", "1.0"),
        ("g2", "NaN"),
        ("g3", "NaN"),
        ("g3", "5.0"),
        ("g3", "1.0"),
        ("z1", "0.0"),
        ("z1", "-0.0"),
        ("z2", "-0.0"),
        ("z2", "0.0"),
    ];
    let second = [
        ("g1", "7.0"),
        ("g2", "NaN"),
        ("g2", "0.5"),
        ("g3", "3.0"),
        ("z1", "-0.0"),
        ("z1", "0.0"),
        ("z2", "0.0"),
    ];
    let source = tempfile::TempDir::new().unwrap();
    let path = source.path().join("rows.parquet");
    let schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8View, true),
        Field::new("wide", DataType::Float64, true),
        Field::new("narrow", DataType::Float32, true),
    ]));
    let batch = datafusion::arrow::csv::ReaderBuilder::new(Arc::clone(&schema))
        .with_header(true)
        .build(std::io::Cursor::new(floats_csv(&first)))
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let mut writer = datafusion::parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(&path).unwrap(),
        schema,
        None,
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let config = StarTreeConfig {
        dimensions_split_order: vec!["s".to_owned()],
        metric_aggregations: ["wide", "narrow"]
            .map(|column| MetricAggregation {
                column: column.to_owned(),
                functions: vec![AggregationFunction::Min, AggregationFunction::Max],
            })
            .to_vec(),
        max_leaf_records: 1,
    };
    let mut tables = Vec::new();
    for indexed in [true, false] {
        let mut builder = OptimizationTestHarness::builder()
            .table("t", "")
            .source_file(path.clone())
            .extra_segment(&floats_csv(&second));
        if indexed {
            builder = builder.star_tree_config(config.clone());
        }
        tables.push(builder.build().await);
    }
    let [indexed, scanned] = &tables[..] else {
        unreachable!()
    };
    let select = "SELECT MIN(wide), MAX(wide), MIN(narrow), MAX(narrow) FROM t";
    let filters = ["g1", "g2", "g3", "z1", "z2"]
        .map(|group| format!(" WHERE s = '{group}'"))
        .into_iter()
        .chain([String::new(), " WHERE s IN ('z1', 'z2')".to_owned()]);
    let mut wrong = Vec::new();
    for filter in filters {
        let sql = format!("{select}{filter}");
        let (expected, _) = answer(&scanned.ctx, &sql).await;
        let (actual, path) = answer(&indexed.ctx, &sql).await;
        assert_eq!(path.indexed_segments, 2, "{sql}: {path:?}");
        if actual != expected {
            wrong.push(format!("{sql}: {:?} != {:?}", actual.1, expected.1));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Conditions `DataFusion` folds to "no rows" once the aggregate is already
/// taken for the indexes: there is no scan left to plan.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_filter_no_row_can_pass_answers_like_a_scan() {
    let fixture = Fixture::new();
    let filter = "WHERE name = 'absent' AND name IN ('a', 'a')";
    let mut failures = Vec::new();
    for indexes in [
        Indexes::StarTree,
        Indexes::PartialStarTree,
        Indexes::Counting,
        Indexes::None,
    ] {
        let table = fixture.table(indexes, true).await;
        for sql in [
            format!("SELECT AVG(c_u64) FROM t {filter}"),
            format!("SELECT COUNT(*) FROM t {filter}"),
            format!("SELECT name, SUM(c_i32) FROM t {filter} GROUP BY name"),
        ] {
            let (expected, _) = answer(&table.oracle, &sql).await;
            match table.harness.ctx.sql(&sql).await.unwrap().collect().await {
                Ok(_) => assert_eq!(answer(&table.harness.ctx, &sql).await.0, expected, "{sql}"),
                Err(e) => failures.push(format!("{indexes:?} {sql}: {e}")),
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Executes `plan` and returns the statistics it published.
async fn stats_of(
    ctx: &SessionContext,
    sql: &str,
    before_reading: impl FnOnce(),
) -> (Vec<RecordBatch>, QueryStats) {
    QUERY_STATS
        .scope(QueryStatsSlot::default(), async {
            let plan = ctx
                .sql(sql)
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            before_reading();
            let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
                .await
                .unwrap();
            let stats = QUERY_STATS
                .with(|slot| slot.snapshot().unwrap())
                .expect("the query published statistics");
            (batches, stats)
        })
        .await
}

fn star_tree_files(dir: &std::path::Path, found: &mut Vec<std::path::PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            star_tree_files(&path, found);
        } else if path
            .file_name()
            .is_some_and(|name| name.to_string_lossy().starts_with("startree."))
        {
            found.push(path);
        }
    }
}

/// The statistics count the rows the final aggregate is fed from the index and
/// from the scan, also when an index is gone by the time it is read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn statistics_count_stored_and_scanned_rows() {
    let fixture = Fixture::new();
    let sql = "SELECT name, SUM(c_i32) FROM t GROUP BY name";
    // Every segment holds all four names: one partial row each per segment.
    let partly = fixture.table(Indexes::PartialStarTree, false).await;
    set_partitions(&partly.harness.ctx, 1).await;
    let (_, stats) = stats_of(&partly.harness.ctx, sql, || {}).await;
    assert_eq!(
        (
            stats.path.as_str(),
            stats.segments_indexed,
            stats.rows_scanned
        ),
        ("PARTIAL", 1, 8),
        "{stats:?}"
    );

    let table = fixture.table(Indexes::StarTree, false).await;
    set_partitions(&table.harness.ctx, 1).await;
    // A limit stops reading early, and the result can return before the
    // streams above a repartition are dropped. It has reported by then.
    set_partitions(&table.harness.ctx, 4).await;
    table
        .harness
        .ctx
        .sql("SET datafusion.execution.batch_size = 1")
        .await
        .unwrap();
    for _ in 0..50 {
        let (_, stats) = stats_of(
            &table.harness.ctx,
            "SELECT DISTINCT name FROM t LIMIT 1",
            || {},
        )
        .await;
        assert_eq!(
            (stats.path.as_str(), stats.segments_indexed),
            ("STAR_TREE", 2),
            "{stats:?}"
        );
    }
    table
        .harness
        .ctx
        .sql("SET datafusion.execution.batch_size = 8192")
        .await
        .unwrap();

    let (expected, _) = stats_of(&table.harness.ctx, sql, || {}).await;
    let (actual, stats) = stats_of(&table.harness.ctx, sql, || {
        let mut files = Vec::new();
        star_tree_files(table.harness.tmp_dir.path(), &mut files);
        assert_eq!(files.len(), 2);
        for file in files {
            std::fs::rename(&file, file.with_extension("gone")).unwrap();
        }
    })
    .await;
    let rows = |batches: &[RecordBatch]| {
        let mut rows: Vec<String> = datafusion::arrow::util::pretty::pretty_format_batches(batches)
            .unwrap()
            .to_string()
            .lines()
            .map(str::to_owned)
            .collect();
        rows.sort();
        rows
    };
    assert_eq!(rows(&actual), rows(&expected));
    assert_eq!(
        (
            stats.path.as_str(),
            stats.segments_indexed,
            stats.rows_scanned
        ),
        ("FULL_SCAN", 0, 8),
        "{stats:?}"
    );
}
