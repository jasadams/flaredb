//! A program that embeds the engine, using only its supported interface
//! (FLA-275).

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use flaredb_engine::engine::notice::{Notice, Notices};
use flaredb_engine::engine::{Engine, EngineOptions};
use flaredb_engine::query_path::{QueryPath, extract_query_path};
use flaredb_engine::star_tree::StarTreeConfig;
use flaredb_engine::star_tree::config::{AggregationFunction, MetricAggregation};
use flaredb_engine::table_settings::TableSettings;

const QUERY: &str = "SELECT city, SUM(amount) AS total FROM sales GROUP BY city ORDER BY city";

/// The query's answer, after checking it comes from the star-tree alone.
pub async fn totals_from_the_star_tree(engine: &Engine, query: &str) -> Vec<(String, i64)> {
    let frame = engine.session().sql(query).await.expect("plan the query");
    let plan = frame
        .clone()
        .create_physical_plan()
        .await
        .expect("physical plan");
    let path = extract_query_path(&plan);
    assert_eq!(path.path, QueryPath::SegmentQuery, "{path:?}");
    assert_eq!(path.scan_segments, 0, "{path:?}");
    assert!(path.indexed_segments > 0, "{path:?}");

    let mut rows = Vec::new();
    for batch in frame.collect().await.expect("run the query") {
        let cities = datafusion::arrow::compute::cast(batch.column(0), &DataType::Utf8)
            .expect("city as text");
        let cities = cities
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("strings");
        let totals = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("integer sums");
        for row in 0..batch.num_rows() {
            rows.push((cities.value(row).to_owned(), totals.value(row)));
        }
    }
    rows
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_embedding_program_loads_indexes_and_reopens_a_table() {
    let dir = tempfile::tempdir().expect("temp dir");
    let data_dir = dir.path().join("data");
    let csv = dir.path().join("sales.csv");
    std::fs::write(&csv, "city,amount\nOslo,1\nPerth,2\nOslo,3\n").expect("write the file");

    let mut engine = Engine::open(EngineOptions::new(&data_dir))
        .await
        .expect("open a new database");
    let schema = Schema::new(vec![
        Field::new("city", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
    ]);
    engine
        .create_table("sales", &schema, TableSettings::default())
        .await
        .expect("create the table");
    let rows = engine
        .load(csv.to_str().expect("utf-8 path"), "sales", |_| {})
        .await
        .expect("load the file");
    assert_eq!(rows, 3);
    engine
        .set_star_tree(
            "sales",
            StarTreeConfig {
                dimensions_split_order: vec!["city".to_owned()],
                metric_aggregations: vec![MetricAggregation {
                    column: "amount".to_owned(),
                    functions: vec![AggregationFunction::Sum],
                }],
                max_leaf_records: 1,
            },
        )
        .await
        .expect("add a star-tree index");
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let builds = engine.index_status();
        if builds.completed == builds.total {
            assert_eq!(builds.total, 1, "one segment to index");
            break;
        }
        assert!(Instant::now() < deadline, "the star-tree was not built");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let expected = vec![("Oslo".to_owned(), 4), ("Perth".to_owned(), 2)];
    assert_eq!(totals_from_the_star_tree(&engine, QUERY).await, expected);

    engine.shutdown().await;
    drop(engine);
    let notices = Arc::new(Mutex::new(Vec::new()));
    let received = Arc::clone(&notices);
    let mut options = EngineOptions::new(&data_dir);
    options.notices = Notices::new(move |notice| received.lock().unwrap().push(notice));
    let mut engine = Engine::open(options)
        .await
        .expect("open the database again");
    engine.resume();
    assert_eq!(totals_from_the_star_tree(&engine, QUERY).await, expected);
    engine.drop_table("sales").await.expect("drop the table");
    let dropped = Notice::Info("Dropped table 'sales'".to_owned());
    assert!(notices.lock().unwrap().contains(&dropped), "{notices:?}");
    assert!(engine.session().sql(QUERY).await.is_err());
    engine.shutdown().await;
}
