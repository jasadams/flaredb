//! What `Engine` must refuse or leave alone, as the server's prompt does
//! (FLA-275).

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use flaredb_engine::engine::{Engine, EngineOptions};
use flaredb_engine::table_settings::TableSettings;
use flaredb_engine::upsert::{UpsertConfig, UpsertMode};

fn schema() -> Schema {
    Schema::new(vec![
        Field::new("city", DataType::Utf8, false),
        Field::new("population", DataType::Int64, false),
    ])
}

fn upsert_on_city() -> TableSettings {
    TableSettings {
        upsert: Some(UpsertConfig {
            mode: UpsertMode::Full,
            primary_key_columns: vec!["city".to_owned()],
            comparison_column: None,
        }),
        ..TableSettings::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_waiting_on_its_rebuild_refuses_a_load() {
    let dir = tempfile::tempdir().expect("temp dir");
    let csv = dir.path().join("cities.csv");
    std::fs::write(&csv, "city,population\nOslo,1\n").expect("write the file");
    let mut engine = Engine::open(EngineOptions::new(dir.path().join("data")))
        .await
        .expect("open");
    engine
        .create_table("cities", &schema(), upsert_on_city())
        .await
        .expect("create the table");
    // What a stop leaves behind when neither its seal nor the rebuild succeeds.
    engine
        .parts()
        .3
        .stop_recovery_pending
        .insert("cities".to_owned());

    let error = engine
        .load(csv.to_str().expect("utf-8 path"), "cities", |_| {})
        .await
        .expect_err("the load is refused");

    assert!(
        format!("{error:#}").contains("has not been rebuilt since its failed stop"),
        "{error:#}"
    );
    let catalog = engine.catalog().read().expect("catalog");
    let table = catalog.get_table("cities").expect("the table");
    assert!(table.segments().is_empty(), "nothing was committed");
    drop(catalog);
    engine.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_without_columns_is_refused() {
    let dir = tempfile::tempdir().expect("temp dir");
    let mut engine = Engine::open(EngineOptions::new(dir.path().join("data")))
        .await
        .expect("open");

    let error = engine
        .create_table("empty", &Schema::empty(), TableSettings::default())
        .await
        .expect_err("refused");

    assert_eq!(error.to_string(), "schema must have at least one field");
    assert!(
        engine
            .catalog()
            .read()
            .expect("catalog")
            .get_table("empty")
            .is_none()
    );
    engine.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_returns_after_the_queued_index_builds() {
    let dir = tempfile::tempdir().expect("temp dir");
    let csv = dir.path().join("cities.csv");
    let mut rows = "city,population\n".to_owned();
    for row in 0..100_000 {
        rows.push_str(&format!("city-{row},{row}\n"));
    }
    std::fs::write(&csv, rows).expect("write the file");
    let mut engine = Engine::open(EngineOptions::new(dir.path().join("data")))
        .await
        .expect("open");
    engine
        .create_table("cities", &schema(), TableSettings::default())
        .await
        .expect("create the table");
    // Three equal files: too few to be merged.
    for _ in 0..3 {
        engine
            .load(csv.to_str().expect("utf-8 path"), "cities", |_| {})
            .await
            .expect("load");
    }
    let queued = engine
        .set_inverted("cities", &["city".to_owned()])
        .await
        .expect("set the index");
    assert_eq!(queued, 3);

    engine.shutdown().await;

    let catalog = engine.catalog().read().expect("catalog");
    let table = catalog.get_table("cities").expect("the table");
    let built = table
        .segments()
        .iter()
        .filter(|segment| segment.indexes.inverted.is_some())
        .count();
    assert_eq!(built, 3, "every queued build has run");
}
