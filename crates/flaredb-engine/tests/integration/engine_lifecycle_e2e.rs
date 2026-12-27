//! What `Engine` must refuse or leave alone, as the server's prompt does
//! (FLA-275).

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use flaredb_engine::engine::streaming::{IngestionRequest, ReadAheadArg};
use flaredb_engine::engine::{Engine, EngineOptions};
use flaredb_engine::health::{RecoveryStatus, mark, status_nonblocking};
use flaredb_engine::ingestion::connector::KafkaConnector;
use flaredb_engine::table_settings::TableSettings;
use flaredb_engine::upsert::{UpsertConfig, UpsertMode};

use crate::common::redpanda;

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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resume_leaves_a_table_that_is_already_ingesting_alone() {
    let broker = redpanda::Broker::start().await;
    broker.create_topic("cities", 1).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let mut options = EngineOptions::new(dir.path().join("data"));
    options.stream_connector = Some(Arc::new(KafkaConnector::default()));
    let ingest = || IngestionRequest {
        topic: "cities",
        table_name: "cities",
        brokers: Some(broker.brokers().to_owned()),
        read_ahead: ReadAheadArg::Keep,
    };

    let mut engine = Engine::open(options).await.expect("open");
    engine
        .create_table("cities", &schema(), upsert_on_city())
        .await
        .expect("create the table");
    engine.start_ingestion(ingest()).await.expect("ingest");
    let active = &engine.parts().3.active_ingestions["cities"];
    assert_eq!(
        active.partition_count(),
        1,
        "consuming the broker's partition"
    );
    // Each pipeline has a segment list of its own.
    let segments = Arc::clone(&active.mutable_segments);

    // A table still marked as recovering when its turn comes ends up ready.
    mark(
        engine.recovery_status(),
        "cities",
        RecoveryStatus::Recovering,
    )
    .expect("mark");
    engine.resume_tracked();
    let status = status_nonblocking(engine.recovery_status(), "cities");
    assert_eq!(status, Some(RecoveryStatus::Ready));
    assert!(Arc::ptr_eq(
        &segments,
        &engine.parts().3.active_ingestions["cities"].mutable_segments
    ));

    engine.resume();
    assert!(Arc::ptr_eq(
        &segments,
        &engine.parts().3.active_ingestions["cities"].mutable_segments
    ));
    engine.shutdown().await;
}
