//! `Engine::resume` against a real broker.

use std::sync::Arc;
use std::time::Duration;

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::util::display::array_value_to_string;
use flaredb_engine::engine::streaming::{IngestionRequest, ReadAheadArg};
use flaredb_engine::engine::{Engine, EngineOptions};
use flaredb_engine::health::{RecoveryStatus, status_nonblocking};
use flaredb_engine::ingestion::config::IngestionConfig;
use flaredb_engine::table_settings::TableSettings;
use flaredb_engine::upsert::{UpsertConfig, UpsertMode};
use flaredb_kafka::connector::KafkaConnector;

use crate::redpanda;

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

    engine.resume();
    assert!(Arc::ptr_eq(
        &segments,
        &engine.parts().3.active_ingestions["cities"].mutable_segments
    ));
    engine.shutdown().await;
}

/// FLA-281: after a restart an upsert table answers from its saved rows before
/// the stream is resumed, and a record that then replaces a saved row is never
/// seen beside it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn saved_rows_are_queryable_before_resume_and_replaced_after_it() {
    let broker = redpanda::Broker::start().await;
    broker.create_topic("cities", 1).await;
    let producer = broker.producer();
    let dir = tempfile::tempdir().expect("temp dir");
    let options = || {
        let mut options = EngineOptions::new(dir.path().join("data"));
        options.stream_connector = Some(Arc::new(KafkaConnector::default()));
        options
    };

    let mut engine = Engine::open(options()).await.expect("open");
    engine
        .create_table("cities", &schema(), upsert_on_city())
        .await
        .expect("create the table");
    engine
        .start_ingestion(IngestionRequest {
            topic: "cities",
            table_name: "cities",
            brokers: Some(broker.brokers().to_owned()),
            read_ahead: ReadAheadArg::Keep,
        })
        .await
        .expect("ingest");
    for (city, population) in [("a", 1), ("b", 2)] {
        redpanda::send(&producer, "cities", 0, &record(city, population)).await;
    }
    wait_for_rows(&engine, &["a,1", "b,2"]).await;
    engine.shutdown().await;
    drop(engine);

    let mut engine = Engine::open(options()).await.expect("reopen");
    assert_eq!(rows(&engine).await, ["a,1", "b,2"]);
    engine.resume();
    redpanda::send(&producer, "cities", 0, &record("a", 3)).await;
    wait_for_rows(&engine, &["a,3", "b,2"]).await;
    engine.shutdown().await;
}

/// FLA-281: `resume` keeps a table whose ingestion it could not start `Failed`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resume_reports_a_table_whose_ingestion_cannot_start_as_failed() {
    let dir = tempfile::tempdir().expect("temp dir");
    let mut options = EngineOptions::new(dir.path().join("data"));
    options.stream_connector = Some(Arc::new(KafkaConnector::default()));
    let mut engine = Engine::open(options).await.expect("open");
    let settings = TableSettings {
        ingestion: Some(IngestionConfig::new(
            "127.0.0.1:1".to_owned(),
            "payloads".to_owned(),
            "payloads".to_owned(),
            "flaredb".to_owned(),
        )),
        ..TableSettings::default()
    };
    // A column ingestion cannot buffer, so the stream is refused.
    let schema = Schema::new(vec![Field::new("payload", DataType::Binary, true)]);
    engine
        .create_table("payloads", &schema, settings)
        .await
        .expect("create the table");
    engine.resume();
    assert_eq!(
        status_nonblocking(engine.recovery_status(), "payloads"),
        Some(RecoveryStatus::Failed)
    );
    engine.shutdown().await;
}

fn record(city: &str, population: i64) -> String {
    format!(r#"{{"city":"{city}","population":{population}}}"#)
}

async fn rows(engine: &Engine) -> Vec<String> {
    let batches = engine
        .session()
        .sql("SELECT city, population FROM cities ORDER BY city, population")
        .await
        .expect("plan")
        .collect()
        .await
        .expect("query");
    batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(|row| {
                let cell = |column: usize| {
                    array_value_to_string(batch.column(column), row).expect("a value")
                };
                format!("{},{}", cell(0), cell(1))
            })
        })
        .collect()
}

/// Query until `expected` is answered. Every answer on the way has one row for
/// each of the two cities.
async fn wait_for_rows(engine: &Engine, expected: &[&str]) {
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let found = rows(engine).await;
            if found == expected {
                return;
            }
            let cities: Vec<&str> = found.iter().map(|row| &row[..1]).collect();
            assert!(
                cities.is_empty() || cities == ["a"] || cities == ["a", "b"],
                "one row per key: {found:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the rows never arrived");
}
