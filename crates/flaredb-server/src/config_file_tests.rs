use std::path::Path;
use std::sync::{Arc, RwLock};

use flaredb_engine::catalog::Catalog;
use flaredb_engine::engine::config_files::load_table_configs;
use flaredb_engine::iceberg_sink::IcebergSink;
use flaredb_engine::upsert::PkIndexRegistry;

fn test_pk_index() -> PkIndexRegistry {
    flaredb_engine::upsert::new_temporary_pk_index_registry().unwrap()
}

async fn sink(dir: &Path) -> IcebergSink {
    IcebergSink::open_writer_warehouse(dir, None, "flaredb", None)
        .await
        .unwrap()
}

fn cities_config() -> serde_json::Value {
    serde_json::json!({
        "tableName": "cities",
        "schema": [
            {"name": "city", "type": "Utf8", "nullable": false},
            {"name": "country", "type": "Utf8", "nullable": false},
            {"name": "pop", "type": "Int64", "nullable": false}
        ],
        "transformConfigs": [
            {"columnName": "initial", "transformFunction": "substr(city, 0, 1)"}
        ],
        "indexConfig": {
            "invertedIndexColumns": ["city"],
            "bloomFilterColumns": ["city"],
            "rangeIndexColumns": ["pop"],
            "sortedColumn": "pop",
            "starTreeConfig": {
                "dimensions_split_order": ["country"],
                "metric_aggregations": [{"column": "pop", "functions": ["SUM"]}]
            }
        },
        "ingestionConfig": {"topic": "cities", "brokers": "broker:9092", "groupId": "g"}
    })
}

/// Everything a restart knows of a table: the tables and settings Iceberg holds.
async fn restart(dir: &Path) -> (Arc<RwLock<Catalog>>, IcebergSink) {
    let sink = sink(dir).await;
    let catalog = Arc::new(RwLock::new(Catalog::new(dir)));
    let failures = flaredb_engine::committed_recovery::load_catalog_from_iceberg(&catalog, &sink)
        .await
        .unwrap()
        .failures;
    assert!(failures.is_empty(), "{failures:?}");
    (catalog, sink)
}

#[tokio::test]
async fn repl_commands_write_iceberg_properties_that_a_restart_rebuilds() {
    use crate::repl::commands::{
        bloom::handle_bloom, index::handle_index, inverted::handle_inverted,
        transform::handle_transform,
    };
    let dir = tempfile::tempdir().unwrap();
    let sink = sink(dir.path()).await;
    let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
    let tables = tempfile::tempdir().unwrap();
    std::fs::write(
        tables.path().join("cities.json"),
        serde_json::to_vec(&cities_config()).unwrap(),
    )
    .unwrap();
    load_table_configs(
        tables.path(),
        &catalog,
        None,
        &sink,
        &test_pk_index(),
        &std::collections::HashSet::<String>::new(),
        &Default::default(),
    )
    .await
    .unwrap();
    let indexer = flaredb_engine::indexer::BackgroundIndexer::new(
        Arc::clone(&catalog),
        dir.path().to_path_buf(),
    );

    handle_inverted(
        &catalog,
        &sink,
        dir.path(),
        "cities set city,country",
        &indexer,
    )
    .await
    .unwrap();
    handle_bloom(&catalog, &sink, "cities set country")
        .await
        .unwrap();
    handle_index(
        &catalog,
        &sink,
        dir.path(),
        r#"cities set '{"dimensions_split_order":["country","city"],"metric_aggregations":[{"column":"pop","functions":["SUM","COUNT"]}],"max_leaf_records":5}'"#,
        &indexer,
    )
    .await
    .unwrap();
    handle_transform(
        &catalog,
        &sink,
        r#"cities set '[{"columnName":"initial","transformFunction":"substr(city, 0, 2)"}]'"#,
    )
    .await
    .unwrap();
    let expected = catalog
        .read()
        .unwrap()
        .get_table("cities")
        .unwrap()
        .settings()
        .clone();
    assert_eq!(
        expected.inverted_columns,
        Some(vec!["city".to_owned(), "country".to_owned()])
    );
    drop(sink);

    let (restored, sink) = restart(dir.path()).await;
    let rebuilt = restored.read().unwrap();
    let table = rebuilt.get_table("cities").expect("the table is rebuilt");
    assert_eq!(
        table.settings().to_properties().unwrap(),
        expected.to_properties().unwrap()
    );
    assert_eq!(table.star_tree_config().unwrap().max_leaf_records, 5);
    assert!(table.schema().field_with_name("initial").is_ok());
    assert_eq!(
        sink.table_definition("cities")
            .await
            .unwrap()
            .1
            .to_properties()
            .unwrap(),
        expected.to_properties().unwrap(),
        "Iceberg holds what memory holds"
    );
    drop(rebuilt);

    // Clearing is a change too.
    handle_inverted(&restored, &sink, dir.path(), "cities clear", &indexer)
        .await
        .unwrap();
    handle_bloom(&restored, &sink, "cities clear")
        .await
        .unwrap();
    let (cleared, _) = {
        drop(sink);
        restart(dir.path()).await
    };
    let cleared = cleared.read().unwrap();
    let table = cleared.get_table("cities").unwrap();
    assert!(table.inverted_index_columns().is_none());
    assert!(table.bloom_filter_columns().is_none());
    assert!(table.star_tree_config().is_some());
}

#[tokio::test]
async fn a_created_table_exists_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let sink = sink(dir.path()).await;
    let catalog = Arc::new(RwLock::new(Catalog::new(dir.path())));
    crate::repl::commands::table::handle_create(
        &catalog,
        &sink,
        &flaredb_engine::upsert::new_temporary_pk_index_registry().unwrap(),
        r#"accounts '[{"name":"id","type":"Int64","nullable":false}]' --upsert '{"mode":"FULL","primary_key_columns":["id"]}'"#,
    )
    .await
    .unwrap();
    drop(sink);
    let (restored, _sink) = restart(dir.path()).await;
    let restored = restored.read().unwrap();
    let table = restored
        .get_table("accounts")
        .expect("created, never loaded");
    assert!(table.segments().is_empty());
    assert_eq!(
        table.upsert_config().unwrap().primary_key_columns,
        ["id".to_owned()]
    );
}
