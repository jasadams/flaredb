//! FLA-246: the server binary's startup, driven as a process.
//!
//! `recovery.rs`, the table sources and the HTTP API belong to the binary crate,
//! so the only public way to reach them is to run the binary: these tests build a
//! warehouse and a data directory with the library's own calls, start
//! `rust-olap` on it, and look at what a client sees (`/health`, `/query/sql`)
//! and at what is left on disk. No Kafka is involved unless a test says so.
//!
//! A restart is a second process on the same data directory.

mod common;
#[path = "common/redpanda.rs"]
mod redpanda;

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use common::{SealSpec, local_warehouse_sink, new_harness_catalog, seal_with};
use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use rust_olap::iceberg_sink::IcebergSink;
use serde_json::Value;
use tempfile::TempDir;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]))
}

fn batch(keys: &[i64]) -> RecordBatch {
    RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(keys.to_vec()))]).unwrap()
}

/// A data directory under construction: the warehouse the server will open.
struct Warehouse {
    _tmp: TempDir,
    dir: PathBuf,
    sink: Arc<IcebergSink>,
    catalog: Arc<RwLock<rust_olap::catalog::Catalog>>,
}

impl Warehouse {
    async fn new() -> Self {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().join("data");
        let sink = local_warehouse_sink(&dir).await;
        let catalog = new_harness_catalog(&dir);
        Self {
            _tmp: tmp,
            dir,
            sink,
            catalog,
        }
    }

    /// A table that ingests `topic` from `brokers`, upserting on `id`, as the
    /// configuration an earlier start stored in its Iceberg properties.
    async fn create_ingesting_table(&self, table: &str, brokers: &str, topic: &str) {
        let mut ingestion = rust_olap::ingestion::config::IngestionConfig::new(
            brokers.to_owned(),
            topic.to_owned(),
            table.to_owned(),
            format!("e2e-{table}"),
        );
        ingestion.max_segment_bytes = 4 * 1024 * 1024;
        self.sink
            .create_table(
                &self.catalog,
                table,
                &schema(),
                rust_olap::table_settings::TableSettings {
                    upsert: Some(rust_olap::upsert::UpsertConfig {
                        mode: rust_olap::upsert::UpsertMode::Full,
                        primary_key_columns: vec!["id".to_owned()],
                        comparison_column: None,
                        max_entries: None,
                    }),
                    ingestion: Some(ingestion),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
    }

    async fn create_table(&self, table: &str) {
        self.sink
            .create_table(
                &self.catalog,
                table,
                &schema(),
                rust_olap::table_settings::TableSettings::default(),
            )
            .await
            .unwrap();
    }

    /// An upsert table keyed on `id`: its restart reads every committed data file
    /// back to rebuild the key index and the validity.
    async fn create_upsert_table(&self, table: &str) {
        self.sink
            .create_table(
                &self.catalog,
                table,
                &schema(),
                rust_olap::table_settings::TableSettings {
                    upsert: Some(rust_olap::upsert::UpsertConfig {
                        mode: rust_olap::upsert::UpsertMode::Full,
                        primary_key_columns: vec!["id".to_owned()],
                        comparison_column: None,
                        max_entries: None,
                    }),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
    }

    /// Commit one segment of `keys` at (`partition`, `offset`).
    async fn commit(&self, table: &str, partition: i32, offset: i64, keys: &[i64]) {
        seal_with(
            &self.sink,
            SealSpec::new(
                &self.dir,
                table,
                schema(),
                vec![batch(keys)],
                partition,
                offset,
            ),
        )
        .await;
    }

    /// Commit one segment of `keys` whose offsets belong to `topic`, as ingestion
    /// from that topic records them.
    async fn commit_from_topic(
        &self,
        table: &str,
        topic: &str,
        partition: i32,
        offset: i64,
        keys: &[i64],
    ) {
        self.sink
            .commit_segment(rust_olap::iceberg_sink::SegmentCommit {
                table,
                arrow_schema: &schema(),
                batches: &[batch(keys)],
                segment_id: &format!("{table}__p{partition}__o{offset}"),
                watermark: &rust_olap::iceberg_sink::OffsetWatermark::new(
                    topic,
                    vec![(partition, offset)],
                ),
                schema_id: 0,
                write_config: rust_olap::iceberg_sink::SegmentWriteConfig::default(),
            })
            .await
            .unwrap();
    }

    /// Delete the data file of `table`'s first commit, so its committed state can
    /// no longer be rebuilt.
    async fn delete_committed_file(&self, table: &str) {
        let view = self
            .sink
            .capture_committed_snapshot(table)
            .await
            .unwrap()
            .unwrap();
        let loaded = self.sink.load_owned_table(table).await.unwrap();
        loaded
            .file_io()
            .delete(&view.data_files[0].url)
            .await
            .unwrap();
    }

    /// The server opens the warehouse on its own: close ours first.
    fn close(self) -> (TempDir, PathBuf) {
        let Self { _tmp, dir, .. } = self;
        (_tmp, dir)
    }
}

/// A running `rust-olap` process, killed when dropped.
struct Server {
    child: Child,
    base: String,
    log: PathBuf,
    client: reqwest::Client,
}

impl Server {
    /// Start the server on `data_dir` with `extra` arguments and wait until it
    /// answers `/health`.
    async fn start(data_dir: &Path, extra: &[&str]) -> Self {
        let port = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.local_addr().unwrap().port()
        };
        let log = data_dir
            .parent()
            .unwrap()
            .join(format!("server-{port}.log"));
        let file = std::fs::File::create(&log).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_rust-olap"))
            .arg("--data-dir")
            .arg(data_dir)
            .arg("--http")
            .arg(format!("127.0.0.1:{port}"))
            // Without a detectable system memory the server needs a limit to size
            // its caches; every start uses one so the tests run the same anywhere.
            .args(["--memory-limit", "2G"])
            .args(extra)
            .env_remove("FLAREDB_MAX_SEGMENT_BYTES")
            .env_remove("FLAREDB_MAX_ROWS_PER_SEGMENT")
            .stdin(Stdio::null())
            .stdout(Stdio::from(file.try_clone().unwrap()))
            .stderr(Stdio::from(file))
            .spawn()
            .expect("run the server binary");
        let mut server = Self {
            child,
            base: format!("http://127.0.0.1:{port}"),
            log,
            client: reqwest::Client::new(),
        };
        let started = tokio::time::Instant::now();
        loop {
            if let Some(status) = server.child.try_wait().unwrap() {
                panic!(
                    "the server exited early with {status}:\n{}",
                    server.log_text()
                );
            }
            if server
                .client
                .get(format!("{}/health", server.base))
                .send()
                .await
                .is_ok()
            {
                return server;
            }
            assert!(
                started.elapsed() < Duration::from_secs(120),
                "the server never answered /health:\n{}",
                server.log_text()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Run the server on `data_dir` and wait for it to exit by itself: its exit
    /// status and its output.
    fn exits(data_dir: &Path, extra: &[&str]) -> (std::process::ExitStatus, String) {
        let log = data_dir.parent().unwrap().join("server-failing.log");
        let file = std::fs::File::create(&log).unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_rust-olap"))
            .arg("--data-dir")
            .arg(data_dir)
            .arg("--http")
            .arg("127.0.0.1:0")
            .args(["--memory-limit", "2G"])
            .args(extra)
            .stdin(Stdio::null())
            .stdout(Stdio::from(file.try_clone().unwrap()))
            .stderr(Stdio::from(file))
            .spawn()
            .expect("run the server binary");
        let started = std::time::Instant::now();
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if started.elapsed() > Duration::from_secs(60) {
                let _ = child.kill();
                let _ = child.wait();
                panic!(
                    "the server did not exit:\n{}",
                    std::fs::read_to_string(&log).unwrap_or_default()
                );
            }
            std::thread::sleep(Duration::from_millis(50));
        };
        (status, std::fs::read_to_string(&log).unwrap_or_default())
    }

    fn log_text(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    async fn health(&self) -> Value {
        self.client
            .get(format!("{}/health", self.base))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap()
    }

    /// Wait until no table is still recovering, and return `/health`.
    async fn recovered(&self) -> Value {
        let started = tokio::time::Instant::now();
        loop {
            let health = self.health().await;
            let recovering = health["recovery"]
                .as_object()
                .is_some_and(|tables| tables.values().any(|status| status == "recovering"));
            if !recovering {
                return health;
            }
            assert!(
                started.elapsed() < Duration::from_secs(120),
                "recovery never finished:\n{}",
                self.log_text()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// One statement: the HTTP status and the JSON body.
    async fn sql(&self, sql: &str) -> (u16, Value) {
        let response = self
            .client
            .post(format!("{}/query/sql", self.base))
            .json(&serde_json::json!({ "sql": sql }))
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        (status, response.json().await.unwrap())
    }

    /// The first column of every row, as text.
    async fn column(&self, sql: &str) -> Vec<String> {
        let (status, body) = self.sql(sql).await;
        assert_eq!(status, 200, "{sql}: {body}");
        body["result_table"]["rows"]
            .as_array()
            .unwrap_or(&Vec::new())
            .iter()
            .map(|row| {
                row.as_array()
                    .map_or_else(|| row.to_string(), |cells| cells[0].to_string())
            })
            .collect()
    }

    fn stop(mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn tables(data_dir: &Path) -> PathBuf {
    data_dir.join("tables")
}

// ---------------------------------------------------------------------------
// FLA-240: startup removes what a crashed DROP left, and nothing else
// ---------------------------------------------------------------------------

/// A local table directory with no table in Iceberg is left over from a DROP
/// that crashed between the Iceberg drop and the local delete; startup removes it
/// and keeps the local state of catalog tables.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_deletes_local_table_directories_iceberg_does_not_hold() {
    let warehouse = Warehouse::new().await;
    warehouse.create_table("kept").await;
    let tables = tables(&warehouse.dir);
    std::fs::create_dir_all(tables.join("stray/segment")).unwrap();
    std::fs::write(tables.join("stray/segment/indexes.json"), b"{}").unwrap();
    std::fs::create_dir_all(tables.join("kept")).unwrap();
    std::fs::write(tables.join("kept/keep.txt"), b"kept").unwrap();
    let (_tmp, dir) = warehouse.close();

    let server = Server::start(&dir, &[]).await;
    server.recovered().await;

    assert!(
        !tables.join("stray").exists(),
        "a local directory whose table Iceberg does not hold must be deleted"
    );
    assert!(
        tables.join("kept/keep.txt").exists(),
        "a catalog table keeps its local state"
    );
    server.stop();
}

/// The crash window between the Iceberg drop (the durable step) and the local
/// delete: the table is gone from Iceberg and its local directory is still there.
/// Startup finishes the DROP by deleting the directory.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_deletes_local_state_left_by_a_drop_that_crashed_before_the_local_delete() {
    let warehouse = Warehouse::new().await;
    warehouse.create_table("events").await;
    warehouse.commit("events", 0, 20, &[20]).await;
    let table_dir = tables(&warehouse.dir).join("events");

    // A whole DROP: the table leaves memory and Iceberg, and its directory goes.
    let registries = rust_olap::storage_drop::DropRegistries {
        bitmaps: &rust_olap::bitmap_registry::new_bitmap_registry(),
        pk_index: &rust_olap::upsert::new_pk_index_registry(),
        table_providers: &Default::default(),
        mutable_segments: &Default::default(),
        health: &Default::default(),
    };
    rust_olap::storage_drop::drop_table(
        Arc::clone(&warehouse.catalog),
        warehouse.dir.clone(),
        "events".to_owned(),
        Arc::clone(&warehouse.sink),
        registries,
    )
    .await
    .unwrap();
    // The crash happened before step 3: put the local directory back.
    std::fs::create_dir_all(table_dir.join("segment")).unwrap();
    std::fs::write(table_dir.join("segment/indexes.json"), b"{}").unwrap();
    let (_tmp, dir) = warehouse.close();

    let server = Server::start(&dir, &[]).await;
    server.recovered().await;
    assert!(
        !table_dir.exists(),
        "startup finishes a DROP that crashed before deleting the local directory"
    );
    server.stop();
}

/// A table whose committed input is gone is `Unavailable`: it serves nothing from
/// memory, ingests nothing, its queries are refused with the table and the cause,
/// and its local directory is kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_whose_committed_file_is_gone_is_unavailable_and_keeps_its_local_directory() {
    let warehouse = Warehouse::new().await;
    warehouse.create_upsert_table("events").await;
    warehouse.commit("events", 0, 20, &[20]).await;
    warehouse.delete_committed_file("events").await;
    let table_dir = tables(&warehouse.dir).join("events");
    std::fs::create_dir_all(&table_dir).unwrap();
    std::fs::write(table_dir.join("kept-by-failed-recovery"), b"keep").unwrap();
    let (_tmp, dir) = warehouse.close();

    let server = Server::start(&dir, &[]).await;
    let health = server.recovered().await;
    assert_eq!(health["recovery"]["events"], "unavailable", "{health}");
    assert_eq!(
        health["total_segments"], 0,
        "no unverified segment is installed"
    );
    assert!(
        health["ingestion"]
            .as_object()
            .is_none_or(|tasks| tasks.values().all(|task| task["status"] == "error")),
        "no ingestion consumes for it, and the cause is reported: {health}"
    );
    let (status, body) = server.sql("SELECT * FROM events").await;
    let error = body["error"].as_str().unwrap_or_default().to_owned();
    assert_ne!(status, 200, "{body}");
    assert!(
        error.contains("table 'events' is unavailable")
            && error.contains("could not be rebuilt from Iceberg at startup"),
        "got: {error}"
    );
    assert!(
        table_dir.join("kept-by-failed-recovery").exists(),
        "an Unavailable table's local directory is not swept"
    );
    server.stop();
}

/// A local directory records the Iceberg UUID its index state belongs to. When a
/// dropped table's name is reused, the leftover directory must not be treated as
/// the new generation's state.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_sweeps_a_reused_name_left_by_a_dropped_generation() {
    let warehouse = Warehouse::new().await;
    warehouse.create_table("events").await;
    warehouse
        .sink
        .update_table_config(&warehouse.catalog, "events", |settings| {
            settings.inverted_columns = Some(vec!["id".to_owned()]);
        })
        .await
        .unwrap();
    let parquet = warehouse.dir.parent().unwrap().join("rows.parquet");
    let mut writer = datafusion::parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(&parquet).unwrap(),
        schema(),
        None,
    )
    .unwrap();
    writer.write(&batch(&[1, 2])).unwrap();
    writer.close().unwrap();
    assert_eq!(
        rust_olap::file_load::load_file(
            &warehouse.catalog,
            &warehouse.dir,
            &parquet,
            "events",
            &warehouse.sink,
            &rust_olap::file_load::LoadRegistries::default(),
        )
        .await
        .unwrap(),
        2
    );
    let table_dir = tables(&warehouse.dir).join("events");
    let (segment_id, current_uuid) = {
        let catalog = warehouse.catalog.read().unwrap();
        let table = catalog.get_table("events").unwrap();
        (
            table.segments()[0].id.clone(),
            table.table_uuid().to_owned(),
        )
    };
    let record = rust_olap::index_state::IndexRecord::read(&table_dir.join(&segment_id))
        .unwrap()
        .expect("the inverted index wrote a record");
    assert_eq!(
        record.table_uuid.as_deref(),
        Some(current_uuid.as_str()),
        "the index record names the generation that wrote it"
    );

    // The table is dropped in Iceberg and the name is created again with another
    // UUID while the old generation's local directory is still there.
    let backup = warehouse.dir.parent().unwrap().join("old-generation");
    copy_dir(&table_dir, &backup);
    let registries = rust_olap::storage_drop::DropRegistries {
        bitmaps: &rust_olap::bitmap_registry::new_bitmap_registry(),
        pk_index: &rust_olap::upsert::new_pk_index_registry(),
        table_providers: &Default::default(),
        mutable_segments: &Default::default(),
        health: &Default::default(),
    };
    rust_olap::storage_drop::drop_table(
        Arc::clone(&warehouse.catalog),
        warehouse.dir.clone(),
        "events".to_owned(),
        Arc::clone(&warehouse.sink),
        registries,
    )
    .await
    .unwrap();
    copy_dir(&backup, &table_dir);
    let created = warehouse
        .sink
        .create_iceberg_table(
            "events",
            &schema(),
            &rust_olap::table_settings::TableSettings::default(),
            "replacement-native-uuid",
        )
        .await
        .unwrap();
    assert_ne!(created.metadata().uuid().to_string(), current_uuid);
    let (_tmp, dir) = warehouse.close();

    let server = Server::start(&dir, &[]).await;
    let health = server.recovered().await;
    assert_eq!(health["recovery"]["events"], "ready", "{health}");
    assert_eq!(
        server.column("SELECT COUNT(*) FROM events").await,
        ["0"],
        "startup holds the replacement table, not the dropped generation's rows"
    );
    assert!(
        !table_dir.exists(),
        "index records naming the dropped generation are deleted, not reused"
    );
    server.stop();
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.path().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// A failed or partial Iceberg listing must never authorize a sweep: startup
/// fails and deletes no local state.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_does_not_sweep_when_the_iceberg_listing_fails() {
    let warehouse = Warehouse::new().await;
    warehouse.create_table("events").await;
    let table_dir = tables(&warehouse.dir).join("events");
    std::fs::create_dir_all(table_dir.join("keep")).unwrap();
    std::fs::write(table_dir.join("keep/indexes.json"), b"{}").unwrap();
    // Corrupt every table pointer so the Iceberg listing fails.
    let pointers = warehouse.dir.join("iceberg_catalog").join("tables");
    let mut corrupted = 0;
    for pointer in std::fs::read_dir(&pointers).unwrap() {
        std::fs::write(pointer.unwrap().path(), b"not a catalog pointer").unwrap();
        corrupted += 1;
    }
    assert!(corrupted > 0, "the fixture wrote a table pointer");
    let (_tmp, dir) = warehouse.close();

    let (status, log) = Server::exits(&dir, &[]);
    assert!(!status.success(), "a failed listing fails startup:\n{log}");
    assert!(
        table_dir.join("keep/indexes.json").exists(),
        "a failed listing must not delete local state"
    );
}

/// A table that exists in Iceberg (the listing sees it) but whose definition
/// cannot be loaded keeps its local directory: the sweep is based on the
/// catalog's table listing, not on the set of successfully loaded tables.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_keeps_local_state_of_a_table_whose_definition_fails() {
    let warehouse = Warehouse::new().await;
    warehouse.create_table("events").await;
    let table_dir = tables(&warehouse.dir).join("events");
    std::fs::create_dir_all(&table_dir).unwrap();
    std::fs::write(table_dir.join("keep.txt"), b"keep").unwrap();
    // Corrupt the metadata JSON the table pointer names. The pointer listing still
    // succeeds; only loading this table's definition fails.
    let pointers = warehouse.dir.join("iceberg_catalog").join("tables");
    let pointer = std::fs::read_dir(&pointers)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let record: Value = serde_json::from_slice(&std::fs::read(&pointer).unwrap()).unwrap();
    let metadata_location = record["metadata_location"].as_str().unwrap();
    std::fs::write(metadata_location, b"not table metadata").unwrap();
    let (_tmp, dir) = warehouse.close();

    let server = Server::start(&dir, &[]).await;
    let health = server.recovered().await;
    assert_eq!(health["recovery"]["events"], "unavailable", "{health}");
    assert_eq!(
        health["tables"], 0,
        "a table whose definition fails is not installed"
    );
    assert!(
        table_dir.join("keep.txt").exists(),
        "a table Iceberg lists keeps its local state even when its definition fails"
    );
    server.stop();
}

// ---------------------------------------------------------------------------
// Ingestion at startup, against a real broker
// ---------------------------------------------------------------------------

async fn produce_ids(broker: &redpanda::Broker, topic: &str, partition: i32, ids: &[i64]) {
    let producer = broker.producer();
    for id in ids {
        redpanda::send(&producer, topic, partition, &format!("{{\"id\":{id}}}")).await;
    }
}

async fn wait_for_keys(server: &Server, table: &str, expected: &[&str]) {
    let sql = format!("SELECT id FROM {table} ORDER BY id");
    tokio::time::timeout(Duration::from_secs(90), async {
        loop {
            let (status, body) = server.sql(&sql).await;
            if status == 200 {
                let keys: Vec<String> = body["result_table"]["rows"]
                    .as_array()
                    .map(|rows| {
                        rows.iter()
                            .map(|row| {
                                row.as_array()
                                    .map_or_else(|| row.to_string(), |c| c[0].to_string())
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                if keys == expected {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "'{table}' never showed keys {expected:?}\n{}",
            server.log_text()
        )
    });
}

/// A table whose topic does not exist at start-up is created, reports that it
/// waits, and starts ingesting when the topic appears; partitions added later
/// join without a restart; another table whose topic exists is not held back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tables_start_before_their_topics_and_ingest_when_topics_appear() {
    let broker = redpanda::Broker::start().await;
    broker.create_topic("present", 1).await;
    let warehouse = Warehouse::new().await;
    warehouse
        .create_ingesting_table("events", broker.brokers(), "late-topic")
        .await;
    warehouse
        .create_ingesting_table("mirror", broker.brokers(), "present")
        .await;
    produce_ids(&broker, "present", 0, &[7]).await;
    let (_tmp, dir) = warehouse.close();

    let server = Server::start(&dir, &["--ingestion-metadata-refresh-secs", "1"]).await;
    // The table exists and answers while it waits; the other table is not held back.
    wait_for_keys(&server, "events", &[]).await;
    wait_for_keys(&server, "mirror", &["7"]).await;
    let health = server.health().await;
    let waiting = &health["ingestion"]["events"];
    assert_eq!(waiting["status"], "waiting_for_topic", "{health}");
    assert!(
        waiting["error"]
            .as_str()
            .is_some_and(|error| error.contains("late-topic")),
        "{health}"
    );

    // The topic appears: the table ingests without a restart. FlareDB never created it.
    broker.create_topic("late-topic", 1).await;
    produce_ids(&broker, "late-topic", 0, &[1]).await;
    wait_for_keys(&server, "events", &["1"]).await;
    let health = server.health().await;
    assert!(
        health["ingestion"]["events"].is_null(),
        "the waiting status is cleared once the table has partitions: {health}"
    );

    // Partitions added to the topic later join; a new partition starts at the
    // configured start offset because Iceberg holds nothing for it.
    let admin: rdkafka::admin::AdminClient<rdkafka::client::DefaultClientContext> =
        rdkafka::ClientConfig::new()
            .set("bootstrap.servers", broker.brokers())
            .create()
            .unwrap();
    admin
        .create_partitions(
            &[rdkafka::admin::NewPartitions::new("late-topic", 3)],
            &rdkafka::admin::AdminOptions::new(),
        )
        .await
        .unwrap()[0]
        .as_ref()
        .unwrap();
    produce_ids(&broker, "late-topic", 2, &[2]).await;
    wait_for_keys(&server, "events", &["1", "2"]).await;
    server.stop();
}

/// A table registered by `--load-tables` on an earlier start, whose commits
/// Iceberg holds (the in-memory catalog never heard of it), is rebuilt from
/// Iceberg before anything is served, and its ingestion resumes one past the
/// committed offset: no record is ingested twice and none is skipped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_registered_by_the_config_files_is_rebuilt_and_resumes_after_its_commit() {
    let broker = redpanda::Broker::start().await;
    broker.create_topic("resume", 1).await;
    // Offsets 0 and 1 were ingested and committed before the restart; offset 2 was not.
    produce_ids(&broker, "resume", 0, &[10, 11, 12]).await;
    let warehouse = Warehouse::new().await;
    warehouse
        .create_ingesting_table("events", broker.brokers(), "resume")
        .await;
    warehouse
        .commit_from_topic("events", "resume", 0, 1, &[10, 11])
        .await;
    let configs = warehouse.dir.parent().unwrap().join("configs");
    std::fs::create_dir_all(&configs).unwrap();
    std::fs::write(
        configs.join("events.json"),
        serde_json::to_vec(&serde_json::json!({
            "tableName": "events",
            "schema": [{"name": "id", "type": "Int64", "nullable": true}],
            "ingestionConfig": {
                "topic": "resume",
                "brokers": broker.brokers(),
                "groupId": "e2e-events"
            }
        }))
        .unwrap(),
    )
    .unwrap();
    let (_tmp, dir) = warehouse.close();

    let server = Server::start(&dir, &["--load-tables", configs.to_str().unwrap()]).await;
    wait_for_keys(&server, "events", &["10", "11", "12"]).await;
    // Give a wrong resume point time to show itself as duplicates.
    tokio::time::sleep(Duration::from_secs(1)).await;
    wait_for_keys(&server, "events", &["10", "11", "12"]).await;
    server.stop();
}

/// A watermark committed from another topic cannot set the resume point of a
/// table configured for a different source: that table's ingestion is refused
/// with the cause named, and nothing is consumed from the wrong position.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_committed_watermark_of_another_topic_cannot_set_the_resume_point() {
    let broker = redpanda::Broker::start().await;
    broker.create_topic("configured", 1).await;
    produce_ids(&broker, "configured", 0, &[1, 2, 3]).await;
    let warehouse = Warehouse::new().await;
    warehouse
        .create_ingesting_table("events", broker.brokers(), "configured")
        .await;
    warehouse
        .commit_from_topic("events", "another-topic", 0, 1, &[100, 101])
        .await;
    let (_tmp, dir) = warehouse.close();

    let server = Server::start(&dir, &[]).await;
    server.recovered().await;
    let started = tokio::time::Instant::now();
    while !server
        .log_text()
        .contains("committed watermark topic differs from configured replay source")
    {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the refusal was never reported:\n{}",
            server.log_text()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        server.column("SELECT id FROM events ORDER BY id").await,
        ["100", "101"],
        "nothing was consumed from the configured topic"
    );
    server.stop();
}
