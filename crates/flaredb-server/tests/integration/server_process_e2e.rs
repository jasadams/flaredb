//! FLA-246: the server binary's startup, driven as a process.
//!
//! `recovery.rs`, the table sources and the HTTP API belong to the binary crate,
//! so the only public way to reach them is to run the binary: these tests build a
//! warehouse and a data directory with the library's own calls, start
//! `rust-olap` on it, and look at what a client sees (`/health`, `/query/sql`)
//! and at what is left on disk. No Kafka is involved unless a test says so.
//!
//! A restart is a second process on the same data directory.

use crate::common;
use crate::redpanda;

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use common::{SealSpec, local_warehouse_sink, new_harness_catalog, seal_with};
use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use flaredb_engine::iceberg_sink::IcebergSink;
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
    catalog: Arc<RwLock<flaredb_engine::catalog::Catalog>>,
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
    async fn create_ingesting_table(
        &self,
        table: &str,
        brokers: &str,
        topic: &str,
        max_segment_bytes: Option<u64>,
    ) {
        self.create_ingesting_table_as(table, brokers, topic, max_segment_bytes, true)
            .await;
    }

    /// As [`Self::create_ingesting_table`]; with `upsert` false every record is a row,
    /// so a record ingested twice shows as a duplicate.
    async fn create_ingesting_table_as(
        &self,
        table: &str,
        brokers: &str,
        topic: &str,
        max_segment_bytes: Option<u64>,
        upsert: bool,
    ) {
        let mut ingestion = flaredb_engine::ingestion::config::IngestionConfig::new(
            brokers.to_owned(),
            topic.to_owned(),
            table.to_owned(),
            format!("e2e-{table}"),
        );
        if let Some(bytes) = max_segment_bytes {
            ingestion.max_segment_bytes = bytes;
        }
        self.sink
            .create_table(
                &self.catalog,
                table,
                &schema(),
                flaredb_engine::table_settings::TableSettings {
                    upsert: upsert.then(|| flaredb_engine::upsert::UpsertConfig {
                        mode: flaredb_engine::upsert::UpsertMode::Full,
                        primary_key_columns: vec!["id".to_owned()],
                        comparison_column: None,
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
                flaredb_engine::table_settings::TableSettings::default(),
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
                flaredb_engine::table_settings::TableSettings {
                    upsert: Some(flaredb_engine::upsert::UpsertConfig {
                        mode: flaredb_engine::upsert::UpsertMode::Full,
                        primary_key_columns: vec!["id".to_owned()],
                        comparison_column: None,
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
        self.commit_batch(table, topic, partition, offset, batch(keys))
            .await;
    }

    async fn commit_batch(
        &self,
        table: &str,
        topic: &str,
        partition: i32,
        offset: i64,
        rows: RecordBatch,
    ) {
        self.sink
            .commit_segment(flaredb_engine::iceberg_sink::SegmentCommit {
                table,
                arrow_schema: &rows.schema(),
                batches: std::slice::from_ref(&rows),
                segment_id: &format!("{table}__p{partition}__o{offset}"),
                watermark: &flaredb_engine::iceberg_sink::OffsetWatermark::new(
                    topic,
                    vec![(partition, offset)],
                ),
                schema_id: 0,
                write_config: flaredb_engine::iceberg_sink::SegmentWriteConfig::default(),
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
    child: Option<Child>,
    /// The REPL's terminal, for a server started with [`Server::start_repl`].
    terminal: Option<expectrl::Session>,
    /// Everything the terminal printed so far.
    transcript: String,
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
            .args(if extra.contains(&"--memory-limit") {
                [].as_slice()
            } else {
                ["--memory-limit", "2G"].as_slice()
            })
            // The ingestion pool arithmetic below is exact; the upsert key store's
            // limit is small unless a test is about it.
            .args(if extra.contains(&"--upsert-key-memory") {
                [].as_slice()
            } else {
                ["--upsert-key-memory", "256K"].as_slice()
            })
            .args(extra)
            .env_remove("FLAREDB_MAX_SEGMENT_BYTES")
            .env_remove("FLAREDB_MAX_ROWS_PER_SEGMENT")
            .stdin(Stdio::null())
            .stdout(Stdio::from(file.try_clone().unwrap()))
            .stderr(Stdio::from(file))
            .spawn()
            .expect("run the server binary");
        let mut server = Self {
            child: Some(child),
            terminal: None,
            transcript: String::new(),
            base: format!("http://127.0.0.1:{port}"),
            log,
            client: reqwest::Client::new(),
        };
        let started = tokio::time::Instant::now();
        loop {
            if let Some(status) = server
                .child
                .as_mut()
                .and_then(|child| child.try_wait().unwrap())
            {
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
            .args(if extra.contains(&"--http") {
                [].as_slice()
            } else {
                ["--http", "127.0.0.1:0"].as_slice()
            })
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

    /// Start the server on a terminal, so its REPL runs, and wait for the first
    /// prompt (startup recovery has finished by then). The HTTP listener is up too.
    async fn start_repl(data_dir: &Path, extra: &[&str]) -> Self {
        Self::start_repl_with_env(data_dir, extra, &[]).await
    }

    /// As [`Self::start_repl`], with environment variables set.
    async fn start_repl_with_env(data_dir: &Path, extra: &[&str], env: &[(&str, &str)]) -> Self {
        let port = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.local_addr().unwrap().port()
        };
        let mut command = Command::new(env!("CARGO_BIN_EXE_rust-olap"));
        command
            .arg("--data-dir")
            .arg(data_dir)
            .arg("--http")
            .arg(format!("127.0.0.1:{port}"))
            .args(if extra.contains(&"--memory-limit") {
                [].as_slice()
            } else {
                ["--memory-limit", "2G"].as_slice()
            })
            // The ingestion pool arithmetic below is exact; the upsert key store's
            // limit is small unless a test is about it.
            .args(if extra.contains(&"--upsert-key-memory") {
                [].as_slice()
            } else {
                ["--upsert-key-memory", "256K"].as_slice()
            })
            .args(extra)
            .env_remove("FLAREDB_MAX_SEGMENT_BYTES")
            .env_remove("FLAREDB_MAX_ROWS_PER_SEGMENT")
            .envs(env.iter().copied());
        let mut terminal = expectrl::Session::spawn(command).expect("run the server on a terminal");
        terminal.set_expect_timeout(Some(Duration::from_secs(120)));
        // A wide terminal, so a long path typed at the prompt is not wrapped.
        terminal
            .get_process_mut()
            .set_window_size(1000, 50)
            .expect("size the terminal");
        let mut server = Self {
            child: None,
            terminal: Some(terminal),
            transcript: String::new(),
            base: format!("http://127.0.0.1:{port}"),
            log: PathBuf::new(),
            client: reqwest::Client::new(),
        };
        let _ = server.wait_for_prompt();
        let started = tokio::time::Instant::now();
        while server
            .client
            .get(format!("{}/health", server.base))
            .send()
            .await
            .is_err()
        {
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "the REPL server never answered /health:\n{}",
                server.transcript
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        server
    }

    /// Read the terminal up to the next prompt and return what came before it.
    fn wait_for_prompt(&mut self) -> String {
        let terminal = self.terminal.as_mut().expect("a REPL server");
        let outcome = terminal.expect("sql> ");
        let before = match outcome {
            Ok(found) => String::from_utf8_lossy(found.before()).into_owned(),
            Err(error) => panic!(
                "no prompt ({error}); the terminal showed:\n{}",
                self.transcript
            ),
        };
        self.transcript.push_str(&before);
        before
    }

    /// Type one REPL line and return what it printed.
    fn repl(&mut self, line: &str) -> String {
        self.terminal
            .as_mut()
            .expect("a REPL server")
            .send_line(line)
            .expect("type into the terminal");
        self.wait_for_prompt()
    }

    fn log_text(&self) -> String {
        if self.terminal.is_some() {
            return self.transcript.clone();
        }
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
        self.kill();
    }

    fn kill(&mut self) {
        if let Some(child) = self.child.as_mut() {
            let _ = child.kill();
            let _ = child.wait();
        }
        // Dropping the terminal session kills its process.
        self.terminal = None;
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.kill();
    }
}

const SEGMENT_LIMIT: u64 = 16 * 1024 * 1024;

fn tables(data_dir: &Path) -> PathBuf {
    data_dir.join("tables")
}

// ---------------------------------------------------------------------------
// FLA-240: startup removes what a crashed DROP left, and nothing else
// ---------------------------------------------------------------------------

/// A killed server's temporary query files are removed at the next start. A
/// second server on the same data directory, reached through a link, is refused
/// before it removes anything.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_removes_temporary_query_files_a_killed_server_left() {
    let warehouse = Warehouse::new().await;
    warehouse.create_table("t").await;
    let (tmp, dir) = warehouse.close();
    let query_tmp = dir.join(flaredb_engine::query_tmp::QUERY_TMP_DIR);
    let folders = || -> Vec<PathBuf> {
        let mut found: Vec<PathBuf> = std::fs::read_dir(&query_tmp)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.is_dir())
            .collect();
        found.sort();
        found
    };

    // DataFusion creates its `datafusion-*` working folder at the first spill,
    // so the folders are written here as a spilling server would name them.
    let mut server = Server::start(&dir, &[]).await;
    assert!(folders().is_empty(), "nothing has spilled");
    let killed = query_tmp.join("datafusion-killed");
    std::fs::create_dir(&killed).unwrap();
    std::fs::write(killed.join("spill"), b"left behind").unwrap();
    std::fs::write(query_tmp.join("notes.txt"), b"the user's").unwrap();
    server.kill();
    assert!(killed.join("spill").is_file());

    let server = Server::start(&dir, &[]).await;
    assert!(!killed.exists(), "the killed server's folder is removed");
    let spilling = query_tmp.join("datafusion-running");
    std::fs::create_dir(&spilling).unwrap();
    let running = folders();
    assert!(query_tmp.join("notes.txt").is_file());

    let link = tmp.path().join("linked-data");
    std::os::unix::fs::symlink(&dir, &link).unwrap();
    let (status, log) = Server::exits(&link, &[]);
    assert!(!status.success(), "{log}");
    assert!(log.contains("another FlareDB process"), "{log}");
    assert_eq!(
        folders(),
        running,
        "the running server's folder is untouched"
    );
    server.stop();
}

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
    let registries = flaredb_engine::storage_drop::DropRegistries {
        bitmaps: &flaredb_engine::bitmap_registry::new_bitmap_registry(),
        pk_index: &flaredb_engine::upsert::new_temporary_pk_index_registry().unwrap(),
        table_providers: &Default::default(),
        mutable_segments: &Default::default(),
        health: &Default::default(),
    };
    flaredb_engine::storage_drop::drop_table(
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
    let health = server.health().await;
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
            && error.contains("could not be rebuilt from Iceberg"),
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
        flaredb_engine::file_load::load_file(
            &warehouse.catalog,
            &warehouse.dir,
            &parquet,
            "events",
            &warehouse.sink,
            &flaredb_engine::file_load::LoadRegistries::temporary().expect("temporary key store"),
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
    let record = flaredb_engine::index_state::IndexRecord::read(&table_dir.join(&segment_id))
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
    let registries = flaredb_engine::storage_drop::DropRegistries {
        bitmaps: &flaredb_engine::bitmap_registry::new_bitmap_registry(),
        pk_index: &flaredb_engine::upsert::new_temporary_pk_index_registry().unwrap(),
        table_providers: &Default::default(),
        mutable_segments: &Default::default(),
        health: &Default::default(),
    };
    flaredb_engine::storage_drop::drop_table(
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
            &flaredb_engine::table_settings::TableSettings::default(),
            "replacement-native-uuid",
        )
        .await
        .unwrap();
    assert_ne!(created.metadata().uuid().to_string(), current_uuid);
    let (_tmp, dir) = warehouse.close();

    let server = Server::start(&dir, &[]).await;
    let health = server.health().await;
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
    let health = server.health().await;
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
    let mut last = None;
    let matched = tokio::time::timeout(Duration::from_secs(90), async {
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
            last = Some((status, body));
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .is_ok();
    if !matched {
        panic!(
            "'{table}' never showed keys {expected:?}; last answer: {last:?}\n/health: {}\n{}",
            server.health().await,
            server.log_text()
        );
    }
}

/// Ask `/health` until `reached` accepts it.
async fn wait_for_health(server: &Server, what: &str, reached: impl Fn(&Value) -> bool) -> Value {
    let started = tokio::time::Instant::now();
    loop {
        let health = server.health().await;
        if reached(&health) {
            return health;
        }
        assert!(
            started.elapsed() < Duration::from_secs(90),
            "{what}: {health}\n{}",
            server.log_text()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Whether every partition `/health` should list for `table` is consuming.
fn all_consuming(health: &Value, table: &str, partitions: usize) -> bool {
    (0..partitions).all(|p| health["ingestion"][format!("{table}:p{p}")]["status"] == "consuming")
}

/// FLA-181: every partition is in `/health` once its source starts, before any
/// record arrives for it, with no offset until one has been read. `.stop` and
/// `.drop` take the entries away.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_lists_every_quiet_partition_until_its_table_is_stopped_or_dropped() {
    let broker = redpanda::Broker::start().await;
    broker.create_topic("quiet", 2).await;
    produce_ids(&broker, "quiet", 0, &[1]).await;
    let warehouse = Warehouse::new().await;
    warehouse
        .create_ingesting_table("events", broker.brokers(), "quiet", Some(SEGMENT_LIMIT))
        .await;
    warehouse
        .commit_from_topic("events", "quiet", 0, 0, &[1])
        .await;
    let (_tmp, dir) = warehouse.close();

    let mut server = Server::start_repl(&dir, &[]).await;
    let listed = |health: &Value| all_consuming(health, "events", 2);
    let health = wait_for_health(&server, "both partitions consuming", listed).await;
    for partition in ["events:p0", "events:p1"] {
        assert!(
            health["ingestion"][partition]["latest_offset"].is_null(),
            "nothing has been read since the restart: {health}"
        );
    }
    assert!(health["ingestion"]["events"].is_null(), "{health}");
    assert_eq!(health["status"], "healthy", "{health}");

    produce_ids(&broker, "quiet", 1, &[2]).await;
    let health = wait_for_health(&server, "an offset for partition 1", |health| {
        health["ingestion"]["events:p1"]["latest_offset"] == 0
    })
    .await;
    assert!(
        health["ingestion"]["events:p0"]["latest_offset"].is_null(),
        "{health}"
    );

    let empty = |health: &Value| {
        health["ingestion"]
            .as_object()
            .is_some_and(serde_json::Map::is_empty)
    };
    let output = server.repl(".stop events");
    assert!(!output.contains("Error: "), "{output}");
    let health = server.health().await;
    assert!(empty(&health), "a stopped table has no ingestion: {health}");

    let output = server.repl(".ingest quiet events");
    assert!(!output.contains("Error: "), "{output}");
    wait_for_health(&server, "both partitions after .ingest", listed).await;

    let output = server.repl(".drop events");
    assert!(!output.contains("Error: "), "{output}");
    let health = server.health().await;
    assert!(empty(&health), "a dropped table has no ingestion: {health}");
    server.stop();
}

/// FLA-188, FLA-181: started while the broker is down, the server answers from
/// its saved rows and reports the failure; when the broker is back, every table
/// ingests again without a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tables_ingest_again_when_a_broker_that_was_down_at_startup_returns() {
    let broker = redpanda::Broker::start().await;
    let warehouse = Warehouse::new().await;
    let tables = [("events", 1), ("mirror", 2)];
    for (table, partitions) in tables {
        broker.create_topic(table, partitions).await;
        produce_ids(&broker, table, 0, &[1, 2, 3]).await;
        warehouse
            .create_ingesting_table_as(table, broker.brokers(), table, Some(SEGMENT_LIMIT), false)
            .await;
        warehouse
            .commit_from_topic(table, table, 0, 2, &[1, 2, 3])
            .await;
    }
    broker.stop().await;
    let (_tmp, dir) = warehouse.close();

    let server = Server::start(&dir, &["--ingestion-metadata-refresh-secs", "1"]).await;
    let health = wait_for_health(&server, "both tables reporting the broker", |health| {
        tables
            .iter()
            .all(|(table, _)| health["ingestion"][*table]["status"] == "error")
    })
    .await;
    assert_eq!(health["status"], "degraded", "{health}");
    for (table, _) in tables {
        wait_for_keys(&server, table, &["1", "2", "3"]).await;
    }

    broker.restart().await;
    for (table, _) in tables {
        produce_ids(&broker, table, 0, &[4]).await;
    }
    for (table, _) in tables {
        wait_for_keys(&server, table, &["1", "2", "3", "4"]).await;
    }
    let health = wait_for_health(&server, "a healthy server", |health| {
        health["status"] == "healthy"
            && tables
                .iter()
                .all(|(table, partitions)| all_consuming(health, table, *partitions as usize))
    })
    .await;
    for (table, _) in tables {
        assert!(health["ingestion"][table].is_null(), "{health}");
    }
    server.stop();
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
        .create_ingesting_table(
            "events",
            broker.brokers(),
            "late-topic",
            Some(SEGMENT_LIMIT),
        )
        .await;
    warehouse
        .create_ingesting_table("mirror", broker.brokers(), "present", Some(SEGMENT_LIMIT))
        .await;
    produce_ids(&broker, "present", 0, &[7]).await;
    let (_tmp, dir) = warehouse.close();

    let server = Server::start(&dir, &["--ingestion-metadata-refresh-secs", "1"]).await;
    // The table exists and answers while it waits; the other table is not held back.
    wait_for_keys(&server, "events", &[]).await;
    wait_for_keys(&server, "mirror", &["7"]).await;
    let health = wait_for_health(&server, "events waiting for its topic", |health| {
        health["ingestion"]["events"]["status"] == "waiting_for_topic"
    })
    .await;
    let waiting = &health["ingestion"]["events"];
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
    let health = wait_for_health(&server, "the added partitions consuming", |health| {
        all_consuming(health, "events", 3)
    })
    .await;
    assert!(
        health["ingestion"]["events:p1"]["latest_offset"].is_null(),
        "an added partition is listed before it has a record: {health}"
    );
    server.stop();
}

/// A topic deleted and created again restarts at offset 0. Its records would be
/// saved under offsets the table already holds and be lost without a word, so
/// the table stops streaming and says so, again after `.ingest` and a restart,
/// until it is dropped and created again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_topic_whose_offsets_go_back_stops_the_table_with_an_error() {
    const OLD: [&str; 10] = ["0", "1", "2", "3", "4", "5", "6", "7", "8", "9"];
    let broker = redpanda::Broker::start().await;
    broker.create_topic("moved", 1).await;
    produce_ids(&broker, "moved", 0, &(0..10).collect::<Vec<_>>()).await;

    let tmp = TempDir::new().unwrap();
    let dir = tmp.path().join("data");
    let configs = tmp.path().join("tables");
    std::fs::create_dir_all(&configs).unwrap();
    let config = serde_json::json!({
        "tableName": "t",
        "schema": [{"name": "id", "type": "Int64", "nullable": false}],
        "ingestionConfig": {"topic": "moved", "brokers": broker.brokers()},
    });
    std::fs::write(configs.join("t.json"), config.to_string()).unwrap();
    let args = [
        "--load-tables",
        configs.to_str().unwrap(),
        "--ingestion-metadata-refresh-secs",
        "1",
    ];

    let mut server = Server::start_repl(&dir, &args).await;
    wait_for_keys(&server, "t", &OLD).await;
    server.repl(".flush t");

    // Fewer records than were saved, so that however soon the consumer looks
    // again its position is past the end. A new topic that already reaches the
    // saved position cannot be told apart from the old one.
    broker.recreate_topic("moved", 1).await;
    produce_ids(&broker, "moved", 0, &(100..109).collect::<Vec<_>>()).await;
    wait_for_stop(&server).await;
    let status = server.repl(".status");
    assert!(status.contains("partition 0: offset_went_back"), "{status}");
    assert!(status.contains("records ingested: 10,"), "{status}");
    let described = server.repl(".describe t");
    assert!(described.contains("State:       error"), "{described}");
    assert!(
        described.contains("topic 'moved' partition 0 returned offset"),
        "{described}"
    );
    wait_for_keys(&server, "t", &OLD).await;

    // The whole table has stopped: a partition the topic gains is not read,
    // however many times the brokers are asked about it.
    broker.add_partitions("moved", 2).await;
    produce_ids(&broker, "moved", 1, &(500..505).collect::<Vec<_>>()).await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    wait_for_keys(&server, "t", &OLD).await;
    let health = server.health().await;
    assert!(health["ingestion"]["t:p1"].is_null(), "{health}");

    // Streaming again from the saved position, past the end of a new topic,
    // reaches the same error.
    server.repl(".stop t");
    broker.recreate_topic("moved", 1).await;
    produce_ids(&broker, "moved", 0, &(200..205).collect::<Vec<_>>()).await;
    server.repl(".ingest moved t");
    wait_for_stop(&server).await;
    wait_for_keys(&server, "t", &OLD).await;
    server.stop();

    let mut server = Server::start_repl(&dir, &args).await;
    wait_for_stop(&server).await;
    wait_for_keys(&server, "t", &OLD).await;

    // What the error says to do.
    server.repl(".drop t");
    server.stop();
    let server = Server::start_repl(&dir, &args).await;
    wait_for_keys(&server, "t", &["200", "201", "202", "203", "204"]).await;
    server.stop();
}

/// Wait until partition 0 of table `t` reports that its offsets went back.
async fn wait_for_stop(server: &Server) {
    let started = tokio::time::Instant::now();
    loop {
        let health = server.health().await;
        let entry = &health["ingestion"]["t:p0"];
        if entry["status"] == "offset_went_back" {
            assert_eq!(health["status"], "degraded", "{health}");
            let error = entry["error"].as_str().unwrap_or_default();
            for named in ["table 't'", "topic 'moved'", "partition 0", "after 9,"] {
                assert!(error.contains(named), "{error}");
            }
            return;
        }
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "the table never stopped: {health}\n{}",
            server.log_text()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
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
        .create_ingesting_table("events", broker.brokers(), "resume", Some(SEGMENT_LIMIT))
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
        .create_ingesting_table(
            "events",
            broker.brokers(),
            "configured",
            Some(SEGMENT_LIMIT),
        )
        .await;
    warehouse
        .commit_from_topic("events", "another-topic", 0, 1, &[100, 101])
        .await;
    let (_tmp, dir) = warehouse.close();

    let server = Server::start(&dir, &[]).await;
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

// ---------------------------------------------------------------------------
// Admission to the shared memory pool at start
// ---------------------------------------------------------------------------

// One partition of a table with a 16 MiB segment limit reserves 2 x 16 MiB
// (32 MiB) from the pool the server's `--memory-limit` sizes. The Kafka client's
// buffers are not in the pool. The limits below leave the queries 16 MiB of that
// pool.

async fn health_error(server: &Server, table: &str) -> Option<String> {
    let health = server.health().await;
    health["ingestion"][table]["error"]
        .as_str()
        .map(str::to_owned)
}

async fn wait_for_health_error(server: &Server, table: &str) -> String {
    let started = tokio::time::Instant::now();
    loop {
        if let Some(error) = health_error(server, table).await {
            return error;
        }
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "'{table}' never reported an error: {}\n{}",
            server.health().await,
            server.log_text()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Two tables on one pool: the first reserves its partition's worst case and
/// keeps ingesting, the second is refused with the table, the figure and the pool
/// named, and the first is unaffected.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_that_does_not_fit_the_pool_is_refused_and_does_not_affect_the_first() {
    let broker = redpanda::Broker::start().await;
    for topic in ["first-topic", "second-topic"] {
        broker.create_topic(topic, 1).await;
    }
    let warehouse = Warehouse::new().await;
    warehouse
        .create_ingesting_table(
            "events",
            broker.brokers(),
            "first-topic",
            Some(SEGMENT_LIMIT),
        )
        .await;
    warehouse
        .create_ingesting_table(
            "mirror",
            broker.brokers(),
            "second-topic",
            Some(SEGMENT_LIMIT),
        )
        .await;
    let (_tmp, dir) = warehouse.close();

    // Room for one partition (32.25 MiB), not two (64.5 MiB).
    let server = Server::start(&dir, &["--memory-limit", "48M"]).await;
    let refused_table = {
        let started = tokio::time::Instant::now();
        loop {
            let health = server.health().await;
            let errors: Vec<_> = ["events", "mirror"]
                .into_iter()
                .filter(|table| health["ingestion"][table]["error"].is_string())
                .collect();
            if let Some(table) = errors.first() {
                break (*table).to_owned();
            }
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "neither table was refused: {health}\n{}",
                server.log_text()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let (kept_table, kept_topic) = if refused_table == "events" {
        ("mirror", "second-topic")
    } else {
        ("events", "first-topic")
    };
    let error = health_error(&server, &refused_table).await.unwrap();
    assert!(
        error.contains(&format!("table '{refused_table}'")),
        "{error}"
    );
    assert!(error.contains("cannot reserve"), "{error}");
    assert!(error.contains("pool limit 50331648 bytes"), "{error}");

    // The table that fit is unaffected: it ingests.
    produce_ids(&broker, kept_topic, 0, &[5]).await;
    wait_for_keys(&server, kept_table, &["5"]).await;
    assert!(
        health_error(&server, kept_table).await.is_none(),
        "the first table reports no error"
    );
    server.stop();
}

/// FLA-281: with no broker listening, an upsert table answers from its saved
/// rows while its stream and the ones ahead of it are still connecting.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upsert_table_is_queryable_while_its_stream_is_still_connecting() {
    let warehouse = Warehouse::new().await;
    for table in ["events", "profiles", "sessions"] {
        warehouse
            .create_ingesting_table_as(
                table,
                "127.0.0.1:1",
                "topic",
                Some(SEGMENT_LIMIT),
                table == "profiles",
            )
            .await;
    }
    warehouse
        .commit_from_topic("profiles", "topic", 0, 1, &[1, 2])
        .await;
    warehouse
        .commit_from_topic("profiles", "topic", 0, 2, &[1])
        .await;
    let (_tmp, dir) = warehouse.close();

    let server = Server::start(&dir, &[]).await;
    wait_for_health(&server, "every stream listed", |health| {
        !health["ingestion"]["profiles"].is_null()
    })
    .await;
    assert_eq!(
        server.column("SELECT id FROM profiles ORDER BY id").await,
        ["1", "2"],
        "one row per key"
    );
    let health = server.health().await;
    assert_eq!(
        health["ingestion"]["profiles"]["status"], "connecting",
        "answered before its stream connected: {health}"
    );
    assert_eq!(health["recovery"]["profiles"], "ready", "{health}");
    server.stop();
}

/// A schema ingestion cannot buffer is refused before the table reserves memory
/// or probes its topic; it does not panic the start path or the watcher.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_schema_ingestion_cannot_buffer_is_refused_cleanly() {
    let warehouse = Warehouse::new().await;
    let mut ingestion = flaredb_engine::ingestion::config::IngestionConfig::new(
        "127.0.0.1:1".to_owned(),
        "topic".to_owned(),
        "unsupported".to_owned(),
        "unsupported".to_owned(),
    );
    ingestion.max_segment_bytes = SEGMENT_LIMIT;
    warehouse
        .sink
        .create_table(
            &warehouse.catalog,
            "unsupported",
            &Schema::new(vec![Field::new("payload", DataType::Binary, true)]),
            flaredb_engine::table_settings::TableSettings {
                ingestion: Some(ingestion),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let (_tmp, dir) = warehouse.close();

    let server = Server::start(&dir, &[]).await;
    let started = tokio::time::Instant::now();
    while !server.log_text().contains("cannot be ingested") {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the refusal was never reported:\n{}",
            server.log_text()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let log = server.log_text();
    assert!(log.contains("table 'unsupported'"), "{log}");
    assert!(log.contains("Binary"), "{log}");
    assert!(
        !log.contains("panicked"),
        "the refusal must not panic the start path:\n{log}"
    );
    server.stop();
}

/// A table with the default byte limit reserves a real figure: 2 x 128 MiB plus
/// the queue per partition. The server starts it when the pool holds that, and
/// refuses it, naming the figure, when the pool is smaller.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_with_the_default_byte_limit_reserves_the_default_figure() {
    let broker = redpanda::Broker::start().await;
    broker.create_topic("defaulted", 1).await;
    let warehouse = Warehouse::new().await;
    warehouse
        .create_ingesting_table("defaulted", broker.brokers(), "defaulted", None)
        .await;
    let (_tmp, dir) = warehouse.close();

    // 2 x 128 MiB fits in 300M, not in 200M.
    let fits = Server::start(&dir, &["--memory-limit", "300M"]).await;
    produce_ids(&broker, "defaulted", 0, &[1]).await;
    wait_for_keys(&fits, "defaulted", &["1"]).await;
    assert!(health_error(&fits, "defaulted").await.is_none());
    fits.stop();

    let refused = Server::start(&dir, &["--memory-limit", "200M"]).await;
    let error = wait_for_health_error(&refused, "defaulted").await;
    assert!(error.contains("cannot reserve"), "{error}");
    assert!(error.contains("pool limit 209715200 bytes"), "{error}");
    refused.stop();
}

/// A table whose topic has two partitions needs both partitions' figure at once;
/// when the pool cannot hold it the table is refused with the partition count and
/// the pool named, and no partition ingests.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_multi_partition_table_that_does_not_fit_registers_no_partition() {
    let broker = redpanda::Broker::start().await;
    broker.create_topic("wide", 2).await;
    produce_ids(&broker, "wide", 0, &[1]).await;
    produce_ids(&broker, "wide", 1, &[2]).await;
    let warehouse = Warehouse::new().await;
    warehouse
        .create_ingesting_table("events", broker.brokers(), "wide", Some(SEGMENT_LIMIT))
        .await;
    let (_tmp, dir) = warehouse.close();

    // One partition is 32.25 MiB; two need 64.5 MiB.
    let server = Server::start(&dir, &["--memory-limit", "48M"]).await;
    let error = wait_for_health_error(&server, "events").await;
    assert!(error.contains("2 partition(s)"), "{error}");
    assert!(error.contains("pool limit 50331648 bytes"), "{error}");
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        server.column("SELECT id FROM events ORDER BY id").await,
        Vec::<String>::new(),
        "no partition ingests when the table does not fit"
    );
    server.stop();
}

/// A partition added to a running table grows its reservation by one partition's
/// share; a further partition that does not fit is refused with the count and
/// the pool named, and the table keeps the partitions it had.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adding_a_partition_to_a_running_table_grows_its_reservation() {
    let broker = redpanda::Broker::start().await;
    broker.create_topic("grow", 1).await;
    let warehouse = Warehouse::new().await;
    warehouse
        .create_ingesting_table("events", broker.brokers(), "grow", Some(SEGMENT_LIMIT))
        .await;
    let (_tmp, dir) = warehouse.close();

    // Two partitions fit (64.5 MiB), three do not (96.75 MiB).
    let server = Server::start(
        &dir,
        &[
            "--memory-limit",
            "80M",
            "--ingestion-metadata-refresh-secs",
            "1",
        ],
    )
    .await;
    produce_ids(&broker, "grow", 0, &[1]).await;
    wait_for_keys(&server, "events", &["1"]).await;

    let admin: rdkafka::admin::AdminClient<rdkafka::client::DefaultClientContext> =
        rdkafka::ClientConfig::new()
            .set("bootstrap.servers", broker.brokers())
            .create()
            .unwrap();
    let grow_to = |partitions| {
        let admin = &admin;
        async move {
            admin
                .create_partitions(
                    &[rdkafka::admin::NewPartitions::new("grow", partitions)],
                    &rdkafka::admin::AdminOptions::new(),
                )
                .await
                .unwrap()[0]
                .as_ref()
                .unwrap();
        }
    };
    grow_to(2).await;
    produce_ids(&broker, "grow", 1, &[2]).await;
    wait_for_keys(&server, "events", &["1", "2"]).await;
    assert!(health_error(&server, "events").await.is_none());

    grow_to(3).await;
    let error = wait_for_health_error(&server, "events").await;
    assert!(error.contains("3 partition(s)"), "{error}");
    assert!(error.contains("pool limit 83886080 bytes"), "{error}");
    // The partitions it had are kept.
    produce_ids(&broker, "grow", 0, &[3]).await;
    wait_for_keys(&server, "events", &["1", "2", "3"]).await;
    server.stop();
}

// ---------------------------------------------------------------------------
// Index recovery at startup
// ---------------------------------------------------------------------------

fn range_files(segment_dir: &Path) -> Vec<String> {
    let mut files: Vec<String> = std::fs::read_dir(segment_dir)
        .map(|entries| {
            entries
                .flatten()
                .map(|entry| entry.file_name().to_string_lossy().into_owned())
                .filter(|name| name.starts_with("range_"))
                .collect()
        })
        .unwrap_or_default();
    files.sort();
    files
}

/// A segment whose range index is missing (never built, or its file lost) gets it
/// back at startup, like the other indexes; one that still carries the configured
/// index and its file is left as it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_rebuilds_a_missing_range_index_and_leaves_a_current_one_alone() {
    let warehouse = Warehouse::new().await;
    let columns = vec!["id".to_owned()];
    warehouse
        .sink
        .create_table(
            &warehouse.catalog,
            "events",
            &schema(),
            flaredb_engine::table_settings::TableSettings {
                range_columns: Some(columns.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let with_range = flaredb_engine::ingestion::flush::SealIndexConfig {
        range_index_columns: Some(&columns),
        ..Default::default()
    };
    // Offset 1: sealed without the index the table now configures.
    let cleared = seal_with(
        &warehouse.sink,
        SealSpec::new(&warehouse.dir, "events", schema(), vec![batch(&[1])], 0, 1),
    )
    .await;
    // Offset 2: sealed with it, file present.
    let current = seal_with(
        &warehouse.sink,
        SealSpec::new(&warehouse.dir, "events", schema(), vec![batch(&[2])], 0, 2)
            .indexes(with_range.clone()),
    )
    .await;
    // Offset 3: sealed with it, then its file is lost.
    let lost = seal_with(
        &warehouse.sink,
        SealSpec::new(&warehouse.dir, "events", schema(), vec![batch(&[3])], 0, 3)
            .indexes(with_range),
    )
    .await;
    let segment_dir = |segment: &flaredb_engine::catalog::SegmentMetadata| {
        tables(&warehouse.dir).join("events").join(&segment.id)
    };
    assert!(range_files(&segment_dir(&cleared)).is_empty());
    let current_before = range_files(&segment_dir(&current));
    assert_eq!(current_before.len(), 1);
    for file in range_files(&segment_dir(&lost)) {
        std::fs::remove_file(segment_dir(&lost).join(file)).unwrap();
    }
    assert!(range_files(&segment_dir(&lost)).is_empty());
    let (cleared_dir, current_dir, lost_dir) = (
        segment_dir(&cleared),
        segment_dir(&current),
        segment_dir(&lost),
    );
    let (_tmp, dir) = warehouse.close();

    let server = Server::start(&dir, &[]).await;
    tokio::time::timeout(Duration::from_secs(60), async {
        while range_files(&cleared_dir).is_empty() || range_files(&lost_dir).is_empty() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "the missing range indexes were not rebuilt:\n{}",
            server.log_text()
        )
    });
    assert_eq!(
        range_files(&current_dir),
        current_before,
        "a segment with its configured index is not rebuilt"
    );
    server.stop();
}

// ---------------------------------------------------------------------------
// Restart with committed history against a real broker
// ---------------------------------------------------------------------------

/// The topic the history tests replay: partition 0 holds 26 records (ids by the
/// pattern below), partition 1 holds 8 records of id 200.
async fn seed_history(broker: &redpanda::Broker, topic: &str) {
    broker.create_topic(topic, 2).await;
    let p0: Vec<i64> = (0..26)
        .map(|offset: i64| match offset {
            0..=5 => {
                if offset % 2 == 0 {
                    30
                } else {
                    20
                }
            }
            6..=10 => {
                if offset % 2 == 0 {
                    10
                } else {
                    20
                }
            }
            11..=20 => 20,
            _ => {
                if offset % 2 == 0 {
                    40
                } else {
                    10
                }
            }
        })
        .collect();
    produce_ids(broker, topic, 0, &p0).await;
    produce_ids(broker, topic, 1, &[200; 8]).await;
}

/// A restart rebuilds each table from Iceberg before it serves: later commits
/// supersede earlier ones for a key, and each table resumes at its own committed
/// offsets, so one table replays offsets 4..25 while the other, committed up to
/// 25, replays nothing and never shows a key it does not hold.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_serves_commit_order_winners_and_each_table_replays_from_its_own_offsets() {
    let broker = redpanda::Broker::start().await;
    seed_history(&broker, "history").await;
    let warehouse = Warehouse::new().await;
    for table in ["events", "mirror"] {
        warehouse
            .create_ingesting_table(table, broker.brokers(), "history", Some(SEGMENT_LIMIT / 4))
            .await;
    }
    warehouse
        .commit_from_topic("events", "history", 0, 10, &[20, 10])
        .await;
    warehouse
        .commit_from_topic("events", "history", 1, 7, &[200])
        .await;
    // A later commit supersedes committed key 10.
    warehouse
        .commit_from_topic("events", "history", 0, 25, &[40, 10])
        .await;
    warehouse
        .commit_from_topic("mirror", "history", 0, 3, &[30, 20])
        .await;
    warehouse
        .commit_from_topic("mirror", "history", 1, 7, &[200])
        .await;
    let (_tmp, dir) = warehouse.close();

    let server = Server::start(&dir, &[]).await;
    let health = server.health().await;
    for table in ["events", "mirror"] {
        assert_eq!(health["recovery"][table], "ready", "{health}");
    }
    // `events` serves one winner per key before anything replays.
    assert_eq!(
        server.column("SELECT id FROM events ORDER BY id").await,
        ["10", "20", "40", "200"]
    );
    // `mirror` replays its own offsets 4..25 and ends with every key once.
    wait_for_keys(&server, "mirror", &["10", "20", "30", "40", "200"]).await;
    // `events` resumed at 26 and 8: the replay never reached it.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        server.column("SELECT id FROM events ORDER BY id").await,
        ["10", "20", "40", "200"],
        "a table resumes at its own committed offsets"
    );
    // New records after the restart are ingested into the right table positions.
    produce_ids(&broker, "history", 0, &[50]).await;
    wait_for_keys(&server, "events", &["10", "20", "40", "50", "200"]).await;
    server.stop();
}

/// Offsets of different partitions are incomparable: a key committed on two
/// partitions has one winner, the later commit, and each partition resumes after
/// its own commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_key_committed_on_two_partitions_has_one_winner_in_commit_order() {
    let broker = redpanda::Broker::start().await;
    seed_history(&broker, "history").await;
    let warehouse = Warehouse::new().await;
    warehouse
        .create_ingesting_table(
            "events",
            broker.brokers(),
            "history",
            Some(SEGMENT_LIMIT / 4),
        )
        .await;
    warehouse
        .commit_from_topic("events", "history", 0, 25, &[20])
        .await;
    warehouse
        .commit_from_topic("events", "history", 1, 7, &[20])
        .await;
    let (_tmp, dir) = warehouse.close();

    let server = Server::start(&dir, &[]).await;
    assert_eq!(
        server.column("SELECT id FROM events ORDER BY id").await,
        ["20"],
        "the provider exposes exactly one physical winner per key"
    );
    // Resume points are 26 and 8: a record produced now is the next one read.
    produce_ids(&broker, "history", 1, &[300]).await;
    wait_for_keys(&server, "events", &["20", "300"]).await;
    server.stop();
}

/// Tables registered by config files, none of them staged before startup, all
/// start together on one shared pool: every table ingests its topic.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tables_registered_by_config_files_start_together_and_ingest() {
    let broker = redpanda::Broker::start().await;
    broker.create_topic("fresh", 2).await;
    let warehouse = Warehouse::new().await;
    let configs = warehouse.dir.parent().unwrap().join("configs");
    std::fs::create_dir_all(&configs).unwrap();
    for name in ["events", "profiles", "sessions"] {
        std::fs::write(
            configs.join(format!("{name}.json")),
            serde_json::to_vec(&serde_json::json!({
                "tableName": name,
                "schema": [{"name": "id", "type": "Int64", "nullable": false}],
                "ingestionConfig": {
                    "topic": "fresh",
                    "brokers": broker.brokers(),
                    "groupId": format!("fresh-{name}")
                }
            }))
            .unwrap(),
        )
        .unwrap();
    }
    let (_tmp, dir) = warehouse.close();

    let server = Server::start(&dir, &["--load-tables", configs.to_str().unwrap()]).await;
    let health = server.health().await;
    for name in ["events", "profiles", "sessions"] {
        assert_eq!(health["recovery"][name], "ready", "{health}");
    }
    produce_ids(&broker, "fresh", 0, &[1]).await;
    produce_ids(&broker, "fresh", 1, &[2]).await;
    for name in ["events", "profiles", "sessions"] {
        wait_for_keys(&server, name, &["1", "2"]).await;
    }
    server.stop();
}

// ---------------------------------------------------------------------------
// The REPL: `.drop`, `.stop` and `.ingest`, typed into the real terminal
// ---------------------------------------------------------------------------

/// A table config file as `.table` and `--load-tables` read it.
fn write_table_config(path: &Path, table: &str, brokers: &str, topic: &str, group: &str) {
    std::fs::write(
        path,
        serde_json::to_vec(&serde_json::json!({
            "tableName": table,
            "schema": [{"name": "id", "type": "Int64", "nullable": true}],
            "ingestionConfig": {
                "topic": topic,
                "brokers": brokers,
                "groupId": group,
                "maxSegmentBytes": SEGMENT_LIMIT
            }
        }))
        .unwrap(),
    )
    .unwrap();
}

async fn wait_for_ingestion_status(server: &Server, table: &str, status: &str) -> Value {
    let started = tokio::time::Instant::now();
    loop {
        let health = server.health().await;
        if health["ingestion"][table]["status"] == status {
            return health;
        }
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "'{table}' never reached status {status}: {health}\n{}",
            server.log_text()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A table whose committed state could not be rebuilt stays refused at the REPL:
/// marking tables ready does not clear it, ingestion recovery starts nothing for
/// it, and a command to start its ingestion fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_repl_keeps_an_unavailable_table_refused() {
    let warehouse = Warehouse::new().await;
    warehouse
        .create_ingesting_table("events", "127.0.0.1:1", "topic", Some(SEGMENT_LIMIT))
        .await;
    warehouse
        .commit_from_topic("events", "topic", 0, 20, &[20])
        .await;
    warehouse.delete_committed_file("events").await;
    let (_tmp, dir) = warehouse.close();

    let mut server = Server::start_repl(&dir, &[]).await;
    let health = server.health().await;
    assert_eq!(
        health["recovery"]["events"], "unavailable",
        "marking the REPL's tables ready does not clear it: {health}"
    );
    assert!(
        health["ingestion"]
            .as_object()
            .is_none_or(|tasks| tasks.values().all(|task| task["status"] == "error")),
        "ingestion recovery started nothing for it: {health}"
    );
    let output = server.repl(".ingest topic events --brokers 127.0.0.1:1");
    assert!(output.contains("unavailable"), "{output}");
    let health = server.health().await;
    assert_eq!(health["recovery"]["events"], "unavailable", "{health}");
    assert!(
        health["ingestion"]
            .as_object()
            .is_none_or(|tasks| tasks.values().all(|task| task["status"] == "error")),
        "{health}"
    );
    server.stop();
}

/// Dropping an Unavailable table forgets the mark: the name can be created again,
/// queried, and have ingestion started, without a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_unavailable_table_can_be_created_again() {
    let warehouse = Warehouse::new().await;
    warehouse
        .create_ingesting_table("events", "127.0.0.1:1", "topic", Some(SEGMENT_LIMIT))
        .await;
    warehouse
        .commit_from_topic("events", "topic", 0, 20, &[20])
        .await;
    warehouse.delete_committed_file("events").await;
    let config = warehouse.dir.parent().unwrap().join("recreated.json");
    write_table_config(&config, "events", "127.0.0.1:1", "topic", "recreated");
    let (_tmp, dir) = warehouse.close();

    let mut server = Server::start_repl(&dir, &["--ingestion-metadata-refresh-secs", "3600"]).await;
    assert_eq!(server.health().await["recovery"]["events"], "unavailable");
    let output = server.repl(".drop events");
    assert!(!output.contains("Error: "), "{output}");
    assert!(server.health().await["recovery"]["events"].is_null());

    let output = server.repl(&format!(".table {}", config.display()));
    assert!(!output.contains("Error: "), "{output}");
    assert_eq!(
        server.column("SELECT COUNT(*) FROM events").await,
        ["0"],
        "the recreated table is queryable"
    );
    // The brokers are unreachable, which the table's source reports; the recreated
    // table is not refused as unavailable.
    let health = wait_for_ingestion_status(&server, "events", "error").await;
    let error = health["ingestion"]["events"]["error"]
        .as_str()
        .unwrap_or_default();
    assert!(!error.contains("unavailable"), "{error}");
    server.stop();
}

/// A DROP while ingestion is running stops it first and releases the table's
/// registrations: the table is gone from queries, and a table of the same name
/// and topic can be created and ingests again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_drop_while_ingestion_is_running_stops_it_and_releases_its_registrations() {
    let broker = redpanda::Broker::start().await;
    broker.create_topic("dropping", 1).await;
    produce_ids(&broker, "dropping", 0, &[1, 2, 3]).await;
    let warehouse = Warehouse::new().await;
    warehouse
        .create_ingesting_table("events", broker.brokers(), "dropping", Some(SEGMENT_LIMIT))
        .await;
    let config = warehouse.dir.parent().unwrap().join("again.json");
    write_table_config(&config, "events", broker.brokers(), "dropping", "again");
    let (_tmp, dir) = warehouse.close();

    let mut server = Server::start_repl(&dir, &[]).await;
    wait_for_keys(&server, "events", &["1", "2", "3"]).await;
    let output = server.repl(".drop events");
    assert!(!output.contains("Error: "), "{output}");
    let (status, _) = server.sql("SELECT * FROM events").await;
    assert_ne!(status, 200, "the dropped table is not queryable");
    let health = server.health().await;
    assert!(
        health["ingestion"]["events"].is_null() && health["tables"] == 0,
        "its ingestion and registrations are gone: {health}"
    );

    // The name, topic and group can be used again without a restart. The new table
    // has no commits, so it reads the topic from the start.
    let output = server.repl(&format!(".table {}", config.display()));
    assert!(!output.contains("Error: "), "{output}");
    produce_ids(&broker, "dropping", 0, &[4]).await;
    wait_for_keys(&server, "events", &["1", "2", "3", "4"]).await;
    server.stop();
}

/// A refused Iceberg drop (the catalog's pointer directory is read-only) changes
/// nothing: the table is still there and its ingestion restarts at the committed
/// offset plus one, so no record is repeated and none is skipped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_drop_restarts_ingestion_at_the_committed_offset_without_duplicates() {
    use std::os::unix::fs::PermissionsExt;

    let broker = redpanda::Broker::start().await;
    broker.create_topic("refused", 1).await;
    produce_ids(&broker, "refused", 0, &[1, 2, 3]).await;
    let warehouse = Warehouse::new().await;
    warehouse
        .create_ingesting_table_as(
            "events",
            broker.brokers(),
            "refused",
            Some(SEGMENT_LIMIT),
            false,
        )
        .await;
    let pointers = warehouse.dir.join("iceberg_catalog").join("tables");
    let (_tmp, dir) = warehouse.close();

    let mut server = Server::start_repl(&dir, &[]).await;
    wait_for_keys(&server, "events", &["1", "2", "3"]).await;
    let output = server.repl(".flush events");
    assert!(!output.contains("Error: "), "{output}");

    struct Writable(PathBuf);
    impl Drop for Writable {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
        }
    }
    let _restore = Writable(pointers.clone());
    std::fs::set_permissions(&pointers, std::fs::Permissions::from_mode(0o555)).unwrap();
    let output = server.repl(".drop events");
    std::fs::set_permissions(&pointers, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert!(output.contains("DROP not published"), "{output}");

    assert_eq!(
        server.column("SELECT id FROM events ORDER BY id").await,
        ["1", "2", "3"],
        "the table is unchanged"
    );
    produce_ids(&broker, "refused", 0, &[4, 5]).await;
    wait_for_keys(&server, "events", &["1", "2", "3", "4", "5"]).await;
    server.stop();
}

/// `.stop` gives the table's reservation back: a table the pool had refused at
/// start can be started with `.ingest`, without a restart, once the first stops.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stopping_a_table_returns_its_reservation_so_a_refused_table_starts() {
    let broker = redpanda::Broker::start().await;
    for topic in ["first-topic", "second-topic"] {
        broker.create_topic(topic, 1).await;
    }
    let warehouse = Warehouse::new().await;
    warehouse
        .create_ingesting_table(
            "events",
            broker.brokers(),
            "first-topic",
            Some(SEGMENT_LIMIT),
        )
        .await;
    warehouse
        .create_ingesting_table(
            "mirror",
            broker.brokers(),
            "second-topic",
            Some(SEGMENT_LIMIT),
        )
        .await;
    let (_tmp, dir) = warehouse.close();

    // Room for one partition (32 MiB), not two.
    let mut server = Server::start_repl_with_env(
        &dir,
        &[
            "--memory-limit",
            "48M",
            "--ingestion-metadata-refresh-secs",
            "1",
        ],
        // `.ingest` resumes from the table's stored settings, so the 16 MiB
        // segment limit needs no environment variable.
        &[],
    )
    .await;
    let health = server.health().await;
    let (kept, refused, refused_topic) = if health["ingestion"]["events"]["error"].is_string() {
        ("mirror", "events", "first-topic")
    } else {
        ("events", "mirror", "second-topic")
    };
    let error = wait_for_health_error(&server, refused).await;
    assert!(error.contains("cannot reserve"), "{error}");

    let output = server.repl(&format!(".stop {kept}"));
    assert!(!output.contains("Error: "), "{output}");
    let output = server.repl(&format!(
        ".ingest {refused_topic} {refused} --brokers {}",
        broker.brokers()
    ));
    assert!(!output.contains("Error: "), "{output}");
    produce_ids(&broker, refused_topic, 0, &[9]).await;
    wait_for_keys(&server, refused, &["9"]).await;
    assert!(health_error(&server, refused).await.is_none());
    let health = server.health().await;
    assert_eq!(
        health["recovery"][refused], "ready",
        "the failed start is no longer reported: {health}"
    );
    server.stop();
}

/// `.stop` keeps the table's ingestion settings and a restart leaves it stopped;
/// `.ingest` resumes from the stored settings (the brokers here are the stored
/// ones, not a default) and changes only what it is given.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_keeps_the_table_settings_across_a_restart_and_ingest_resumes_from_them() {
    let broker = redpanda::Broker::start().await;
    broker.create_topic("kept-topic", 1).await;
    let warehouse = Warehouse::new().await;
    warehouse
        .create_ingesting_table(
            "events",
            broker.brokers(),
            "kept-topic",
            Some(SEGMENT_LIMIT),
        )
        .await;
    let (_tmp, dir) = warehouse.close();

    let mut server = Server::start_repl(&dir, &[]).await;
    produce_ids(&broker, "kept-topic", 0, &[1]).await;
    wait_for_keys(&server, "events", &["1"]).await;
    let output = server.repl(".stop events");
    assert!(!output.contains("Error: "), "{output}");
    server.stop();

    // A restart does not start a stopped table, even with records waiting.
    produce_ids(&broker, "kept-topic", 0, &[2]).await;
    let mut server = Server::start_repl(&dir, &[]).await;
    let status = server.repl(".status");
    assert!(status.contains("No active ingestion tasks"), "{status}");
    assert_eq!(
        server.column("SELECT id FROM events ORDER BY id").await,
        ["1"]
    );

    // No --brokers: the stored brokers, group and segment limit are kept.
    let output = server.repl(".ingest kept-topic events --read-ahead 1M");
    assert!(!output.contains("Error: "), "{output}");
    wait_for_keys(&server, "events", &["1", "2"]).await;
    let output = server.repl(".stop events");
    assert!(!output.contains("Error: "), "{output}");
    let output = server.repl(".ingest kept-topic events --read-ahead default");
    assert!(!output.contains("Error: "), "{output}");
    produce_ids(&broker, "kept-topic", 0, &[3]).await;
    wait_for_keys(&server, "events", &["1", "2", "3"]).await;
    server.stop();
}

/// Stopping a table whose source never activated (its topic does not exist)
/// returns instead of waiting for a task that was never started.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stopping_a_table_waiting_for_its_topic_does_not_hang() {
    let broker = redpanda::Broker::start().await;
    let warehouse = Warehouse::new().await;
    warehouse
        .create_ingesting_table(
            "events",
            broker.brokers(),
            "never-created",
            Some(SEGMENT_LIMIT),
        )
        .await;
    let (_tmp, dir) = warehouse.close();

    let mut server = Server::start_repl(&dir, &[]).await;
    wait_for_ingestion_status(&server, "events", "waiting_for_topic").await;
    let output = server.repl(".stop events");
    assert!(!output.contains("Error: "), "{output}");
    server.stop();
}

/// `.ingest` into a pool too small for one partition, or for a schema ingestion
/// cannot buffer, is refused with the table and the cause named, and changes
/// nothing: the table still answers and nothing consumes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ingest_refusals_name_the_cause_and_change_nothing() {
    let broker = redpanda::Broker::start().await;
    broker.create_topic("refusal", 1).await;
    let warehouse = Warehouse::new().await;
    warehouse.create_table("events").await;
    warehouse
        .sink
        .create_table(
            &warehouse.catalog,
            "unsupported",
            &Schema::new(vec![Field::new("id", DataType::Binary, true)]),
            flaredb_engine::table_settings::TableSettings::default(),
        )
        .await
        .unwrap();
    let (_tmp, dir) = warehouse.close();

    // A pool smaller than one partition's worst case.
    let mut server = Server::start_repl(&dir, &["--memory-limit", "1M"]).await;
    let output = server.repl(&format!(
        ".ingest refusal events --brokers {}",
        broker.brokers()
    ));
    assert!(output.contains("cannot reserve"), "{output}");
    assert!(output.contains("table 'events'"), "{output}");
    assert!(output.contains("pool limit 1048576 bytes"), "{output}");
    assert_eq!(server.column("SELECT COUNT(*) FROM events").await, ["0"]);
    let output = server.repl(&format!(
        ".ingest refusal unsupported --brokers {}",
        broker.brokers()
    ));
    assert!(output.contains("unsupported"), "{output}");
    let health = server.health().await;
    assert!(
        health["ingestion"]
            .as_object()
            .is_none_or(|tasks| tasks.values().all(|task| task["status"] == "error")),
        "nothing consumes after a refusal: {health}"
    );
    server.stop();
}

/// `.stop` of every table destroys the pool, leaves the published data serving,
/// and `.ingest` afterwards starts again at the committed offsets: the next
/// record is consumed exactly once and a stop commits it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_and_ingest_again_resume_at_the_committed_offsets() {
    let broker = redpanda::Broker::start().await;
    seed_history(&broker, "history").await;
    let warehouse = Warehouse::new().await;
    for table in ["events", "mirror"] {
        warehouse
            .create_ingesting_table(table, broker.brokers(), "history", Some(SEGMENT_LIMIT / 4))
            .await;
    }
    warehouse
        .commit_from_topic("events", "history", 0, 10, &[20, 10])
        .await;
    warehouse
        .commit_from_topic("events", "history", 1, 7, &[200])
        .await;
    warehouse
        .commit_from_topic("events", "history", 0, 25, &[40, 10])
        .await;
    warehouse
        .commit_from_topic("mirror", "history", 0, 3, &[30, 20])
        .await;
    warehouse
        .commit_from_topic("mirror", "history", 1, 7, &[200])
        .await;
    let (_tmp, dir) = warehouse.close();

    let mut server = Server::start_repl(&dir, &[]).await;
    wait_for_keys(&server, "mirror", &["10", "20", "30", "40", "200"]).await;
    for table in ["events", "mirror"] {
        let output = server.repl(&format!(".stop {table}"));
        assert!(!output.contains("Error: "), "{output}");
    }
    // Nothing consumes now: a record produced to the topic reaches neither table.
    produce_ids(&broker, "history", 1, &[77]).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        server.column("SELECT id FROM events ORDER BY id").await,
        ["10", "20", "40", "200"],
        "the published data keeps serving, and nothing consumes"
    );
    assert_eq!(
        server.column("SELECT id FROM mirror ORDER BY id").await,
        ["10", "20", "30", "40", "200"]
    );

    let output = server.repl(&format!(
        ".ingest history events --brokers {}",
        broker.brokers()
    ));
    assert!(!output.contains("Error: "), "{output}");
    produce_ids(&broker, "history", 0, &[50]).await;
    // Resuming at (0, 26) and (1, 8), it takes the record that arrived while it was
    // stopped as well as the new one, each once.
    wait_for_keys(&server, "events", &["10", "20", "40", "50", "77", "200"]).await;
    let output = server.repl(".stop events");
    assert!(!output.contains("Error: "), "{output}");
    // The stop sealed the record: it is the next committed offset.
    server.stop();
    let sink = local_warehouse_sink(&dir).await;
    let watermark = sink.committed_watermark("events").await.unwrap().unwrap();
    assert_eq!(watermark.offset(0), Some(26));
    assert_eq!(watermark.offset(1), Some(8));
}

/// FLA-260: nothing is reserved for upsert tables, so a memory limit far below
/// the default key-store limit starts and answers a query. 192M is what a
/// 256 MB container gets (75%).
#[test]
fn a_small_memory_limit_starts_without_an_upsert_table_and_answers_a_query() {
    let tmp = TempDir::new().unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_rust-olap"));
    command
        .current_dir(tmp.path())
        .args(["--memory-limit", "192M"])
        .env_remove("RUST_LOG")
        .env_remove("FLAREDB_DEFAULT_HTTP")
        .env_remove("FLAREDB_UPSERT_KEY_MEMORY")
        .env_remove("FLAREDB_COLUMN_CACHE_SIZE")
        .env("NO_COLOR", "1");
    let mut terminal = expectrl::Session::spawn(command).expect("run the server on a terminal");
    terminal.set_expect_timeout(Some(Duration::from_secs(120)));
    terminal.expect("sql> ").expect("a prompt");
    terminal.send_line("SELECT 41 + 1 AS answer;").unwrap();
    let answer = terminal.expect("sql> ").expect("the next prompt");
    let answer = String::from_utf8_lossy(answer.before()).into_owned();
    assert!(answer.contains("| 42 "), "{answer}");
}

/// An explicit `--upsert-key-memory` above `--memory-limit` is refused.
#[test]
fn startup_refuses_an_upsert_key_memory_above_the_memory_limit() {
    let dir = tempfile::tempdir().unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_rust-olap"))
        .arg("--data-dir")
        .arg(dir.path())
        .args(["--memory-limit", "200M", "--upsert-key-memory", "300M"])
        .stdin(Stdio::null())
        .output()
        .expect("run the server binary");
    assert!(!output.status.success(), "startup must refuse");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("--upsert-key-memory must not exceed"),
        "{stderr}"
    );
}

/// FLA-257: with no arguments and no memory settings the binary sizes its own
/// memory, logs the split and answers a query at its prompt.
#[test]
fn starting_with_no_arguments_sizes_memory_and_answers_a_query() {
    let tmp = TempDir::new().unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_rust-olap"));
    command
        .current_dir(tmp.path())
        .env_remove("RUST_LOG")
        .env_remove("FLAREDB_DEFAULT_HTTP")
        .env_remove("FLAREDB_MEMORY_LIMIT")
        .env_remove("FLAREDB_UPSERT_KEY_MEMORY")
        .env_remove("FLAREDB_COLUMN_CACHE_SIZE")
        .env("NO_COLOR", "1");
    let mut terminal = expectrl::Session::spawn(command).expect("run the server on a terminal");
    terminal.set_expect_timeout(Some(Duration::from_secs(120)));

    let startup = terminal.expect("sql> ").expect("a prompt");
    let startup = String::from_utf8_lossy(startup.before()).into_owned();
    let split = startup
        .lines()
        .find(|line| line.contains("Shared memory pool sized"))
        .unwrap_or_else(|| panic!("no memory split was logged:\n{startup}"));
    let field = |name: &str| -> usize {
        split
            .split_whitespace()
            .find_map(|word| word.strip_prefix(name)?.strip_prefix('='))
            .and_then(|value| value.parse().ok())
            .unwrap_or_else(|| panic!("no {name} in: {split}"))
    };
    let limit = field("memory_limit_bytes");
    assert_eq!(field("column_cache_bytes"), limit / 5);
    assert_eq!(
        field("upsert_key_bytes"),
        flaredb_engine::upsert::key_store::default_budget_bytes(limit)
    );

    terminal.send_line("SELECT 41 + 1 AS answer;").unwrap();
    let answer = terminal.expect("sql> ").expect("the next prompt");
    let answer = String::from_utf8_lossy(answer.before()).into_owned();
    assert!(answer.contains("| 42 "), "{answer}");
    terminal.send_line(".quit").unwrap();
    terminal.expect(expectrl::Eof).expect("the server exits");
}

/// FLA-257: the container's start: no arguments, no terminal, the listener from
/// `FLAREDB_DEFAULT_HTTP`.
#[tokio::test]
async fn starting_with_no_arguments_and_no_terminal_serves_the_default_http() {
    let tmp = TempDir::new().unwrap();
    let port = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    };
    let child = Command::new(env!("CARGO_BIN_EXE_rust-olap"))
        .current_dir(tmp.path())
        .env("FLAREDB_DEFAULT_HTTP", format!("127.0.0.1:{port}"))
        .env_remove("FLAREDB_MEMORY_LIMIT")
        .env_remove("FLAREDB_UPSERT_KEY_MEMORY")
        .env_remove("FLAREDB_COLUMN_CACHE_SIZE")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("run the server binary");
    let mut server = Server {
        child: Some(child),
        terminal: None,
        transcript: String::new(),
        base: format!("http://127.0.0.1:{port}"),
        log: PathBuf::new(),
        client: reqwest::Client::new(),
    };
    let started = tokio::time::Instant::now();
    let response = loop {
        let request = server
            .client
            .post(format!("{}/query/sql", server.base))
            .json(&serde_json::json!({ "sql": "SELECT 41 + 1 AS answer" }));
        if let Ok(response) = request.send().await {
            break response;
        }
        assert!(
            server.child.as_mut().unwrap().try_wait().unwrap().is_none(),
            "the server exited early"
        );
        assert!(
            started.elapsed() < Duration::from_secs(120),
            "the server never answered"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["result_table"]["rows"][0][0], 42, "{body}");
}

/// FLA-257: a taken address stops the start and is named.
#[test]
fn a_taken_listener_address_stops_the_start() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = taken.local_addr().unwrap().to_string();
    for (flag, name) in [("--http", "HTTP"), ("--flight", "Flight SQL")] {
        let tmp = TempDir::new().unwrap();
        let (status, log) = Server::exits(&tmp.path().join("data"), &[flag, &address]);
        assert!(!status.success(), "{log}");
        assert!(
            log.contains(&format!("failed to bind {name} server to {address}")),
            "{log}"
        );
    }
}

/// FLA-257: `docker stop` and Kubernetes send SIGTERM; the server shuts down
/// as it does on Ctrl+C.
#[tokio::test]
async fn sigterm_shuts_the_server_down_cleanly() {
    let tmp = TempDir::new().unwrap();
    let mut server = Server::start(&tmp.path().join("data"), &[]).await;
    let child = server.child.as_mut().unwrap();
    let sent = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(sent.success());
    let started = std::time::Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the server did not stop"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let log = server.log_text();
    assert!(status.success(), "{status}: {log}");
    assert!(log.contains("Shutting down..."), "{log}");
}

/// FLA-257: an empty Flight token stops the start instead of leaving a process
/// with no Flight listener.
#[test]
fn an_empty_flight_token_stops_the_start() {
    let tmp = TempDir::new().unwrap();
    let (status, log) = Server::exits(
        &tmp.path().join("data"),
        &["--flight", "127.0.0.1:0", "--flight-token", ""],
    );
    assert!(!status.success(), "{log}");
    assert!(log.contains("--flight-token must not be empty"), "{log}");
}

// ---------------------------------------------------------------------------
// FLA-256: a failed `.stop` keeps every committed key
// ---------------------------------------------------------------------------

/// An upsert table `events (id, v)` ingesting `valued`, with 1=1, 2=2 and 3=3
/// committed, and a server on which 1=10, 2=20 and 4=4 are in memory only.
async fn server_with_unsealed_updates(broker: &redpanda::Broker) -> (TempDir, PathBuf, Server) {
    server_with_unsealed_updates_of(broker, None, |_| {}).await
}

/// As [`server_with_unsealed_updates`], with inverted columns configured and the
/// data directory prepared before the server starts.
async fn server_with_unsealed_updates_of(
    broker: &redpanda::Broker,
    inverted_columns: Option<Vec<String>>,
    prepare: impl FnOnce(&Path),
) -> (TempDir, PathBuf, Server) {
    broker.create_topic("valued", 1).await;
    let producer = broker.producer();
    for row in [(1, 1), (2, 2), (3, 3)] {
        produce_valued(&producer, row).await;
    }
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ]));
    let warehouse = Warehouse::new().await;
    let ingestion = flaredb_engine::ingestion::config::IngestionConfig::new(
        broker.brokers().to_owned(),
        "valued".to_owned(),
        "events".to_owned(),
        "e2e-events".to_owned(),
    );
    warehouse
        .sink
        .create_table(
            &warehouse.catalog,
            "events",
            &schema,
            flaredb_engine::table_settings::TableSettings {
                upsert: Some(flaredb_engine::upsert::UpsertConfig {
                    mode: flaredb_engine::upsert::UpsertMode::Full,
                    primary_key_columns: vec!["id".to_owned()],
                    comparison_column: None,
                }),
                ingestion: Some(ingestion),
                inverted_columns,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let committed = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(Int64Array::from(vec![1, 2, 3])),
        ],
    )
    .unwrap();
    warehouse
        .commit_batch("events", "valued", 0, 2, committed)
        .await;
    let (tmp, dir) = warehouse.close();
    prepare(&dir);
    let server = Server::start_repl(&dir, &[]).await;
    for row in [(1, 10), (2, 20), (4, 4)] {
        produce_valued(&producer, row).await;
    }
    wait_for_rows(&server, UPDATED_ROWS).await;
    (tmp, dir, server)
}

/// FLA-273: a load replaces streamed rows that are not saved, and the server is
/// killed. The stream is read again from the last saved position, which the load
/// moved past the replaced rows, so the loaded rows stay.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_loaded_row_survives_a_restart_that_reads_the_stream_again() {
    let broker = redpanda::Broker::start().await;
    let (_tmp, dir, mut server) = server_with_unsealed_updates(&broker).await;
    let csv = dir.join("more.csv");
    std::fs::write(&csv, "id,v\n1,100\n2,200\n4,400\n").unwrap();
    let output = server.repl(&format!(".load {} events", csv.display()));
    assert!(output.contains("Loaded 3 rows"), "{output}");
    server.kill();

    let server = Server::start_repl(&dir, &[]).await;
    // A later record: once it shows, the partition has read past the others.
    produce_valued(&broker.producer(), (5, 5)).await;
    wait_for_rows(&server, &["1=100", "2=200", "3=3", "4=400", "5=5"]).await;
    server.stop();
    // The broker outlives the server that reads it.
    drop(broker);
}

const COMMITTED_ROWS: &[&str] = &["1=1", "2=2", "3=3"];
const UPDATED_ROWS: &[&str] = &["1=10", "2=20", "3=3", "4=4"];

async fn produce_valued(producer: &rdkafka::producer::FutureProducer, (id, v): (i64, i64)) {
    redpanda::send(producer, "valued", 0, &format!("{{\"id\":{id},\"v\":{v}}}")).await;
}

/// `events` as `id=v`, ordered by id.
async fn valued_rows(server: &Server) -> Vec<String> {
    server
        .column("SELECT CONCAT(id, '=', v) FROM events ORDER BY id")
        .await
        .iter()
        .map(|cell| cell.trim_matches('"').to_owned())
        .collect()
}

async fn wait_for_rows(server: &Server, expected: &[&str]) {
    tokio::time::timeout(Duration::from_secs(90), async {
        while valued_rows(server).await != expected {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("never showed {expected:?}\n{}", server.log_text()));
}

fn chmod(mode: &[&str], path: &Path) {
    let status = Command::new("chmod").args(mode).arg(path).status().unwrap();
    assert!(status.success(), "chmod {mode:?} {}", path.display());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_then_ingest_again_after_a_hot_row_superseded_a_sealed_one() {
    let broker = redpanda::Broker::start().await;
    let (_tmp, dir, mut server) = server_with_unsealed_updates(&broker).await;
    // The warehouse can be read but not written: the stop's last seal fails.
    chmod(&["-R", "a-w"], &dir.join("warehouse"));
    let output = server.repl(".stop events");
    assert!(output.contains("failed to stop ingestion"), "{output}");
    assert_eq!(valued_rows(&server).await, COMMITTED_ROWS);
    chmod(&["-R", "u+w"], &dir.join("warehouse"));
    let output = server.repl(".ingest valued events");
    assert!(!output.contains("Error: "), "{output}");
    wait_for_rows(&server, UPDATED_ROWS).await;
    server.stop();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_stop_with_an_unreachable_warehouse_is_recovered_without_a_restart() {
    let broker = redpanda::Broker::start().await;
    let (_tmp, dir, mut server) = server_with_unsealed_updates(&broker).await;
    // Neither the last seal nor the rebuild can reach the warehouse.
    chmod(&["000"], &dir.join("warehouse"));
    let output = server.repl(".stop events");
    assert!(
        output.contains("rebuilding 'events' from Iceberg failed")
            && output.contains(".stop events")
            && output.contains("no restart needed"),
        "{output}"
    );
    let (status, body) = server.sql("SELECT COUNT(*) FROM events").await;
    assert_ne!(status, 200, "{body}");
    assert!(body.to_string().contains("unavailable"), "{body}");
    // Retrying while the warehouse is still unreachable fails the same way.
    for command in [".stop events", ".ingest valued events"] {
        let output = server.repl(command);
        assert!(
            output.contains("rebuilding 'events' from Iceberg failed"),
            "{command}: {output}"
        );
    }
    chmod(&["755"], &dir.join("warehouse"));
    let output = server.repl(".ingest valued events");
    assert!(output.contains("available again"), "{output}");
    assert!(!output.contains("Error: "), "{output}");
    wait_for_rows(&server, UPDATED_ROWS).await;
    assert!(health_error(&server, "events").await.is_none());
    server.stop();
}

/// FLA-263: the rebuild after a failed stop queues the indexes its segments are
/// missing, so they are built without a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_rebuilt_after_a_failed_stop_builds_its_missing_indexes() {
    let broker = redpanda::Broker::start().await;
    // A segment directory that cannot be written: the startup build fails.
    let (_tmp, dir, mut server) =
        server_with_unsealed_updates_of(&broker, Some(vec!["v".to_owned()]), |dir| {
            std::fs::create_dir_all(tables(dir).join("events")).unwrap();
            chmod(&["a-w"], &tables(dir).join("events"));
        })
        .await;
    chmod(&["000"], &dir.join("warehouse"));
    let output = server.repl(".stop events");
    assert!(
        output.contains("rebuilding 'events' from Iceberg failed"),
        "{output}"
    );
    chmod(&["755"], &dir.join("warehouse"));
    let output = server.repl(".ingest valued events");
    assert!(output.contains("available again"), "{output}");
    let status = server.repl(".index events status");
    assert!(status.contains("0 indexed"), "{status}");

    chmod(&["u+w"], &tables(&dir).join("events"));
    tokio::time::timeout(Duration::from_secs(90), async {
        while !server.repl(".index events status").contains("1 indexed") {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("never indexed\n{}", server.log_text()));
    server.stop();
}

/// While the rebuild is pending, `.load` commits nothing, and a DROP that fails
/// after removing the table leaves nothing pending behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_pending_its_rebuild_refuses_load_and_can_be_dropped() {
    let broker = redpanda::Broker::start().await;
    let (_tmp, dir, mut server) = server_with_unsealed_updates(&broker).await;
    chmod(&["000"], &dir.join("warehouse"));
    let output = server.repl(".stop events");
    assert!(
        output.contains("rebuilding 'events' from Iceberg failed"),
        "{output}"
    );
    chmod(&["755"], &dir.join("warehouse"));
    let csv = dir.join("more.csv");
    std::fs::write(&csv, "id,v\n5,5\n").unwrap();
    let output = server.repl(&format!(".load {} events", csv.display()));
    assert!(
        output.contains("has not been rebuilt since its failed stop"),
        "{output}"
    );
    // The local delete fails, after the Iceberg table is gone.
    std::fs::create_dir_all(tables(&dir).join("events")).unwrap();
    chmod(&["a-w"], &tables(&dir));
    let output = server.repl(".drop events");
    assert!(output.contains("Error: "), "{output}");
    let output = server.repl(".stop events");
    assert!(
        output.contains("no active ingestion for table 'events'"),
        "{output}"
    );
    chmod(&["u+w"], &tables(&dir));
    server.stop();
}

/// The rebuild's working memory does not fit beside the stopping table's
/// ingestion reservation, so `.stop` reads the committed files in passes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rebuild_that_does_not_fit_at_stop_reads_the_files_in_passes() {
    const KEYS: i64 = 1_500_000;
    let broker = redpanda::Broker::start().await;
    broker.create_topic("large", 1).await;
    produce_ids(&broker, "large", 0, &[1, 2]).await;
    let warehouse = Warehouse::new().await;
    warehouse
        .create_ingesting_table("events", broker.brokers(), "large", Some(SEGMENT_LIMIT))
        .await;
    let keys: Vec<i64> = (1..=KEYS).collect();
    warehouse
        .commit_from_topic("events", "large", 0, 1, &keys)
        .await;
    let (_tmp, dir) = warehouse.close();

    let mut server = Server::start_repl(&dir, &["--memory-limit", "48M"]).await;
    produce_ids(&broker, "large", 0, &[1, 0]).await;
    let count = async |server: &Server| server.column("SELECT COUNT(*) FROM events").await;
    tokio::time::timeout(Duration::from_secs(90), async {
        while count(&server).await != [(KEYS + 1).to_string()] {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the new key never arrived\n{}", server.log_text()));

    chmod(&["-R", "a-w"], &dir.join("warehouse"));
    let output = server.repl(".stop events");
    // The log's colour codes sit between a field's name and its value.
    let plain: String = output
        .split('\u{1b}')
        .enumerate()
        .map(|(i, part)| match i {
            0 => part,
            _ => part
                .split_once(char::is_alphabetic)
                .map_or("", |split| split.1),
        })
        .collect();
    let passes: u32 = plain
        .split_once("passes=")
        .and_then(|(_, rest)| rest.split_whitespace().next())
        .and_then(|passes| passes.parse().ok())
        .unwrap_or_else(|| panic!("no rebuild was logged: {plain}"));
    assert!(passes > 1, "{plain}");
    assert_eq!(count(&server).await, [KEYS.to_string()]);
    assert_eq!(
        server
            .column("SELECT COUNT(*) FROM events WHERE id = 1")
            .await,
        ["1"]
    );
    chmod(&["-R", "u+w"], &dir.join("warehouse"));
    server.stop();
}

// FLA-258: a query past `--query-timeout-secs` is reported at its deadline and
// stops using the CPU, while the server keeps answering.

/// Joins that would run for far longer than the test, on every worker: the
/// three ways a join can work without returning control.
const RUNAWAY_QUERIES: [&str; 3] = [
    "SELECT SUM(a.value * b.value) FROM generate_series(1, 200000) a \
     CROSS JOIN generate_series(1, 200000) b;",
    "SELECT COUNT(*) FROM generate_series(1, 200000) a \
     JOIN generate_series(1, 200000) b ON a.value + b.value < 0;",
    "SELECT SUM(a.v * b.v) FROM (SELECT value % 1 AS k, value AS v FROM generate_series(1, 200000)) a \
     JOIN (SELECT value % 1 AS k, value AS v FROM generate_series(1, 200000)) b ON a.k = b.k;",
];
const RUNAWAY_TIMEOUT: Duration = Duration::from_secs(2);
/// How late the timeout may be reported, and how long any other answer may take.
const PROMPT: Duration = Duration::from_secs(2);

/// The CPU time the process has used, to `ps`'s resolution (a second on Linux).
fn cpu_seconds(pid: i32) -> f64 {
    let out = Command::new("ps")
        .args(["-o", "time=", "-p", &pid.to_string()])
        .output()
        .expect("run ps");
    String::from_utf8_lossy(&out.stdout)
        .trim()
        .split(':')
        .fold(0.0, |total, part| {
            total * 60.0 + part.parse::<f64>().expect("ps CPU time")
        })
}

/// Wait until the process uses at most one CPU second over three seconds: one
/// thread still running the query would use about three.
async fn assert_cpu_stops(pid: i32, after: &str) {
    let started = std::time::Instant::now();
    loop {
        let before = cpu_seconds(pid);
        tokio::time::sleep(Duration::from_secs(3)).await;
        let used = cpu_seconds(pid) - before;
        if used <= 1.0 {
            return;
        }
        assert!(
            started.elapsed() < Duration::from_secs(12),
            "the query is still running after {after}: {used} CPU seconds in 3 s"
        );
    }
}

/// While a runaway query runs: `/health` and another query still answer.
async fn assert_server_answers(server: &Server) {
    tokio::time::sleep(Duration::from_millis(500)).await;
    tokio::time::timeout(PROMPT, server.health())
        .await
        .expect("/health while a query runs");
    let (status, body) = tokio::time::timeout(PROMPT, server.sql("SELECT 1"))
        .await
        .expect("SELECT 1 while a query runs");
    assert_eq!(status, 200, "{body}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_query_past_its_timeout_is_reported_on_time_and_stops_at_every_entry_point() {
    use arrow_flight::flight_service_client::FlightServiceClient;
    use arrow_flight::sql::client::FlightSqlServiceClient;
    use futures::StreamExt as _;

    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let flight_port = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    };
    let flight = format!("127.0.0.1:{flight_port}");
    let timeout_secs = RUNAWAY_TIMEOUT.as_secs().to_string();
    let mut server = Server::start_repl(
        &data_dir,
        &["--query-timeout-secs", &timeout_secs, "--flight", &flight],
    )
    .await;
    let pid = server
        .terminal
        .as_ref()
        .unwrap()
        .get_process()
        .pid()
        .as_raw();
    let channel = tonic::transport::Channel::from_shared(format!("http://{flight}"))
        .unwrap()
        .connect()
        .await
        .expect("connect to Flight SQL");

    for query in RUNAWAY_QUERIES {
        // REPL.
        let started = std::time::Instant::now();
        server
            .terminal
            .as_mut()
            .unwrap()
            .send_line(query)
            .expect("type into the terminal");
        assert_server_answers(&server).await;
        let printed = server.wait_for_prompt();
        let elapsed = started.elapsed();
        assert!(
            printed.contains("query timed out after 2s"),
            "REPL: {query}: {printed}"
        );
        assert!(
            elapsed < RUNAWAY_TIMEOUT + PROMPT,
            "REPL: {query}: reported after {elapsed:?}"
        );
        assert_cpu_stops(pid, "the REPL timeout").await;

        // HTTP.
        let started = std::time::Instant::now();
        let ((status, body), ()) = tokio::join!(server.sql(query), assert_server_answers(&server));
        let elapsed = started.elapsed();
        assert_eq!(status, 408, "HTTP: {query}: {body}");
        assert!(
            elapsed < RUNAWAY_TIMEOUT + PROMPT,
            "HTTP: {query}: reported after {elapsed:?}"
        );
        assert_cpu_stops(pid, "the HTTP timeout").await;

        // Flight SQL.
        let info = FlightSqlServiceClient::new(channel.clone())
            .execute(query.trim_end_matches(';').to_owned(), None)
            .await
            .expect("plan over Flight");
        let ticket = info.endpoint[0].ticket.clone().expect("flight ticket");
        let started = std::time::Instant::now();
        let status = async {
            let mut stream = FlightServiceClient::new(channel.clone())
                .do_get(ticket)
                .await?
                .into_inner();
            while let Some(item) = stream.next().await {
                item?;
            }
            Ok::<_, tonic::Status>(())
        };
        let (status, ()) = tokio::join!(status, assert_server_answers(&server));
        let elapsed = started.elapsed();
        assert_eq!(
            status.expect_err("the Flight stream must fail").code(),
            tonic::Code::DeadlineExceeded,
            "Flight: {query}"
        );
        assert!(
            elapsed < RUNAWAY_TIMEOUT + PROMPT,
            "Flight: {query}: reported after {elapsed:?}"
        );
        assert_cpu_stops(pid, "the Flight timeout").await;
    }

    let terminal = server.terminal.as_mut().unwrap();
    terminal.send_line(".quit").expect("type into the terminal");
    // Reading to the end keeps the terminal drained while the server exits.
    terminal.set_expect_timeout(Some(PROMPT * 3));
    terminal
        .expect(expectrl::Eof)
        .expect(".quit did not return after timed-out queries");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_result_that_takes_longer_to_print_than_the_timeout_has_not_timed_out() {
    let tmp = TempDir::new().unwrap();
    let data_dir = tmp.path().join("data");
    let mut server = Server::start_repl(&data_dir, &["--query-timeout-secs", "1"]).await;

    // Ready at once; its table takes seconds to print.
    server
        .terminal
        .as_mut()
        .unwrap()
        .send_line("SELECT * FROM generate_series(1, 200000);")
        .expect("type into the terminal");
    let mut printed = String::new();
    while !printed.contains(" row(s) in ") && !printed.contains("query timed out") {
        printed.push_str(&server.wait_for_prompt());
    }

    assert!(
        !printed.contains("query timed out"),
        "a finished query was reported as timed out"
    );
    assert!(printed.contains("200000 row(s) in "));
}
