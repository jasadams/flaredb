//! Removing a table's old history a day after it is replaced (FLA-287).

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::util::pretty::pretty_format_batches;
use flaredb_engine::engine::{Engine, EngineOptions, IcebergCatalog};
use flaredb_engine::expiry::{RETENTION, expire};
use flaredb_engine::merge::MergeConfig;
use flaredb_engine::object_storage::{IN_MEMORY_ENDPOINT, ObjectStorageConfig, build_object_store};
use flaredb_engine::table_settings::TableSettings;
use flaredb_engine::upsert::{UpsertConfig, UpsertMode};
use flaredb_engine::write::SegmentLimits;
use futures::TryStreamExt;
use object_store::ObjectStore;
use tokio_util::sync::CancellationToken;
use tracing::field::{Field as LoggedField, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::Layer;
use tracing_subscriber::layer::{Context, SubscriberExt};

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("city", DataType::Utf8, false),
    ]))
}

fn rows(ids: impl Iterator<Item = i64>) -> RecordBatch {
    let ids: Vec<i64> = ids.collect();
    let cities: Vec<String> = ids.iter().map(|id| format!("city-{}", id % 5)).collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(cities)),
        ],
    )
    .expect("rows")
}

fn load_file(directory: &Path, name: &str, ids: std::ops::Range<i64>) -> String {
    let mut csv = "id,city\n".to_owned();
    for id in ids {
        csv.push_str(&format!("{id},city-{}\n", id % 5));
    }
    let path = directory.join(name);
    std::fs::write(&path, csv).expect("write the file");
    path.to_str().expect("utf-8 path").to_owned()
}

/// Merged files are full at thirty rows.
fn merging() -> TableSettings {
    TableSettings {
        sorted_column: Some("id".to_owned()),
        merge: Some(MergeConfig {
            max_file_rows: NonZeroU64::new(30),
            max_file_bytes: None,
        }),
        ..TableSettings::default()
    }
}

/// Every file below `directory` whose name ends in `suffix`.
fn files(directory: &Path, suffix: &str) -> BTreeSet<PathBuf> {
    let mut found = BTreeSet::new();
    let mut pending = vec![directory.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(&directory).into_iter().flatten() {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                pending.push(path);
            } else if path.to_str().is_some_and(|path| path.ends_with(suffix)) {
                found.insert(path);
            }
        }
    }
    found
}

fn segments(engine: &Engine, table: &str) -> Vec<String> {
    let catalog = engine.catalog().read().expect("catalog");
    catalog
        .get_table(table)
        .expect("table")
        .segments()
        .iter()
        .map(|segment| segment.id.clone())
        .collect()
}

/// Wait until every queued index build has run and the table has `files` files.
async fn settled(engine: &Engine, table: &str, files: usize) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let builds = engine.index_status();
        if builds.completed == builds.total && segments(engine, table).len() == files {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "'{table}' has {} files, not {files}",
            segments(engine, table).len()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Remove what is old `later` from now.
async fn remove_history(engine: &mut Engine, table: &str, later: Duration) -> Option<i64> {
    let (_, data_dir, _, state) = engine.parts();
    let now = chrono::Utc::now().timestamp_millis()
        + i64::try_from(later.as_millis()).expect("a short time");
    expire(
        &state.iceberg_sink,
        data_dir,
        table,
        now,
        &CancellationToken::new(),
    )
    .await
    .expect("remove old history")
}

const A_DAY_LATER: Duration = RETENTION.saturating_add(Duration::from_hours(1));

async fn answer(engine: &Engine, query: &str) -> String {
    let batches = engine
        .session()
        .sql(query)
        .await
        .expect("plan")
        .collect()
        .await
        .expect("run");
    pretty_format_batches(&batches).expect("format").to_string()
}

const QUERIES: [&str; 3] = [
    "SELECT id, city FROM events ORDER BY id",
    "SELECT id FROM events WHERE city = 'city-3' ORDER BY id",
    "SELECT city, COUNT(*) FROM events GROUP BY city ORDER BY city",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_day_after_a_merge_one_copy_is_left() {
    let directory = tempfile::tempdir().expect("temp dir");
    let data_dir = directory.path().join("data");
    let mut engine = Engine::open(EngineOptions::new(&data_dir))
        .await
        .expect("open");
    engine
        .create_table("events", &schema(), merging())
        .await
        .expect("create");
    engine
        .set_inverted("events", &["city".to_owned()])
        .await
        .expect("index");
    for (name, ids) in [("a", 0..10), ("b", 10..20), ("c", 20..30)] {
        let path = load_file(directory.path(), &format!("{name}.csv"), ids);
        engine.load(&path, "events", |_| {}).await.expect("load");
    }
    settled(&engine, "events", 1).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let warehouse = data_dir.join("warehouse");
    let table_dir = data_dir.join("tables").join("events");
    let folders = || {
        std::fs::read_dir(&table_dir)
            .expect("index folders")
            .count()
    };
    assert_eq!(files(&warehouse, ".parquet").len(), 4);
    assert_eq!(folders(), 4);
    let before: Vec<String> = {
        let mut before = Vec::new();
        for query in QUERIES {
            before.push(answer(&engine, query).await);
        }
        before
    };

    // Replaced only now: nothing goes yet, and the removal says when to return.
    let next = remove_history(&mut engine, "events", Duration::ZERO).await;
    assert!(next.is_some());
    assert_eq!(files(&warehouse, ".parquet").len(), 4);

    let next = remove_history(&mut engine, "events", A_DAY_LATER).await;
    assert_eq!(next, None, "only the current snapshot is left");

    assert_eq!(files(&warehouse, ".parquet").len(), 1);
    assert_eq!(folders(), 1);
    // The current snapshot's manifest list, with the manifests it names: one
    // of the merged file and one recording each file the merge took out.
    let avro = files(&warehouse, ".avro");
    let lists = avro
        .iter()
        .filter(|path| {
            path.file_name()
                .is_some_and(|n| n.to_string_lossy().starts_with("snap-"))
        })
        .count();
    assert_eq!((lists, avro.len()), (1, 5), "{avro:?}");
    for (query, expected) in QUERIES.iter().zip(&before) {
        assert_eq!(&answer(&engine, query).await, expected, "{query}");
    }

    // A restart reads what is left, and removing again finds nothing.
    engine.shutdown().await;
    drop(engine);
    let mut engine = Engine::open(EngineOptions::new(&data_dir))
        .await
        .expect("open again");
    for (query, expected) in QUERIES.iter().zip(&before) {
        assert_eq!(&answer(&engine, query).await, expected, "{query}");
    }
    assert_eq!(
        remove_history(&mut engine, "events", A_DAY_LATER).await,
        None
    );
    assert_eq!(files(&warehouse, ".parquet").len(), 1);
    engine.shutdown().await;
}

/// A statement planned before a merge, and run after its inputs were deleted,
/// has run for more than a day. It may fail; it may never answer wrongly.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_query_older_than_the_removed_files_fails_or_answers_rightly() {
    let directory = tempfile::tempdir().expect("temp dir");
    let data_dir = directory.path().join("data");
    let mut engine = Engine::open(EngineOptions::new(&data_dir))
        .await
        .expect("open");
    engine
        .create_table("events", &schema(), merging())
        .await
        .expect("create");
    engine
        .set_inverted("events", &["city".to_owned()])
        .await
        .expect("index");
    for (name, ids) in [("a", 0..10), ("b", 10..20)] {
        let path = load_file(directory.path(), &format!("{name}.csv"), ids);
        engine.load(&path, "events", |_| {}).await.expect("load");
    }
    settled(&engine, "events", 2).await;

    let mut planned = Vec::new();
    for query in QUERIES {
        // The same statement twice: one to learn the answer, one to run late.
        let expected = answer(&engine, query).await;
        let late = engine.session().sql(query).await.expect("plan");
        let late = late.create_physical_plan().await.expect("physical plan");
        planned.push((query, expected, late));
    }

    let path = load_file(directory.path(), "c.csv", 20..30);
    engine.load(&path, "events", |_| {}).await.expect("load");
    settled(&engine, "events", 1).await;
    // Planned over the merged file, and still running when history is removed.
    let mut running = Vec::new();
    for query in QUERIES {
        let expected = answer(&engine, query).await;
        let plan = engine.session().sql(query).await.expect("plan");
        let plan = plan.create_physical_plan().await.expect("physical plan");
        running.push((query, expected, plan));
    }
    remove_history(&mut engine, "events", A_DAY_LATER).await;
    for (query, expected, plan) in running {
        let context = engine.session().task_ctx();
        let batches = datafusion::physical_plan::collect(plan, context)
            .await
            .expect("run");
        assert_eq!(
            pretty_format_batches(&batches).expect("format").to_string(),
            expected,
            "{query}"
        );
    }

    let mut failed = 0;
    for (query, expected, plan) in planned {
        let context = engine.session().task_ctx();
        match datafusion::physical_plan::collect(plan, context).await {
            Ok(batches) => assert_eq!(
                pretty_format_batches(&batches).expect("format").to_string(),
                expected,
                "{query}"
            ),
            Err(_) => failed += 1,
        }
    }
    assert!(failed > 0, "the scans read files that are gone");
    engine.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_table_saved_long_ago_keeps_its_current_snapshot_and_files() {
    let directory = tempfile::tempdir().expect("temp dir");
    let data_dir = directory.path().join("data");
    let mut engine = Engine::open(EngineOptions::new(&data_dir))
        .await
        .expect("open");
    engine
        .create_table("events", &schema(), TableSettings::default())
        .await
        .expect("create");
    for (name, ids) in [("a", 0..10), ("b", 10..20)] {
        let path = load_file(directory.path(), &format!("{name}.csv"), ids);
        engine.load(&path, "events", |_| {}).await.expect("load");
    }
    settled(&engine, "events", 2).await;
    let before = answer(&engine, QUERIES[0]).await;

    let next = remove_history(&mut engine, "events", RETENTION * 30).await;

    assert_eq!(next, None);
    assert_eq!(files(&data_dir.join("warehouse"), ".parquet").len(), 2);
    assert_eq!(answer(&engine, QUERIES[0]).await, before);
    engine.shutdown().await;
    drop(engine);
    let mut engine = Engine::open(EngineOptions::new(&data_dir))
        .await
        .expect("open again");
    assert_eq!(answer(&engine, QUERIES[0]).await, before);
    engine.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_quiet_partition_resumes_at_its_own_place() {
    let directory = tempfile::tempdir().expect("temp dir");
    let data_dir = directory.path().join("data");
    let mut engine = Engine::open(EngineOptions::new(&data_dir))
        .await
        .expect("open");
    engine
        .create_table("events", &schema(), TableSettings::default())
        .await
        .expect("create");
    let writer = engine
        .open_writer("events", "topic", SegmentLimits::default())
        .await
        .expect("writer");
    let mut partitions = writer.open_partitions(0..2).expect("partitions");
    // Partition 0 saves once, then only partition 1 does.
    partitions[0].write(&rows(0..3), 7).await.expect("write");
    partitions[0].flush().await.expect("save");
    for offset in 0..3 {
        partitions[1]
            .write(&rows(10 + offset..11 + offset), offset)
            .await
            .expect("write");
        partitions[1].flush().await.expect("save");
    }
    drop((partitions, writer));
    engine.stop_ingestion("events").await.expect("stop");

    assert_eq!(
        remove_history(&mut engine, "events", A_DAY_LATER).await,
        None
    );

    engine.shutdown().await;
    drop(engine);
    let mut engine = Engine::open(EngineOptions::new(&data_dir))
        .await
        .expect("open again");
    let writer = engine
        .open_writer("events", "topic", SegmentLimits::default())
        .await
        .expect("writer");
    let partitions = writer.open_partitions(0..2).expect("partitions");
    assert_eq!(partitions[0].saved_offset(), Some(7));
    assert_eq!(partitions[1].saved_offset(), Some(2));
    engine.shutdown().await;
}

/// The files of merges called off during their commit, as the merge names them
/// in the log: no snapshot may name such a file, and then no removal finds it.
#[derive(Clone, Default)]
struct CalledOffFiles(Arc<Mutex<BTreeSet<PathBuf>>>);

impl<S: Subscriber> Layer<S> for CalledOffFiles {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        event.record(&mut CalledOffVisitor(&self.0));
    }
}

struct CalledOffVisitor<'a>(&'a Mutex<BTreeSet<PathBuf>>);

impl Visit for CalledOffVisitor<'_> {
    fn record_str(&mut self, field: &LoggedField, value: &str) {
        if field.name() == "called_off_file" {
            self.0.lock().expect("files").insert(PathBuf::from(value));
        }
    }

    fn record_debug(&mut self, _: &LoggedField, _: &dyn std::fmt::Debug) {}
}

/// A small repeatable random number generator (splitmix64).
struct Random(u64);

impl Random {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (mixed ^ (mixed >> 31)) % bound
    }
}

/// `events` is appended to and merged; `accounts` is an upsert table.
const TABLES: [&str; 2] = ["events", "accounts"];

/// What the two tables should hold: `events` every row saved, `accounts` the
/// last city of each id.
#[derive(Default)]
struct Expected {
    events: Vec<(i64, String)>,
    accounts: std::collections::BTreeMap<i64, String>,
    offset: i64,
}

async fn save(engine: &mut Engine, table: &str, random: &mut Random, expected: &mut Expected) {
    let ids: BTreeSet<i64> = (0..=random.below(8))
        .map(|_| i64::try_from(random.below(40)).expect("small"))
        .collect();
    let city = format!("city-{}", random.below(5));
    let batch = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids.iter().copied().collect::<Vec<_>>())),
            Arc::new(StringArray::from(vec![city.as_str(); ids.len()])),
        ],
    )
    .expect("rows");
    let writer = engine
        .open_writer(table, "topic", SegmentLimits::default())
        .await
        .expect("writer");
    let mut partitions = writer.open_partitions(0..1).expect("partitions");
    expected.offset += 1;
    partitions[0]
        .write(&batch, expected.offset)
        .await
        .expect("write");
    drop((partitions, writer));
    engine.stop_ingestion(table).await.expect("save");
    for id in ids {
        if table == "events" {
            expected.events.push((id, city.clone()));
        } else {
            expected.accounts.insert(id, city.clone());
        }
    }
}

/// Wait until the indexer has nothing to do and merging has stopped changing
/// the files.
async fn idle(engine: &Engine) {
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut last = Vec::new();
    loop {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let builds = engine.index_status();
        let now: Vec<_> = TABLES.iter().map(|table| segments(engine, table)).collect();
        if builds.completed == builds.total && now == last {
            return;
        }
        last = now;
        assert!(Instant::now() < deadline, "the indexer never settled");
    }
}

/// The data and delete files each remaining snapshot of `table` names, after
/// checking that its manifest list, manifests and files are on disk: the
/// current snapshot's first.
async fn walk(engine: &mut Engine, table: &str) -> Vec<BTreeSet<PathBuf>> {
    let sink = Arc::clone(&engine.parts().3.iceberg_sink);
    let loaded = sink.load_owned_table(table).await.expect("load");
    let metadata = loaded.metadata();
    let current = metadata.current_snapshot_id();
    let mut snapshots: Vec<_> = metadata.snapshots().collect();
    snapshots.sort_by_key(|snapshot| Some(snapshot.snapshot_id()) != current);
    let mut named = Vec::new();
    for snapshot in snapshots {
        assert!(
            Path::new(snapshot.manifest_list()).exists(),
            "'{table}' lost a manifest list"
        );
        let list = loaded
            .manifest_list_reader(snapshot)
            .load()
            .await
            .expect("manifest list");
        let mut files = BTreeSet::new();
        for manifest in list.entries() {
            assert!(
                Path::new(&manifest.manifest_path).exists(),
                "'{table}' lost a manifest"
            );
            let manifest = loaded
                .manifest_reader()
                .read(manifest)
                .await
                .expect("manifest");
            for entry in manifest.entries() {
                if entry.is_alive() {
                    let path = PathBuf::from(entry.file_path());
                    assert!(path.exists(), "'{table}' lost {}", path.display());
                    files.insert(path);
                }
            }
        }
        named.push(files);
    }
    named
}

/// Every snapshot's files are there, every live data file has its index
/// folder, and the tables answer with every row.
async fn check(engine: &mut Engine, data_dir: &Path, expected: &Expected) {
    for table in TABLES {
        walk(engine, table).await;
        for id in segments(engine, table) {
            let folder = data_dir.join("tables").join(table).join(&id);
            assert!(folder.is_dir(), "'{table}' lost the index folder of {id}");
        }
    }
    let mut events = expected.events.clone();
    events.sort();
    let events: Vec<_> = events.into_iter().collect();
    let accounts: Vec<_> = expected.accounts.clone().into_iter().collect();
    for (table, wanted) in [("events", events), ("accounts", accounts)] {
        let query = format!("SELECT id, city FROM {table} ORDER BY id, city");
        let mut got = Vec::new();
        for batch in engine
            .session()
            .sql(&query)
            .await
            .expect("plan")
            .collect()
            .await
            .expect("run")
        {
            let cities = datafusion::arrow::compute::cast(batch.column(1), &DataType::Utf8)
                .expect("city as text");
            let cities = cities.as_any().downcast_ref::<StringArray>().expect("text");
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("ids");
            for row in 0..batch.num_rows() {
                got.push((ids.value(row), cities.value(row).to_owned()));
            }
        }
        assert_eq!(got, wanted, "{table}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_file_a_remaining_snapshot_uses_is_ever_deleted() {
    let called_off = CalledOffFiles::default();
    tracing::subscriber::set_global_default(
        tracing_subscriber::registry().with(called_off.clone()),
    )
    .expect("no other test sets the subscriber");
    let directory = tempfile::tempdir().expect("temp dir");
    let data_dir = directory.path().join("data");
    let mut random = Random(0x5EED);
    let mut expected = Expected::default();
    let mut engine = Engine::open(EngineOptions::new(&data_dir))
        .await
        .expect("open");
    let upsert = TableSettings {
        upsert: Some(UpsertConfig {
            mode: UpsertMode::Full,
            primary_key_columns: vec!["id".to_owned()],
            comparison_column: None,
        }),
        ..TableSettings::default()
    };
    for (table, settings) in TABLES.into_iter().zip([merging(), upsert]) {
        engine
            .create_table(table, &schema(), settings)
            .await
            .expect("create");
        engine
            .set_inverted(table, &["city".to_owned()])
            .await
            .expect("index");
        save(&mut engine, table, &mut random, &mut expected).await;
    }

    let (mut removed, mut restarts) = (0, 0);
    for _ in 0..120 {
        let table = TABLES[usize::try_from(random.below(2)).expect("index")];
        match random.below(10) {
            0..=5 => save(&mut engine, table, &mut random, &mut expected).await,
            6..=8 => {
                idle(&engine).await;
                // As of a moment a day after one of the remaining snapshots,
                // so that some go and some stay.
                let sink = Arc::clone(&engine.parts().3.iceberg_sink);
                let loaded = sink.load_owned_table(table).await.expect("load");
                let mut times: Vec<i64> = loaded
                    .metadata()
                    .snapshots()
                    .map(|snapshot| snapshot.timestamp_ms())
                    .collect();
                times.sort_unstable();
                let count = u64::try_from(times.len()).expect("count");
                let time = times[usize::try_from(random.below(count)).expect("index")];
                let day = i64::try_from(RETENTION.as_millis()).expect("a day");
                expire(
                    &sink,
                    &data_dir,
                    table,
                    time + day,
                    &CancellationToken::new(),
                )
                .await
                .expect("remove old history");
                let after = sink.load_owned_table(table).await.expect("load");
                removed += loaded.metadata().snapshots().len() - after.metadata().snapshots().len();
                check(&mut engine, &data_dir, &expected).await;
            }
            _ => {
                idle(&engine).await;
                engine.shutdown().await;
                drop(engine);
                engine = Engine::open(EngineOptions::new(&data_dir))
                    .await
                    .expect("open again");
                restarts += 1;
                check(&mut engine, &data_dir, &expected).await;
            }
        }
    }
    assert!(removed > 20 && restarts > 3, "{removed} {restarts}");

    // Nothing was killed, so a day after the last save the data and delete
    // files on disk are the current snapshot's. A restart may have called off a
    // merge during its commit: that file, by name, may be there too.
    idle(&engine).await;
    for table in TABLES {
        remove_history(&mut engine, table, A_DAY_LATER).await;
    }
    check(&mut engine, &data_dir, &expected).await;
    let called_off: BTreeSet<_> = called_off
        .0
        .lock()
        .expect("files")
        .iter()
        .filter_map(|path| path.file_name().map(ToOwned::to_owned))
        .collect();
    for table in TABLES {
        let named = walk(&mut engine, table).await;
        assert_eq!(named.len(), 1, "{table}");
        let named: BTreeSet<_> = named[0]
            .iter()
            .filter_map(|path| path.file_name().map(ToOwned::to_owned))
            .collect();
        let left_over: Vec<_> = files(
            &data_dir.join("warehouse").join("flaredb").join(table),
            ".parquet",
        )
        .iter()
        .filter_map(|path| path.file_name().map(ToOwned::to_owned))
        .filter(|name| !named.contains(name) && !called_off.contains(name))
        .collect();
        assert!(left_over.is_empty(), "'{table}' kept {left_over:?}");
    }
    engine.shutdown().await;
}

/// The same with the warehouse in object storage: the replaced files, manifests
/// and manifest lists are gone from the bucket.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_day_after_a_merge_object_storage_holds_one_copy() {
    let directory = tempfile::tempdir().expect("temp dir");
    let config = ObjectStorageConfig {
        endpoint: IN_MEMORY_ENDPOINT.to_owned(),
        bucket: format!("expiry-{}", uuid::Uuid::now_v7()),
        access_key_id: "key".to_owned(),
        secret_access_key: "secret".to_owned(),
        region: "us-east-1".to_owned(),
        allow_http: true,
    };
    let bucket = build_object_store(&config).expect("store");
    let mut options = EngineOptions::new(directory.path().join("data"));
    options.iceberg_catalog = IcebergCatalog::File {
        warehouse: Some(format!("s3://{}/wh", config.bucket)),
    };
    options.object_store = Some(config);
    let mut engine = Engine::open(options).await.expect("open");
    engine
        .create_table("events", &schema(), merging())
        .await
        .expect("create");
    for (name, ids) in [("a", 0..10), ("b", 10..20), ("c", 20..30)] {
        let path = load_file(directory.path(), &format!("{name}.csv"), ids);
        engine.load(&path, "events", |_| {}).await.expect("load");
    }
    settled(&engine, "events", 1).await;
    let before = answer(&engine, QUERIES[0]).await;

    let parquet = |keys: &[String]| keys.iter().filter(|key| key.ends_with(".parquet")).count();
    let avro = |keys: &[String]| keys.iter().filter(|key| key.ends_with(".avro")).count();
    let held = keys_in(&bucket).await;
    assert_eq!(parquet(&held), 4, "{held:?}");
    remove_history(&mut engine, "events", A_DAY_LATER).await;

    let held = keys_in(&bucket).await;
    assert_eq!(parquet(&held), 1, "{held:?}");
    // One manifest list and the four manifests it names, as on a local disk.
    assert_eq!(avro(&held), 5, "{held:?}");
    assert_eq!(answer(&engine, QUERIES[0]).await, before);
    engine.shutdown().await;
}

async fn keys_in(bucket: &Arc<dyn ObjectStore>) -> Vec<String> {
    bucket
        .list(None)
        .map_ok(|object| object.location.to_string())
        .try_collect()
        .await
        .expect("list the bucket")
}
