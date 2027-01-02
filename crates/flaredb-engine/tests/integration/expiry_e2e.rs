//! Removing a table's old history a day after it is replaced (FLA-287).

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::util::pretty::pretty_format_batches;
use flaredb_engine::engine::{Engine, EngineOptions};
use flaredb_engine::expiry::{RETENTION, expire};
use flaredb_engine::merge::MergeConfig;
use flaredb_engine::table_settings::TableSettings;
use flaredb_engine::write::SegmentLimits;
use tokio_util::sync::CancellationToken;

use std::sync::Arc;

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
