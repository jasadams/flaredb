//! FLA-210: a query reads only the parts of an inverted index file it needs.
//! A damaged file fails the query and is rebuilt once deleted; a missing one is
//! no index; a file of the older format is replaced at startup.

use std::path::{Path, PathBuf};
use std::time::Duration;

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use flaredb_engine::engine::{Engine, EngineOptions};
use flaredb_engine::index_state::{IndexRecord, SidecarKind};
use flaredb_engine::query_path::{QueryPath, extract_query_path};
use flaredb_engine::table_settings::TableSettings;
use tempfile::TempDir;

use crate::common::query_rows;

const COUNT: &str = "SELECT COUNT(*) FROM t WHERE city = 'Oslo'";
const COUNT_IN: &str = "SELECT COUNT(*) FROM t WHERE city IN ('Oslo', 'Rome', 'Nowhere')";
const SELECT: &str = "SELECT population FROM t WHERE city = 'Oslo' ORDER BY population";

/// Stop the database and release its directory.
async fn close(mut engine: Engine) {
    engine.shutdown().await;
}

async fn open(root: &Path) -> Engine {
    Engine::open(EngineOptions::new(root.join("data")))
        .await
        .expect("open")
}

/// A database whose table `t` has two segments with an inverted index on `city`.
async fn indexed_table() -> TempDir {
    let root = tempfile::tempdir().expect("temp dir");
    let mut engine = open(root.path()).await;
    let schema = Schema::new(vec![
        Field::new("city", DataType::Utf8, false),
        Field::new("population", DataType::Int64, false),
    ]);
    let settings = TableSettings {
        inverted_columns: Some(vec!["city".to_owned()]),
        ..TableSettings::default()
    };
    engine.create_table("t", &schema, settings).await.unwrap();
    for (name, rows) in [("a", "Oslo,1\nRome,2\n"), ("b", "Kyiv,3\nOslo,4\n")] {
        let csv = root.path().join(format!("{name}.csv"));
        std::fs::write(&csv, format!("city,population\n{rows}")).unwrap();
        engine
            .load(csv.to_str().unwrap(), "t", |_| {})
            .await
            .expect("load");
    }
    close(engine).await;
    root
}

/// The inverted index file of each segment, and the segment's directory.
fn index_files(engine: &Engine) -> Vec<(PathBuf, PathBuf)> {
    let catalog = engine.catalog().read().unwrap();
    catalog
        .get_table("t")
        .unwrap()
        .segments()
        .iter()
        .filter_map(|segment| {
            let directory = engine.data_dir().join("tables/t").join(&segment.id);
            let file = &segment.indexes.inverted.as_ref()?.files[0];
            Some((directory.join(file), directory))
        })
        .collect()
}

async fn assert_answers(engine: &Engine) {
    let ctx = engine.session();
    assert_eq!(query_rows(ctx, COUNT).await, ["2"]);
    assert_eq!(query_rows(ctx, COUNT_IN).await, ["3"]);
    assert_eq!(query_rows(ctx, SELECT).await, ["1", "4"]);
}

async fn assert_counts_from_the_index(engine: &Engine) {
    for sql in [COUNT, COUNT_IN] {
        let plan = engine.session().sql(sql).await.unwrap();
        let plan = plan.create_physical_plan().await.unwrap();
        let path = extract_query_path(&plan).path;
        assert_eq!(path, QueryPath::InvertedCount, "{sql}");
    }
}

/// Wait until both segments have an index file other than those in `old`.
async fn wait_rebuilt(engine: &Engine, old: &[PathBuf]) {
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let files = index_files(engine);
            if files.len() == 2 && files.iter().all(|(file, _)| !old.contains(file)) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the indexer rebuilds the inverted indexes");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_damaged_file_fails_the_query_and_is_rebuilt_once_deleted() {
    let root = indexed_table().await;
    let engine = open(root.path()).await;
    assert_counts_from_the_index(&engine).await;
    assert_answers(&engine).await;

    let (file, _) = index_files(&engine).remove(0);
    let whole = std::fs::read(&file).unwrap();
    std::fs::write(&file, &whole[..whole.len() / 2]).unwrap();

    // The filtered SELECT fails too: it reads the index, not only the count.
    for sql in [COUNT, COUNT_IN, SELECT] {
        let error = match engine.session().sql(sql).await {
            Ok(frame) => frame.collect().await.expect_err(sql),
            Err(error) => error,
        }
        .to_string();
        assert!(
            error.contains(&file.display().to_string()),
            "{sql}: {error}"
        );
        assert!(
            error.contains("Delete that file and restart FlareDB to rebuild it"),
            "{sql}: {error}"
        );
    }

    // What the message says to do.
    close(engine).await;
    std::fs::remove_file(&file).unwrap();
    let mut engine = open(root.path()).await;
    assert_answers(&engine).await;
    engine.resume();
    let rebuilt = std::slice::from_ref(&file);
    tokio::time::timeout(Duration::from_secs(60), async {
        while index_files(&engine).len() < 2 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the deleted index is rebuilt");
    assert!(
        index_files(&engine)
            .iter()
            .all(|(f, _)| !rebuilt.contains(f))
    );
    assert_counts_from_the_index(&engine).await;
    assert_answers(&engine).await;
    close(engine).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_file_removed_while_serving_is_no_index() {
    let root = indexed_table().await;
    let engine = open(root.path()).await;
    assert_answers(&engine).await;
    for (file, _) in index_files(&engine) {
        std::fs::remove_file(file).unwrap();
    }
    assert_answers(&engine).await;
    close(engine).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_older_format_is_rebuilt_at_startup_and_queries_are_right_meanwhile() {
    // The config hash builds wrote for `city` before this format.
    const OLD_HASH: &str = "old-inverted-2-hash";
    let root = indexed_table().await;
    let engine = open(root.path()).await;
    let files = index_files(&engine);
    close(engine).await;
    for (file, directory) in &files {
        std::fs::write(file, b"FLIDX\x02\x01\x00\x00\x00").unwrap();
        let mut record = IndexRecord::read(directory).unwrap().expect("record");
        let mut state = record.indexes.get(SidecarKind::Inverted).unwrap().clone();
        assert_ne!(
            state.config_hash,
            // sha256("inverted-2:city")
            "4b694517b6630cbd21cbd86bafffd9c1b61bcadb5fcd68ec173f811d09a37f5a",
        );
        state.config_hash = OLD_HASH.to_owned();
        record.indexes.set(SidecarKind::Inverted, Some(state));
        record.write(directory).unwrap();
    }
    let old: Vec<PathBuf> = files.into_iter().map(|(file, _)| file).collect();

    // Before the rebuild runs: the old files are there and not read.
    let mut engine = open(root.path()).await;
    assert_answers(&engine).await;

    engine.resume();
    wait_rebuilt(&engine, &old).await;
    assert_counts_from_the_index(&engine).await;
    assert_answers(&engine).await;
    for (file, _) in index_files(&engine) {
        assert!(std::fs::read(file).unwrap().starts_with(b"FLIDX\x03"));
    }

    // The next startup removes the files the new ones replaced.
    close(engine).await;
    let engine = open(root.path()).await;
    assert!(old.iter().all(|file| !file.exists()));
    assert_answers(&engine).await;
    close(engine).await;
}
