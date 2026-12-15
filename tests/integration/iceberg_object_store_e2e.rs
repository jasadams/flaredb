//! FLA-226: Iceberg writes through `FlareDB`'s own object store.
//!
//! A sink over a [`FileCatalog`](rust_olap::iceberg_file_catalog::FileCatalog)
//! whose warehouse is `s3://bucket/prefix` and whose `FileIO` is built from
//! [`ObjectStoreStorageFactory`] commits segments into the in-memory object
//! store. Data files and every Iceberg metadata file land there; only the
//! catalog's pointer and lock files stay in the local catalog directory. The
//! normal `SegmentTable` scan reads the rows back, and reopening the catalog over
//! the same store sees the same files.

use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::array::{Array, Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::prelude::SessionContext;
use futures::StreamExt;
use iceberg::io::{FileIO, FileIOBuilder};
use object_store::{ObjectStore, ObjectStoreExt as _};
use rust_olap::iceberg_object_store::ObjectStoreStorageFactory;
use rust_olap::iceberg_sink::{IcebergSink, OffsetWatermark, SegmentCommit, SegmentWriteConfig};
use rust_olap::index_cache::StarTreeIndexCache;
use rust_olap::object_storage::{ObjectStorageConfig, build_object_store};
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
use rust_olap::parquet_segment::ParquetSegment;
use rust_olap::table_provider::SegmentTable;
use tempfile::TempDir;

use crate::common;
use common::in_memory_s3_config;

const BUCKET: &str = "fla226-iceberg-bucket";
const WAREHOUSE_PREFIX: &str = "warehouse";

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

fn batch(ids: Vec<i64>) -> RecordBatch {
    RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(ids))]).expect("batch")
}

fn file_io(config: &Arc<ObjectStorageConfig>) -> FileIO {
    FileIOBuilder::new(Arc::new(ObjectStoreStorageFactory::new((**config).clone()))).build()
}

async fn open_sink(dir: &TempDir, config: &Arc<ObjectStorageConfig>) -> IcebergSink {
    IcebergSink::open_file_catalog(
        &dir.path().join("catalog"),
        &format!("s3://{BUCKET}/{WAREHOUSE_PREFIX}"),
        file_io(config),
        "flaredb",
    )
    .await
    .expect("open file catalog over the object store")
}

async fn commit(sink: &IcebergSink, schema: &Schema, first: i64) -> Vec<String> {
    commit_table(sink, "events", schema, first).await
}

async fn commit_table(sink: &IcebergSink, table: &str, schema: &Schema, first: i64) -> Vec<String> {
    common::ensure_iceberg_table(sink, table, schema).await;
    let info = sink
        .commit_segment(SegmentCommit {
            table,
            arrow_schema: schema,
            batches: &[batch(vec![first, first + 1, first + 2])],
            segment_id: &format!("events__p0__o{first}"),
            watermark: &OffsetWatermark::new("source", vec![(0, first)]),
            schema_id: 0,
            write_config: SegmentWriteConfig::default(),
        })
        .await
        .expect("commit")
        .expect("segment is new");
    info.data_files.into_iter().map(|f| f.url).collect()
}

async fn object_keys(store: &Arc<dyn ObjectStore>) -> Vec<String> {
    let mut keys: Vec<String> = store
        .list(None)
        .map(|meta| meta.expect("list").location.to_string())
        .collect()
        .await;
    keys.sort();
    keys
}

fn local_files(dir: &Path) -> Vec<String> {
    fn walk(dir: &Path, out: &mut Vec<String>, root: &Path) {
        for entry in std::fs::read_dir(dir).expect("read dir") {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                walk(&path, out, root);
            } else {
                out.push(
                    path.strip_prefix(root)
                        .expect("under root")
                        .to_string_lossy()
                        .into_owned(),
                );
            }
        }
    }
    let mut out = Vec::new();
    walk(dir, &mut out, dir);
    out.sort();
    out
}

async fn scan_ids(
    bucket: &str,
    store: &Arc<dyn ObjectStore>,
    files: &[rust_olap::iceberg_sink::CommittedDataFile],
) -> Vec<i64> {
    let segments = files
        .iter()
        .map(|file| {
            Arc::new(ParquetSegment::with_index_cache_and_location(
                std::env::temp_dir().join("fla226-no-local-segment"),
                schema(),
                None,
                None,
                usize::try_from(file.record_count).expect("row count"),
                Arc::new(StarTreeIndexCache::new(usize::MAX)),
                None,
                None,
                None,
                file.url.clone(),
                file.size_bytes,
            ))
        })
        .collect();
    let table = SegmentTable::new(schema(), segments, Arc::new(ParquetMetadataCache::new(0)));
    let ctx = SessionContext::new_with_config(rust_olap::default_session_config());
    ctx.runtime_env().register_object_store(
        &url::Url::parse(&format!("s3://{bucket}/")).expect("url"),
        Arc::clone(store),
    );
    ctx.register_table("events", Arc::new(table))
        .expect("register");
    let batches = ctx
        .sql("SELECT id FROM events ORDER BY id")
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");
    let mut ids = Vec::new();
    for batch in batches {
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("int64");
        ids.extend((0..column.len()).map(|i| column.value(i)));
    }
    ids
}

#[tokio::test]
async fn a_file_catalog_over_an_s3_warehouse_keeps_every_iceberg_file_in_the_object_store() {
    let config = in_memory_s3_config(BUCKET);
    let store = build_object_store(&config).expect("store");
    let dir = TempDir::new().unwrap();
    let schema = schema();

    let sink = open_sink(&dir, &config).await;
    let first = commit(&sink, &schema, 10).await;
    let second = commit(&sink, &schema, 20).await;
    drop(sink);

    // The data files are s3:// objects in the store.
    let prefix = format!("s3://{BUCKET}/{WAREHOUSE_PREFIX}/");
    for url in first.iter().chain(&second) {
        let key = url.strip_prefix(&prefix).unwrap_or_else(|| {
            panic!("data file '{url}' is under the s3 warehouse '{prefix}'");
        });
        assert!(url.ends_with(".parquet"), "{url}");
        store
            .head(&object_store::path::Path::from(
                format!("{WAREHOUSE_PREFIX}/{key}").as_str(),
            ))
            .await
            .unwrap_or_else(|e| panic!("data file '{url}' is in the store: {e}"));
    }

    // Metadata JSON, manifest lists and manifests are objects too.
    let keys = object_keys(&store).await;
    let count = |needle: &str| keys.iter().filter(|key| key.contains(needle)).count();
    assert!(
        count(".metadata.json") >= 3,
        "create + two commits wrote metadata JSON: {keys:?}"
    );
    assert!(count("snap-") >= 2, "manifest lists: {keys:?}");
    assert!(
        keys.iter()
            .any(|key| key.ends_with(".avro") && !key.contains("snap-")),
        "manifests: {keys:?}"
    );
    assert!(
        keys.iter()
            .all(|key| key.starts_with(&format!("{WAREHOUSE_PREFIX}/"))),
        "everything is under the warehouse prefix: {keys:?}"
    );

    // Only the pointer and lock files are local, and nothing of Iceberg's is.
    let local = local_files(&dir.path().join("catalog"));
    assert!(
        local.iter().any(|f| f == "LOCK"),
        "the lock is local: {local:?}"
    );
    assert!(
        local
            .iter()
            .all(|f| f == "LOCK" || f.starts_with("namespaces/") || f.starts_with("tables/")),
        "only the pointer and lock files are local: {local:?}"
    );
    assert!(
        local.iter().all(|f| !f.contains(".parquet")
            && !f.contains(".avro")
            && !f.contains("metadata.json")),
        "no Iceberg data or metadata file is local: {local:?}"
    );
    assert_eq!(
        local_files(dir.path()),
        local
            .iter()
            .map(|f| format!("catalog/{f}"))
            .collect::<Vec<_>>(),
        "nothing outside the catalog directory is written"
    );
}

#[tokio::test]
async fn the_committed_s3_data_is_scanned_and_survives_a_restart() {
    let config = in_memory_s3_config("fla226-restart-bucket");
    let store = build_object_store(&config).expect("store");
    let dir = TempDir::new().unwrap();
    let schema = schema();

    let open = || async {
        IcebergSink::open_file_catalog(
            &dir.path().join("catalog"),
            "s3://fla226-restart-bucket/warehouse",
            file_io(&config),
            "flaredb",
        )
        .await
        .expect("open")
    };

    let sink = open().await;
    commit(&sink, &schema, 100).await;
    commit(&sink, &schema, 200).await;
    let before = sink.committed_data_files("events").await.expect("files");
    assert_eq!(before.len(), 2);
    assert!(before.iter().all(|f| f.url.starts_with("s3://")));
    assert_eq!(
        scan_ids("fla226-restart-bucket", &store, &before).await,
        vec![100, 101, 102, 200, 201, 202]
    );
    let keys_before = object_keys(&store).await;
    drop(sink);

    // Restart: a new catalog and a new FileIO over the same store.
    let reopened = open().await;
    let mut after = reopened
        .committed_data_files("events")
        .await
        .expect("files");
    let mut expected = before.clone();
    for files in [&mut after, &mut expected] {
        files.sort_by(|a, b| a.segment_id.cmp(&b.segment_id));
    }
    assert_eq!(
        after
            .iter()
            .map(|f| (&f.segment_id, &f.url, f.record_count))
            .collect::<Vec<_>>(),
        expected
            .iter()
            .map(|f| (&f.segment_id, &f.url, f.record_count))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        object_keys(&store).await,
        keys_before,
        "opening writes nothing"
    );
    assert_eq!(
        reopened.current_watermark("events").await,
        Some(OffsetWatermark::new("source", vec![(0, 200)]))
    );
    assert_eq!(
        scan_ids("fla226-restart-bucket", &store, &after).await,
        vec![100, 101, 102, 200, 201, 202]
    );

    // A segment committed after the restart is appended to the same table.
    commit(&reopened, &schema, 300).await;
    let all = reopened
        .committed_data_files("events")
        .await
        .expect("files");
    assert_eq!(all.len(), 3);
    assert_eq!(
        scan_ids("fla226-restart-bucket", &store, &all).await.len(),
        9
    );
}

#[tokio::test]
async fn a_table_name_and_warehouse_the_key_mapping_rewrites_are_still_scanned() {
    // `~` and `%` are percent-encoded by the object-store path the scan uses, and a
    // trailing slash on the warehouse yields `//` in the data file URL. The sink
    // and the scan must derive the same key for all of them.
    let bucket = "fla226-awkward-bucket";
    let config = in_memory_s3_config(bucket);
    let store = build_object_store(&config).expect("store");
    let dir = TempDir::new().unwrap();
    let schema = schema();
    let sink = IcebergSink::open_file_catalog(
        &dir.path().join("catalog"),
        &format!("s3://{bucket}/prefix/"),
        file_io(&config),
        "flaredb",
    )
    .await
    .expect("open");
    let urls = commit_table(&sink, "t~1%", &schema, 7).await;
    assert!(urls[0].contains("t~1%"), "{urls:?}");
    let files = sink.committed_data_files("t~1%").await.expect("files");
    assert_eq!(scan_ids(bucket, &store, &files).await, vec![7, 8, 9]);
}
