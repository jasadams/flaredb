// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! End-to-end **contract** test for sealing: a sealed segment is one Iceberg
//! commit, stamped with the Kafka offset watermark.
//!
//! Drives [`flaredb_engine::iceberg_sink::IcebergSink::commit_segment`] and the real
//! `seal_segment` against the writer's own file catalog, with an `s3://`
//! warehouse in the in-memory object store (catalog pointers and lock on local
//! disk). Nothing external is needed, so these tests run on every `cargo test`.
//! The tests prove the seal→commit machinery — a real Iceberg snapshot with the
//! watermark in its summary and the rows readable back — and that the committed
//! state survives a restart (a sink reopened over the same directory).

use crate::common;

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use futures::TryStreamExt as _;
use iceberg::{NamespaceIdent, TableIdent};
use tempfile::TempDir;

use common::{in_memory_s3_config, s3_warehouse_sink};
use flaredb_engine::iceberg_sink::{
    IcebergSink, OffsetWatermark, PROP_KAFKA_OFFSETS, PROP_SEGMENT_ID, SegmentCommit,
    SegmentWriteConfig,
};
use flaredb_engine::ingestion::flush::{SealIndexConfig, SealInput, seal_segment};
use flaredb_engine::object_storage::{ObjectStorageConfig, object_exists};

const NAMESPACE: &str = "flaredb";
const WAREHOUSE_PREFIX: &str = "wh";

fn events_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        Field::new("country", DataType::Utf8, true),
        Field::new("device", DataType::Utf8, true),
        Field::new("duration_ms", DataType::Int64, true),
    ]))
}

fn events_batch() -> RecordBatch {
    RecordBatch::try_new(
        events_schema(),
        vec![
            Arc::new(StringArray::from(vec!["US", "DE", "US"])) as ArrayRef,
            Arc::new(StringArray::from(vec!["ios", "web", "ios"])) as ArrayRef,
            Arc::new(Int64Array::from(vec![10, 20, 30])) as ArrayRef,
        ],
    )
    .expect("batch")
}

/// A data directory and a warehouse in the in-memory object store. The store is
/// process-global, so every test gets its own bucket.
struct SinkEnv {
    dir: TempDir,
    object_store: Arc<ObjectStorageConfig>,
}

impl SinkEnv {
    fn new(token: &str) -> Self {
        Self {
            dir: tempfile::tempdir().expect("tmp"),
            object_store: in_memory_s3_config(&format!("iceberg-sink-e2e-{token}")),
        }
    }

    async fn open_sink(&self) -> Arc<IcebergSink> {
        s3_warehouse_sink(self.dir.path(), &self.object_store, WAREHOUSE_PREFIX).await
    }
}

fn events_ident() -> TableIdent {
    TableIdent::new(
        NamespaceIdent::new(NAMESPACE.to_owned()),
        "events".to_owned(),
    )
}

fn commit<'a>(
    schema: &'a Arc<ArrowSchema>,
    batches: &'a [RecordBatch],
    segment_id: &'a str,
    watermark: &'a OffsetWatermark,
) -> SegmentCommit<'a> {
    SegmentCommit {
        table: "events",
        arrow_schema: schema,
        batches,
        segment_id,
        watermark,
        schema_id: 0,
        write_config: SegmentWriteConfig::default(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn seal_commits_iceberg_snapshot_with_offset_watermark() {
    let env = SinkEnv::new("commit");
    let sink = env.open_sink().await;

    let watermark = OffsetWatermark::new("events", vec![(0, 4242)]);
    let segment_id = "events__p0__o4242";
    let schema = events_schema();
    let batches = [events_batch()];
    common::ensure_iceberg_table(&sink, "events", &events_schema()).await;

    // ── Commit the sealed segment. ───────────────────────────────────────────
    let snapshot_id = sink
        .commit_segment(commit(&schema, &batches, segment_id, &watermark))
        .await
        .expect("commit_segment")
        .expect("a fresh segment must produce a snapshot")
        .snapshot_id;

    // ── Assert the snapshot exists with the watermark + segment id stamped. ───
    let table = sink
        .catalog()
        .load_table(&events_ident())
        .await
        .expect("load committed table");

    let snap = table
        .metadata()
        .snapshots()
        .find(|s| s.snapshot_id() == snapshot_id)
        .expect("committed snapshot present");
    let props = &snap.summary().additional_properties;
    assert_eq!(
        props.get(PROP_KAFKA_OFFSETS),
        Some(&"events:0=4242".to_owned()),
        "snapshot summary must carry the offset watermark"
    );
    assert_eq!(
        props.get(PROP_SEGMENT_ID),
        Some(&segment_id.to_owned()),
        "snapshot summary must carry the segment id"
    );

    // ── Assert the rows are readable back through the Iceberg scan. ───────────
    let scan = table.scan().build().expect("scan");
    let batches: Vec<RecordBatch> = scan
        .to_arrow(iceberg::arrow::ArrowReaderOptions::default())
        .await
        .expect("to_arrow")
        .try_collect()
        .await
        .expect("collect");
    let total: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total, 3, "all sealed rows must be readable from Iceberg");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn seal_iceberg_commit_is_idempotent() {
    let env = SinkEnv::new("idempotent");
    let sink = env.open_sink().await;

    let watermark = OffsetWatermark::new("events", vec![(0, 100)]);
    let segment_id = "events__p0__o100";
    let schema = events_schema();
    let batches = [events_batch()];
    common::ensure_iceberg_table(&sink, "events", &events_schema()).await;

    let first = sink
        .commit_segment(commit(&schema, &batches, segment_id, &watermark))
        .await
        .expect("first commit")
        .expect("first commit produces a snapshot")
        .snapshot_id;

    // Re-committing the same deterministic segment id must be a no-op.
    let second = sink
        .commit_segment(commit(&schema, &batches, segment_id, &watermark))
        .await
        .expect("second commit");
    assert!(
        second.is_none(),
        "re-committing the same segment id must skip"
    );

    // Exactly one snapshot carries this segment id.
    let table = sink
        .catalog()
        .load_table(&events_ident())
        .await
        .expect("load table");
    let with_id = table
        .metadata()
        .snapshots()
        .filter(|s| {
            s.summary().additional_properties.get(PROP_SEGMENT_ID) == Some(&segment_id.to_owned())
        })
        .count();
    assert_eq!(with_id, 1, "the segment must be committed exactly once");
    assert_eq!(
        table.metadata().current_snapshot_id(),
        Some(first),
        "no second snapshot was appended"
    );
}

/// Committed state survives a restart: a sink reopened over the same data
/// directory and warehouse sees the segment, its watermark and its data file,
/// and re-committing the segment is still a no-op.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn committed_segment_survives_sink_restart() {
    let env = SinkEnv::new("restart");
    let watermark = OffsetWatermark::new("events", vec![(0, 100)]);
    let segment_id = "events__p0__o100";
    let schema = events_schema();
    let batches = [events_batch()];

    let sink = env.open_sink().await;
    common::ensure_iceberg_table(&sink, "events", &events_schema()).await;
    let snapshot_id = sink
        .commit_segment(commit(&schema, &batches, segment_id, &watermark))
        .await
        .expect("commit")
        .expect("a fresh segment must produce a snapshot")
        .snapshot_id;
    drop(sink);

    let reopened = env.open_sink().await;
    assert_eq!(
        reopened.current_snapshot_id("events").await,
        Some(snapshot_id),
        "the reopened sink must see the committed snapshot"
    );
    assert!(
        reopened
            .committed_segment_ids("events")
            .await
            .contains(segment_id),
        "the reopened sink must list the committed segment"
    );
    assert_eq!(
        reopened.current_watermark("events").await,
        Some(watermark.clone()),
        "the offset watermark must survive the restart"
    );
    let files = reopened
        .committed_data_files("events")
        .await
        .expect("committed data files");
    assert_eq!(files.len(), 1, "one data file for the one segment");
    assert!(files[0].url.ends_with(&format!("{}.parquet", files[0].id)));

    let again = reopened
        .commit_segment(commit(&schema, &batches, segment_id, &watermark))
        .await
        .expect("re-commit after restart");
    assert!(
        again.is_none(),
        "re-committing the segment after a restart must skip"
    );
}

/// Single-copy step 4.1b (the flip): the seal writes the data ONCE — to Iceberg —
/// even though S3 is configured. It must NOT write the `tables/…` object (the
/// dual-write copy). Drives the real `seal_segment`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn m3_flush_writes_no_tables_object_only_iceberg() {
    let env = SinkEnv::new("m3-single-write");
    let sink = env.open_sink().await;
    let s3 = env.object_store.as_ref();
    let data_dir = tempfile::tempdir().expect("tmp");
    let segment_id = "events__p0__o100";
    let watermark = OffsetWatermark::new("events", vec![(0, 100)]);
    common::ensure_iceberg_table(&sink, "events", &events_schema()).await;

    let meta = seal_segment(
        &sink,
        SealInput {
            batches: vec![events_batch()],
            table_name: "events",
            data_dir: data_dir.path(),
            schema: events_schema(),
            indexes: SealIndexConfig::default(),
            segment_id: segment_id.to_owned(),
            watermark: &watermark,
            native_uuid: None,
            write_config: SegmentWriteConfig::default(),
            deletes: &[],
            memory_pool: crate::common::unbounded_pool(),
            key_columns: None,
            part_limits: flaredb_engine::index_parts::PartLimits::node_default()
                .expect("save limits"),
        },
    )
    .await
    .expect("M3 flush")
    .expect("non-empty batch returns Some");

    // The single copy lives in the Iceberg warehouse, NOT in `tables/…`.
    let loc = meta.metadata.parquet_location;
    assert!(
        loc.contains(&format!("/{WAREHOUSE_PREFIX}/")) && !loc.contains("/tables/"),
        "single copy must live in the Iceberg warehouse, not tables/…: {loc}"
    );

    // The `tables/…` dual-write object must NOT exist in S3.
    let tables_key = s3.segment_key("events", segment_id);
    assert!(
        !object_exists(s3, &tables_key)
            .await
            .expect("check tables/… object"),
        "M3 single-write must not write the tables/… object ({tables_key})"
    );

    // The rows are committed to Iceberg and readable.
    let committed = sink.committed_data_files("events").await.expect("files");
    assert_eq!(committed.len(), 1, "one Iceberg data file for the segment");

    // No local data.parquet was written either.
    let local = data_dir
        .path()
        .join("tables")
        .join("events")
        .join(&committed[0].id)
        .join("data.parquet");
    assert!(!local.exists(), "M3 must not write a local data.parquet");
    assert_eq!(committed[0].url, loc);
    assert!(
        committed[0]
            .url
            .ends_with(&format!("{}.parquet", committed[0].id))
    );
}
