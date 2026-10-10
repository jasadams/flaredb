// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! End-to-end **contract** test for Phase 5a: a stateless READ replica serves an
//! owned table's committed cold data **from the shared Iceberg catalog + index
//! store, with NO local `catalog.json`** — the "spin up a node, query terabytes
//! in S3" story.
//!
//! A writer commits a segment to the owned Iceberg catalog, builds the owned
//! star-tree, and publishes the table's star-tree config to Iceberg table
//! properties. Then a **fresh replica** — a new sink + new registry + an empty
//! temp dir (no `catalog.json`) — hydrates its catalog purely from Iceberg
//! (schema from the table, star-tree config from the property, readiness
//! rediscovered from the shared index store) and answers the same `GROUP BY`
//! with identical results.
//!
//! ## Why `#[ignore]`
//!
//! Needs a container runtime (podman/docker), pulling `MinIO` + iceberg-rest:
//!
//! ```sh
//! systemctl --user start podman.socket
//! export DOCKER_HOST="unix://${XDG_RUNTIME_DIR}/podman/podman.sock"
//! export TESTCONTAINERS_RYUK_DISABLED=true
//! cargo test --test iceberg_read_replica_e2e -- --ignored --nocapture
//! ```

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema, SchemaRef};
use testcontainers::core::{ContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{GenericImage, ImageExt};

use rust_olap::iceberg_sink::{
    IcebergSink, IcebergSinkConfig, OWNED_CATALOG_NAME, OffsetWatermark, SegmentCommit,
    SegmentWriteConfig,
};
use rust_olap::iceberg_startree::IcebergStarTreeRegistry;
use rust_olap::iceberg_startree::ddl::{execute_startree_ddl, parse_startree_ddl};
use rust_olap::object_storage::ObjectStorageConfig;
use rust_olap::read_replica::{ReadReplicaConfig, build_engine};
use rust_olap::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};
use rust_olap::upsert::{UpsertConfig, UpsertMode};

const MINIO_IMAGE: &str = "minio/minio";
const MINIO_TAG: &str = "RELEASE.2025-05-24T17-08-30Z";
const REST_IMAGE: &str = "apache/iceberg-rest-fixture";
const REST_TAG: &str = "1.10.1";
const ACCESS_KEY: &str = "admin";
const SECRET_KEY: &str = "password";
const REGION: &str = "us-east-1";
const BUCKET: &str = "warehouse";
const NAMESPACE: &str = "bench";
const SEGMENT_ID: &str = "events__p0__o100";

fn rows() -> Vec<(&'static str, i64)> {
    vec![("US", 10), ("DE", 20), ("US", 30), ("JP", 40)]
}

fn expected_sums() -> Vec<(String, i64)> {
    let mut by: HashMap<String, i64> = HashMap::new();
    for (c, v) in rows() {
        *by.entry(c.to_owned()).or_default() += v;
    }
    let mut v: Vec<(String, i64)> = by.into_iter().collect();
    v.sort();
    v
}

fn events_schema() -> SchemaRef {
    Arc::new(ArrowSchema::new(vec![
        Field::new("country", DataType::Utf8, true),
        Field::new("v", DataType::Int64, true),
    ]))
}

fn events_batch() -> RecordBatch {
    let r = rows();
    RecordBatch::try_new(
        events_schema(),
        vec![
            Arc::new(StringArray::from(
                r.iter().map(|(c, _)| *c).collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(Int64Array::from(
                r.iter().map(|(_, v)| *v).collect::<Vec<_>>(),
            )) as ArrayRef,
        ],
    )
    .expect("batch")
}

fn star_tree_config() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec!["country".to_owned()],
        metric_aggregations: vec![MetricAggregation {
            column: "v".to_owned(),
            functions: vec![AggregationFunction::Sum],
        }],
        max_leaf_records: 1,
    }
}

fn collect_sums(batches: &[RecordBatch]) -> Vec<(String, i64)> {
    let mut out: Vec<(String, i64)> = Vec::new();
    for b in batches {
        let c = b
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("country");
        let s = b
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("sum");
        for i in 0..b.num_rows() {
            out.push((c.value(i).to_owned(), s.value(i)));
        }
    }
    out.sort();
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a container runtime (podman/docker); pulls MinIO + iceberg-rest images. \
            Run with --ignored."]
async fn read_replica_serves_committed_from_iceberg() {
    let env = IcebergTestEnv::start("replica").await;
    let s3 = Arc::new(env.object_store_config.clone());
    let cfg = star_tree_config();

    // ── Writer: commit a segment, build the owned star-tree, publish the config. ──
    let writer_sink = Arc::new(
        IcebergSink::connect(&env.sink_config())
            .await
            .expect("writer sink"),
    );
    writer_sink
        .commit_segment(SegmentCommit {
            table: "events",
            arrow_schema: &events_schema(),
            batches: &[events_batch()],
            segment_id: SEGMENT_ID,
            watermark: &OffsetWatermark::new("events", vec![(0, 100)]),
            schema_id: 0,
            write_config: SegmentWriteConfig::default(),
        })
        .await
        .expect("commit")
        .expect("snapshot");

    let writer_registry = Arc::new(IcebergStarTreeRegistry::new());
    writer_registry
        .register_catalog(
            OWNED_CATALOG_NAME,
            writer_sink.catalog(),
            Some(Arc::clone(&s3)),
        )
        .expect("register owned catalog");
    writer_registry
        .set_index_store(Arc::clone(&s3), "flaredb-index")
        .expect("index store");
    let ddl = parse_startree_ddl(&format!(
        "CREATE STARTREE INDEX ON {OWNED_CATALOG_NAME}.{NAMESPACE}.events \
         DIMENSIONS (country) METRICS (SUM(v))"
    ))
    .expect("parse")
    .expect("ddl");
    execute_startree_ddl(&ddl, &writer_registry)
        .await
        .expect("build owned star-tree");
    await_ready(
        &writer_registry,
        &format!("{OWNED_CATALOG_NAME}.{NAMESPACE}.events"),
        Duration::from_secs(90),
    )
    .await;
    // Publish the table's star-tree config so a replica can learn it from Iceberg.
    writer_sink
        .set_table_star_tree_config("events", &cfg)
        .await
        .expect("publish star-tree config");

    // ── Replica: a FRESH sink + empty temp dir — NO catalog.json. Build the
    //    engine via the SAME production builder the `--read-replica` binary mode
    //    uses (`rust_olap::read_replica::build_engine`), so this contract test
    //    exercises the real code path, not a test-only re-implementation. ──
    let replica_sink = Arc::new(
        IcebergSink::connect(&env.sink_config())
            .await
            .expect("replica sink"),
    );

    let replica_data_dir = tempfile::tempdir().expect("tmp").keep();
    assert!(
        !replica_data_dir.join("catalog.json").exists(),
        "replica must start with NO local catalog.json"
    );

    // `index_prefix` MUST match the writer's shared index-store prefix above
    // ("flaredb-index") or the replica cannot rediscover the committed star-tree.
    let replica_config = ReadReplicaConfig {
        index_cache_bytes: 256 * 1024 * 1024,
        inverted_cache_bytes: 64 * 1024 * 1024,
        bloom_cache_bytes: 64 * 1024 * 1024,
        range_cache_bytes: 64 * 1024 * 1024,
        column_cache_bytes: 0,
        memory_limit_bytes: 0,
        memory_headroom_bytes: None,
        index_prefix: "flaredb-index".to_owned(),
    };
    let replica = build_engine(&replica_sink, &s3, &replica_data_dir, &replica_config)
        .await
        .expect("build read-replica engine purely from Iceberg");
    let replica_ctx = replica.ctx;

    // ── The contract: the replica answers the committed cold query from Iceberg,
    //    identical to the writer's data, with no local catalog or segments. ──
    let got = {
        let batches = replica_ctx
            .sql("SELECT country, SUM(v) FROM events GROUP BY country")
            .await
            .expect("sql")
            .collect()
            .await
            .expect("collect");
        collect_sums(&batches)
    };
    assert_eq!(
        got,
        expected_sums(),
        "the stateless replica must serve committed data from Iceberg (no catalog.json)"
    );
}

/// Single-copy step 2: a stateless replica answers a **non-aggregation**
/// `SELECT *` over committed data straight from Iceberg, with NO local copy and
/// NO star-tree. The writer commits an append-only segment; the replica hydrates
/// (registering one native-scan segment per Iceberg data file) and serves the
/// full rows, a filtered subset (predicate pushdown over the step-1 bloom), and a
/// projection — all read from the Iceberg data files in S3.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a container runtime (podman/docker); pulls MinIO + iceberg-rest images. \
            Run with --ignored."]
async fn read_replica_serves_select_star_from_iceberg() {
    let env = IcebergTestEnv::start("replica-scan").await;
    let s3 = Arc::new(env.object_store_config.clone());

    // ── Writer: commit an APPEND-ONLY segment (no star-tree, no upsert config). ──
    let writer_sink = Arc::new(
        IcebergSink::connect(&env.sink_config())
            .await
            .expect("writer sink"),
    );
    writer_sink
        .commit_segment(SegmentCommit {
            table: "events",
            arrow_schema: &events_schema(),
            batches: &[events_batch()],
            segment_id: SEGMENT_ID,
            watermark: &OffsetWatermark::new("events", vec![(0, 100)]),
            schema_id: 0,
            // The step-1 bloom on `country` rides into the single Iceberg copy.
            write_config: SegmentWriteConfig {
                bloom_filter_columns: Some(&[rust_olap::catalog::BloomFilterColumnConfig {
                    column: "country".to_owned(),
                    fpp: 0.01,
                    ndv: None,
                }]),
                sorted_column: None,
                no_dictionary_columns: None,
            },
        })
        .await
        .expect("commit")
        .expect("snapshot");

    // ── Replica: fresh sink + empty temp dir (NO catalog.json, NO local copy). ──
    let replica_sink = Arc::new(
        IcebergSink::connect(&env.sink_config())
            .await
            .expect("replica sink"),
    );
    let replica_data_dir = tempfile::tempdir().expect("tmp").keep();
    let replica_config = ReadReplicaConfig {
        index_cache_bytes: 64 * 1024 * 1024,
        inverted_cache_bytes: 64 * 1024 * 1024,
        bloom_cache_bytes: 64 * 1024 * 1024,
        range_cache_bytes: 64 * 1024 * 1024,
        column_cache_bytes: 0,
        memory_limit_bytes: 0,
        memory_headroom_bytes: None,
        index_prefix: "flaredb-index".to_owned(),
    };
    let replica = build_engine(&replica_sink, &s3, &replica_data_dir, &replica_config)
        .await
        .expect("build read-replica engine purely from Iceberg");
    let ctx = replica.ctx;

    // (a) Full SELECT * — every committed row, served from the Iceberg data file.
    let full = ctx
        .sql("SELECT country, v FROM events ORDER BY country, v")
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");
    let mut expected = rows()
        .into_iter()
        .map(|(c, v)| (c.to_owned(), v))
        .collect::<Vec<_>>();
    expected.sort();
    assert_eq!(
        collect_rows(&full),
        expected,
        "replica SELECT * must return all committed rows from Iceberg (no local copy)"
    );

    // (b) Filtered SELECT — predicate pushdown (over the step-1 bloom) on country.
    let us = ctx
        .sql("SELECT country, v FROM events WHERE country = 'US' ORDER BY v")
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");
    assert_eq!(
        collect_rows(&us),
        vec![("US".to_owned(), 10), ("US".to_owned(), 30)],
        "filtered SELECT must return only matching committed rows"
    );

    // (c) Projection pushdown — a single column.
    let proj = ctx
        .sql("SELECT v FROM events ORDER BY v")
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");
    assert_eq!(
        proj[0].num_columns(),
        1,
        "projection must select one column"
    );
    let total: i64 = proj
        .iter()
        .flat_map(|b| {
            let v = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            (0..b.num_rows()).map(|i| v.value(i))
        })
        .sum();
    assert_eq!(total, 100, "projected column sums to the committed total");
}

/// Iceberg timestamp precision (boundary cast): the writer seals a table with a
/// `Timestamp(Millisecond)` column — which iceberg-rust cannot store (only µs/ns).
/// Without the fix the commit fails outright (`Unsupported Arrow data type:
/// Timestamp(ms)`). With it, the Iceberg copy stores µs, the `flaredb.ts_units`
/// property records the original precision, and the replica — purely from Iceberg,
/// no local config — serves `SELECT *` with the column back in **ms** (the native
/// scan auto-casts µs→ms via the table schema) and the original instants intact.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a container runtime (podman/docker); pulls MinIO + iceberg-rest images. \
            Run with --ignored."]
async fn read_replica_serves_ms_timestamp_from_iceberg() {
    use datafusion::arrow::array::{ArrayRef, StringArray, TimestampMillisecondArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema, TimeUnit};
    use datafusion::arrow::record_batch::RecordBatch;

    let env = IcebergTestEnv::start("replica-ms-ts").await;
    let s3 = Arc::new(env.object_store_config.clone());

    let schema: SchemaRef = Arc::new(ArrowSchema::new(vec![
        Field::new("country", DataType::Utf8, true),
        Field::new(
            "event_time",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
    ]));
    let ms_values = [1_700_000_000_001_i64, 1_700_000_000_002, 1_700_000_000_003];
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec!["US", "DE", "JP"])) as ArrayRef,
            Arc::new(TimestampMillisecondArray::from(ms_values.to_vec())) as ArrayRef,
        ],
    )
    .expect("batch");

    // ── Writer: seal an append-only segment with a ms timestamp column. ──
    let writer_sink = Arc::new(
        IcebergSink::connect(&env.sink_config())
            .await
            .expect("writer sink"),
    );
    writer_sink
        .commit_segment(SegmentCommit {
            table: "events",
            arrow_schema: &schema,
            batches: std::slice::from_ref(&batch),
            segment_id: SEGMENT_ID,
            watermark: &OffsetWatermark::new("events", vec![(0, 100)]),
            schema_id: 0,
            write_config: SegmentWriteConfig::default(),
        })
        .await
        .expect("commit must succeed for a ms-timestamp table")
        .expect("snapshot");

    // ── Replica: hydrate purely from Iceberg (no catalog.json, no local copy). ──
    let replica_sink = Arc::new(
        IcebergSink::connect(&env.sink_config())
            .await
            .expect("replica sink"),
    );
    let replica_data_dir = tempfile::tempdir().expect("tmp").keep();
    let replica_config = ReadReplicaConfig {
        index_cache_bytes: 64 * 1024 * 1024,
        inverted_cache_bytes: 64 * 1024 * 1024,
        bloom_cache_bytes: 64 * 1024 * 1024,
        range_cache_bytes: 64 * 1024 * 1024,
        column_cache_bytes: 0,
        memory_limit_bytes: 0,
        memory_headroom_bytes: None,
        index_prefix: "flaredb-index".to_owned(),
    };
    let replica = build_engine(&replica_sink, &s3, &replica_data_dir, &replica_config)
        .await
        .expect("build read-replica engine purely from Iceberg");
    let ctx = replica.ctx;

    let out = ctx
        .sql("SELECT event_time FROM events ORDER BY event_time")
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");

    // The replica serves the column in the declared ms precision, not Iceberg's µs.
    assert_eq!(
        out[0].schema().field(0).data_type(),
        &DataType::Timestamp(TimeUnit::Millisecond, None),
        "replica must serve the timestamp in declared ms precision (boundary cast)",
    );
    let col = out[0]
        .column(0)
        .as_any()
        .downcast_ref::<TimestampMillisecondArray>()
        .expect("event_time served as ms");
    let got: Vec<i64> = (0..col.len()).map(|i| col.value(i)).collect();
    assert_eq!(
        got,
        ms_values.to_vec(),
        "ms instants must survive the µs Iceberg round-trip",
    );
}

/// Replica upsert validity reconstructed from GROUND TRUTH (fix B), LIVE: a
/// stateless replica rebuilds the PK index from committed Iceberg data across
/// MULTIPLE segments (last-writer-wins) and derives each segment's still-current
/// rows — so a primary key superseded in a LATER segment is excluded from the
/// earlier one, with NO reliance on the shared/published validity bitmap. This
/// reproduces (and fixes) the real-world leak where the published bitmaps lagged
/// the writer and the replica resurrected ~11% superseded rows. The replica
/// publishes NO shared validity here — correctness comes purely from the data.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a container runtime (podman/docker); pulls MinIO + iceberg-rest images. \
            Run with --ignored."]
async fn read_replica_reconstructs_upsert_validity_from_iceberg_ground_truth() {
    let env = IcebergTestEnv::start("replica-upsert-gt").await;
    let s3 = Arc::new(env.object_store_config.clone());
    let schema = events_schema(); // country (PK), v

    let mk = |pairs: &[(&str, i64)]| -> RecordBatch {
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(
                    pairs.iter().map(|(c, _)| *c).collect::<Vec<_>>(),
                )) as ArrayRef,
                Arc::new(Int64Array::from(
                    pairs.iter().map(|(_, v)| *v).collect::<Vec<_>>(),
                )) as ArrayRef,
            ],
        )
        .expect("batch")
    };

    // ── Writer: PK=country; commit TWO segments where seg2 supersedes seg1's US
    //    and adds a new GB. No shared validity bitmap is published. ──
    let writer_sink = Arc::new(
        IcebergSink::connect(&env.sink_config())
            .await
            .expect("writer sink"),
    );
    // seg0 (oldest): US=1 @0 — its only row, later superseded → seg0 is FULLY DEAD.
    // (First commit creates the table.) Guards the "fully-superseded segment must
    // serve zero rows" case (an empty validity bitmap must be registered for it).
    writer_sink
        .commit_segment(SegmentCommit {
            table: "events",
            arrow_schema: &schema,
            batches: &[mk(&[("US", 1)])],
            segment_id: "events__p0__o050",
            watermark: &OffsetWatermark::new("events", vec![(0, 50)]),
            schema_id: 0,
            write_config: SegmentWriteConfig::default(),
        })
        .await
        .expect("commit seg0")
        .expect("snapshot");
    // seg1 (older): US=10 @0, DE=20 @1, JP=40 @2.
    writer_sink
        .commit_segment(SegmentCommit {
            table: "events",
            arrow_schema: &schema,
            batches: &[mk(&[("US", 10), ("DE", 20), ("JP", 40)])],
            segment_id: "events__p0__o100",
            watermark: &OffsetWatermark::new("events", vec![(0, 100)]),
            schema_id: 0,
            write_config: SegmentWriteConfig::default(),
        })
        .await
        .expect("commit seg1")
        .expect("snapshot");
    // seg2 (newer): US=99 @0 (supersedes seg1's US), GB=50 @1 (new PK).
    writer_sink
        .commit_segment(SegmentCommit {
            table: "events",
            arrow_schema: &schema,
            batches: &[mk(&[("US", 99), ("GB", 50)])],
            segment_id: "events__p0__o200",
            watermark: &OffsetWatermark::new("events", vec![(0, 200)]),
            schema_id: 0,
            write_config: SegmentWriteConfig::default(),
        })
        .await
        .expect("commit seg2")
        .expect("snapshot");
    // PK=country. Set after the table exists; no shared validity bitmap published.
    writer_sink
        .set_table_upsert_config(
            "events",
            &UpsertConfig {
                mode: UpsertMode::Full,
                primary_key_columns: vec!["country".to_owned()],
                comparison_column: None,
                max_entries: None,
            },
        )
        .await
        .expect("publish upsert config");

    // ── Replica: fresh sink + empty temp dir (NO local copy, NO shared bitmap). ──
    let replica_sink = Arc::new(
        IcebergSink::connect(&env.sink_config())
            .await
            .expect("replica sink"),
    );
    let replica_data_dir = tempfile::tempdir().expect("tmp").keep();
    let replica_config = ReadReplicaConfig {
        index_cache_bytes: 64 * 1024 * 1024,
        inverted_cache_bytes: 64 * 1024 * 1024,
        bloom_cache_bytes: 64 * 1024 * 1024,
        range_cache_bytes: 64 * 1024 * 1024,
        column_cache_bytes: 0,
        memory_limit_bytes: 0,
        memory_headroom_bytes: None,
        index_prefix: "flaredb-index".to_owned(),
    };
    let replica = build_engine(&replica_sink, &s3, &replica_data_dir, &replica_config)
        .await
        .expect("build read-replica engine purely from Iceberg");
    let ctx = replica.ctx;

    // SELECT *: one row per PK, latest version. US is 99 (not 10), no duplicate US.
    let full = ctx
        .sql("SELECT country, v FROM events ORDER BY country, v")
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");
    assert_eq!(
        collect_rows(&full),
        vec![
            ("DE".to_owned(), 20),
            ("GB".to_owned(), 50),
            ("JP".to_owned(), 40),
            ("US".to_owned(), 99),
        ],
        "replica must dedup across segments from ground truth (US superseded to 99)"
    );

    // COUNT(*) == distinct PK == 4 (the superseded US@0 must NOT leak).
    let cnt = ctx
        .sql("SELECT COUNT(*) FROM events")
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");
    let n = cnt[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count")
        .value(0);
    assert_eq!(
        n, 4,
        "COUNT(*) must equal 4 distinct PKs, not 5 physical rows"
    );

    // No primary key may appear more than once.
    let dups = ctx
        .sql("SELECT country FROM events GROUP BY country HAVING COUNT(*) > 1")
        .await
        .expect("sql")
        .collect()
        .await
        .expect("collect");
    let dup_rows: usize = dups.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(
        dup_rows, 0,
        "no primary key may appear twice on the replica"
    );
}

/// Collect `(country, v)` rows from `SELECT country, v` batches, sorted.
fn collect_rows(batches: &[RecordBatch]) -> Vec<(String, i64)> {
    let mut out: Vec<(String, i64)> = Vec::new();
    for b in batches {
        let c = b
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("country");
        let v = b
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("v");
        for i in 0..b.num_rows() {
            out.push((c.value(i).to_owned(), v.value(i)));
        }
    }
    out.sort();
    out
}

async fn await_ready(registry: &IcebergStarTreeRegistry, qualified: &str, timeout: Duration) {
    let start = Instant::now();
    loop {
        if registry.should_rewrite(qualified) {
            return;
        }
        assert!(
            start.elapsed() < timeout,
            "timed out waiting for owned star-tree '{qualified}'"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

// ───────────────────────── container harness ────────────────────────────────

struct IcebergTestEnv {
    _minio: testcontainers::ContainerAsync<GenericImage>,
    _mc: testcontainers::ContainerAsync<GenericImage>,
    _rest: testcontainers::ContainerAsync<GenericImage>,
    rest_uri: String,
    object_store_config: ObjectStorageConfig,
}

impl IcebergTestEnv {
    fn sink_config(&self) -> IcebergSinkConfig {
        IcebergSinkConfig {
            catalog_name: OWNED_CATALOG_NAME.to_owned(),
            uri: self.rest_uri.clone(),
            warehouse: format!("s3://{BUCKET}/wh"),
            namespace: NAMESPACE.to_owned(),
            object_store: self.object_store_config.clone(),
        }
    }

    async fn start(token: &str) -> Self {
        let uid = format!("{}-{token}", std::process::id());
        let network = format!("flaredb_iceberg_replica_test_{uid}");
        let minio_alias = format!("minio-{uid}");

        let minio = GenericImage::new(MINIO_IMAGE, MINIO_TAG)
            .with_exposed_port(ContainerPort::Tcp(9000))
            .with_wait_for(WaitFor::message_on_stderr("API:"))
            .with_env_var("MINIO_ROOT_USER", ACCESS_KEY)
            .with_env_var("MINIO_ROOT_PASSWORD", SECRET_KEY)
            .with_env_var("MINIO_DOMAIN", &minio_alias)
            .with_network(&network)
            .with_container_name(&minio_alias)
            .with_cmd(["server", "/data"])
            .start()
            .await
            .expect("MinIO container should start (is DOCKER_HOST pointed at podman?)");

        let minio_host_port = minio
            .get_host_port_ipv4(9000)
            .await
            .expect("MinIO host port");
        let minio_host = minio.get_host().await.expect("MinIO host");
        let minio_host_endpoint = format!("http://{minio_host}:{minio_host_port}");

        let mc = GenericImage::new("minio/mc", "latest")
            .with_entrypoint("/bin/sh")
            .with_wait_for(WaitFor::message_on_stdout("MC_BUCKET_READY"))
            .with_network(&network)
            .with_cmd([
                "-c".to_owned(),
                format!(
                    "until mc alias set m http://{minio_alias}:9000 {ACCESS_KEY} {SECRET_KEY}; \
                     do sleep 1; done; mc mb --ignore-existing m/{BUCKET} && \
                     echo MC_BUCKET_READY && sleep infinity"
                ),
            ])
            .start()
            .await
            .expect("mc bucket-init should create the warehouse bucket");

        let rest = GenericImage::new(REST_IMAGE, REST_TAG)
            .with_exposed_port(ContainerPort::Tcp(8181))
            .with_wait_for(WaitFor::message_on_stderr("Started ServerConnector"))
            .with_env_var("AWS_ACCESS_KEY_ID", ACCESS_KEY)
            .with_env_var("AWS_SECRET_ACCESS_KEY", SECRET_KEY)
            .with_env_var("AWS_REGION", REGION)
            .with_env_var(
                "CATALOG_CATALOG__IMPL",
                "org.apache.iceberg.jdbc.JdbcCatalog",
            )
            .with_env_var(
                "CATALOG_URI",
                "jdbc:sqlite:file:/tmp/iceberg_rest_mode=memory",
            )
            .with_env_var("CATALOG_WAREHOUSE", format!("s3://{BUCKET}/wh"))
            .with_env_var("CATALOG_IO__IMPL", "org.apache.iceberg.aws.s3.S3FileIO")
            .with_env_var("CATALOG_S3_ENDPOINT", format!("http://{minio_alias}:9000"))
            .with_env_var("CATALOG_S3_PATH__STYLE__ACCESS", "true")
            .with_network(&network)
            .start()
            .await
            .expect("iceberg-rest fixture should start");

        let rest_host_port = rest.get_host_port_ipv4(8181).await.expect("REST host port");
        let rest_host = rest.get_host().await.expect("REST host");
        let rest_uri = format!("http://{rest_host}:{rest_host_port}");

        let object_store_config = ObjectStorageConfig {
            endpoint: minio_host_endpoint,
            bucket: BUCKET.to_owned(),
            access_key_id: ACCESS_KEY.to_owned(),
            secret_access_key: SECRET_KEY.to_owned(),
            region: REGION.to_owned(),
            allow_http: true,
        };

        Self {
            _minio: minio,
            _mc: mc,
            _rest: rest,
            rest_uri,
            object_store_config,
        }
    }
}
