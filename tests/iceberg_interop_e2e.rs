// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Iceberg interoperability (FLA-253): a second, independent Iceberg
//! implementation reads the tables `FlareDB` writes, and `FlareDB` reads the
//! tables that implementation writes.
//!
//! The independent engine is **PyIceberg** (`scripts/iceberg-interop/`), a
//! test-only dependency: every other Iceberg test writes and reads through
//! `FlareDB`'s own code, so a mistake shared by both sides would pass. Here the
//! same table is read independently by PyIceberg and by `FlareDB`, and both
//! results must equal the same exact expected rows.
//!
//! # Catalog
//!
//! Both sides use a real `apache/iceberg-rest-fixture` REST catalog with a
//! `MinIO` warehouse, because a REST catalog is the only shared catalog
//! `FlareDB` can attach (`ATTACH ICEBERG CATALOG`) and write through
//! (`--iceberg-sink-uri`). Laptop mode's own file catalog is `FlareDB`-only by
//! design and `PyIceberg`'s `StaticTable` cannot be attached, so neither can
//! prove the other direction. The container images are the ones the existing
//! Iceberg end-to-end tests use (`apache/iceberg-rest-fixture:1.10.1` and MinIO
//! 2025.5.24; `minio/minio` is no longer published, so the same MinIO release
//! comes from `bitnamilegacy/minio`).
//!
//! # Requirements
//!
//! - A container runtime for `testcontainers` (Docker or podman; on podman set
//!   `DOCKER_HOST`/`TESTCONTAINERS_RYUK_DISABLED` as `docs/TESTING.md` describes).
//! - PyIceberg 0.12.0 in the pinned venv: run
//!   `scripts/iceberg-interop/setup-venv.sh`, or point
//!   `FLAREDB_ICEBERG_INTEROP_PYTHON` at an interpreter that has it.
//!
//! The tests are not `#[ignore]`d and run in the default suite. A missing
//! interpreter or container runtime **fails** the test with the setup command,
//! locally and in CI: nothing is skipped, so a local full-suite run and a review
//! see the same gate.
//!
//! # Types
//!
//! The append-only case covers every type FlareDB ingests for an Iceberg v2
//! table: signed and unsigned integers, floats, strings, dates, booleans, NULLs,
//! and millisecond and microsecond timestamps with and without a timezone.
//! Iceberg v2 has no nanosecond timestamp; FlareDB creates v2 tables and rejects
//! a declared `Timestamp(ns)` column at table creation, so that is an explicit
//! error, not a lossy mapping.
//!
//! # Values
//!
//! Cells are compared exactly, including NULLs: integers as decimal text,
//! floats as IEEE-754 bit patterns, decimals as unscaled integers, dates and
//! timestamps as epoch counts in their stored unit, strings as UTF-8. Rows are
//! sorted on the `id` key.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Date32Array, Date64Array, Decimal128Array, Float32Array,
    Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeStringArray, RecordBatch,
    StringArray, StringViewArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::prelude::SessionContext;
use serde::Deserialize;
use testcontainers::core::{ContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

use rust_olap::iceberg_attach::{attach_iceberg_catalog, parse_attach_iceberg_catalog};
use rust_olap::iceberg_sink::{
    IcebergSink, IcebergSinkConfig, OffsetWatermark, SegmentCommit, SegmentWriteConfig,
};
use rust_olap::object_storage::ObjectStorageConfig;
use rust_olap::table_settings::TableSettings;
use rust_olap::upsert::{UpsertConfig, UpsertMode};

/// `apache/iceberg-rest-fixture` — the independent REST catalog server (Java,
/// containerized) used by the existing Iceberg end-to-end tests.
const REST_IMAGE: &str = "apache/iceberg-rest-fixture";
const REST_TAG: &str = "1.10.1";
/// MinIO 2025.5.24. The `minio/minio` Docker Hub repository was removed, so the
/// same release comes from Bitnami's frozen legacy namespace; it is the server
/// FlareDB's S3 path is tested against elsewhere.
const MINIO_IMAGE: &str = "bitnamilegacy/minio";
const MINIO_TAG: &str = "2025.5.24";

const ACCESS_KEY: &str = "admin";
const SECRET_KEY: &str = "password";
const REGION: &str = "us-east-1";
const BUCKET: &str = "warehouse";
const WAREHOUSE_PREFIX: &str = "wh";
const NAMESPACE: &str = "interop";
const FLAREDB_TABLE: &str = "flaredb_written";
const PYICEBERG_TABLE: &str = "pyiceberg_written";
const UPSERT_TABLE: &str = "upserts";

// ---------------------------------------------------------------------------
// Tooling gates
// ---------------------------------------------------------------------------

/// The pinned PyIceberg interpreter, from `FLAREDB_ICEBERG_INTEROP_PYTHON`, the
/// venv named by `FLAREDB_ICEBERG_INTEROP_VENV`, or the venv
/// `scripts/iceberg-interop/setup-venv.sh` creates.
fn interop_python() -> PathBuf {
    if let Some(python) = std::env::var_os("FLAREDB_ICEBERG_INTEROP_PYTHON") {
        return PathBuf::from(python);
    }
    if let Some(venv) = std::env::var_os("FLAREDB_ICEBERG_INTEROP_VENV") {
        return PathBuf::from(venv).join("bin/python");
    }
    let cache = std::env::var_os("XDG_CACHE_HOME").map_or_else(
        || PathBuf::from(std::env::var_os("HOME").expect("HOME is set")).join(".cache"),
        PathBuf::from,
    );
    cache.join("flaredb/iceberg-interop-venv/bin/python")
}

/// Fail the test, never skip: a missing test tool must not hide the interop
/// check from a local full-suite run or a review. The message is the setup
/// command.
fn fail_missing_tool(message: &str) -> ! {
    panic!("FLA-253 interop test cannot run: {message}");
}

/// The pinned PyIceberg interpreter; fails the test when it is not installed.
fn require_pyiceberg() -> PathBuf {
    let python = interop_python();
    let installed = std::process::Command::new(&python)
        .args(["-c", "import pyiceberg, pyarrow"])
        .output()
        .is_ok_and(|output| output.status.success());
    if !installed {
        fail_missing_tool(&format!(
            "PyIceberg 0.12.0 is not installed for `{}`; run \
             scripts/iceberg-interop/setup-venv.sh (or set FLAREDB_ICEBERG_INTEROP_PYTHON)",
            python.display()
        ));
    }
    python
}

// ---------------------------------------------------------------------------
// REST catalog + MinIO warehouse stack
// ---------------------------------------------------------------------------

/// A REST catalog and its `MinIO` warehouse, both reachable from this process.
struct InteropStack {
    _minio: ContainerAsync<GenericImage>,
    _rest: ContainerAsync<GenericImage>,
    rest_uri: String,
    object_store: ObjectStorageConfig,
}

impl InteropStack {
    /// Start a private catalog on its own network, container names and ports so
    /// tests (and other agents on this machine) never collide.
    async fn start(test: &str) -> Result<Self> {
        // Docker resolves a container name only while it is a DNS label (at most
        // 63 characters), so the suffix is short and hex.
        let suffix = format!(
            "{:x}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock after the epoch")
                .as_nanos()
                % 0xffff_ffff
        );
        let network = format!("fdb-interop-{test}-{suffix}");
        let minio_name = format!("fdb-{test}-minio-{suffix}");
        assert!(
            minio_name.len() < 64,
            "container names must stay resolvable DNS labels: {minio_name}"
        );

        let minio = GenericImage::new(MINIO_IMAGE, MINIO_TAG)
            .with_exposed_port(ContainerPort::Tcp(9000))
            .with_wait_for(WaitFor::message_on_stderr("API:"))
            .with_env_var("MINIO_ROOT_USER", ACCESS_KEY)
            .with_env_var("MINIO_ROOT_PASSWORD", SECRET_KEY)
            // Bitnami's entrypoint creates the bucket before starting the server.
            .with_env_var("MINIO_DEFAULT_BUCKETS", BUCKET)
            .with_network(network.as_str())
            .with_container_name(minio_name.as_str())
            .start()
            .await
            .context("start the MinIO warehouse (is a container runtime available?)")?;

        let minio_host = minio.get_host().await.context("MinIO host")?;
        let minio_port = minio
            .get_host_port_ipv4(9000)
            .await
            .context("MinIO host port")?;
        let minio_endpoint = format!("http://{minio_host}:{minio_port}");

        let rest = GenericImage::new(REST_IMAGE, REST_TAG)
            .with_exposed_port(ContainerPort::Tcp(8181))
            // The fixture's JVM logs to stderr; the HTTP listener is up only
            // once Jetty reports this connector.
            .with_wait_for(WaitFor::message_on_stderr("Started ServerConnector"))
            .with_env_var("AWS_ACCESS_KEY_ID", ACCESS_KEY)
            .with_env_var("AWS_SECRET_ACCESS_KEY", SECRET_KEY)
            .with_env_var("AWS_REGION", REGION)
            .with_env_var(
                "CATALOG_CATALOG__IMPL",
                "org.apache.iceberg.jdbc.JdbcCatalog",
            )
            .with_env_var("CATALOG_URI", "jdbc:sqlite:file:/tmp/iceberg_rest_mode=memory")
            .with_env_var("CATALOG_WAREHOUSE", format!("s3://{BUCKET}/{WAREHOUSE_PREFIX}"))
            .with_env_var("CATALOG_IO__IMPL", "org.apache.iceberg.aws.s3.S3FileIO")
            // In-network alias so the catalog can reach the warehouse; clients
            // override it with the host-mapped endpoint below.
            .with_env_var("CATALOG_S3_ENDPOINT", format!("http://{minio_name}:9000"))
            .with_env_var("CATALOG_S3_PATH__STYLE__ACCESS", "true")
            .with_network(network.as_str())
            .start()
            .await
            .context("start the iceberg-rest fixture catalog")?;

        let rest_host = rest.get_host().await.context("REST catalog host")?;
        let rest_port = rest
            .get_host_port_ipv4(8181)
            .await
            .context("REST catalog host port")?;

        Ok(Self {
            _minio: minio,
            _rest: rest,
            rest_uri: format!("http://{rest_host}:{rest_port}"),
            object_store: ObjectStorageConfig {
                endpoint: minio_endpoint,
                bucket: BUCKET.to_owned(),
                access_key_id: ACCESS_KEY.to_owned(),
                secret_access_key: SECRET_KEY.to_owned(),
                region: REGION.to_owned(),
                allow_http: true,
            },
        })
    }

    fn warehouse(&self) -> String {
        format!("s3://{BUCKET}/{WAREHOUSE_PREFIX}")
    }

    /// The writer's REST sink — the same `IcebergSink::connect` the server's
    /// `--iceberg-sink-uri` path builds.
    async fn sink(&self) -> IcebergSink {
        IcebergSink::connect(&IcebergSinkConfig {
            catalog_name: "flaredb".to_owned(),
            uri: self.rest_uri.clone(),
            warehouse: self.warehouse(),
            namespace: NAMESPACE.to_owned(),
            object_store: self.object_store.clone(),
        })
        .await
        .expect("connect the FlareDB REST sink")
    }

    fn pyiceberg_args(&self, table: &str) -> Vec<String> {
        vec![
            "--uri".to_owned(),
            self.rest_uri.clone(),
            "--warehouse".to_owned(),
            self.warehouse(),
            "--s3-endpoint".to_owned(),
            self.object_store.endpoint.clone(),
            "--s3-access-key".to_owned(),
            self.object_store.access_key_id.clone(),
            "--s3-secret-key".to_owned(),
            self.object_store.secret_access_key.clone(),
            "--s3-region".to_owned(),
            self.object_store.region.clone(),
            "--table".to_owned(),
            format!("{NAMESPACE}.{table}"),
        ]
    }
}

async fn require_stack(test: &str) -> InteropStack {
    InteropStack::start(test).await.unwrap_or_else(|error| {
        fail_missing_tool(&format!(
            "no container runtime could start the REST catalog and MinIO: {error:#}. \
                 Start Docker or podman; docs/TESTING.md has the podman settings"
        ))
    })
}

// ---------------------------------------------------------------------------
// PyIceberg helper
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct PyIcebergRead {
    schema: Vec<PyIcebergField>,
    rows: Vec<Vec<String>>,
}

#[derive(Debug, Deserialize)]
struct PyIcebergField {
    name: String,
    #[serde(rename = "type")]
    field_type: String,
    required: bool,
}

/// Run `scripts/iceberg-interop/pyiceberg_interop.py <subcommand> ...` and parse
/// its JSON, failing the test with the child's stderr when it fails.
async fn run_pyiceberg(python: &Path, subcommand: &str, args: &[String]) -> serde_json::Value {
    let script =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("scripts/iceberg-interop/pyiceberg_interop.py");
    let output = tokio::process::Command::new(python)
        .arg(&script)
        .arg(subcommand)
        .args(args)
        .output()
        .await
        .unwrap_or_else(|error| panic!("run {}: {error}", script.display()));
    assert!(
        output.status.success(),
        "PyIceberg {subcommand} failed with {}\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    serde_json::from_slice(&output.stdout).unwrap_or_else(|error| {
        panic!(
            "PyIceberg {subcommand} did not print JSON: {error}\nstdout:\n{}",
            String::from_utf8_lossy(&output.stdout)
        )
    })
}

async fn pyiceberg_read(python: &Path, stack: &InteropStack, table: &str) -> PyIcebergRead {
    let value = run_pyiceberg(python, "read", &stack.pyiceberg_args(table)).await;
    serde_json::from_value(value).expect("PyIceberg read JSON shape")
}

// ---------------------------------------------------------------------------
// The interop dataset
// ---------------------------------------------------------------------------

/// The expected Iceberg schema, as the independent engine prints it. This is
/// `src/iceberg_schema.rs`'s documented storage mapping of the declared types.
fn expected_schema() -> Vec<(&'static str, &'static str)> {
    vec![
        ("id", "long"),
        ("i8", "int"),
        ("i16", "int"),
        ("i32", "int"),
        ("i64", "long"),
        ("u8", "int"),
        ("u16", "int"),
        ("u32", "long"),
        ("u64", "decimal(20, 0)"),
        ("f32", "float"),
        ("f64", "double"),
        ("s", "string"),
        ("day", "date"),
        ("day64", "date"),
        ("ts", "timestamp"),
        ("ts_us", "timestamp"),
        ("tstz", "timestamptz"),
        ("b", "boolean"),
    ]
}

/// The expected rows, in the stored (Iceberg) types, sorted on `id`.
///
/// Row 3 is NULL except the key. Row 2 holds the maximum of each signed type,
/// `f32::MAX` and `f64::MIN_POSITIVE`; row 4 holds negative zero for both
/// floats so the bit patterns must survive untouched.
fn expected_rows() -> Vec<Vec<String>> {
    fn row(cells: &[&str]) -> Vec<String> {
        cells.iter().map(|cell| (*cell).to_owned()).collect()
    }
    vec![
        row(&[
            "int:1",
            "int:-128",
            "int:-32768",
            "int:-2147483648",
            "int:-9223372036854775808",
            "int:255",
            "int:65535",
            "int:4294967295",
            "decimal:0:18446744073709551615",
            "float32:bfc00000",
            "float64:3fb999999999999a",
            "string:alpha",
            "date:1",
            "date:2",
            "timestamp:us:1000",
            "timestamp:us:7",
            "timestamptz:us:1797163200000000",
            "bool:true",
        ]),
        row(&[
            "int:2",
            "int:127",
            "int:32767",
            "int:2147483647",
            "int:9223372036854775807",
            "int:0",
            "int:0",
            "int:0",
            "decimal:0:0",
            "float32:7f7fffff",
            "float64:0010000000000000",
            "string:héllo → 世界",
            "date:0",
            "date:0",
            "timestamp:us:0",
            "timestamp:us:0",
            "timestamptz:us:0",
            "bool:false",
        ]),
        row(&[
            "int:3", "null", "null", "null", "null", "null", "null", "null", "null", "null",
            "null", "null", "null", "null", "null", "null", "null", "null",
        ]),
        row(&[
            "int:4",
            "int:0",
            "int:0",
            "int:0",
            "int:0",
            "int:0",
            "int:0",
            "int:0",
            "decimal:0:0",
            "float32:80000000",
            "float64:8000000000000000",
            "string:",
            "date:20800",
            "date:20800",
            "timestamp:us:1765632000123000",
            "timestamp:us:1797163200123000",
            "timestamptz:us:-1000000",
            "bool:true",
        ]),
    ]
}

/// `FlareDB`'s declared schema: every scalar type it ingests, in the types the
/// engine declares (the Iceberg copy is the mapped schema above).
fn declared_schema() -> SchemaRef {
    fn field(name: &str, data_type: DataType) -> Field {
        Field::new(name, data_type, true)
    }
    std::sync::Arc::new(Schema::new(vec![
        field("id", DataType::Int64),
        field("i8", DataType::Int8),
        field("i16", DataType::Int16),
        field("i32", DataType::Int32),
        field("i64", DataType::Int64),
        field("u8", DataType::UInt8),
        field("u16", DataType::UInt16),
        field("u32", DataType::UInt32),
        field("u64", DataType::UInt64),
        field("f32", DataType::Float32),
        field("f64", DataType::Float64),
        field("s", DataType::Utf8),
        field("day", DataType::Date32),
        field("day64", DataType::Date64),
        field("ts", DataType::Timestamp(TimeUnit::Millisecond, None)),
        field("ts_us", DataType::Timestamp(TimeUnit::Microsecond, None)),
        field(
            "tstz",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        ),
        field("b", DataType::Boolean),
    ]))
}

/// One day in milliseconds: `Date64` values are midnight-aligned so the
/// documented `Date64 -> date` mapping is exact.
const DAY_MS: i64 = 86_400_000;

/// The declared dataset, split into the two sealed segments (two snapshots).
fn declared_batches() -> (SchemaRef, Vec<RecordBatch>) {
    let schema = declared_schema();
    let columns: Vec<ArrayRef> = vec![
        std::sync::Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
        std::sync::Arc::new(Int8Array::from(vec![Some(-128), Some(127), None, Some(0)])),
        std::sync::Arc::new(Int16Array::from(vec![
            Some(-32768),
            Some(32767),
            None,
            Some(0),
        ])),
        std::sync::Arc::new(Int32Array::from(vec![
            Some(i32::MIN),
            Some(i32::MAX),
            None,
            Some(0),
        ])),
        std::sync::Arc::new(Int64Array::from(vec![
            Some(i64::MIN),
            Some(i64::MAX),
            None,
            Some(0),
        ])),
        std::sync::Arc::new(UInt8Array::from(vec![
            Some(u8::MAX),
            Some(0),
            None,
            Some(0),
        ])),
        std::sync::Arc::new(UInt16Array::from(vec![
            Some(u16::MAX),
            Some(0),
            None,
            Some(0),
        ])),
        std::sync::Arc::new(UInt32Array::from(vec![
            Some(u32::MAX),
            Some(0),
            None,
            Some(0),
        ])),
        std::sync::Arc::new(UInt64Array::from(vec![
            Some(u64::MAX),
            Some(0),
            None,
            Some(0),
        ])),
        std::sync::Arc::new(Float32Array::from(vec![
            Some(-1.5),
            Some(f32::MAX),
            None,
            Some(-0.0),
        ])),
        std::sync::Arc::new(Float64Array::from(vec![
            Some(0.1),
            Some(f64::MIN_POSITIVE),
            None,
            Some(-0.0),
        ])),
        std::sync::Arc::new(StringArray::from(vec![
            Some("alpha"),
            Some("héllo → 世界"),
            None,
            Some(""),
        ])),
        std::sync::Arc::new(Date32Array::from(vec![Some(1), Some(0), None, Some(20800)])),
        std::sync::Arc::new(Date64Array::from(vec![
            Some(2 * DAY_MS),
            Some(0),
            None,
            Some(20800 * DAY_MS),
        ])),
        std::sync::Arc::new(TimestampMillisecondArray::from(vec![
            Some(1),
            Some(0),
            None,
            Some(1_765_632_000_123),
        ])),
        std::sync::Arc::new(TimestampMicrosecondArray::from(vec![
            Some(7),
            Some(0),
            None,
            Some(1_797_163_200_123_000),
        ])),
        std::sync::Arc::new(
            TimestampMicrosecondArray::from(vec![
                Some(1_797_163_200_000_000),
                Some(0),
                None,
                Some(-1_000_000),
            ])
            .with_timezone("UTC"),
        ),
        std::sync::Arc::new(BooleanArray::from(vec![
            Some(true),
            Some(false),
            None,
            Some(true),
        ])),
    ];
    let all = RecordBatch::try_new(schema.clone(), columns).expect("interop dataset batch");
    let first = slice_batch(&all, 0, 2);
    let second = slice_batch(&all, 2, 2);
    (schema, vec![first, second])
}

fn slice_batch(batch: &RecordBatch, offset: usize, length: usize) -> RecordBatch {
    let columns: Vec<ArrayRef> = batch
        .columns()
        .iter()
        .map(|column| column.slice(offset, length))
        .collect();
    RecordBatch::try_new(batch.schema(), columns).expect("slice the interop dataset batch")
}

// ---------------------------------------------------------------------------
// Canonical values, read from either engine
// ---------------------------------------------------------------------------

/// Format one batch row set exactly as the PyIceberg helper does, sorted on the
/// `id` key. See the module docs for the cell form.
fn canonical_rows(batches: &[RecordBatch]) -> Vec<Vec<String>> {
    let mut rows: Vec<Vec<String>> = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            rows.push(
                (0..batch.num_columns())
                    .map(|column| canonical_value(batch.column(column), row))
                    .collect(),
            );
        }
    }
    rows.sort_by_key(|row| key_of(&row[0]));
    rows
}

fn key_of(cell: &str) -> i64 {
    cell.strip_prefix("int:")
        .and_then(|value| value.parse().ok())
        .unwrap_or_else(|| panic!("the interop key column must be a non-null integer, got {cell}"))
}

fn canonical_value(array: &ArrayRef, row: usize) -> String {
    if array.is_null(row) {
        return "null".to_owned();
    }
    macro_rules! downcast {
        ($ty:ty) => {
            array.as_any().downcast_ref::<$ty>().unwrap_or_else(|| {
                panic!("downcast {:?} to {}", array.data_type(), stringify!($ty))
            })
        };
    }
    match array.data_type() {
        DataType::Boolean => format!("bool:{}", downcast!(BooleanArray).value(row)),
        DataType::Int8 => format!("int:{}", downcast!(Int8Array).value(row)),
        DataType::Int16 => format!("int:{}", downcast!(Int16Array).value(row)),
        DataType::Int32 => format!("int:{}", downcast!(Int32Array).value(row)),
        DataType::Int64 => format!("int:{}", downcast!(Int64Array).value(row)),
        DataType::UInt8 => format!("uint:{}", downcast!(UInt8Array).value(row)),
        DataType::UInt16 => format!("uint:{}", downcast!(UInt16Array).value(row)),
        DataType::UInt32 => format!("uint:{}", downcast!(UInt32Array).value(row)),
        DataType::UInt64 => format!("uint:{}", downcast!(UInt64Array).value(row)),
        DataType::Float32 => {
            format!(
                "float32:{:08x}",
                downcast!(Float32Array).value(row).to_bits()
            )
        }
        DataType::Float64 => {
            format!(
                "float64:{:016x}",
                downcast!(Float64Array).value(row).to_bits()
            )
        }
        DataType::Utf8 => format!("string:{}", downcast!(StringArray).value(row)),
        DataType::LargeUtf8 => format!("string:{}", downcast!(LargeStringArray).value(row)),
        DataType::Utf8View => format!("string:{}", downcast!(StringViewArray).value(row)),
        DataType::Date32 => format!("date:{}", downcast!(Date32Array).value(row)),
        DataType::Timestamp(unit, timezone) => {
            let value = match unit {
                TimeUnit::Second => downcast!(TimestampSecondArray).value(row),
                TimeUnit::Millisecond => downcast!(TimestampMillisecondArray).value(row),
                TimeUnit::Microsecond => downcast!(TimestampMicrosecondArray).value(row),
                TimeUnit::Nanosecond => downcast!(TimestampNanosecondArray).value(row),
            };
            let kind = if timezone.is_some() {
                "timestamptz"
            } else {
                "timestamp"
            };
            format!("{kind}:{}:{value}", unit_name(unit))
        }
        DataType::Decimal128(_, scale) => {
            format!("decimal:{scale}:{}", downcast!(Decimal128Array).value(row))
        }
        other => panic!("the interop test cannot compare Arrow type {other}"),
    }
}

fn unit_name(unit: &TimeUnit) -> &'static str {
    match unit {
        TimeUnit::Second => "s",
        TimeUnit::Millisecond => "ms",
        TimeUnit::Microsecond => "us",
        TimeUnit::Nanosecond => "ns",
    }
}

// ---------------------------------------------------------------------------
// FlareDB's own read: the attached catalog
// ---------------------------------------------------------------------------

/// `SELECT *` through `ATTACH ICEBERG CATALOG`, i.e. exactly how a FlareDB user
/// reads a foreign Iceberg table, with the host-mapped S3 config FlareDB takes.
async fn flaredb_rows(stack: &InteropStack, table: &str) -> Vec<Vec<String>> {
    let ctx = SessionContext::new();
    let attach = format!(
        "ATTACH ICEBERG CATALOG lake OPTIONS (uri='{}', warehouse='{}')",
        stack.rest_uri,
        stack.warehouse()
    );
    let request = parse_attach_iceberg_catalog(&attach)
        .expect("ATTACH ICEBERG CATALOG parses")
        .expect("it is an attach statement");
    attach_iceberg_catalog(&ctx, &request, Some(&stack.object_store))
        .await
        .expect("FlareDB attaches the REST catalog");
    let batches = ctx
        .sql(&format!(
            "SELECT * FROM lake.{NAMESPACE}.{table} ORDER BY id"
        ))
        .await
        .expect("the attached table plans")
        .collect()
        .await
        .expect("the attached table runs");
    canonical_rows(&batches)
}

fn assert_pyiceberg_read(read: &PyIcebergRead) {
    let actual_schema: Vec<(&str, &str)> = read
        .schema
        .iter()
        .map(|field| (field.name.as_str(), field.field_type.as_str()))
        .collect();
    assert_eq!(
        actual_schema,
        expected_schema(),
        "PyIceberg's Iceberg schema must be src/iceberg_schema.rs's documented mapping"
    );
    assert!(
        read.schema.iter().all(|field| !field.required),
        "every interop column is declared nullable: {:?}",
        read.schema
    );
    assert_eq!(
        read.rows,
        expected_rows(),
        "PyIceberg's rows must equal the exact expected interop rows"
    );
}

// ---------------------------------------------------------------------------
// Both directions, one catalog and one container start
// ---------------------------------------------------------------------------

/// One REST catalog and MinIO serve both directions, so a run pays for one
/// container start and one image set.
///
/// 1. FlareDB's REST sink writes an append-only table over every scalar type the
///    engine ingests, in two sealed segments; PyIceberg and FlareDB's own
///    `SELECT *` must both return the exact expected rows.
/// 2. PyIceberg writes an append-only table with the same mapped column types, in
///    two snapshots; FlareDB attaches the catalog and its `SELECT *` must equal
///    PyIceberg's own read: the exact expected rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flaredb_and_pyiceberg_read_the_same_append_only_tables() {
    let python = require_pyiceberg();
    let stack = require_stack("interop").await;

    // ── FlareDB writes; the other engine and FlareDB must both read it ──────
    let (schema, batches) = declared_batches();
    let sink = stack.sink().await;
    sink.create_iceberg_table(
        FLAREDB_TABLE,
        schema.as_ref(),
        &TableSettings::default(),
        "flaredb-253-native-uuid",
    )
    .await
    .expect("FlareDB creates the owned Iceberg table");

    for (segment, batch) in batches.iter().enumerate() {
        let watermark = OffsetWatermark::new(FLAREDB_TABLE, vec![(0, segment as i64)]);
        sink.commit_segment(SegmentCommit {
            table: FLAREDB_TABLE,
            arrow_schema: &schema,
            batches: std::slice::from_ref(batch),
            segment_id: &format!("fla253-segment-{segment}"),
            watermark: &watermark,
            schema_id: 0,
            write_config: SegmentWriteConfig::default(),
        })
        .await
        .expect("FlareDB commits the sealed segment to Iceberg")
        .expect("a fresh segment commits a snapshot");
    }

    let read = pyiceberg_read(&python, &stack, FLAREDB_TABLE).await;
    assert_pyiceberg_read(&read);
    assert_eq!(
        flaredb_rows(&stack, FLAREDB_TABLE).await,
        expected_rows(),
        "FlareDB's SELECT * over the table it wrote must equal the expected rows"
    );

    // ── The other engine writes; FlareDB must read it ───────────────────────
    let written = run_pyiceberg(&python, "write", &stack.pyiceberg_args(PYICEBERG_TABLE)).await;
    assert_eq!(
        written
            .get("table")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned),
        Some(format!("{NAMESPACE}.{PYICEBERG_TABLE}")),
        "PyIceberg must create the requested interop table"
    );

    let read = pyiceberg_read(&python, &stack, PYICEBERG_TABLE).await;
    assert_pyiceberg_read(&read);
    assert_eq!(
        flaredb_rows(&stack, PYICEBERG_TABLE).await,
        expected_rows(),
        "FlareDB's SELECT * over the table PyIceberg wrote must equal the expected rows"
    );
}

/// An upsert table keeps its latest-version validity in FlareDB's memory only;
/// no Iceberg delete files are written yet, so another engine still sees the
/// superseded row. This asserts the post-FLA-254 contract and is ignored until
/// deletes are committed to Iceberg.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "FLA-254: upsert deletes are not written to Iceberg"]
async fn upsert_table_pyiceberg_sees_only_the_latest_version_per_key() {
    let python = require_pyiceberg();
    let stack = require_stack("upsert").await;

    let schema: SchemaRef = std::sync::Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("v", DataType::Utf8, true),
    ]));
    let settings = TableSettings {
        upsert: Some(UpsertConfig {
            mode: UpsertMode::Full,
            primary_key_columns: vec!["id".to_owned()],
            comparison_column: None,
            max_entries: None,
        }),
        ..TableSettings::default()
    };
    let sink = stack.sink().await;
    sink.create_iceberg_table(
        UPSERT_TABLE,
        schema.as_ref(),
        &settings,
        "flaredb-253-upsert-uuid",
    )
    .await
    .expect("FlareDB creates the owned upsert table");

    // The same key arrives twice; FlareDB's upsert keeps only the latest.
    let first = RecordBatch::try_new(
        schema.clone(),
        vec![
            std::sync::Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
            std::sync::Arc::new(StringArray::from(vec!["one", "two-old"])) as ArrayRef,
        ],
    )
    .expect("first upsert segment");
    let second = RecordBatch::try_new(
        schema.clone(),
        vec![
            std::sync::Arc::new(Int64Array::from(vec![2, 3])) as ArrayRef,
            std::sync::Arc::new(StringArray::from(vec!["two-latest", "three"])) as ArrayRef,
        ],
    )
    .expect("second upsert segment");

    for (segment, batch) in [first, second].iter().enumerate() {
        let watermark = OffsetWatermark::new(UPSERT_TABLE, vec![(0, segment as i64)]);
        sink.commit_segment(SegmentCommit {
            table: UPSERT_TABLE,
            arrow_schema: &schema,
            batches: std::slice::from_ref(batch),
            segment_id: &format!("fla253-upsert-{segment}"),
            watermark: &watermark,
            schema_id: 0,
            write_config: SegmentWriteConfig::default(),
        })
        .await
        .expect("FlareDB commits the sealed upsert segment")
        .expect("a fresh segment commits a snapshot");
    }

    let read = pyiceberg_read(&python, &stack, UPSERT_TABLE).await;
    let expected = vec![
        vec!["int:1".to_owned(), "string:one".to_owned()],
        vec!["int:2".to_owned(), "string:two-latest".to_owned()],
        vec!["int:3".to_owned(), "string:three".to_owned()],
    ];
    assert_eq!(
        read.rows, expected,
        "the other engine must see only the latest version per key"
    );
}
