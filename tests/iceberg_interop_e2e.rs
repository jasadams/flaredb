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
//! `MinIO` warehouse (`tests/common/iceberg_rest_stack.rs`), because a REST
//! catalog is the only shared catalog `FlareDB` can attach
//! (`ATTACH ICEBERG CATALOG`), write through (`--iceberg-sink-uri`) and recover
//! its owned tables from. Laptop mode's own file catalog is `FlareDB`-only by
//! design and `PyIceberg`'s `StaticTable` cannot be attached, so neither can
//! prove the other direction.
//!
//! # Reads compared
//!
//! 1. FlareDB's **owned** read path (`load_catalog_from_iceberg` + recovery +
//!    the production query session) restores the declared types from the
//!    `flaredb.declared_schema` property (UInt64 from decimal(20,0), second and
//!    millisecond timestamps from microseconds, Date64 from date, Utf8View from
//!    string). It must return the declared input rows, and mapping those rows
//!    through [`rust_olap::iceberg_schema`] must give the stored rows.
//! 2. `ATTACH ICEBERG CATALOG` returns the stored Iceberg types.
//! 3. PyIceberg returns the stored Iceberg types.
//!
//! # Requirements
//!
//! - A container runtime for `testcontainers` (Docker or podman; the podman
//!   settings are in `docs/ICEBERG.md`).
//! - The pinned venv from `scripts/iceberg-interop/setup-venv.sh`: PyIceberg
//!   0.12.0 and pyarrow 26.0.1 exactly. `FLAREDB_ICEBERG_INTEROP_PYTHON` selects
//!   another interpreter, `FLAREDB_ICEBERG_INTEROP_VENV` another venv.
//!
//! A missing interpreter, a wrong version or a missing container runtime
//! **fails** the test with the setup command, locally and in CI: nothing is
//! skipped, so a local full-suite run and a review see the same gate. The
//! PyIceberg child is killed after [`PYICEBERG_TIMEOUT`] so a stalled catalog
//! cannot hang CI.
//!
//! # Types
//!
//! Both FlareDB write paths are covered.
//!
//! - Streaming ingest (the seal path the Kafka task runs): Boolean,
//!   Int8/Int16/Int32/Int64, UInt8/UInt16/UInt32/UInt64, Float32/Float64, Utf8,
//!   Utf8View, `List<Utf8>`, Date32, Date64, Timestamp(second, millisecond,
//!   microsecond, and microsecond with UTC), plus NULLs.
//! - `.load` (`file_load::load_file` -> `seal_segment`, exactly as the REPL runs
//!   it): Decimal128(10, 2), BinaryView, Time64(microsecond), Struct,
//!   `List<Int64>`, FixedSizeBinary(2), plus NULLs.
//!
//! Not covered, with the real reason: Timestamp(nanosecond) — Iceberg v2 has no
//! nanosecond timestamp and FlareDB rejects a declared `Timestamp(ns)` column at
//! table creation instead of mapping it lossily; LargeUtf8 — the file read
//! returns it as Utf8View, which the streaming case covers. `docs/TESTING.md`
//! records the same list for the suite.
//!
//! # Values
//!
//! Cells are compared exactly, including NULLs and list elements: integers as
//! decimal text, floats as IEEE-754 bit patterns, decimals as unscaled integers,
//! dates and timestamps as epoch counts in their type's unit, strings as UTF-8.
//! Rows are sorted on the `id` key.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use datafusion::arrow::array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array,
    Decimal128Array, FixedSizeBinaryArray, Float32Array, Float64Array, Int8Array, Int16Array,
    Int32Array, Int64Array, Int64Builder, LargeBinaryArray, ListArray, ListBuilder, RecordBatch,
    StringArray, StringBuilder, StringViewArray, StructArray, Time64MicrosecondArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampSecondArray, UInt8Array,
    UInt16Array, UInt32Array, UInt64Array,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};
use datafusion::prelude::SessionContext;
use serde::Deserialize;
use tempfile::TempDir;
use tokio::io::AsyncReadExt as _;

use rust_olap::bitmap_registry::new_bitmap_registry;
use rust_olap::committed_recovery::{
    RecoveryTargets, load_catalog_from_iceberg, recover_committed_tables,
};
use rust_olap::file_load::{LoadRegistries, load_file};
use rust_olap::iceberg_attach::{attach_iceberg_catalog, parse_attach_iceberg_catalog};
use rust_olap::iceberg_schema::{
    cast_batch_to_schema, normalize_arrow_schema_for_iceberg, normalize_scalar_types_for_iceberg,
};
use rust_olap::iceberg_sink::{
    IcebergSink, IcebergSinkConfig, OffsetWatermark, SegmentCommit, SegmentWriteConfig,
};
use rust_olap::index_cache::{BloomFilterCache, InvertedIndexCache, StarTreeIndexCache};
use rust_olap::ingestion::mutable_segment::MutableSegment;
use rust_olap::ingestion::mutable_table_provider::MutableTableProvider;
use rust_olap::ingestion::publish::SealedPublication;
use rust_olap::managed_query::ManagedQuery;
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
use rust_olap::table_provider::SegmentTable;
use rust_olap::table_settings::TableSettings;
use rust_olap::upsert::manager::Admission;
use rust_olap::upsert::{UpsertConfig, UpsertMode, new_pk_index_registry, shared_manager};

#[path = "common/iceberg_rest_stack.rs"]
mod iceberg_rest_stack;

mod common;

use iceberg_rest_stack::IcebergRestStack;

/// The exact interpreter versions the tests require; keep in step with
/// `scripts/iceberg-interop/{requirements,constraints}.txt` and the version gate
/// in [`require_pyiceberg`].
const PYICEBERG_VERSION: &str = "0.12.0";
const PYARROW_VERSION: &str = "26.0.1";
/// A stalled catalog must fail the test, not hang CI.
const PYICEBERG_TIMEOUT: Duration = Duration::from_secs(120);

/// FlareDB's own namespace: every owned table lives here, so Iceberg recovery
/// (`list_owned_tables`) never sees a foreign one.
const NAMESPACE: &str = "interop";
/// The namespace PyIceberg writes its tables in, kept apart so FlareDB's owned
/// catalog recovery never tries to load a foreign table.
const PYICEBERG_NAMESPACE: &str = "pyiceberg";
const FLAREDB_TABLE: &str = "flaredb_written";
const LOAD_TABLE: &str = "loaded_written";
const PYICEBERG_TABLE: &str = "pyiceberg_written";
const PYICEBERG_NESTED_TABLE: &str = "pyiceberg_nested";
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
/// check from a local full-suite run or a review.
fn fail_missing_tool(message: &str) -> ! {
    panic!("FLA-253 interop test cannot run: {message}");
}

/// The setup command every tooling failure names.
const SETUP_COMMAND: &str = "run scripts/iceberg-interop/setup-venv.sh";

/// The pinned PyIceberg interpreter with the exact pinned versions; fails the
/// test otherwise.
fn require_pyiceberg() -> PathBuf {
    let python = interop_python();
    let output = std::process::Command::new(&python)
        .args([
            "-c",
            "import pyiceberg, pyarrow; \
             print(pyiceberg.__version__); print(pyarrow.__version__)",
        ])
        .output();
    let Ok(output) = output else {
        fail_missing_tool(&format!(
            "PyIceberg is not installed for `{}`; {SETUP_COMMAND} (or set \
             FLAREDB_ICEBERG_INTEROP_PYTHON)",
            python.display()
        ));
    };
    let versions = String::from_utf8_lossy(&output.stdout);
    let mut lines = versions.lines();
    let pyiceberg = lines.next().unwrap_or("<missing>").trim();
    let pyarrow = lines.next().unwrap_or("<missing>").trim();
    if !output.status.success() || pyiceberg != PYICEBERG_VERSION || pyarrow != PYARROW_VERSION {
        fail_missing_tool(&format!(
            "`{}` has PyIceberg {pyiceberg} / pyarrow {pyarrow}, but the tests require \
             PyIceberg {PYICEBERG_VERSION} / pyarrow {PYARROW_VERSION}; {SETUP_COMMAND}",
            python.display()
        ));
    }
    python
}

async fn require_stack(test: &str) -> IcebergRestStack {
    IcebergRestStack::start(test).await.unwrap_or_else(|error| {
        fail_missing_tool(&format!(
            "could not start the REST catalog and MinIO (container runtime or image pull \
             failure): {error:#}. Start Docker or podman; docs/ICEBERG.md has the podman settings"
        ))
    })
}

// ---------------------------------------------------------------------------
// PyIceberg helper
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct PyIcebergRead {
    schema: Vec<PyIcebergField>,
    arrow_schema: Vec<PyArrowField>,
    rows: Vec<Vec<String>>,
}

#[derive(Debug, Deserialize)]
struct PyArrowField {
    name: String,
    #[serde(rename = "type")]
    field_type: String,
}

#[derive(Debug, Deserialize)]
struct PyIcebergField {
    name: String,
    #[serde(rename = "type")]
    field_type: String,
    required: bool,
}

/// `scripts/iceberg-interop/pyiceberg_interop.py <subcommand> ...` through the
/// pinned interpreter, parsed as JSON. The child is killed after
/// [`PYICEBERG_TIMEOUT`]; a failure or timeout names the subcommand.
async fn run_pyiceberg(python: &Path, subcommand: &str, args: &[String]) -> serde_json::Value {
    let script =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("scripts/iceberg-interop/pyiceberg_interop.py");
    let mut child = tokio::process::Command::new(python)
        .arg(&script)
        .arg(subcommand)
        .args(args)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap_or_else(|error| panic!("spawn {} {subcommand}: {error}", script.display()));
    let mut stdout = child.stdout.take().expect("piped stdout");
    let mut stderr = child.stderr.take().expect("piped stderr");
    let stdout_task = tokio::spawn(async move {
        let mut buffer = Vec::new();
        let _ = stdout.read_to_end(&mut buffer).await;
        buffer
    });
    let stderr_task = tokio::spawn(async move {
        let mut buffer = Vec::new();
        let _ = stderr.read_to_end(&mut buffer).await;
        buffer
    });
    let status = match tokio::time::timeout(PYICEBERG_TIMEOUT, child.wait()).await {
        Ok(status) => status.expect("wait for the PyIceberg child"),
        Err(_) => {
            let _ = child.start_kill();
            let _ = child.wait().await;
            let stderr = stderr_task.await.expect("stderr reader");
            panic!(
                "PyIceberg {subcommand} did not finish within {}s (child killed); stderr:\n{}",
                PYICEBERG_TIMEOUT.as_secs(),
                String::from_utf8_lossy(&stderr)
            );
        }
    };
    let stdout = stdout_task.await.expect("stdout reader");
    let stderr = stderr_task.await.expect("stderr reader");
    assert!(
        status.success(),
        "PyIceberg {subcommand} failed with {status}\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&stdout),
        String::from_utf8_lossy(&stderr),
    );
    serde_json::from_slice(&stdout).unwrap_or_else(|error| {
        panic!(
            "PyIceberg {subcommand} did not print JSON: {error}\nstdout:\n{}",
            String::from_utf8_lossy(&stdout)
        )
    })
}

async fn pyiceberg_read(python: &Path, stack: &IcebergRestStack, table: &str) -> PyIcebergRead {
    let value = run_pyiceberg(python, "read", &pyiceberg_args(stack, table)).await;
    serde_json::from_value(value).expect("PyIceberg read JSON shape")
}

fn assert_pyiceberg_arrow_schema(read: &PyIcebergRead, expected: &[(&str, &str)]) {
    let actual: Vec<(&str, &str)> = read
        .arrow_schema
        .iter()
        .map(|field| (field.name.as_str(), field.field_type.as_str()))
        .collect();
    assert_eq!(
        actual, expected,
        "PyIceberg's Arrow schema over the table must match the stored types"
    );
}

/// `--` arguments for the PyIceberg helper; `table` is a full
/// `namespace.table` identifier.
fn pyiceberg_args(stack: &IcebergRestStack, table: &str) -> Vec<String> {
    vec![
        "--uri".to_owned(),
        stack.rest_uri.clone(),
        "--warehouse".to_owned(),
        stack.warehouse(),
        "--s3-endpoint".to_owned(),
        stack.object_store.endpoint.clone(),
        "--s3-access-key".to_owned(),
        stack.object_store.access_key_id.clone(),
        "--s3-secret-key".to_owned(),
        stack.object_store.secret_access_key.clone(),
        "--s3-region".to_owned(),
        stack.object_store.region.clone(),
        "--table".to_owned(),
        table.to_owned(),
    ]
}

/// The writer's REST sink — the same `IcebergSink::connect` the server's
/// `--iceberg-sink-uri` path builds.
async fn flaredb_sink(stack: &IcebergRestStack) -> IcebergSink {
    IcebergSink::connect(&IcebergSinkConfig {
        catalog_name: "flaredb".to_owned(),
        uri: stack.rest_uri.clone(),
        warehouse: stack.warehouse(),
        namespace: NAMESPACE.to_owned(),
        object_store: stack.object_store.clone(),
    })
    .await
    .expect("connect the FlareDB REST sink")
}

// ---------------------------------------------------------------------------
// The interop dataset
// ---------------------------------------------------------------------------

/// The expected Iceberg schema, as the independent engine prints it: the
/// documented storage mapping of the declared types (`src/iceberg_schema.rs`).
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
        ("s_view", "string"),
        ("tags", "list<string>"),
        ("day", "date"),
        ("day64", "date"),
        ("ts", "timestamp"),
        ("ts_s", "timestamp"),
        ("ts_us", "timestamp"),
        ("tstz", "timestamptz"),
        ("b", "boolean"),
    ]
}

/// The expected stored rows (Iceberg types), sorted on `id`.
///
/// Row 3 is NULL except the key. Row 2 holds the maximum of each signed type,
/// `f32::MAX` and `f64::MIN_POSITIVE`; row 4 holds negative zero for both floats,
/// an empty string, and a list with a NULL element.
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
            "string:viewα",
            "list:[string:red,string:blue]",
            "date:1",
            "date:2",
            "timestamp:us:1000",
            "timestamp:us:2000000",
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
            "string:viewβ",
            "list:[]",
            "date:0",
            "date:0",
            "timestamp:us:0",
            "timestamp:us:0",
            "timestamp:us:0",
            "timestamptz:us:0",
            "bool:false",
        ]),
        row(&[
            "int:3", "null", "null", "null", "null", "null", "null", "null", "null", "null",
            "null", "null", "null", "null", "null", "null", "null", "null", "null", "null", "null",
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
            "string:",
            "list:[null,string:z]",
            "date:20800",
            "date:20800",
            "timestamp:us:1765632000123000",
            "timestamp:us:-1000000",
            "timestamp:us:1797163200123000",
            "timestamptz:us:-1000000",
            "bool:true",
        ]),
    ]
}

/// The same rows as FlareDB's declared types — what the owned read path must
/// return before the documented mapping is applied.
fn expected_declared_rows() -> Vec<Vec<String>> {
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
            "uint:255",
            "uint:65535",
            "uint:4294967295",
            "uint:18446744073709551615",
            "float32:bfc00000",
            "float64:3fb999999999999a",
            "string:alpha",
            "string:viewα",
            "list:[string:red,string:blue]",
            "date:1",
            "date64:172800000",
            "timestamp:ms:1",
            "timestamp:s:2",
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
            "uint:0",
            "uint:0",
            "uint:0",
            "uint:0",
            "float32:7f7fffff",
            "float64:0010000000000000",
            "string:héllo → 世界",
            "string:viewβ",
            "list:[]",
            "date:0",
            "date64:0",
            "timestamp:ms:0",
            "timestamp:s:0",
            "timestamp:us:0",
            "timestamptz:us:0",
            "bool:false",
        ]),
        row(&[
            "int:3", "null", "null", "null", "null", "null", "null", "null", "null", "null",
            "null", "null", "null", "null", "null", "null", "null", "null", "null", "null", "null",
        ]),
        row(&[
            "int:4",
            "int:0",
            "int:0",
            "int:0",
            "int:0",
            "uint:0",
            "uint:0",
            "uint:0",
            "uint:0",
            "float32:80000000",
            "float64:8000000000000000",
            "string:",
            "string:",
            "list:[null,string:z]",
            "date:20800",
            "date64:1797120000000",
            "timestamp:ms:1765632000123",
            "timestamp:s:-1",
            "timestamp:us:1797163200123000",
            "timestamptz:us:-1000000",
            "bool:true",
        ]),
    ]
}

fn list_type() -> DataType {
    DataType::List(Arc::new(Field::new("element", DataType::Utf8, true)))
}

/// FlareDB's declared schema: every type it ingests, in the types the engine
/// declares (the Iceberg copy is the mapped schema above).
fn declared_schema() -> SchemaRef {
    fn field(name: &str, data_type: DataType) -> Field {
        Field::new(name, data_type, true)
    }
    Arc::new(Schema::new(vec![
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
        field("s_view", DataType::Utf8View),
        field("tags", list_type()),
        field("day", DataType::Date32),
        field("day64", DataType::Date64),
        field("ts", DataType::Timestamp(TimeUnit::Millisecond, None)),
        field("ts_s", DataType::Timestamp(TimeUnit::Second, None)),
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
    let mut tags = ListBuilder::new(StringBuilder::new()).with_field(Arc::new(Field::new(
        "element",
        DataType::Utf8,
        true,
    )));
    tags.values().append_value("red");
    tags.values().append_value("blue");
    tags.append(true);
    tags.append(true); // row 2: empty list
    tags.append(false); // row 3: NULL list
    tags.values().append_null();
    tags.values().append_value("z");
    tags.append(true); // row 4: [NULL, "z"]

    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
        Arc::new(Int8Array::from(vec![Some(-128), Some(127), None, Some(0)])),
        Arc::new(Int16Array::from(vec![
            Some(-32768),
            Some(32767),
            None,
            Some(0),
        ])),
        Arc::new(Int32Array::from(vec![
            Some(i32::MIN),
            Some(i32::MAX),
            None,
            Some(0),
        ])),
        Arc::new(Int64Array::from(vec![
            Some(i64::MIN),
            Some(i64::MAX),
            None,
            Some(0),
        ])),
        Arc::new(UInt8Array::from(vec![
            Some(u8::MAX),
            Some(0),
            None,
            Some(0),
        ])),
        Arc::new(UInt16Array::from(vec![
            Some(u16::MAX),
            Some(0),
            None,
            Some(0),
        ])),
        Arc::new(UInt32Array::from(vec![
            Some(u32::MAX),
            Some(0),
            None,
            Some(0),
        ])),
        Arc::new(UInt64Array::from(vec![
            Some(u64::MAX),
            Some(0),
            None,
            Some(0),
        ])),
        Arc::new(Float32Array::from(vec![
            Some(-1.5),
            Some(f32::MAX),
            None,
            Some(-0.0),
        ])),
        Arc::new(Float64Array::from(vec![
            Some(0.1),
            Some(f64::MIN_POSITIVE),
            None,
            Some(-0.0),
        ])),
        Arc::new(StringArray::from(vec![
            Some("alpha"),
            Some("héllo → 世界"),
            None,
            Some(""),
        ])),
        Arc::new(StringViewArray::from(vec![
            Some("viewα"),
            Some("viewβ"),
            None,
            Some(""),
        ])),
        Arc::new(tags.finish()),
        Arc::new(Date32Array::from(vec![Some(1), Some(0), None, Some(20800)])),
        Arc::new(Date64Array::from(vec![
            Some(2 * DAY_MS),
            Some(0),
            None,
            Some(20800 * DAY_MS),
        ])),
        Arc::new(TimestampMillisecondArray::from(vec![
            Some(1),
            Some(0),
            None,
            Some(1_765_632_000_123),
        ])),
        Arc::new(TimestampSecondArray::from(vec![
            Some(2),
            Some(0),
            None,
            Some(-1),
        ])),
        Arc::new(TimestampMicrosecondArray::from(vec![
            Some(7),
            Some(0),
            None,
            Some(1_797_163_200_123_000),
        ])),
        Arc::new(
            TimestampMicrosecondArray::from(vec![
                Some(1_797_163_200_000_000),
                Some(0),
                None,
                Some(-1_000_000),
            ])
            .with_timezone("UTC"),
        ),
        Arc::new(BooleanArray::from(vec![
            Some(true),
            Some(false),
            None,
            Some(true),
        ])),
    ];
    assert_eq!(columns.len(), schema.fields().len());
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
// The `.load`-types table
// ---------------------------------------------------------------------------

fn nested_list_type() -> DataType {
    DataType::List(Arc::new(Field::new("element", DataType::Int64, true)))
}

fn nested_struct_type() -> DataType {
    DataType::Struct(Fields::from(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::Utf8, true),
    ]))
}

/// The declared schema `.load` creates from the Parquet file: the types
/// streaming ingest rejects but `.load` accepts.
fn nested_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("dec", DataType::Decimal128(10, 2), true),
        Field::new("bin", DataType::BinaryView, true),
        Field::new("tm", DataType::Time64(TimeUnit::Microsecond), true),
        Field::new("st", nested_struct_type(), true),
        Field::new("ints", nested_list_type(), true),
        Field::new("fixed", DataType::FixedSizeBinary(2), true),
    ]))
}

/// The rows `.load` writes, with NULLs in every column.
fn nested_batch() -> RecordBatch {
    let schema = nested_schema();
    let decimal = Decimal128Array::from(vec![Some(1234_i128), Some(-1), None])
        .with_precision_and_scale(10, 2)
        .expect("decimal10,2");
    let binary = BinaryViewArray::from(vec![
        Some(b"\x00\x01\xff".as_ref()),
        Some(b"".as_ref()),
        None,
    ]);
    let time = Time64MicrosecondArray::from(vec![Some(1_000_000), Some(0), None]);
    let struct_a = Int64Array::from(vec![Some(1), None, None]);
    let struct_b = StringArray::from(vec![Some("x"), Some("y"), None]);
    let structure = StructArray::new(
        Fields::from(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Utf8, true),
        ]),
        vec![
            Arc::new(struct_a) as ArrayRef,
            Arc::new(struct_b) as ArrayRef,
        ],
        Some(NullBuffer::from(vec![true, true, false])),
    );
    let mut ints = ListBuilder::new(Int64Builder::new()).with_field(Arc::new(Field::new(
        "element",
        DataType::Int64,
        true,
    )));
    ints.values().append_value(1);
    ints.values().append_value(2);
    ints.append(true);
    ints.append(true); // row 2: empty list
    ints.append(false); // row 3: NULL list
    let fixed = FixedSizeBinaryArray::try_from_sparse_iter_with_size(
        vec![Some(b"ab".as_ref()), Some(b"\x00\x01".as_ref()), None].into_iter(),
        2,
    )
    .expect("fixed(2)");
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
            Arc::new(decimal) as ArrayRef,
            Arc::new(binary) as ArrayRef,
            Arc::new(time) as ArrayRef,
            Arc::new(structure) as ArrayRef,
            Arc::new(ints.finish()) as ArrayRef,
            Arc::new(fixed) as ArrayRef,
        ],
    )
    .expect("nested interop batch")
}

/// Write a Parquet file the way a user's `.load` input is written. The Arrow
/// writer embeds the Arrow schema, so the file read (and the table `.load`
/// creates) keeps the view, struct and fixed types.
fn write_parquet(path: &Path, batch: &RecordBatch) {
    let file = std::fs::File::create(path).expect("create the load input");
    let mut writer =
        parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).expect("parquet writer");
    writer.write(batch).expect("write the load input");
    writer.close().expect("close the load input");
}

/// The expected stored rows for the `.load` table. These types map without a
/// value change, so they are also the declared rows.
fn expected_nested_rows() -> Vec<Vec<String>> {
    fn row(cells: &[&str]) -> Vec<String> {
        cells.iter().map(|cell| (*cell).to_owned()).collect()
    }
    vec![
        row(&[
            "int:1",
            "decimal:2:1234",
            "binary:0001ff",
            "time:us:1000000",
            "struct:[int:1,string:x]",
            "list:[int:1,int:2]",
            "fixed:2:6162",
        ]),
        row(&[
            "int:2",
            "decimal:2:-1",
            "binary:",
            "time:us:0",
            "struct:[null,string:y]",
            "list:[]",
            "fixed:2:0001",
        ]),
        row(&["int:3", "null", "null", "null", "null", "null", "null"]),
    ]
}

/// The Arrow schema PyIceberg reports for the `.load` table, given the Arrow
/// type it sees for the binary column. Iceberg field ids differ per catalog, so
/// the Arrow types are the stable comparison.
///
/// `binary` is not stable across writers: FlareDB stores it as Iceberg binary
/// and its data file carries Arrow `large_binary`, so PyIceberg reports
/// `large_binary` for FlareDB's file, while PyIceberg's own writer makes a
/// `binary` column. The values (canonical hex) are identical either way.
fn expected_nested_arrow_schema(binary: &'static str) -> Vec<(&'static str, &'static str)> {
    vec![
        ("id", "int64"),
        ("dec", "decimal128(10, 2)"),
        ("bin", binary),
        ("tm", "time64[us]"),
        ("st", "struct<a: int64, b: string>"),
        ("ints", "list<element: int64>"),
        ("fixed", "fixed_size_binary[2]"),
    ]
}

// ---------------------------------------------------------------------------
// Canonical values, read from either engine or from FlareDB's declared types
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
        DataType::Utf8View => format!("string:{}", downcast!(StringViewArray).value(row)),
        DataType::Binary => format!("binary:{}", hex_bytes(downcast!(BinaryArray).value(row))),
        DataType::BinaryView => {
            format!(
                "binary:{}",
                hex_bytes(downcast!(BinaryViewArray).value(row))
            )
        }
        DataType::LargeBinary => {
            format!(
                "binary:{}",
                hex_bytes(downcast!(LargeBinaryArray).value(row))
            )
        }
        DataType::FixedSizeBinary(width) => {
            format!(
                "fixed:{width}:{}",
                hex_bytes(downcast!(FixedSizeBinaryArray).value(row))
            )
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            format!("time:us:{}", downcast!(Time64MicrosecondArray).value(row))
        }
        DataType::Struct(_) => {
            let fields = downcast!(StructArray);
            let cells: Vec<String> = (0..fields.num_columns())
                .map(|index| canonical_value(fields.column(index), row))
                .collect();
            format!("struct:[{}]", cells.join(","))
        }
        DataType::List(_) => {
            let items = downcast!(ListArray).value(row);
            let cells: Vec<String> = (0..items.len())
                .map(|index| canonical_value(&items, index))
                .collect();
            format!("list:[{}]", cells.join(","))
        }
        DataType::Date32 => format!("date:{}", downcast!(Date32Array).value(row)),
        DataType::Date64 => format!("date64:{}", downcast!(Date64Array).value(row)),
        DataType::Timestamp(unit, timezone) => {
            let value = match unit {
                TimeUnit::Second => downcast!(TimestampSecondArray).value(row),
                TimeUnit::Millisecond => downcast!(TimestampMillisecondArray).value(row),
                TimeUnit::Microsecond => downcast!(TimestampMicrosecondArray).value(row),
                // Iceberg v2 has no nanosecond timestamp, so no table can hold
                // one; a nanosecond column would be a finding, not a comparison.
                TimeUnit::Nanosecond => panic!("Iceberg v2 has no nanosecond timestamp"),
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

/// Lowercase hex, the canonical form for binary and fixed cells.
fn hex_bytes(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut text = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(text, "{byte:02x}").expect("writing to a String cannot fail");
    }
    text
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
// FlareDB's own reads
// ---------------------------------------------------------------------------

/// The owned read path: rebuild the in-memory catalog from Iceberg, recover the
/// committed segments, and query through the production session — exactly what a
/// restarted server serves. Returns the batches with FlareDB's declared types.
async fn owned_read_batches(
    stack: &IcebergRestStack,
    sink: &Arc<IcebergSink>,
    data_dir: &Path,
    table: &str,
) -> Vec<RecordBatch> {
    let catalog = common::new_harness_catalog(data_dir, true);
    let bitmaps = new_bitmap_registry();
    let pk = new_pk_index_registry();
    let metadata = ParquetMetadataCache::new(16);
    let star_tree = StarTreeIndexCache::new(1 << 20);
    let inverted = InvertedIndexCache::new(1 << 20);
    let bloom = BloomFilterCache::new(1 << 20);

    let loaded = load_catalog_from_iceberg(&catalog, sink)
        .await
        .expect("load the owned catalog from Iceberg");
    assert!(
        loaded.failures.is_empty(),
        "catalog loads: {:?}",
        loaded.failures
    );
    let failures = recover_committed_tables(
        data_dir,
        &catalog,
        RecoveryTargets {
            sink: sink.as_ref(),
            bitmap_registry: &bitmaps,
            pk_index_registry: &pk,
            parquet_metadata_cache: &metadata,
            star_tree_cache: &star_tree,
            inverted_cache: &inverted,
            bloom_cache: &bloom,
            range_cache: None,
        },
    )
    .await
    .expect("recover the committed segments");
    assert!(failures.is_empty(), "recoveries: {failures:?}");

    let (ctx, _inverted, _providers) = common::create_test_session_with_bitmaps(
        &catalog,
        data_dir,
        None,
        None,
        Some(Arc::new(stack.object_store.clone())),
        Arc::clone(sink),
        Arc::clone(&bitmaps),
    );
    // Managed queries are the production read entry (the HTTP API uses the
    // same `ManagedQuery`), and they carry the explicit read lifetime the scan
    // requires.
    let query = ManagedQuery::begin(&ctx, None)
        .await
        .expect("begin the managed query");
    let plan = query
        .plan(
            query
                .sql(&format!("SELECT * FROM {table} ORDER BY id"))
                .await
                .expect("the owned table plans"),
        )
        .await
        .expect("plan the owned table");
    datafusion::physical_plan::collect(plan, query.ctx.task_ctx())
        .await
        .expect("the owned table runs")
}

/// `SELECT *` through `ATTACH ICEBERG CATALOG`, i.e. how a FlareDB user reads a
/// foreign Iceberg table (the stored Iceberg types). `table` is a full
/// `namespace.table` identifier.
async fn attached_rows(stack: &IcebergRestStack, table: &str) -> Vec<Vec<String>> {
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
        .sql(&format!("SELECT * FROM lake.{table} ORDER BY id"))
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
/// 1. FlareDB's REST sink writes the streaming-ingest table. FlareDB's owned
///    read returns the declared rows and mapping them through
///    `src/iceberg_schema.rs` returns the stored rows; PyIceberg and
///    `ATTACH ICEBERG CATALOG` return those stored rows.
/// 2. PyIceberg writes the same mapped column types in two snapshots; FlareDB
///    attaches and reads it.
/// 3. FlareDB `.load`s the types streaming ingest rejects (decimal, binary,
///    time, struct, `list<long>`, fixed) through the real file-load path; the
///    owned read (declared types), ATTACH and PyIceberg must all equal the same
///    expected rows.
/// 4. PyIceberg writes those same stored types; FlareDB attaches and reads it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn flaredb_and_pyiceberg_read_the_same_append_only_tables() {
    let python = require_pyiceberg();
    let stack = require_stack("interop").await;
    let data_dir = TempDir::new().expect("temp data dir");
    let flaredb_ident = format!("{NAMESPACE}.{FLAREDB_TABLE}");
    let load_ident = format!("{NAMESPACE}.{LOAD_TABLE}");
    let pyiceberg_ident = format!("{PYICEBERG_NAMESPACE}.{PYICEBERG_TABLE}");
    let pyiceberg_nested_ident = format!("{PYICEBERG_NAMESPACE}.{PYICEBERG_NESTED_TABLE}");

    // ── 1. FlareDB's streaming ingest path ──────────────────────────────────
    let (schema, batches) = declared_batches();
    let sink = Arc::new(flaredb_sink(&stack).await);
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

    let owned = owned_read_batches(&stack, &sink, data_dir.path(), FLAREDB_TABLE).await;
    assert_eq!(
        canonical_rows(&owned),
        expected_declared_rows(),
        "the owned read must return the declared input rows"
    );
    let stored_schema: SchemaRef = Arc::new(normalize_scalar_types_for_iceberg(
        &normalize_arrow_schema_for_iceberg(&declared_schema()),
    ));
    let mapped: Vec<RecordBatch> = owned
        .iter()
        .map(|batch| {
            cast_batch_to_schema(batch, &stored_schema)
                .expect("map the declared row to the documented stored schema")
        })
        .collect();
    assert_eq!(
        canonical_rows(&mapped),
        expected_rows(),
        "the documented type mapping of the owned rows must give the stored rows"
    );
    let read = pyiceberg_read(&python, &stack, &flaredb_ident).await;
    assert_pyiceberg_read(&read);
    assert_eq!(
        attached_rows(&stack, &flaredb_ident).await,
        expected_rows(),
        "FlareDB's ATTACH SELECT * over the table it wrote must equal the expected rows"
    );

    // ── 2. The other engine writes the streaming schema ─────────────────────
    let written = run_pyiceberg(&python, "write", &pyiceberg_args(&stack, &pyiceberg_ident)).await;
    assert_eq!(
        written
            .get("table")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned),
        Some(pyiceberg_ident.clone()),
        "PyIceberg must create the requested interop table"
    );
    let read = pyiceberg_read(&python, &stack, &pyiceberg_ident).await;
    assert_pyiceberg_read(&read);
    assert_eq!(
        attached_rows(&stack, &pyiceberg_ident).await,
        expected_rows(),
        "FlareDB's ATTACH SELECT * over the table PyIceberg wrote must equal the expected rows"
    );

    // ── 3. FlareDB `.load`s the types streaming ingest rejects ──────────────
    let nested = nested_batch();
    let parquet = data_dir.path().join("nested.parquet");
    write_parquet(&parquet, &nested);
    let load_catalog = Arc::new(RwLock::new(rust_olap::catalog::Catalog::new(
        data_dir.path(),
    )));
    let loaded = load_file(
        &load_catalog,
        data_dir.path(),
        &parquet,
        LOAD_TABLE,
        sink.as_ref(),
        &LoadRegistries::default(),
    )
    .await
    .expect("FlareDB .loads the nested table");
    assert_eq!(loaded, nested.num_rows(), "the load writes every row");

    let owned = owned_read_batches(&stack, &sink, data_dir.path(), LOAD_TABLE).await;
    let owned_types: Vec<(String, DataType)> = owned
        .first()
        .expect("owned batches")
        .schema()
        .fields()
        .iter()
        .map(|field| (field.name().clone(), field.data_type().clone()))
        .collect();
    let declared_types: Vec<(String, DataType)> = nested_schema()
        .fields()
        .iter()
        .map(|field| (field.name().clone(), field.data_type().clone()))
        .collect();
    assert_eq!(
        owned_types, declared_types,
        "the owned read restores the `.load` table's declared types"
    );
    assert_eq!(
        canonical_rows(&owned),
        expected_nested_rows(),
        "the owned read must return the declared `.load` rows"
    );
    let stored_table = sink
        .load_owned_table(LOAD_TABLE)
        .await
        .expect("load the owned `.load` table");
    let stored_nested_schema: SchemaRef = Arc::new(
        stored_table
            .metadata()
            .current_schema()
            .as_ref()
            .try_into()
            .expect("Arrow schema of the stored `.load` table"),
    );
    let mapped: Vec<RecordBatch> = owned
        .iter()
        .map(|batch| {
            cast_batch_to_schema(batch, &stored_nested_schema)
                .expect("map the `.load` types to the stored schema")
        })
        .collect();
    assert_eq!(
        canonical_rows(&mapped),
        expected_nested_rows(),
        "the stored schema of the `.load` table must keep the same values"
    );
    let read = pyiceberg_read(&python, &stack, &load_ident).await;
    assert_pyiceberg_arrow_schema(&read, &expected_nested_arrow_schema("large_binary"));
    assert_eq!(
        read.rows,
        expected_nested_rows(),
        "PyIceberg's rows over the `.load` table must equal the expected rows"
    );
    assert_eq!(
        attached_rows(&stack, &load_ident).await,
        expected_nested_rows(),
        "FlareDB's ATTACH SELECT * over the `.load` table must equal the expected rows"
    );

    // ── 4. The other engine writes the `.load` types ────────────────────────
    let written = run_pyiceberg(
        &python,
        "write-nested",
        &pyiceberg_args(&stack, &pyiceberg_nested_ident),
    )
    .await;
    assert_eq!(
        written
            .get("table")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned),
        Some(pyiceberg_nested_ident.clone()),
        "PyIceberg must create the requested nested table"
    );
    let read = pyiceberg_read(&python, &stack, &pyiceberg_nested_ident).await;
    assert_pyiceberg_arrow_schema(&read, &expected_nested_arrow_schema("binary"));
    assert_eq!(
        read.rows,
        expected_nested_rows(),
        "PyIceberg's rows over the table it wrote must equal the expected rows"
    );
    assert_eq!(
        attached_rows(&stack, &pyiceberg_nested_ident).await,
        expected_nested_rows(),
        "FlareDB's ATTACH SELECT * over the PyIceberg nested table must equal the expected rows"
    );
}

/// An upsert table keeps its latest-version validity in FlareDB's memory only;
/// no Iceberg delete files are written yet, so another engine still sees the
/// superseded row. The writes go through the production upsert ingest/seal path
/// (`Admission` + `seal_segment` + `SealedPublication`), so FLA-254's delete
/// commits turn this green without editing the test.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "FLA-254: upsert deletes are not written to Iceberg"]
async fn upsert_table_pyiceberg_sees_only_the_latest_version_per_key() {
    let python = require_pyiceberg();
    let stack = require_stack("upsert").await;
    let data_dir = TempDir::new().expect("temp data dir");

    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("v", DataType::Utf8, true),
    ]));
    let config = UpsertConfig {
        mode: UpsertMode::Full,
        primary_key_columns: vec!["id".to_owned()],
        comparison_column: None,
        max_entries: None,
    };
    let sink = Arc::new(flaredb_sink(&stack).await);
    let catalog = Arc::new(RwLock::new(rust_olap::catalog::Catalog::new(
        data_dir.path(),
    )));
    sink.create_table(
        &catalog,
        UPSERT_TABLE,
        schema.as_ref(),
        TableSettings {
            upsert: Some(config.clone()),
            ..TableSettings::default()
        },
    )
    .await
    .expect("FlareDB creates the owned upsert table");

    // The upsert writer's state, as the Kafka task builds it.
    let segment = Arc::new(MutableSegment::new_with_upsert(Arc::clone(&schema), 0, 0));
    let segment_slot = Mutex::new(Arc::clone(&segment));
    let pk_registry = new_pk_index_registry();
    let manager = shared_manager(&pk_registry, UPSERT_TABLE, &config).expect("upsert manager");
    let bitmaps = new_bitmap_registry();
    let mutable_segments = Arc::new(RwLock::new(vec![Arc::clone(&segment)]));
    let empty: Arc<dyn datafusion::catalog::TableProvider> = Arc::new(SegmentTable::new(
        Arc::clone(&schema),
        Vec::new(),
        Arc::new(ParquetMetadataCache::new(0)),
    ));
    let provider = Arc::new(
        MutableTableProvider::new(
            Arc::clone(&schema),
            empty,
            Arc::clone(&mutable_segments),
            Arc::new(ParquetMetadataCache::new(0)),
        )
        .expect("mutable table provider")
        .with_bitmap_registry(Arc::clone(&bitmaps)),
    );
    provider
        .refresh_from_catalog(&catalog, UPSERT_TABLE)
        .expect("refresh the immutable snapshot");

    let batches = [
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
                Arc::new(StringArray::from(vec!["one", "two-old"])) as ArrayRef,
            ],
        )
        .expect("first upsert batch"),
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![2, 3])) as ArrayRef,
                Arc::new(StringArray::from(vec!["two-latest", "three"])) as ArrayRef,
            ],
        )
        .expect("second upsert batch"),
    ];

    // Two flushes in the Kafka task's order: admit, freeze, seal, publish.
    for (index, batch) in batches.iter().enumerate() {
        let offset = 2 * index as i64 + 1;
        let segment = Arc::clone(&segment_slot.lock().expect("segment slot"));
        Admission::new(
            &provider,
            &segment,
            Some(manager.as_ref()),
            &bitmaps,
            UPSERT_TABLE,
        )
        .append(batch, offset)
        .expect("admit the upsert batch");
        let (frozen, latest_offset) = segment.freeze_capture().expect("freeze_capture");
        let meta = common::seal_with(
            &sink,
            common::SealSpec::new(
                data_dir.path(),
                UPSERT_TABLE,
                Arc::clone(&schema),
                frozen.to_vec(),
                0,
                latest_offset,
            ),
        )
        .await;
        let table_uuid = catalog
            .read()
            .expect("catalog read")
            .get_table(UPSERT_TABLE)
            .expect("table exists")
            .table_uuid()
            .to_owned();
        let publication = SealedPublication {
            provider: &provider,
            catalog: &catalog,
            bitmaps: &bitmaps,
            manager: Some(manager.as_ref()),
            segment: &segment,
            table_name: UPSERT_TABLE,
            table_uuid: &table_uuid,
        };
        let keys = publication
            .read_sealed_keys(&sink, &meta)
            .await
            .expect("read the sealed keys");
        let successor = publication
            .publish(meta, keys.as_deref())
            .expect("publish the sealed segment");
        *segment_slot.lock().expect("segment slot") = successor;
    }

    let read = pyiceberg_read(&python, &stack, &format!("{NAMESPACE}.{UPSERT_TABLE}")).await;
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
