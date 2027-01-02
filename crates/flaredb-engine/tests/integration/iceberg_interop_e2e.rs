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
//! `MinIO` warehouse (`tests/integration/common/iceberg_rest_stack.rs`), because a REST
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
//!    through [`flaredb_engine::iceberg_schema`] must give the stored rows.
//! 2. `ATTACH ICEBERG CATALOG` restores the declared types for a table FlareDB
//!    wrote (the scan provider applies the recorded declared schema) and returns
//!    the stored Iceberg types for a foreign table.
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

use std::fmt::Write as _;
use std::path::Path;
use std::sync::{Arc, RwLock};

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
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
use datafusion::prelude::SessionContext;
use tempfile::TempDir;

use flaredb_engine::file_load::{LoadProgress, LoadRegistries, load_file, load_files};
use flaredb_engine::iceberg_attach::{attach_iceberg_catalog, parse_attach_iceberg_catalog};
use flaredb_engine::iceberg_schema::{
    cast_batch_to_schema, normalize_arrow_schema_for_iceberg, normalize_scalar_types_for_iceberg,
};
use flaredb_engine::iceberg_sink::{
    IcebergSink, IcebergSinkConfig, OffsetWatermark, SegmentCommit, SegmentWriteConfig,
};
use flaredb_engine::ingestion::flush::{
    SealIndexConfig, SealInput, seal_segment, streaming_segment_id,
};
use flaredb_engine::ingestion::live_table::LiveTable;
use flaredb_engine::ingestion::mutable_segment::MutableSegment;
use flaredb_engine::ingestion::publish::SealedPublication;
use flaredb_engine::table_provider::FlareTable;
use flaredb_engine::table_settings::TableSettings;
use flaredb_engine::upsert::manager::Admission;
use flaredb_engine::upsert::{UpsertConfig, UpsertMode};
use iceberg::{Catalog, CatalogBuilder};
use iceberg_catalog_rest::RestCatalogBuilder;
use iceberg_storage_opendal::OpenDalStorageFactory;

use crate::common::iceberg_rest_stack;

use crate::common::pyiceberg_interop;

use crate::common;

use iceberg_rest_stack::IcebergRestStack;
use pyiceberg_interop::{
    PyIcebergRead, pyiceberg_args, pyiceberg_read, require_pyiceberg, require_stack, run_pyiceberg,
};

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
// PyIceberg helper
// ---------------------------------------------------------------------------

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

/// The REST catalog a `FlareDB` sink writes through.
async fn rest_catalog(stack: &IcebergRestStack) -> Arc<dyn Catalog> {
    Arc::new(
        RestCatalogBuilder::default()
            .with_storage_factory(Arc::new(OpenDalStorageFactory::S3 {
                customized_credential_load: None,
            }))
            .load("flaredb", stack.catalog_props())
            .await
            .expect("load the REST catalog"),
    )
}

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

/// The Arrow schema `PyIceberg` reports for the `.load` table and for the one it
/// wrote itself. Iceberg field ids differ per catalog, so
/// the Arrow types are the stable comparison.
fn expected_nested_arrow_schema() -> Vec<(&'static str, &'static str)> {
    vec![
        ("id", "int64"),
        ("dec", "decimal128(10, 2)"),
        ("bin", "binary"),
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
    let recovered =
        common::recover_from_iceberg(data_dir, sink, &common::RecoveryCaches::new()).await;
    let (ctx, _inverted, _providers) = common::create_test_session_with_bitmaps(
        &recovered.catalog,
        data_dir,
        None,
        None,
        Some(Arc::new(stack.object_store.clone())),
        Arc::clone(sink),
        Arc::clone(&recovered.bitmaps),
    );
    ctx.sql(&format!("SELECT * FROM {table} ORDER BY id"))
        .await
        .expect("the owned table plans")
        .collect()
        .await
        .expect("the owned table runs")
}

/// `SELECT *` through `ATTACH ICEBERG CATALOG`, i.e. how a FlareDB user reads a
/// catalog table. `table` is a full `namespace.table` identifier.
///
/// For a table FlareDB wrote, the attached read restores the declared schema from
/// the `flaredb.declared_schema` property (FLA-243's scan provider); a foreign
/// table has no such property and returns the stored Iceberg types.
async fn attached_batches(stack: &IcebergRestStack, table: &str) -> Vec<RecordBatch> {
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
    ctx.sql(&format!("SELECT * FROM lake.{table} ORDER BY id"))
        .await
        .expect("the attached table plans")
        .collect()
        .await
        .expect("the attached table runs")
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
    let attached = attached_batches(&stack, &flaredb_ident).await;
    assert_eq!(
        canonical_rows(&attached),
        expected_declared_rows(),
        "FlareDB's ATTACH SELECT * over its own table restores the declared rows"
    );
    let attached_mapped: Vec<RecordBatch> = attached
        .iter()
        .map(|batch| {
            cast_batch_to_schema(batch, &stored_schema)
                .expect("map the attached declared row to the documented stored schema")
        })
        .collect();
    assert_eq!(
        canonical_rows(&attached_mapped),
        expected_rows(),
        "mapped as documented, FlareDB's ATTACH SELECT * equals PyIceberg's rows"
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
        canonical_rows(&attached_batches(&stack, &pyiceberg_ident).await),
        expected_rows(),
        "FlareDB's ATTACH SELECT * over the table PyIceberg wrote must equal the expected rows"
    );

    // ── 3. FlareDB `.load`s the types streaming ingest rejects ──────────────
    let nested = nested_batch();
    let parquet = data_dir.path().join("nested.parquet");
    write_parquet(&parquet, &nested);
    let load_catalog = Arc::new(RwLock::new(flaredb_engine::catalog::Catalog::new(
        data_dir.path(),
    )));
    let loaded = load_file(
        &load_catalog,
        data_dir.path(),
        &parquet,
        LOAD_TABLE,
        sink.as_ref(),
        &LoadRegistries::temporary().expect("temporary key store"),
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
    assert_pyiceberg_arrow_schema(&read, &expected_nested_arrow_schema());
    assert_eq!(
        read.rows,
        expected_nested_rows(),
        "PyIceberg's rows over the `.load` table must equal the expected rows"
    );
    assert_eq!(
        canonical_rows(&attached_batches(&stack, &load_ident).await),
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
    assert_pyiceberg_arrow_schema(&read, &expected_nested_arrow_schema());
    assert_eq!(
        read.rows,
        expected_nested_rows(),
        "PyIceberg's rows over the table it wrote must equal the expected rows"
    );
    assert_eq!(
        canonical_rows(&attached_batches(&stack, &pyiceberg_nested_ident).await),
        expected_nested_rows(),
        "FlareDB's ATTACH SELECT * over the PyIceberg nested table must equal the expected rows"
    );
}

/// The upsert writer's state for `UPSERT_TABLE`, as a started server holds it:
/// two partitions' live segments, the key index, validity and the publisher.
struct UpsertWriter {
    sink: Arc<IcebergSink>,
    data_dir: std::path::PathBuf,
    catalog: Arc<RwLock<flaredb_engine::catalog::Catalog>>,
    bitmaps: flaredb_engine::bitmap_registry::BitmapRegistry,
    pk: flaredb_engine::upsert::PkIndexRegistry,
    provider: Arc<LiveTable>,
    schema: SchemaRef,
    segments: [Arc<MutableSegment>; 2],
    offset: i64,
}

/// A committed, not yet published, seal.
struct Committed {
    meta: flaredb_engine::catalog::SegmentMetadata,
    partition: usize,
}

impl UpsertWriter {
    /// What a start or restart builds, from Iceberg alone. Live segments resume
    /// past `offset`.
    async fn open(sink: Arc<IcebergSink>, data_dir: &std::path::Path, offset: i64) -> Self {
        let recovered =
            common::recover_from_iceberg(data_dir, &sink, &common::RecoveryCaches::new()).await;
        let schema = sink
            .table_definition(UPSERT_TABLE)
            .await
            .expect("table definition")
            .0;
        let segments = [0, 1].map(|partition| {
            Arc::new(MutableSegment::new_with_upsert(
                Arc::clone(&schema),
                partition,
                offset,
            ))
        });
        let empty = Vec::new();
        let provider = Arc::new(
            LiveTable::new(
                Arc::clone(&schema),
                empty,
                Arc::new(RwLock::new(segments.to_vec())),
            )
            .expect("mutable table provider")
            .with_bitmap_registry(Arc::clone(&recovered.bitmaps)),
        );
        provider
            .refresh_from_catalog(&recovered.catalog, UPSERT_TABLE)
            .expect("refresh the immutable snapshot");
        Self {
            sink,
            data_dir: data_dir.to_owned(),
            catalog: recovered.catalog,
            bitmaps: recovered.bitmaps,
            pk: recovered.pk,
            provider,
            schema,
            segments,
            offset,
        }
    }

    fn admit(&mut self, partition: usize, rows: &[(i64, &str)]) {
        self.offset += 1;
        self.admission(partition, rows, self.offset)();
    }

    /// The admission of `rows`, as a step that can run while a load commits.
    fn admission(
        &self,
        partition: usize,
        rows: &[(i64, &str)],
        offset: i64,
    ) -> impl FnOnce() + Send + 'static {
        let batch = RecordBatch::try_new(
            Arc::clone(&self.schema),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))) as ArrayRef,
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))) as ArrayRef,
            ],
        )
        .expect("upsert batch");
        let manager = self
            .pk
            .shared_manager(UPSERT_TABLE)
            .expect("upsert manager");
        let provider = Arc::clone(&self.provider);
        let segment = Arc::clone(&self.segments[partition]);
        let bitmaps = Arc::clone(&self.bitmaps);
        move || {
            Admission::new(
                &provider,
                &segment,
                Some(manager.as_ref()),
                &bitmaps,
                UPSERT_TABLE,
            )
            .append(&batch, offset)
            .expect("admit the upsert batch");
        }
    }

    /// `.load` of `path`, a file or a folder of CSV files, into the live table.
    /// Returns the rows stored and the rows left out for a repeated key.
    async fn load(&self, path: &Path) -> (usize, usize) {
        let (stored, left_out, _) = self
            .load_within(path, Arc::clone(common::unbounded_pool()))
            .await;
        (stored, left_out)
    }

    /// [`Self::load`] with the load's memory counted in `pool`; also returns how
    /// many pieces of a split file were reported.
    async fn load_within(&self, path: &Path, pool: Arc<dyn MemoryPool>) -> (usize, usize, usize) {
        let providers = flaredb_engine::ingestion::live_table::new_live_table_registry();
        flaredb_engine::ingestion::live_table::register_live_table(
            &providers,
            &self.catalog,
            UPSERT_TABLE,
            Arc::clone(&self.provider),
        )
        .expect("register the live provider");
        let (mut left_out, mut pieces) = (0, 0);
        let stored = load_files(
            &self.catalog,
            &self.data_dir,
            path.to_str().expect("utf8 path"),
            UPSERT_TABLE,
            &self.sink,
            &LoadRegistries {
                pk_index: Arc::clone(&self.pk),
                bitmaps: Arc::clone(&self.bitmaps),
                providers,
                memory_pool: pool,
                index_queue: flaredb_engine::indexer::IndexQueue::default(),
                writer: None,
            },
            |progress| match progress {
                LoadProgress::Piece { .. } => pieces += 1,
                LoadProgress::File(file) => left_out += file.repeated_keys_left_out,
            },
        )
        .await
        .expect("load");
        (stored, left_out, pieces)
    }

    /// The table's rows as `FlareDB` answers them.
    async fn rows(&self, stack: &IcebergRestStack) -> Vec<Vec<String>> {
        let ctx = SessionContext::new();
        flaredb_engine::register_s3_object_store(&ctx, &stack.object_store)
            .expect("register the warehouse");
        ctx.register_table(
            UPSERT_TABLE,
            Arc::new(FlareTable::live(Arc::clone(&self.provider))) as _,
        )
        .expect("register the table");
        let batches = ctx
            .sql(&format!("SELECT id, v FROM {UPSERT_TABLE}"))
            .await
            .expect("plan")
            .collect()
            .await
            .expect("query");
        canonical_rows(&batches)
    }

    fn table_uuid(&self) -> String {
        self.catalog
            .read()
            .expect("catalog read")
            .get_table(UPSERT_TABLE)
            .expect("table exists")
            .table_uuid()
            .to_owned()
    }

    /// The Kafka task's order: freeze, find what the rows replace, seal.
    async fn commit(&self, partition: usize) -> Committed {
        let segment = &self.segments[partition];
        let (frozen, latest_offset) = segment.freeze_capture().expect("freeze_capture");
        let rows = frozen.to_vec();
        let manager = self
            .pk
            .shared_manager(UPSERT_TABLE)
            .expect("upsert manager");
        let table_uuid = self.table_uuid();
        let replaced = SealedPublication {
            provider: &self.provider,
            catalog: &self.catalog,
            bitmaps: &self.bitmaps,
            manager: Some(manager.as_ref()),
            segment,
            table_name: UPSERT_TABLE,
            table_uuid: &table_uuid,
        }
        .replaced_rows(&rows, common::unbounded_pool())
        .expect("replaced rows");
        let partition_id = i32::try_from(partition).expect("partition");
        let watermark = OffsetWatermark::new(UPSERT_TABLE, vec![(partition_id, latest_offset)]);
        let meta = seal_segment(
            &self.sink,
            SealInput {
                batches: rows,
                table_name: UPSERT_TABLE,
                data_dir: &self.data_dir,
                schema: Arc::clone(&self.schema),
                indexes: SealIndexConfig::default(),
                segment_id: streaming_segment_id(UPSERT_TABLE, partition_id, latest_offset),
                watermark: &watermark,
                native_uuid: None,
                write_config: SegmentWriteConfig::default(),
                deletes: &replaced.deletes,
                memory_pool: common::unbounded_pool(),
                key_columns: None,
                part_limits: flaredb_engine::index_parts::PartLimits::node_default()
                    .expect("save limits"),
            },
        )
        .await
        .expect("seal")
        .expect("rows to seal")
        .metadata;
        Committed { meta, partition }
    }

    async fn publish(&mut self, committed: Committed) {
        let Committed { meta, partition } = committed;
        let manager = self
            .pk
            .shared_manager(UPSERT_TABLE)
            .expect("upsert manager");
        let table_uuid = self.table_uuid();
        let publication = SealedPublication {
            provider: &self.provider,
            catalog: &self.catalog,
            bitmaps: &self.bitmaps,
            manager: Some(manager.as_ref()),
            segment: &self.segments[partition],
            table_name: UPSERT_TABLE,
            table_uuid: &table_uuid,
        };
        let keys = publication
            .read_sealed_keys(&self.sink, &meta)
            .await
            .expect("read the sealed keys");
        let successor = publication
            .publish(meta, keys.as_deref())
            .expect("publish the sealed segment");
        self.segments[partition] = successor;
    }

    async fn seal(&mut self, partition: usize) {
        let committed = self.commit(partition).await;
        self.publish(committed).await;
    }
}

/// Every row `PyIceberg` reads from the upsert table must be `expected`.
async fn assert_pyiceberg_upsert_rows(
    python: &std::path::Path,
    stack: &IcebergRestStack,
    expected: &[(i64, &str)],
) {
    let read = pyiceberg_read(python, stack, &format!("{NAMESPACE}.{UPSERT_TABLE}")).await;
    let expected: Vec<Vec<String>> = expected
        .iter()
        .map(|(id, v)| vec![format!("int:{id}"), format!("string:{v}")])
        .collect();
    assert_eq!(
        read.rows, expected,
        "the other engine must see only the latest version per key"
    );
}

/// An upsert table's replaced rows are deleted in Iceberg by the commit of the
/// seal that saves their replacement, so another engine reads one row per key.
/// The writes go through the production upsert ingest and seal calls
/// (`Admission`, `replaced_rows`, `seal_segment`, `SealedPublication`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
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
    };
    // The sink creates the namespace; the wrapped catalog is the one it writes.
    flaredb_sink(&stack).await;
    let commit_step = common::step_catalog::StepCatalog::new(rest_catalog(&stack).await);
    let sink = Arc::new(IcebergSink::with_catalog(
        Arc::clone(&commit_step) as _,
        NAMESPACE,
    ));
    let catalog = Arc::new(RwLock::new(flaredb_engine::catalog::Catalog::new(
        data_dir.path(),
    )));
    sink.create_table(
        &catalog,
        UPSERT_TABLE,
        schema.as_ref(),
        TableSettings {
            upsert: Some(config),
            ..TableSettings::default()
        },
    )
    .await
    .expect("FlareDB creates the owned upsert table");
    assert_eq!(
        sink.load_owned_table(UPSERT_TABLE)
            .await
            .expect("load the table")
            .metadata()
            .format_version(),
        iceberg::spec::FormatVersion::V2,
        "position deletes need a format version 2 table"
    );

    let mut writer = UpsertWriter::open(Arc::clone(&sink), data_dir.path(), 0).await;
    writer.admit(0, &[(1, "one"), (2, "two-old")]);
    writer.seal(0).await;
    writer.admit(0, &[(2, "two-latest"), (3, "three")]);
    writer.seal(0).await;
    assert_pyiceberg_upsert_rows(
        &python,
        &stack,
        &[(1, "one"), (2, "two-latest"), (3, "three")],
    )
    .await;

    // A restart, then more updates of rows committed before it.
    let offset = writer.offset + 1;
    drop(writer);
    let mut writer = UpsertWriter::open(Arc::clone(&sink), data_dir.path(), offset).await;
    writer.admit(0, &[(1, "one-after-restart"), (3, "three-after-restart")]);
    writer.seal(0).await;
    assert_pyiceberg_upsert_rows(
        &python,
        &stack,
        &[
            (1, "one-after-restart"),
            (2, "two-latest"),
            (3, "three-after-restart"),
        ],
    )
    .await;

    // A row replaced while its segment was being saved: another partition
    // admits the key between the commit and the publication.
    writer.admit(0, &[(2, "two-saving")]);
    let committed = writer.commit(0).await;
    writer.admit(1, &[(2, "two-newest")]);
    writer.publish(committed).await;
    writer.seal(1).await;
    assert_pyiceberg_upsert_rows(
        &python,
        &stack,
        &[
            (1, "one-after-restart"),
            (2, "two-newest"),
            (3, "three-after-restart"),
        ],
    )
    .await;

    loads_leave_one_row_per_key(writer, &commit_step, &python, &stack, data_dir.path()).await;
}

/// `.load` deletes the committed rows its rows replace in its own commit, as a
/// seal does. Continues the history above: keys 1, 2 and 3 are saved.
async fn loads_leave_one_row_per_key(
    mut writer: UpsertWriter,
    commit_step: &Arc<common::step_catalog::StepCatalog>,
    python: &Path,
    stack: &IcebergRestStack,
    data_dir: &Path,
) {
    let csv = |name: &str, rows: &str| {
        let path = data_dir.join(name);
        std::fs::write(&path, format!("id,v\n{rows}")).expect("write the file");
        path
    };
    let read = async |expected: &[(i64, &str)]| {
        assert_pyiceberg_upsert_rows(python, stack, expected).await;
    };

    // Committed rows.
    assert_eq!(
        writer
            .load(&csv("saved.csv", "1,one-load\n3,three-load\n"))
            .await,
        (2, 0)
    );
    read(&[(1, "one-load"), (2, "two-newest"), (3, "three-load")]).await;

    // Unsaved streamed rows: key 1 over a saved row, key 4 with none. The
    // segment that held them is sealed afterwards, with another row in it.
    writer.admit(0, &[(1, "one-unsaved"), (4, "four-unsaved"), (5, "five")]);
    writer
        .load(&csv("unsaved.csv", "1,one-load2\n4,four-load\n"))
        .await;
    writer.seal(0).await;
    read(&[
        (1, "one-load2"),
        (2, "two-newest"),
        (3, "three-load"),
        (4, "four-load"),
        (5, "five"),
    ])
    .await;

    // Rows streamed between the load's lookup and its publication, over a
    // saved row (key 2) and with none (key 6). The loaded rows win.
    writer.offset += 1;
    commit_step.before_next_update(writer.admission(
        0,
        &[(2, "two-meanwhile"), (6, "six-meanwhile"), (7, "seven")],
        writer.offset,
    ));
    writer
        .load(&csv("meanwhile.csv", "2,two-load\n6,six-load\n"))
        .await;
    writer.seal(0).await;
    read(&[
        (1, "one-load2"),
        (2, "two-load"),
        (3, "three-load"),
        (4, "four-load"),
        (5, "five"),
        (6, "six-load"),
        (7, "seven"),
    ])
    .await;

    // A key repeated within a file, and across the files of one load.
    let folder = data_dir.join("folder");
    std::fs::create_dir(&folder).expect("make the folder");
    std::fs::write(
        folder.join("a.csv"),
        "id,v\n3,three-first\n3,three-a\n8,eight-a\n",
    )
    .expect("write a");
    std::fs::write(folder.join("b.csv"), "id,v\n8,eight-first\n8,eight-b\n").expect("write b");
    assert_eq!(
        writer.load(&folder).await,
        (3, 2),
        "the rows stored, and those left out"
    );
    let latest = [
        (1, "one-load2"),
        (2, "two-load"),
        (3, "three-a"),
        (4, "four-load"),
        (5, "five"),
        (6, "six-load"),
        (7, "seven"),
        (8, "eight-b"),
    ];
    read(&latest).await;

    // FlareDB's own answer, before and after a restart.
    let expected: Vec<Vec<String>> = latest
        .iter()
        .map(|(id, v)| vec![format!("int:{id}"), format!("string:{v}")])
        .collect();
    assert_eq!(writer.rows(stack).await, expected);
    let (sink, offset) = (Arc::clone(&writer.sink), writer.offset + 1);
    drop(writer);
    let writer = UpsertWriter::open(sink, data_dir, offset).await;
    assert_eq!(writer.rows(stack).await, expected);

    a_key_repeated_in_two_pieces_is_one_row(writer, python, stack, data_dir, &latest).await;
}

/// FLA-273: a file over the load's share of memory is saved in pieces, each with
/// its own commit. A key in the first and again in the last is one row, in
/// `FlareDB` and in the other engine, before and after a restart.
async fn a_key_repeated_in_two_pieces_is_one_row(
    writer: UpsertWriter,
    python: &Path,
    stack: &IcebergRestStack,
    data_dir: &Path,
    before: &[(i64, &str)],
) {
    let mut text = String::from("id,v\n");
    for id in 100..60_100 {
        writeln!(text, "{id},row-{id}").expect("write a row");
    }
    // Key 100 is in the first piece, key 1 was saved before this load.
    text.push_str("100,hundred-again\n1,one-split\n");
    let path = data_dir.join("split.csv");
    std::fs::write(&path, text).expect("write the file");
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(8 << 20));
    let (stored, _, pieces) = writer.load_within(&path, pool).await;
    assert!(pieces > 1, "{pieces} pieces");
    assert_eq!(stored, 60_002, "each piece stores its row of key 100");

    let rows: Vec<String> = (101..60_100).map(|id| format!("row-{id}")).collect();
    let mut latest: Vec<(i64, &str)> = before.to_vec();
    latest[0] = (1, "one-split");
    latest.push((100, "hundred-again"));
    latest.extend((101..60_100).zip(rows.iter().map(String::as_str)));
    assert_pyiceberg_upsert_rows(python, stack, &latest).await;
    let mut expected: Vec<Vec<String>> = latest
        .iter()
        .map(|(id, v)| vec![format!("int:{id}"), format!("string:{v}")])
        .collect();
    let mut answered = writer.rows(stack).await;
    answered.sort();
    expected.sort();
    assert_eq!(answered, expected);

    let (sink, offset) = (Arc::clone(&writer.sink), writer.offset + 1);
    drop(writer);
    let writer = UpsertWriter::open(sink, data_dir, offset).await;
    let mut answered = writer.rows(stack).await;
    answered.sort();
    assert_eq!(answered, expected);
    assert_pyiceberg_upsert_rows(python, stack, &latest).await;
}
