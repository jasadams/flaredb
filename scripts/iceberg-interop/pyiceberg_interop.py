#!/usr/bin/env python3
"""PyIceberg side of the Iceberg interoperability tests (FLA-253).

Test tooling only: FlareDB stays pure Rust; PyIceberg is an independent Iceberg
implementation that reads FlareDB's tables and writes tables FlareDB reads.

Two subcommands speak JSON on stdout:

  read   load a table through its REST catalog and print its Iceberg schema plus
         its rows in the canonical form tests/iceberg_interop_e2e.rs compares.
  write  create the append-only interop table and append the dataset in two
         snapshots, so the other engine writes a multi-snapshot table.

Canonical cell form (exact, so a mismatch cannot hide in formatting):
  null
  bool:true|bool:false
  int:<decimal>                     an Iceberg int or long
  float32:<8 hex digits>            IEEE-754 bit pattern
  float64:<16 hex digits>           IEEE-754 bit pattern
  decimal:<scale>:<unscaled>        unscaled integer, exact
  string:<utf8>
  list:[<cell>,...]                 list<string>; elements use this same form
  date:<days since 1970-01-01>
  timestamp:<unit>:<epoch value>    no timezone
  timestamptz:<unit>:<epoch value>  UTC epoch value

Only the Arrow types an Iceberg v2 table can hold for this schema are handled;
anything else fails loudly instead of guessing.

Rows are sorted on the (non-null) first column.
"""

from __future__ import annotations

import argparse
import datetime
import json
import struct
import sys
from decimal import Decimal

import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError, NoSuchTableError
from pyiceberg.schema import Schema
from pyiceberg.types import (
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    ListType,
    LongType,
    NestedField,
    StringType,
    TimestampType,
    TimestamptzType,
)

EPOCH_DATE = datetime.date(1970, 1, 1)

# The Iceberg schema both engines must agree on. It is the documented storage
# mapping (src/iceberg_schema.rs) of FlareDB's declared types: Int8/Int16/UInt8/
# UInt16 -> int, UInt32 -> long, UInt64 -> decimal(20, 0), Date64 -> date,
# Utf8View -> string, List<Utf8> -> list<string>, and second/millisecond
# timestamps -> timestamp (microseconds). "ts_us" is a declared Timestamp(us)
# without a timezone, so it stays microseconds. Iceberg v2 has no timestamp_ns:
# FlareDB creates v2 tables and rejects a declared nanosecond timestamp at table
# creation ("timestamp_ns is not supported until v3"), so this schema cannot
# contain one.
ICEBERG_SCHEMA = Schema(
    NestedField(1, "id", LongType(), required=False),
    NestedField(2, "i8", IntegerType(), required=False),
    NestedField(3, "i16", IntegerType(), required=False),
    NestedField(4, "i32", IntegerType(), required=False),
    NestedField(5, "i64", LongType(), required=False),
    NestedField(6, "u8", IntegerType(), required=False),
    NestedField(7, "u16", IntegerType(), required=False),
    NestedField(8, "u32", LongType(), required=False),
    NestedField(9, "u64", DecimalType(20, 0), required=False),
    NestedField(10, "f32", FloatType(), required=False),
    NestedField(11, "f64", DoubleType(), required=False),
    NestedField(12, "s", StringType(), required=False),
    NestedField(13, "s_view", StringType(), required=False),
    NestedField(
        14,
        "tags",
        ListType(element_id=15, element=StringType(), element_required=False),
        required=False,
    ),
    NestedField(16, "day", DateType(), required=False),
    NestedField(17, "day64", DateType(), required=False),
    NestedField(18, "ts", TimestampType(), required=False),
    NestedField(19, "ts_s", TimestampType(), required=False),
    NestedField(20, "ts_us", TimestampType(), required=False),
    NestedField(21, "tstz", TimestamptzType(), required=False),
    NestedField(22, "b", BooleanType(), required=False),
)

# f32::MAX and f64::MIN_POSITIVE, taken from their bit patterns so the values
# are exactly the ones the Rust side expects.
F32_MAX = struct.unpack(">f", bytes.fromhex("7f7fffff"))[0]
F64_MIN_POSITIVE = struct.unpack(">d", bytes.fromhex("0010000000000000"))[0]


def dataset() -> pa.Table:
    """The shared interop dataset, in the stored (Iceberg) types.

    Row 3 is all NULL except the key; every other row stresses a boundary.
    """
    arrow_schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("i8", pa.int32()),
            pa.field("i16", pa.int32()),
            pa.field("i32", pa.int32()),
            pa.field("i64", pa.int64()),
            pa.field("u8", pa.int32()),
            pa.field("u16", pa.int32()),
            pa.field("u32", pa.int64()),
            pa.field("u64", pa.decimal128(20, 0)),
            pa.field("f32", pa.float32()),
            pa.field("f64", pa.float64()),
            pa.field("s", pa.string()),
            pa.field("s_view", pa.string()),
            pa.field(
                "tags",
                pa.list_(pa.field("element", pa.string(), nullable=True)),
            ),
            pa.field("day", pa.date32()),
            pa.field("day64", pa.date32()),
            pa.field("ts", pa.timestamp("us")),
            pa.field("ts_s", pa.timestamp("us")),
            pa.field("ts_us", pa.timestamp("us")),
            pa.field("tstz", pa.timestamp("us", tz="UTC")),
            pa.field("b", pa.bool_()),
        ]
    )
    columns = {
        "id": [1, 2, 3, 4],
        "i8": [-128, 127, None, 0],
        "i16": [-32768, 32767, None, 0],
        "i32": [-2147483648, 2147483647, None, 0],
        "i64": [-9223372036854775808, 9223372036854775807, None, 0],
        "u8": [255, 0, None, 0],
        "u16": [65535, 0, None, 0],
        "u32": [4294967295, 0, None, 0],
        "u64": [
            Decimal(18446744073709551615),
            Decimal(0),
            None,
            Decimal(0),
        ],
        "f32": [-1.5, F32_MAX, None, -0.0],
        "f64": [0.1, F64_MIN_POSITIVE, None, -0.0],
        "s": ["alpha", "héllo → 世界", None, ""],
        "s_view": ["viewα", "viewβ", None, ""],
        "tags": [["red", "blue"], [], None, [None, "z"]],
        "day": [
            datetime.date(1970, 1, 2),
            datetime.date(1970, 1, 1),
            None,
            datetime.date(2026, 12, 13),
        ],
        "day64": [
            datetime.date(1970, 1, 3),
            datetime.date(1970, 1, 1),
            None,
            datetime.date(2026, 12, 13),
        ],
        # Declared millisecond 1, second 2 and the plain microsecond values all
        # become these microseconds in the Iceberg copy (x1000 and x1000000).
        "ts": [1000, 0, None, 1765632000123000],
        "ts_s": [2000000, 0, None, -1000000],
        "ts_us": [7, 0, None, 1797163200123000],
        "tstz": [1797163200000000, 0, None, -1000000],
        "b": [True, False, None, True],
    }
    arrays = {
        field.name: pa.array(columns[field.name], type=field.type)
        for field in arrow_schema
    }
    return pa.table(arrays, schema=arrow_schema)


def catalog(args: argparse.Namespace):
    return load_catalog(
        "interop",
        type="rest",
        uri=args.uri,
        warehouse=args.warehouse,
        **{
            "s3.endpoint": args.s3_endpoint,
            "s3.access-key-id": args.s3_access_key,
            "s3.secret-access-key": args.s3_secret_key,
            "s3.region": args.s3_region,
            "s3.path-style-access": "true",
        },
    )


def schema_json(schema: Schema) -> list[dict[str, object]]:
    return [
        {
            "name": field.name,
            "type": str(field.field_type),
            "required": field.required,
        }
        for field in schema.fields
    ]


def single_chunk(column):
    """One contiguous array: PyIceberg may hand back ChunkedArray or Array."""
    if isinstance(column, pa.ChunkedArray):
        return column.combine_chunks()
    return column


def filled(values, neutral):
    """Null-safe copy for a formatter: nulls are replaced and masked later."""
    return [neutral if value is None else value for value in values]


def list_cell(items) -> str:
    cells = ["null" if item is None else "string:" + item for item in items]
    return "list:[" + ",".join(cells) + "]"


def canonical_column(column) -> list[str]:
    field_type = column.type
    values = single_chunk(column)
    pylist = values.to_pylist()
    if pa.types.is_boolean(field_type):
        return [
            "bool:" + ("true" if value else "false") for value in filled(pylist, False)
        ]
    if pa.types.is_int32(field_type) or pa.types.is_int64(field_type):
        return [f"int:{value}" for value in filled(pylist, 0)]
    if pa.types.is_float32(field_type):
        return [
            "float32:" + struct.pack(">f", value).hex()
            for value in filled(pylist, 0.0)
        ]
    if pa.types.is_float64(field_type):
        return [
            "float64:" + struct.pack(">d", value).hex()
            for value in filled(pylist, 0.0)
        ]
    if pa.types.is_decimal(field_type):
        scale = field_type.scale
        return [
            f"decimal:{scale}:{int(value.scaleb(scale))}"
            for value in filled(pylist, Decimal(0))
        ]
    if pa.types.is_string(field_type):
        return ["string:" + value for value in filled(pylist, "")]
    if pa.types.is_list(field_type):
        if not pa.types.is_string(field_type.value_type):
            raise SystemExit(
                f"interop helper: only list<string> is ingestible, got {field_type}"
            )
        return [list_cell(items) for items in filled(pylist, [])]
    if pa.types.is_date32(field_type):
        return [
            f"date:{(value - EPOCH_DATE).days}" for value in filled(pylist, EPOCH_DATE)
        ]
    if pa.types.is_timestamp(field_type):
        kind = "timestamptz" if field_type.tz is not None else "timestamp"
        unit = field_type.unit
        epoch = values.cast(pa.int64()).to_pylist()
        return [f"{kind}:{unit}:{value}" for value in filled(epoch, 0)]
    raise SystemExit(f"interop helper: unsupported Arrow type {field_type}")


def canonical_rows(arrow_table: pa.Table) -> list[list[str]]:
    columns = [
        single_chunk(arrow_table.column(index))
        for index in range(arrow_table.num_columns)
    ]
    nulls = [column.is_null().to_pylist() for column in columns]
    cells = [canonical_column(column) for column in columns]
    keys = columns[0].to_pylist()
    if any(key is None for key in keys):
        raise SystemExit("interop helper: the sort key column must not be null")
    rows = [
        [
            "null" if nulls[index][row] else cells[index][row]
            for index in range(len(columns))
        ]
        for row in range(len(keys))
    ]
    return [row for _, row in sorted(zip(keys, rows), key=lambda pair: pair[0])]


def cmd_read(args: argparse.Namespace) -> None:
    table = catalog(args).load_table(args.table)
    arrow_table = table.scan().to_arrow()
    print(
        json.dumps(
            {
                "schema": schema_json(table.schema()),
                "rows": canonical_rows(arrow_table),
            }
        )
    )


def cmd_write(args: argparse.Namespace) -> None:
    cat = catalog(args)
    namespace, _ = args.table.rsplit(".", 1)
    try:
        cat.create_namespace(namespace)
    except NamespaceAlreadyExistsError:
        pass
    try:
        cat.drop_table(args.table)
    except NoSuchTableError:
        pass
    table = cat.create_table(args.table, schema=ICEBERG_SCHEMA)
    arrow_table = dataset()
    table.append(arrow_table.slice(0, 2))
    table.append(arrow_table.slice(2, 2))
    print(json.dumps({"table": args.table}))


def add_common(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--uri", required=True, help="Iceberg REST catalog URI")
    parser.add_argument("--warehouse", required=True, help="warehouse location")
    parser.add_argument("--table", required=True, help="namespace.table")
    parser.add_argument("--s3-endpoint", required=True)
    parser.add_argument("--s3-access-key", required=True)
    parser.add_argument("--s3-secret-key", required=True)
    parser.add_argument("--s3-region", default="us-east-1")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    add_common(subparsers.add_parser("read"))
    add_common(subparsers.add_parser("write"))
    args = parser.parse_args()
    if args.command == "read":
        cmd_read(args)
    else:
        cmd_write(args)


if __name__ == "__main__":
    sys.exit(main())
