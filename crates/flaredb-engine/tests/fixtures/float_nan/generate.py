"""Write the Parquet files of float_nan_pruning_e2e.rs that record no NaN count.

pyarrow records none, unlike the writer FlareDB saves with. Run from anywhere with
the interoperability venv (scripts/iceberg-interop/setup-venv.sh):

    "$HOME/.cache/flaredb/iceberg-interop-venv/bin/python" tests/fixtures/float_nan/generate.py

The rows must stay the same as `GROUPS` in the test.
"""

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

NAN = float("nan")
GROUPS = [
    (1.0, NAN),
    (2.0, -NAN),
    (-0.0, -0.0),
    (0.0, 0.0),
    (NAN, -NAN),
    (NAN, None),
    (None, None),
    (5.0, 6.0),
    (200.0, 1.0),
]


def field(name, type_, field_id, nullable=True):
    metadata = {"PARQUET:field_id": str(field_id)}
    return pa.field(name, type_, nullable=nullable, metadata=metadata)


def floats(type_):
    # pyarrow keeps the sign of a NaN and of a zero.
    return pa.array([value for group in GROUPS for value in group], type_)


schema = pa.schema(
    [
        field("id", pa.int64(), 1, nullable=False),
        field("d", pa.float64(), 2),
        field("f", pa.float32(), 3),
    ]
)
table = pa.table(
    [pa.array(range(2 * len(GROUPS)), pa.int64()), floats(pa.float64()), floats(pa.float32())],
    schema=schema,
)

directory = Path(__file__).parent
for index in range(len(GROUPS)):
    pq.write_table(table.slice(2 * index, 2), directory / f"group{index}.parquet")
pq.write_table(table, directory / "row_groups.parquet", row_group_size=2)
# One row group with one page per group. pyarrow writes no page index for a column
# holding a page of only NaN, so the groups without a number are left out.
numbered = [i for i, group in enumerate(GROUPS) if any(v is not None and v == v for v in group)]
pq.write_table(
    pa.concat_tables(table.slice(2 * i, 2) for i in sorted(numbered + [6])),
    directory / "pages.parquet",
    data_page_size=1,
    write_batch_size=2,
    use_dictionary=False,
    write_page_index=True,
)

# The rows of casts_and_ors_skip_data_no_nan_of_which_passes, one row group per pair.
mixed = [1.5, NAN, 10.0, -NAN, 20.0, 30.0]
pq.write_table(
    pa.table(
        [
            pa.array(range(6), pa.int64()),
            pa.array(mixed, pa.float64()),
            pa.array(mixed, pa.float32()),
            pa.array([0, 1, 0, 2, 0, 0], pa.int64()),
        ],
        schema=pa.schema(
            [
                field("id", pa.int64(), 1, nullable=False),
                field("d", pa.float64(), 2, nullable=False),
                field("f", pa.float32(), 3, nullable=False),
                field("other", pa.int64(), 4, nullable=False),
            ]
        ),
    ),
    directory / "mixed.parquet",
    row_group_size=2,
)
