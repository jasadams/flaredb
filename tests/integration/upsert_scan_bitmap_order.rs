//! FLA-105 regression test: positional validity-bitmap filtering must not
//! depend on batch arrival order from a multi-partition Parquet scan.
//!
//! Root cause being tested: `ParquetSegment::query_via_scan_async` (the
//! validity-bitmap branch) used to collect projected batches via a
//! multi-partition `DataFusion` `collect()` — which gives NO ordering guarantee
//! relative to file row order — and then applied the validity bitmap
//! POSITIONALLY (bit N == global row N in arrival order). With multiple row
//! groups read in parallel, batch arrival order varies run-to-run, so the
//! bitmap filtered the WRONG rows and GROUP BY counts drifted between runs
//! (live symptom: Q05 acme-corp count drifted 77,556→77,810→77,862→77,777
//! while the true value is 78,211).
//!
//! Reproduction mechanics:
//! - The fixture Parquet file has 40 row groups (small row-group limit) and
//!   an incompressible payload column that pushes the file past `DataFusion`'s
//!   `repartition_file_min_size` (10 MB) — matching production segments —
//!   so `repartition_file_scans` splits the file into `target_partitions`
//!   (= CPU count, >1 on any dev/CI machine) byte ranges that are scanned
//!   concurrently and merged in nondeterministic arrival order by
//!   `CoalescePartitionsExec`.
//! - Each row group has a UNIQUE number of valid rows, and the tenant
//!   assignment ("acme" for row groups 0..20, "globex" for 20..40) gives the
//!   two tenants disjoint sets of per-row-group validity cardinalities. Any
//!   arrival order other than exact file order therefore changes the
//!   per-tenant counts — there is no permutation that misorders batches yet
//!   accidentally produces the correct counts.
//! - 20 query iterations make it overwhelmingly unlikely that every run's
//!   arrival order happens to match file order.

use std::fmt::Write;
use std::sync::Arc;

use datafusion::arrow::array::{Array, AsArray, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use roaring::RoaringBitmap;
use tempfile::TempDir;

use rust_olap::parquet_segment::ParquetSegment;
use rust_olap::segment_query::{AggFunction, AggregateExpr, AggregationRequest, Segment};

const NUM_ROW_GROUPS: u32 = 40;
const ROWS_PER_GROUP: u32 = 2_000;
const TOTAL_ROWS: u32 = NUM_ROW_GROUPS * ROWS_PER_GROUP;

/// Tenant for a given row group: first half "acme", second half "globex".
const fn tenant_for_group(group: u32) -> &'static str {
    if group < NUM_ROW_GROUPS / 2 {
        "acme"
    } else {
        "globex"
    }
}

/// Number of valid (live) rows in a given row group. Strictly increasing in
/// the group index so every row group has a distinct validity cardinality,
/// and the "acme" groups (1000..1190) and "globex" groups (1200..1390) have
/// disjoint cardinality ranges — any cross-group misattribution changes the
/// per-tenant totals.
const fn valid_rows_in_group(group: u32) -> u32 {
    1_000 + 10 * group
}

fn fixture_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("tenant_id", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]))
}

/// Deterministic pseudo-random hex payload (~192 chars). High-entropy so
/// neither dictionary encoding nor RLE shrinks it — this is what pushes the
/// fixture file past `DataFusion`'s 10 MB `repartition_file_min_size`, the
/// precondition for the multi-partition (out-of-order) scan that production
/// segments always hit.
fn payload_for_row(row: u32) -> String {
    let mut state = u64::from(row).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut out = String::with_capacity(192);
    for _ in 0..12 {
        // xorshift64
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        write!(out, "{state:016x}").expect("write to String cannot fail");
    }
    out
}

/// Write a multi-row-group Parquet segment plus a partial validity bitmap,
/// mimicking an upsert table segment where some rows were superseded.
fn write_fixture_segment(segment_dir: &std::path::Path) -> (SchemaRef, RoaringBitmap) {
    std::fs::create_dir_all(segment_dir).expect("create segment dir");
    let schema = fixture_schema();

    let tenants: Vec<&str> = (0..TOTAL_ROWS)
        .map(|i| tenant_for_group(i / ROWS_PER_GROUP))
        .collect();
    let values: Vec<i64> = (0..TOTAL_ROWS).map(i64::from).collect();
    let payloads: Vec<String> = (0..TOTAL_ROWS).map(payload_for_row).collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(tenants)),
            Arc::new(Int64Array::from(values)),
            Arc::new(StringArray::from(payloads)),
        ],
    )
    .expect("create fixture batch");

    // Small row-group limit so the single file gets many row groups, which
    // DataFusion scans as multiple parallel partitions.
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(ROWS_PER_GROUP as usize))
        .build();
    let file =
        std::fs::File::create(segment_dir.join("data.parquet")).expect("create parquet file");
    let mut writer =
        ArrowWriter::try_new(file, Arc::clone(&schema), Some(props)).expect("create ArrowWriter");
    writer.write(&batch).expect("write batch");
    writer.close().expect("close writer");

    // Partial validity bitmap: the first `valid_rows_in_group(g)` rows of
    // each row group are live, the rest are dead (superseded by upserts).
    let mut bitmap = RoaringBitmap::new();
    for group in 0..NUM_ROW_GROUPS {
        let base = group * ROWS_PER_GROUP;
        bitmap.insert_range(base..base + valid_rows_in_group(group));
    }

    (schema, bitmap)
}

/// Expected per-tenant live-row counts, derived from the same generators the
/// fixture uses.
fn expected_counts() -> (u64, u64) {
    let mut acme = 0u64;
    let mut globex = 0u64;
    for group in 0..NUM_ROW_GROUPS {
        let n = u64::from(valid_rows_in_group(group));
        match tenant_for_group(group) {
            "acme" => acme += n,
            _ => globex += n,
        }
    }
    (acme, globex)
}

/// Extract (tenant, count) pairs from a GROUP BY result batch, normalizing
/// `Utf8` vs `Utf8View` string columns.
fn extract_counts(batch: &RecordBatch) -> Vec<(String, u64)> {
    let tenant_col = batch.column(0);
    let tenants: Vec<String> = match tenant_col.data_type() {
        DataType::Utf8 => {
            let arr = tenant_col.as_string::<i32>();
            (0..arr.len()).map(|i| arr.value(i).to_owned()).collect()
        }
        DataType::Utf8View => {
            let arr = tenant_col.as_string_view();
            (0..arr.len()).map(|i| arr.value(i).to_owned()).collect()
        }
        other => panic!("expected string tenant column, got {other}"),
    };
    let counts = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("count column should be Int64");
    let mut pairs: Vec<(String, u64)> = tenants
        .into_iter()
        .enumerate()
        .map(|(i, t)| {
            (
                t,
                u64::try_from(counts.value(i)).expect("count should be non-negative"),
            )
        })
        .collect();
    pairs.sort();
    pairs
}

/// GROUP BY counts on an upsert segment (partial validity bitmap, many row
/// groups) must be exact and stable across repeated runs of the Parquet scan
/// path. See module docs for why this catches the FLA-105 ordering bug.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn upsert_scan_group_by_counts_are_exact_and_stable() {
    let tmp = TempDir::new().expect("create temp dir");
    let segment_dir = tmp.path().join("seg-fla-105");
    let (schema, bitmap) = write_fixture_segment(&segment_dir);

    let (expected_acme, expected_globex) = expected_counts();
    // Sanity-check the fixture is a PARTIAL bitmap (otherwise the filter
    // fast-path returns all rows and the test exercises nothing).
    assert!(
        bitmap.len() < u64::from(TOTAL_ROWS),
        "fixture bitmap must be partial"
    );

    // No star-tree — Segment::query falls through to the
    // Parquet scan path (query_via_scan_async), the path under test.
    let segment = ParquetSegment::new(
        segment_dir.clone(),
        segment_dir
            .join("data.parquet")
            .to_string_lossy()
            .into_owned(),
        schema,
        None,
        Some(bitmap),
        TOTAL_ROWS as usize,
    );

    let request = AggregationRequest {
        group_by: vec!["tenant_id".to_owned()],
        aggregates: vec![AggregateExpr {
            column: "*".to_owned(),
            function: AggFunction::Count,
        }],
        predicates: vec![],
        range_predicates: vec![],
        exclusion_predicates: vec![],
        in_predicates: vec![],
    };

    let expected = vec![
        ("acme".to_owned(), expected_acme),
        ("globex".to_owned(), expected_globex),
    ];

    for iteration in 0..20 {
        let result = segment
            .query(&request)
            .unwrap_or_else(|e| panic!("query failed on iteration {iteration}: {e:#}"));
        let observed = extract_counts(&result);
        assert_eq!(
            observed, expected,
            "iteration {iteration}: per-tenant GROUP BY counts must be exact \
             (validity bitmap misapplied to out-of-order scan batches?)"
        );
    }
}
