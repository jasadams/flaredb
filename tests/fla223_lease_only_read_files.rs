// SPDX-License-Identifier: Apache-2.0

//! FLA-223: a query's `LeaseExec` counts and holds only the files that survive
//! pruning. A segment that bloom or inverted-index pruning drops is neither in
//! `files=N` nor held by a lease while the plan exists.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use datafusion::physical_plan::{ExecutionPlan, displayable};
use datafusion::prelude::*;
use tempfile::TempDir;

use rust_olap::catalog::BloomFilterColumnConfig;
use rust_olap::file_lifetime::acquire_local;
use rust_olap::ingestion::flush::SealIndexConfig;
use rust_olap::segment_query::Segment;
use rust_olap::table_provider::SegmentTable;

mod common;

const SEGMENT1_CSV: &str = "city,country\nTokyo,Japan\nDelhi,India\n";
const SEGMENT2_CSV: &str = "city,country\nLondon,UK\nParis,France\n";

struct Fixture {
    ctx: SessionContext,
    /// The Parquet file of each of the two segments, in table order.
    files: [PathBuf; 2],
    _tmp: TempDir,
}

async fn fixture(bloom: bool, inverted: bool) -> Fixture {
    let tmp = TempDir::new().expect("temp dir");
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csv");
    std::fs::create_dir_all(&csv_dir).expect("csv dir");
    let bloom_configs = vec![BloomFilterColumnConfig {
        column: "city".to_owned(),
        fpp: 0.01,
        ndv: Some(100),
    }];
    let inverted_columns = vec!["city".to_owned()];

    let mut segments = Vec::new();
    let mut schema = None;
    for (name, csv) in [("seg1.csv", SEGMENT1_CSV), ("seg2.csv", SEGMENT2_CSV)] {
        let csv_path = csv_dir.join(name);
        std::fs::write(&csv_path, csv).expect("write csv");
        let sink = common::local_warehouse_sink(&data_dir).await;
        let (written_schema, meta) = common::seal_test_segment(
            &sink,
            &data_dir,
            "cities",
            &csv_path,
            None,
            SealIndexConfig {
                inverted_index_columns: inverted.then_some(inverted_columns.as_slice()),
                ..Default::default()
            },
            rust_olap::iceberg_sink::SegmentWriteConfig {
                bloom_filter_columns: bloom.then_some(bloom_configs.as_slice()),
                ..Default::default()
            },
        )
        .await;
        let seg_dir = data_dir.join("tables").join("cities").join(&meta.id);
        segments.push(Arc::new(common::sealed_parquet_segment(
            seg_dir,
            Arc::clone(&written_schema),
            &meta,
        )));
        schema = Some(written_schema);
    }
    let files = [0, 1].map(|i| {
        PathBuf::from(
            segments[i]
                .parquet_path()
                .expect("segment has a local parquet file"),
        )
    });
    let table = SegmentTable::new(
        schema.expect("schema"),
        segments,
        Arc::new(rust_olap::parquet_metadata_cache::ParquetMetadataCache::new(0)),
    );
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(table)).expect("register");
    Fixture {
        ctx,
        files,
        _tmp: tmp,
    }
}

/// Whether some live lease (held by a plan) pins `file`. Acquiring a lease on
/// a file that is already leased returns the registry's existing lease, so
/// more than one strong reference means somebody else holds it.
fn is_leased(file: &Path) -> bool {
    let probe = acquire_local(file).expect("acquire probe lease");
    Arc::strong_count(&probe) > 1
}

async fn plan(ctx: &SessionContext, sql: &str) -> Arc<dyn ExecutionPlan> {
    ctx.sql(sql)
        .await
        .expect("sql")
        .create_physical_plan()
        .await
        .expect("plan")
}

fn rendered(plan: &Arc<dyn ExecutionPlan>) -> String {
    displayable(plan.as_ref()).indent(false).to_string()
}

async fn assert_pruned_segment_not_leased(fixture: &Fixture) {
    let plan = plan(&fixture.ctx, "SELECT * FROM t WHERE city = 'Tokyo'").await;
    let text = rendered(&plan);
    assert!(
        text.contains("LeaseExec: files=1"),
        "only the surviving segment is counted:\n{text}"
    );
    assert!(
        is_leased(&fixture.files[0]),
        "the surviving segment is leased while the plan exists"
    );
    assert!(
        !is_leased(&fixture.files[1]),
        "the pruned segment must not be leased while the plan exists"
    );

    drop(plan);
    let absent = plan_absent(fixture).await;
    drop(absent);
}

async fn plan_absent(fixture: &Fixture) -> Arc<dyn ExecutionPlan> {
    let plan = plan(&fixture.ctx, "SELECT * FROM t WHERE city = 'Nowhere'").await;
    let text = rendered(&plan);
    assert!(text.contains("EmptyExec"), "all pruned:\n{text}");
    assert!(
        !text.contains("LeaseExec"),
        "no lease wrapper when everything is pruned:\n{text}"
    );
    for file in &fixture.files {
        assert!(!is_leased(file), "no lease outlives an all-pruned plan");
    }
    plan
}

#[tokio::test]
async fn bloom_pruned_segment_is_not_counted_or_leased() {
    assert_pruned_segment_not_leased(&fixture(true, false).await).await;
}

#[tokio::test]
async fn inverted_index_pruned_segment_is_not_counted_or_leased() {
    assert_pruned_segment_not_leased(&fixture(false, true).await).await;
}
