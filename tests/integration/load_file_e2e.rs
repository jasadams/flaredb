//! FLA-228: `.load` seals through the one seal function. A loaded file is one
//! Iceberg commit with its indexes built at load, so the first query already
//! uses the star-tree and no indexer job is needed.

use crate::common;

use common::{CLICKSTREAM_CSV, OptimizationTestHarness, clickstream_star_tree_config};
use rust_olap::iceberg_sink::IcebergSink;

#[tokio::test]
async fn a_loaded_file_is_one_commit_and_a_covered_group_by_uses_the_star_tree() {
    let harness = OptimizationTestHarness::builder()
        .table("t", CLICKSTREAM_CSV)
        .star_tree_config(clickstream_star_tree_config())
        .build()
        .await;
    let data_dir = harness.tmp_dir.path().join("data");

    let segment = {
        let catalog = harness.catalog.read().unwrap();
        let segments = catalog.get_table("t").unwrap().segments().to_vec();
        assert_eq!(segments.len(), 1);
        segments[0].clone()
    };
    let location = segment.parquet_location.as_str();
    assert!(
        std::path::Path::new(location).is_file(),
        "the segment's data file is the Iceberg data file: {location}"
    );

    // The load is one Iceberg snapshot whose data file is the segment's, read back
    // through the sink the session serves from.
    let sink = harness
        .ctx
        .state()
        .config()
        .get_extension::<IcebergSink>()
        .expect("the session carries the writer's sink");
    let table = sink.load_owned_table("t").await.unwrap();
    assert_eq!(table.metadata().snapshots().count(), 1);
    let files = sink.committed_data_files("t").await.unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].url, location);

    // No native data file, and the star-tree exists when the load returns.
    let segment_dir = data_dir.join("tables/t").join(&segment.id);
    assert!(!segment_dir.join("data.parquet").exists());
    assert!(!data_dir.join("tables/t/data.parquet").exists());
    assert!(
        rust_olap::index_state::recorded_sidecar(
            &data_dir.join("tables").join("t").join(&segment.id),
            &segment.indexes,
            rust_olap::index_state::SidecarKind::StarTree,
            None,
        )
        .expect("the load records its star-tree")
        .exists()
    );
    assert!(
        segment
            .indexes
            .star_tree
            .as_ref()
            .is_some_and(|state| state.size_bytes.is_some())
    );

    // A covered GROUP BY uses the index; no indexer ran in this test.
    harness
        .assert_uses_index("SELECT country, SUM(duration_ms) FROM t GROUP BY country")
        .await;
}
