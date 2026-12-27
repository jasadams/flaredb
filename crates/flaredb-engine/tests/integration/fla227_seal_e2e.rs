//! FLA-227: every streaming seal is one Iceberg commit through `seal_segment`.
//!
//! Two append-only segments are sealed into a file-catalog warehouse (local, and
//! `s3://` in the in-memory object store) with a star-tree, an inverted index,
//! a bloom filter and a range index configured. The tests assert the Iceberg
//! commits, the absence of any local `data.parquet`, every recorded index hash,
//! and that queries use the indexes (query path, not just results).

use crate::common;

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use common::{SealedFixture, SealedIndexes, build_sealed_fixture, in_memory_s3_config};
use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::physical_plan::ExecutionPlan;
use flaredb_engine::catalog::{BloomFilterColumnConfig, SegmentMetadata};
use flaredb_engine::iceberg_sink::{PROP_KAFKA_OFFSETS, PROP_SEGMENT_ID};
use flaredb_engine::index_state::{IndexRecord, SidecarKind};
use flaredb_engine::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("country", DataType::Utf8, false),
        Field::new("device", DataType::Utf8, false),
        Field::new("user_name", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

fn batch(rows: &[(&str, &str, &str, i64, i64)]) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.2))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.3))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.4))),
        ],
    )
    .unwrap()
}

fn star_tree() -> StarTreeConfig {
    StarTreeConfig {
        dimensions_split_order: vec!["country".to_owned()],
        metric_aggregations: vec![
            MetricAggregation {
                column: "amount".to_owned(),
                functions: vec![AggregationFunction::Sum],
            },
            MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            },
        ],
        max_leaf_records: 2,
    }
}

fn indexes() -> SealedIndexes {
    SealedIndexes {
        star_tree: Some(star_tree()),
        inverted: Some(vec!["device".to_owned()]),
        bloom: Some(vec![BloomFilterColumnConfig {
            column: "user_name".to_owned(),
            fpp: 0.001,
            ndv: None,
        }]),
        range: Some(vec!["value".to_owned()]),
    }
}

fn segments() -> Vec<Vec<RecordBatch>> {
    vec![
        vec![batch(&[
            ("US", "mobile", "alice", 10, 1),
            ("US", "desktop", "bob", 20, 2),
            ("DE", "mobile", "carol", 30, 3),
        ])],
        vec![batch(&[
            ("JP", "mobile", "dave", 40, 4),
            ("BR", "tablet", "erin", 50, 5),
            ("DE", "desktop", "frank", 60, 6),
        ])],
    ]
}

fn files_named(root: &Path, name: &str) -> Vec<std::path::PathBuf> {
    let mut found = Vec::new();
    if let Ok(entries) = std::fs::read_dir(root) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                found.extend(files_named(&path, name));
            } else if path.file_name().is_some_and(|n| n == name) {
                found.push(path);
            }
        }
    }
    found
}

fn contains_empty_exec(plan: &dyn ExecutionPlan) -> bool {
    plan.downcast_ref::<datafusion::physical_plan::empty::EmptyExec>()
        .is_some()
        || plan
            .children()
            .iter()
            .any(|child| contains_empty_exec(child.as_ref()))
}

async fn count(fixture: &SealedFixture, sql: &str) -> i64 {
    let batches = fixture.harness.execute_sql(sql).await;
    batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("COUNT is Int64")
        .value(0)
}

/// The snapshots of the sealed table, as `(segment id, offsets)`.
async fn commits(fixture: &SealedFixture) -> Vec<(String, String)> {
    let table = fixture.sink.load_owned_table("events").await.unwrap();
    let mut commits: Vec<(String, String)> = table
        .metadata()
        .snapshots()
        .map(|snapshot| {
            let properties = &snapshot.summary().additional_properties;
            (
                properties.get(PROP_SEGMENT_ID).cloned().unwrap(),
                properties.get(PROP_KAFKA_OFFSETS).cloned().unwrap(),
            )
        })
        .collect();
    commits.sort();
    commits
}

async fn assert_sealed_segments(fixture: &SealedFixture) {
    let ids: Vec<&str> = fixture.segments.iter().map(|s| s.id.as_str()).collect();
    assert_eq!(ids, ["events__p0__o10", "events__p0__o20"]);

    // One Iceberg snapshot per segment, carrying its segment id and watermark.
    let commits = commits(fixture).await;
    assert_eq!(commits.len(), 2, "one snapshot per sealed segment");
    for (meta, (segment_id, offsets)) in fixture.segments.iter().zip(&commits) {
        assert_eq!(&meta.id, segment_id);
        assert!(
            offsets.contains(&meta.id.rsplit('o').next().unwrap().to_owned()),
            "snapshot offsets {offsets} must carry the segment's offset"
        );
    }

    // No local data.parquet anywhere under tables/.
    assert!(
        files_named(&fixture.data_dir.join("tables"), "data.parquet").is_empty(),
        "a seal must not write a local data.parquet"
    );

    // Every index is built and its hash recorded.
    let indexes = indexes();
    for meta in &fixture.segments {
        let dir = fixture.data_dir.join("tables/events").join(&meta.id);
        for state in [
            meta.indexes.star_tree.as_ref(),
            meta.indexes.inverted.as_ref(),
            meta.indexes.range.as_ref(),
        ] {
            let state = state.expect("every configured index is recorded");
            for file in &state.files {
                assert!(dir.join(file).exists(), "{} must have {file}", meta.id);
            }
        }
        assert_eq!(
            meta.indexes.config_hash(SidecarKind::StarTree),
            Some(
                crate::common::config_hash(indexes.star_tree.as_ref().unwrap(), &schema()).as_str()
            )
        );
        assert!(
            meta.indexes
                .star_tree
                .as_ref()
                .and_then(|state| state.size_bytes)
                .is_some_and(|size| size > 0)
        );
        assert_eq!(
            meta.indexes.config_hash(SidecarKind::Inverted),
            Some(
                flaredb_engine::catalog::compute_inverted_index_hash(
                    indexes.inverted.as_ref().unwrap()
                )
                .as_str()
            )
        );
        assert_eq!(
            meta.indexes.config_hash(SidecarKind::Range),
            Some(
                flaredb_engine::catalog::compute_range_index_hash(indexes.range.as_ref().unwrap())
                    .as_str()
            )
        );
        assert!(!meta.parquet_location.is_empty());
        // The same state is recorded beside the index files, where a restart finds it.
        let record = IndexRecord::read(&dir).unwrap().expect("index record");
        assert_eq!(record.indexes, meta.indexes);
        assert_eq!(record.parquet_location, meta.parquet_location);
    }

    // The covered GROUP BY is answered from the star-tree, not a scan.
    let h = &fixture.harness;
    h.assert_uses_index("SELECT country, SUM(amount) FROM events GROUP BY country")
        .await;
    let rows = h
        .execute_sql("SELECT country, SUM(amount) FROM events GROUP BY country ORDER BY country")
        .await;
    let countries: Vec<String> = rows
        .iter()
        .flat_map(|b| {
            let c = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
            (0..b.num_rows())
                .map(|i| c.value(i).to_owned())
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(countries, ["BR", "DE", "JP", "US"]);
    assert_eq!(count(fixture, "SELECT COUNT(*) FROM events").await, 6);

    // A present value is found; an absent one is pruned by the bloom filters
    // (both segments), so the plan has nothing to scan.
    assert_eq!(
        count(
            fixture,
            "SELECT COUNT(*) FROM events WHERE user_name = 'carol'"
        )
        .await,
        1
    );
    // 'bobby' is absent but lies inside the first segment's min/max
    // ('alice'..'carol'), so only that segment's bloom filter can prune it; the
    // second segment ('dave'..'frank') is excluded by its statistics.
    let absent = "SELECT * FROM events WHERE user_name = 'bobby'";
    assert!(
        contains_empty_exec(h.plan_unrecorded(absent).await.as_ref()),
        "an absent value must be pruned by the bloom filter"
    );
    assert!(
        h.execute_sql(absent)
            .await
            .iter()
            .all(|b| b.num_rows() == 0)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_segments_seal_into_a_local_file_catalog_warehouse() {
    let fixture = build_sealed_fixture("events", None, schema(), segments(), indexes(), None).await;
    assert_sealed_segments(&fixture).await;
    // The data files are in the local warehouse.
    for meta in &fixture.segments {
        let location = meta.parquet_location.as_str();
        assert!(
            Path::new(location).starts_with(fixture.data_dir.join("warehouse")),
            "{location} must be in the local warehouse"
        );
        assert!(Path::new(location).exists());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_segments_seal_into_an_s3_warehouse() {
    let bucket = "fla227-two-segments";
    let fixture = build_sealed_fixture(
        "events",
        Some(bucket),
        schema(),
        segments(),
        indexes(),
        None,
    )
    .await;
    assert_sealed_segments(&fixture).await;
    let prefix = format!("s3://{bucket}/warehouse/");
    for meta in &fixture.segments {
        let location = meta.parquet_location.as_str();
        assert!(location.starts_with(&prefix), "{location} must be in S3");
    }
    // The table's Iceberg metadata files are objects in the store too.
    let config = in_memory_s3_config(bucket);
    let store = flaredb_engine::object_storage::build_object_store(&config).unwrap();
    use futures::StreamExt as _;
    let keys: BTreeSet<String> = store
        .list(None)
        .map(|meta| meta.unwrap().location.to_string())
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect();
    assert!(
        keys.iter().any(|k| k.ends_with(".metadata.json")),
        "table metadata must be in the store: {keys:?}"
    );
    assert!(
        keys.iter().any(|k| k.ends_with(".avro")),
        "manifests must be in the store"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resealing_a_committed_segment_returns_the_same_file_and_commits_nothing() {
    let fixture = build_sealed_fixture("events", None, schema(), segments(), indexes(), None).await;
    let first = &fixture.segments[0];
    let snapshots_before = commits(&fixture).await;
    let files_before = fixture.sink.committed_data_files("events").await.unwrap();

    let again: SegmentMetadata = common::seal_with(
        &fixture.sink,
        common::SealSpec::new(
            &fixture.data_dir,
            "events",
            schema(),
            segments().remove(0),
            0,
            10,
        ),
    )
    .await;

    assert_eq!(again.id, first.id);
    assert_eq!(again.parquet_location, first.parquet_location);
    assert_eq!(again.size_bytes, first.size_bytes);
    assert_eq!(
        commits(&fixture).await,
        snapshots_before,
        "no second commit"
    );
    let files_after = fixture.sink.committed_data_files("events").await.unwrap();
    assert_eq!(files_after.len(), files_before.len());
}

/// The same absent value is NOT pruned when no bloom filter is configured: the
/// pruning above is the bloom filter's, not min/max statistics.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn without_a_bloom_filter_a_value_inside_a_segments_range_is_not_pruned() {
    let without_bloom = SealedIndexes {
        bloom: None,
        ..indexes()
    };
    let fixture =
        build_sealed_fixture("events", None, schema(), segments(), without_bloom, None).await;
    let absent = "SELECT * FROM events WHERE user_name = 'bobby'";
    assert!(
        !contains_empty_exec(fixture.harness.plan_unrecorded(absent).await.as_ref()),
        "without bloom filters the segment whose range holds the value must be scanned"
    );
    assert!(
        fixture
            .harness
            .execute_sql(absent)
            .await
            .iter()
            .all(|b| b.num_rows() == 0)
    );
}

/// A range predicate on the configured column is answered from the range index
/// the seal built, not by scanning.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_range_predicate_uses_the_range_index_the_seal_builds() {
    let range_only = SealedIndexes {
        range: Some(vec!["value".to_owned()]),
        ..SealedIndexes::default()
    };
    let fixture =
        build_sealed_fixture("events", None, schema(), segments(), range_only, None).await;
    for meta in &fixture.segments {
        let range = meta.indexes.range.as_ref().expect("range state");
        assert!(
            fixture
                .data_dir
                .join("tables/events")
                .join(&meta.id)
                .join(&range.files[0])
                .exists()
        );
    }
    let sql = "SELECT COUNT(*) FROM events WHERE value >= 3";
    fixture.harness.assert_inverted_count(sql).await;
    assert_eq!(count(&fixture, sql).await, 4);
}
