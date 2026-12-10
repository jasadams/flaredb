//! FLA-230: a bloom filter config applies to segments sealed after it is set.
//!
//! Segments already sealed keep the filters they were written with: the server
//! never rewrites an Iceberg data file in place, so setting the config on a table
//! with sealed segments queues no index job. The seal that follows writes the
//! filter, and a value absent from that segment is pruned by it (query path, not
//! just results).

mod common;

use std::sync::Arc;

use common::{SealSpec, SealedIndexes, build_sealed_fixture, seal_with};
use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::physical_plan::ExecutionPlan;
use rust_olap::catalog::{BloomFilterColumnConfig, Catalog, compute_bloom_filter_hash};

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("user_name", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
    ]))
}

fn batch(names: &[&str]) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(StringArray::from_iter_values(names.iter().copied())),
            Arc::new(Int64Array::from_iter_values(1..=names.len() as i64)),
        ],
    )
    .unwrap()
}

fn contains_empty_exec(plan: &dyn ExecutionPlan) -> bool {
    plan.downcast_ref::<datafusion::physical_plan::empty::EmptyExec>()
        .is_some()
        || plan
            .children()
            .iter()
            .any(|child| contains_empty_exec(child.as_ref()))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bloom_config_set_after_a_seal_applies_to_the_next_seal_only() {
    // One segment sealed before any bloom config exists.
    let fixture = build_sealed_fixture(
        "events",
        None,
        schema(),
        vec![vec![batch(&["alice", "bob", "carol"])]],
        SealedIndexes::default(),
        None,
    )
    .await;
    assert_eq!(fixture.segments.len(), 1);
    assert!(fixture.segments[0].bloom_filter_hash.is_none());

    // 'bobby' lies inside the only segment's min/max, so without a bloom filter
    // nothing prunes it.
    let harness = &fixture.harness;
    let absent_first = "SELECT * FROM events WHERE user_name = 'bobby'";
    assert!(
        !contains_empty_exec(harness.plan_unrecorded(absent_first).await.as_ref()),
        "an old segment without a bloom filter must be scanned"
    );

    // Set the bloom config, then seal a second segment.
    let configs = vec![BloomFilterColumnConfig {
        column: "user_name".to_owned(),
        fpp: 0.001,
        ndv: None,
    }];
    {
        let mut catalog = harness.catalog.write().unwrap();
        catalog
            .apply_config("events", |s| s.bloom_columns = Some(configs.clone()))
            .unwrap();
        catalog.save().unwrap();
    }
    let second = seal_with(
        &fixture.sink,
        SealSpec::new(
            &fixture.data_dir,
            "events",
            Arc::clone(&fixture.schema),
            vec![batch(&["dave", "erin", "frank"])],
            0,
            20,
        )
        .write_config(rust_olap::iceberg_sink::SegmentWriteConfig {
            bloom_filter_columns: Some(&configs),
            ..Default::default()
        }),
    )
    .await;
    harness
        .catalog
        .write()
        .unwrap()
        .add_segment("events", second.clone())
        .unwrap();
    harness.catalog.read().unwrap().save().unwrap();

    // The new segment carries the config's hash; the old one is unchanged.
    assert_eq!(
        second.bloom_filter_hash.as_deref(),
        Some(compute_bloom_filter_hash(&configs).as_str())
    );
    let reloaded = Catalog::load(&fixture.data_dir).unwrap();
    let segments = reloaded.get_table("events").unwrap().segments();
    assert_eq!(segments.len(), 2);
    assert!(
        segments
            .iter()
            .find(|segment| segment.id == fixture.segments[0].id)
            .unwrap()
            .bloom_filter_hash
            .is_none(),
        "the already sealed segment keeps the filters it was written with"
    );

    // 'ernie' is absent but inside the new segment's min/max ('dave'..'frank'),
    // and outside the old segment's ('alice'..'carol'): only the new segment's
    // bloom filter can prune it.
    let absent_second = "SELECT * FROM events WHERE user_name = 'ernie'";
    assert!(
        contains_empty_exec(harness.plan_unrecorded(absent_second).await.as_ref()),
        "an absent value must be pruned by the new segment's bloom filter"
    );
    assert!(
        harness
            .execute_sql(absent_second)
            .await
            .iter()
            .all(|b| b.num_rows() == 0)
    );
    // A present value is still found.
    let found = harness
        .execute_sql("SELECT COUNT(*) FROM events WHERE user_name = 'erin'")
        .await;
    assert_eq!(
        found[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        1
    );
}
