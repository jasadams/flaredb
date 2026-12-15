// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! FLA-113: the live `MutableTableProvider` native-scan path must share the
//! process-wide index LRU caches with `OlapSchema` and the `SegmentQuery` path.
//!
//! These tests exercise the DataFusion-native scan path (`SegmentTable::scan`
//! → `ParquetSegment::build_filter`) through a `MutableTableProvider` and assert
//! that a filtered equality query populates the shared `InvertedIndexCache`.
//! A test that asserted only result correctness would pass identically with or
//! without the cache wiring — these assert the cache state, per the index-path
//! testing rule in CLAUDE.md.

use std::sync::{Arc, RwLock};

use datafusion::arrow::array::Int64Array;
use datafusion::catalog::TableProvider;
use datafusion::prelude::SessionContext;
use tempfile::TempDir;

use crate::common;

use rust_olap::catalog::Catalog;
use rust_olap::index_cache::{InvertedIndexCache, StarTreeIndexCache};
use rust_olap::ingestion::mutable_segment::MutableSegment;
use rust_olap::ingestion::mutable_table_provider::MutableTableProvider;
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;

/// 64 MB budget — large enough that nothing is evicted during the test.
const CACHE_BUDGET: usize = 64 * 1024 * 1024;

/// Build a catalog with one table `cities` whose single segment carries an
/// inverted index on `city` and `country`. Returns the loaded catalog (wrapped
/// for sharing) plus the temp dir guard.
async fn setup_indexed_catalog() -> (
    Arc<RwLock<Catalog>>,
    datafusion::arrow::datatypes::SchemaRef,
    TempDir,
) {
    let tmp = TempDir::new().expect("create temp dir");
    let data_dir = tmp.path().join("data");
    let csv_dir = tmp.path().join("csvs");
    std::fs::create_dir_all(&csv_dir).expect("create csv dir");

    let csv_path = csv_dir.join("cities.csv");
    std::fs::write(
        &csv_path,
        "city,country,population\n\
         Tokyo,Japan,13960000\n\
         Delhi,India,11030000\n\
         London,UK,8982000\n\
         Paris,France,2161000\n",
    )
    .expect("write csv");

    let sink = common::local_warehouse_sink(&data_dir).await;
    let inverted = ["city".to_owned(), "country".to_owned()];
    let (schema, seg_meta) = common::seal_test_segment(
        &sink,
        &data_dir,
        "cities",
        &csv_path,
        None,
        rust_olap::ingestion::flush::SealIndexConfig {
            inverted_index_columns: Some(&inverted),
            ..Default::default()
        },
        rust_olap::iceberg_sink::SegmentWriteConfig::default(),
    )
    .await;

    // Confirm the recorded inverted index exists so the cache has something to load.
    assert!(
        rust_olap::index_state::recorded_sidecar(
            &data_dir.join("tables").join("cities").join(&seg_meta.id),
            &seg_meta.indexes,
            rust_olap::index_state::SidecarKind::Inverted,
            None,
        )
        .expect("the seal records its inverted index")
        .exists(),
        "the recorded inverted index should exist on disk"
    );

    let mut catalog = Catalog::new(&data_dir);
    catalog
        .create_table("cities", Arc::clone(&schema))
        .expect("create table");
    catalog
        .add_segment("cities", seg_meta)
        .expect("add segment");

    (Arc::new(RwLock::new(catalog)), schema, tmp)
}

/// Build a `MutableTableProvider` whose immutable snapshot is rebuilt from the
/// catalog (the production path) with the given inverted cache wired in. The
/// mutable side holds one in-memory row so the union path is also exercised.
fn build_provider(
    catalog: &Arc<RwLock<Catalog>>,
    schema: &datafusion::arrow::datatypes::SchemaRef,
    inverted_cache: Option<Arc<InvertedIndexCache>>,
) -> Arc<MutableTableProvider> {
    // Empty initial immutable table — refresh_from_catalog rebuilds it
    // from the catalog using the wired-in caches, exactly like production.
    let immutable: Arc<dyn TableProvider> = Arc::new(rust_olap::table_provider::SegmentTable::new(
        Arc::clone(schema),
        vec![],
        Arc::new(ParquetMetadataCache::new(0)),
    ));

    let mutable_seg = Arc::new(MutableSegment::new(Arc::clone(schema), 0, 0));
    mutable_seg
        .append(
            datafusion::arrow::array::RecordBatch::try_new(
                Arc::clone(schema),
                vec![
                    Arc::new(datafusion::arrow::array::StringArray::from(vec!["Berlin"])),
                    Arc::new(datafusion::arrow::array::StringArray::from(vec!["Germany"])),
                    Arc::new(Int64Array::from(vec![3_645_000])),
                ],
            )
            .expect("build mutable batch"),
            1,
        )
        .expect("append to mutable segment");

    let provider = MutableTableProvider::new(
        Arc::clone(schema),
        immutable,
        Arc::new(RwLock::new(vec![mutable_seg])),
        Arc::new(ParquetMetadataCache::new(0)),
    )
    .unwrap()
    .with_index_caches(
        Arc::new(StarTreeIndexCache::new(0)),
        inverted_cache,
        None,
        None,
    );

    provider
        .refresh_from_catalog(catalog, "cities")
        .expect("refresh immutable snapshot from catalog");

    Arc::new(provider)
}

/// Run an equality-filtered query through a registered `MutableTableProvider`
/// and return the total matching row count.
async fn run_equality_query(provider: Arc<MutableTableProvider>) -> usize {
    let ctx = SessionContext::new_with_config(rust_olap::default_session_config());
    ctx.register_table("cities", provider as Arc<dyn TableProvider>)
        .expect("register table");

    // Equality predicate on `country` triggers inverted-index pruning on the
    // native SegmentTable scan path (NOT star-tree, NOT rewritten to
    // SegmentQuery — no optimizer is registered on this SessionContext).
    let df = ctx
        .sql("SELECT city FROM cities WHERE country = 'Japan'")
        .await
        .expect("sql should plan");
    let batches = df.collect().await.expect("collect should succeed");
    batches
        .iter()
        .map(datafusion::arrow::array::RecordBatch::num_rows)
        .sum()
}

/// PRIMARY (required): a filtered query through a `MutableTableProvider` whose
/// immutable segment carries an inverted index populates the SHARED cache.
#[tokio::test]
async fn shared_inverted_cache_is_populated_by_native_scan() {
    let (catalog, schema, _tmp) = setup_indexed_catalog().await;
    let inverted_cache = Arc::new(InvertedIndexCache::new(CACHE_BUDGET));
    assert_eq!(
        inverted_cache.entry_count(),
        0,
        "cache should start empty before any query"
    );

    let provider = build_provider(&catalog, &schema, Some(Arc::clone(&inverted_cache)));
    let matched = run_equality_query(provider).await;

    // Correctness: only Tokyo (immutable) matches country = 'Japan'.
    assert_eq!(matched, 1, "exactly one row should match country = 'Japan'");

    // Index path: the inverted index must have been loaded through the shared
    // cache. This is the assertion that fails without the FLA-113 wiring.
    assert!(
        inverted_cache.entry_count() > 0,
        "shared inverted cache should have at least one entry after a filtered \
         native-scan query (got {})",
        inverted_cache.entry_count()
    );
    assert!(
        inverted_cache.current_bytes() > 0,
        "shared inverted cache should track non-zero bytes after the query"
    );
}

/// NEGATIVE / CONTROL: with the OLD behavior (no inverted cache wired into the
/// provider — `None`), results stay correct but a separately-held cache the
/// caller "expected" to be shared loads nothing.
///
/// This test is narrative support only — it documents WHY result-only tests are
/// insufficient. The test that would actually FAIL if the FLA-113 wiring were
/// removed is the primary one,
/// `shared_inverted_cache_is_populated_by_native_scan`. Do not treat this
/// control as the load-bearing regression guard.
#[tokio::test]
async fn unwired_cache_stays_empty_while_results_stay_correct() {
    let (catalog, schema, _tmp) = setup_indexed_catalog().await;
    // An external cache the caller "expected" to be shared, but the provider is
    // built WITHOUT cache wiring (the pre-FLA-113 behavior).
    let external_cache = Arc::new(InvertedIndexCache::new(CACHE_BUDGET));

    let provider = build_provider(&catalog, &schema, None);
    let matched = run_equality_query(provider).await;

    // Results are still correct — that is exactly why result-only tests are
    // insufficient (CLAUDE.md index-path rule).
    assert_eq!(matched, 1, "results stay correct without cache wiring");

    assert_eq!(
        external_cache.entry_count(),
        0,
        "an external cache NOT wired into the provider stays empty — proving the \
         primary test exercises the wiring, not incidental behavior"
    );
}

/// CACHE-SHARING: the exact `Arc` handed to the provider is the one populated.
/// We observe population from a second clone of the same `Arc`, and confirm
/// `Arc::ptr_eq` identity — the provider does not silently build its own cache.
#[tokio::test]
async fn cache_arc_is_shared_not_cloned_internally() {
    let (catalog, schema, _tmp) = setup_indexed_catalog().await;
    let shared = Arc::new(InvertedIndexCache::new(CACHE_BUDGET));
    let observer = Arc::clone(&shared);

    // Identity: the two handles point at the same allocation.
    assert!(
        Arc::ptr_eq(&shared, &observer),
        "test setup: shared and observer must be the same Arc"
    );

    let provider = build_provider(&catalog, &schema, Some(Arc::clone(&shared)));
    let _ = run_equality_query(provider).await;

    // Observing through the independent clone proves the provider populated the
    // SAME cache instance, not a private copy.
    assert!(
        observer.entry_count() > 0,
        "the cache observed via an independent Arc clone should be populated, \
         proving the provider shares the same instance"
    );
}

/// CORRECTNESS PRESERVED: union of immutable (indexed) + mutable rows returns
/// the same results regardless of cache wiring.
#[tokio::test]
async fn union_results_identical_with_and_without_cache() {
    // With cache wired in.
    let (catalog_a, schema_a, _tmp_a) = setup_indexed_catalog().await;
    let cache = Arc::new(InvertedIndexCache::new(CACHE_BUDGET));
    let provider_a = build_provider(&catalog_a, &schema_a, Some(cache));
    let ctx_a = SessionContext::new_with_config(rust_olap::default_session_config());
    ctx_a
        .register_table("cities", provider_a as Arc<dyn TableProvider>)
        .expect("register a");
    let total_a: i64 = {
        let batches = ctx_a
            .sql("SELECT COUNT(*) AS c FROM cities")
            .await
            .expect("plan a")
            .collect()
            .await
            .expect("collect a");
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("int64")
            .value(0)
    };

    // Without cache wired in.
    let (catalog_b, schema_b, _tmp_b) = setup_indexed_catalog().await;
    let provider_b = build_provider(&catalog_b, &schema_b, None);
    let ctx_b = SessionContext::new_with_config(rust_olap::default_session_config());
    ctx_b
        .register_table("cities", provider_b as Arc<dyn TableProvider>)
        .expect("register b");
    let total_b: i64 = {
        let batches = ctx_b
            .sql("SELECT COUNT(*) AS c FROM cities")
            .await
            .expect("plan b")
            .collect()
            .await
            .expect("collect b");
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("int64")
            .value(0)
    };

    // 4 immutable rows + 1 mutable row = 5, identical on both paths.
    assert_eq!(total_a, 5, "cache-wired path should return 5 rows");
    assert_eq!(
        total_a, total_b,
        "results must be identical with and without cache wiring"
    );
}
