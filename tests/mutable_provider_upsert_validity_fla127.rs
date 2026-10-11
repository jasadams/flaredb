// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! FLA-127 regression test: a `MutableTableProvider` serving an upsert table's
//! committed cold segments must apply the upsert validity bitmap from the shared
//! `BitmapRegistry` so it returns the *valid* latest-per-PK row count, not the
//! *physical* row count (all superseded versions).
//!
//! ## The bug
//!
//! For a streaming upsert table (e.g. `profiles`), ingestion registers a
//! `MutableTableProvider` as the `public.<table>` override, so it — not
//! `OlapSchema`'s `SegmentTable` — serves the query. `OlapSchema` resolves each
//! committed segment's `valid_doc_ids` registry-first (with a local
//! `valid_docs.bitmap` fallback), but `MutableTableProvider::refresh_immutable_\
//! from_catalog` used to build every immutable `ParquetSegment` with
//! `valid_doc_ids = None` and held no registry. On a fresh node whose
//! `valid_docs.bitmap` sidecars are absent (validity lives in the hydrated
//! in-memory registry), committed upsert segments therefore served with no
//! validity → `SELECT COUNT(*) WHERE first_seen IS NOT NULL` returned the
//! physical count (all superseded versions) instead of the valid count.
//!
//! ## Why this exercises the bug (and an `OlapSchema`-only test would not)
//!
//! The provider is registered with `DataFusion` and queried through its real
//! `scan` path. The committed segment has NO `valid_docs.bitmap` on disk
//! (fresh-node simulation); the only source of validity is the in-memory
//! registry — exactly what the writer's startup hydration produces. Before the
//! fix the override ignored that registry and returned N (physical); after the
//! fix it resolves validity from the registry and returns M (valid).

use std::path::Path;
use std::sync::{Arc, RwLock};

use chrono::Utc;
use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::TableProvider;
use datafusion::prelude::SessionContext;
use parquet::arrow::ArrowWriter;
use roaring::RoaringBitmap;
use tempfile::TempDir;

use rust_olap::bitmap_registry::{new_bitmap_registry, register_bitmap};
use rust_olap::catalog::{Catalog, SegmentMetadata};
use rust_olap::ingestion::mutable_segment::MutableSegment;
use rust_olap::ingestion::mutable_table_provider::MutableTableProvider;
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
use rust_olap::table_provider::SegmentTable;

const TABLE: &str = "profiles";

/// Schema with a primary-key column and a NULLABLE column. `first_seen` is
/// non-null on EVERY physical row, so a count of `first_seen IS NOT NULL`
/// returns the physical row count when validity is NOT applied, and the valid
/// (latest-per-PK) count when it IS.
fn profiles_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("first_seen", DataType::Utf8, true),
    ]))
}

/// Physical layout of the committed segment (row order is preserved exactly by
/// writing a single batch). Three PKs with superseded versions:
///   row 0: id=10  (superseded)
///   row 1: id=10  (superseded)
///   row 2: id=10  (LATEST — valid)
///   row 3: id=20  (superseded)
///   row 4: id=20  (LATEST — valid)
///   row 5: id=30  (LATEST — valid)
/// => N = 6 physical rows, M = 3 valid latest-per-PK rows.
const PHYSICAL_IDS: [i64; 6] = [10, 10, 10, 20, 20, 30];
const PHYSICAL_ROWS: usize = 6;
const VALID_ROWS: usize = 3;
/// `doc_id` positions of the latest version of each PK.
const VALID_DOC_IDS: [u32; 3] = [2, 4, 5];

/// Write the committed segment's `data.parquet` in a deterministic single batch
/// at `tables/<TABLE>/<seg_id>/`. NO `valid_docs.bitmap` is written — the
/// fresh-node case where validity lives only in the hydrated registry.
fn write_committed_segment(data_dir: &Path, segment_id: &str) -> (SchemaRef, u64) {
    let schema = profiles_schema();
    let segment_dir = data_dir.join("tables").join(TABLE).join(segment_id);
    std::fs::create_dir_all(&segment_dir).expect("create segment dir");

    // `first_seen` non-null on ALL rows (distinct values for legibility).
    let first_seen: Vec<&str> = vec!["a", "b", "c", "d", "e", "f"];
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(PHYSICAL_IDS.to_vec())),
            Arc::new(StringArray::from(first_seen)),
        ],
    )
    .expect("create batch");

    let parquet_path = segment_dir.join("data.parquet");
    let file = std::fs::File::create(&parquet_path).expect("create parquet");
    let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), None).expect("create writer");
    writer.write(&batch).expect("write batch");
    writer.close().expect("close writer");

    let size_bytes = std::fs::metadata(&parquet_path)
        .expect("stat parquet")
        .len();

    assert!(
        !segment_dir.join("valid_docs.bitmap").exists(),
        "fresh-node simulation: there must be NO local validity sidecar"
    );

    (schema, size_bytes)
}

/// Write a `valid_docs.bitmap` sidecar next to the segment's `data.parquet`,
/// matching the on-disk format `ParquetSegment::load_bitmap` reads. Used to
/// exercise `resolve_validity`'s local disk-fallback branch (registry miss).
fn write_validity_sidecar(data_dir: &Path, segment_id: &str, valid_doc_ids: &[u32]) {
    let segment_dir = data_dir.join("tables").join(TABLE).join(segment_id);
    let mut bitmap = RoaringBitmap::new();
    bitmap.extend(valid_doc_ids.iter().copied());
    let path = segment_dir.join("valid_docs.bitmap");
    let file = std::fs::File::create(&path).expect("create sidecar");
    let mut writer = std::io::BufWriter::new(file);
    bitmap
        .serialize_into(&mut writer)
        .expect("serialize sidecar");
    std::io::Write::flush(&mut writer).expect("flush sidecar");
}

/// Build a catalog that knows about the committed segment so
/// `refresh_immutable_from_catalog` can rebuild the immutable `SegmentTable`.
fn build_catalog(
    data_dir: &Path,
    schema: &SchemaRef,
    segment_id: &str,
    size_bytes: u64,
) -> Arc<RwLock<Catalog>> {
    let mut cat = Catalog::load(data_dir).expect("catalog load");
    cat.create_table(TABLE, Arc::clone(schema))
        .expect("create_table");
    cat.add_segment(
        TABLE,
        SegmentMetadata {
            id: segment_id.to_owned(),
            row_count: PHYSICAL_ROWS,
            size_bytes,
            created_at: Utc::now(),
            index_config_hash: None,
            index_size_bytes: None,
            indexed_at: None,
            invalid_row_count: None,
            inverted_index_hash: None,
            bloom_filter_hash: None,
            range_index_hash: None,
            parquet_location: None,
        },
    )
    .expect("add_segment");
    cat.save().expect("catalog save");
    Arc::new(RwLock::new(cat))
}

/// Build a `MutableTableProvider` over the committed segment WITH the shared
/// bitmap registry, refresh its immutable snapshot from the catalog, and return
/// it. Mirrors `start_ingestion_pipeline`: an empty mutable segment list plus a
/// committed cold segment, validity sourced only from the registry.
fn build_provider(
    schema: &SchemaRef,
    catalog: &Arc<RwLock<Catalog>>,
    registry: &rust_olap::bitmap_registry::BitmapRegistry,
) -> Arc<MutableTableProvider> {
    // Initial immutable table is irrelevant — refresh rebuilds it from catalog.
    let initial_immutable: Arc<dyn TableProvider> = Arc::new(SegmentTable::new(
        Arc::clone(schema),
        vec![],
        Arc::new(ParquetMetadataCache::new(0)),
    ));
    // No mutable rows: all data is committed cold data.
    let mutable_segments = Arc::new(RwLock::new(Vec::<Arc<MutableSegment>>::new()));

    let provider = Arc::new(
        MutableTableProvider::new(
            Arc::clone(schema),
            initial_immutable,
            mutable_segments,
            Arc::new(ParquetMetadataCache::new(0)),
        )
        .unwrap()
        .with_bitmap_registry(Arc::clone(registry)),
    );
    provider
        .refresh_immutable_from_catalog(catalog, TABLE)
        .expect("refresh_immutable_from_catalog");
    provider
}

async fn count_non_null_first_seen(provider: &Arc<MutableTableProvider>) -> i64 {
    let ctx = SessionContext::new_with_config(rust_olap::default_session_config());
    ctx.register_table(TABLE, Arc::clone(provider) as Arc<dyn TableProvider>)
        .expect("register_table");
    let df = ctx
        .sql(&format!(
            "SELECT COUNT(*) AS cnt FROM {TABLE} WHERE first_seen IS NOT NULL"
        ))
        .await
        .expect("sql");
    let results = df.collect().await.expect("collect");
    results[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("Int64 count")
        .value(0)
}

/// Returns the (visible row count, distinct id count) pair from `SELECT id`.
async fn select_ids(provider: &Arc<MutableTableProvider>) -> (usize, usize) {
    let ctx = SessionContext::new_with_config(rust_olap::default_session_config());
    ctx.register_table(TABLE, Arc::clone(provider) as Arc<dyn TableProvider>)
        .expect("register_table");
    let df = ctx
        .sql(&format!("SELECT id FROM {TABLE}"))
        .await
        .expect("sql");
    let results = df.collect().await.expect("collect");

    let mut ids: Vec<i64> = Vec::new();
    for b in &results {
        let col = b
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64 id");
        for i in 0..col.len() {
            ids.push(col.value(i));
        }
    }
    let total = ids.len();
    ids.sort_unstable();
    ids.dedup();
    (total, ids.len())
}

#[tokio::test]
async fn mutable_provider_applies_registry_validity_on_committed_upsert_segment() {
    let tmp = TempDir::new().expect("temp dir");
    let data_dir = tmp.path().join("data");
    let segment_id = format!("{TABLE}__p0__o6");

    let (schema, size_bytes) = write_committed_segment(&data_dir, &segment_id);
    let catalog = build_catalog(&data_dir, &schema, &segment_id, size_bytes);

    // Hydrate the registry exactly as the writer's startup does: register the
    // latest-per-PK validity bitmap for the committed segment.
    let registry = new_bitmap_registry();
    let mut bitmap = RoaringBitmap::new();
    bitmap.extend(VALID_DOC_IDS);
    register_bitmap(&registry, TABLE, &segment_id, bitmap).expect("register_bitmap");

    let provider = build_provider(&schema, &catalog, &registry);

    // AC2 (path/metric): the rebuilt immutable segment must carry validity.
    let flags = provider.immutable_validity_flags();
    assert_eq!(
        flags,
        vec![true],
        "committed segment must carry valid_doc_ids"
    );

    // AC1: filtered count == valid count (M), NOT physical count (N).
    let count = count_non_null_first_seen(&provider).await;
    assert_eq!(
        count,
        i64::try_from(VALID_ROWS).expect("valid count fits i64"),
        "COUNT(*) WHERE first_seen IS NOT NULL must equal the valid latest-per-PK \
         count ({VALID_ROWS}), not the physical row count ({PHYSICAL_ROWS}); got {count}"
    );

    // AC1: SELECT id returns no duplicate PKs (row count == distinct == M).
    let (total, distinct) = select_ids(&provider).await;
    assert_eq!(
        total, VALID_ROWS,
        "SELECT id must return exactly the valid rows ({VALID_ROWS}), got {total}"
    );
    assert_eq!(
        total, distinct,
        "SELECT id must contain no duplicate PKs: rows={total}, distinct={distinct}"
    );
}

/// Append-only / no-registry case is unaffected: a registry MISS ⇒ None ⇒ all
/// physical rows valid, exactly as before the fix. This guards AC3 (no regression
/// for append-only tables) right next to the upsert assertion.
#[tokio::test]
async fn mutable_provider_without_registry_entry_serves_all_rows() {
    let tmp = TempDir::new().expect("temp dir");
    let data_dir = tmp.path().join("data");
    let segment_id = format!("{TABLE}__p0__o6");

    let (schema, size_bytes) = write_committed_segment(&data_dir, &segment_id);
    let catalog = build_catalog(&data_dir, &schema, &segment_id, size_bytes);

    // Registry has NO entry for this segment (append-only table).
    let registry = new_bitmap_registry();
    let provider = build_provider(&schema, &catalog, &registry);

    assert_eq!(
        provider.immutable_validity_flags(),
        vec![false],
        "registry miss + no sidecar ⇒ no validity bitmap ⇒ all rows valid"
    );

    let count = count_non_null_first_seen(&provider).await;
    assert_eq!(
        count,
        i64::try_from(PHYSICAL_ROWS).expect("physical count fits i64"),
        "append-only table must serve all physical rows ({PHYSICAL_ROWS}), got {count}"
    );
}

/// Disk-fallback branch of `resolve_validity`: registry MISS but a local
/// `valid_docs.bitmap` sidecar present on the segment dir. The override must
/// still apply that validity (count == valid count, no duplicate PKs). This
/// guards the local-fallback path the fix relies on — distinct from the
/// registry-hit path the first test covers.
#[tokio::test]
async fn mutable_provider_applies_disk_sidecar_validity_when_registry_misses() {
    let tmp = TempDir::new().expect("temp dir");
    let data_dir = tmp.path().join("data");
    let segment_id = format!("{TABLE}__p0__o6");

    let (schema, size_bytes) = write_committed_segment(&data_dir, &segment_id);
    // The validity lives ONLY on disk this time — no registry entry.
    write_validity_sidecar(&data_dir, &segment_id, &VALID_DOC_IDS);
    let catalog = build_catalog(&data_dir, &schema, &segment_id, size_bytes);

    let registry = new_bitmap_registry();
    let provider = build_provider(&schema, &catalog, &registry);

    assert_eq!(
        provider.immutable_validity_flags(),
        vec![true],
        "disk sidecar must be picked up when the registry misses"
    );

    let count = count_non_null_first_seen(&provider).await;
    assert_eq!(
        count,
        i64::try_from(VALID_ROWS).expect("valid count fits i64"),
        "disk-fallback validity must yield the valid count ({VALID_ROWS}), got {count}"
    );

    let (total, distinct) = select_ids(&provider).await;
    assert_eq!(total, VALID_ROWS, "SELECT id must return only valid rows");
    assert_eq!(total, distinct, "SELECT id must contain no duplicate PKs");
}
