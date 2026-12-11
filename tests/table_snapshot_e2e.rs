//! FLA-239: a reader sees one table snapshot — sealed validity, hot validity and
//! the rows visible in each — taken once at planning and unchanged by later
//! writer batches.
//!
//! The deterministic reproducer for the FLA-238 review gap: before the snapshot,
//! the non-admitted segment-query path captured the sealed validity generation
//! and then read the mutable segment live. A writer batch between those two
//! reads mixed the new hot rows with the old sealed bitmap.

use std::sync::{Arc, RwLock};

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use roaring::RoaringBitmap;
use rust_olap::bitmap_registry::{
    invalidate_rows, new_bitmap_registry, register_bitmap,
};
use rust_olap::catalog::{Catalog, SegmentMetadata};
use rust_olap::ingestion::mutable_segment::MutableSegment;
use rust_olap::ingestion::mutable_table_provider::MutableTableProvider;
use rust_olap::parquet_metadata_cache::ParquetMetadataCache;
use rust_olap::table_provider::SegmentTable;

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![Field::new(
        "id",
        DataType::Int64,
        false,
    )]))
}

fn batch(ids: &[i64]) -> RecordBatch {
    RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(ids.to_vec()))]).unwrap()
}

fn ids(batches: &[RecordBatch]) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect()
}

#[test]
fn captured_snapshot_keeps_sealed_validity_and_hot_rows_together() {
    let tmp = tempfile::tempdir().unwrap();
    let catalog = Arc::new(RwLock::new(Catalog::new(tmp.path())));
    {
        let mut catalog = catalog.write().unwrap();
        catalog.create_table("events", schema()).unwrap();
        catalog
            .add_segment(
                "events",
                SegmentMetadata {
                    id: "sealed".to_owned(),
                    row_count: 2,
                    size_bytes: 1,
                    parquet_location: tmp
                        .path()
                        .join("tables/events/sealed/data.parquet")
                        .to_string_lossy()
                        .into_owned(),
                    indexes: Default::default(),
                },
            )
            .unwrap();
    }
    let bitmaps = new_bitmap_registry();
    register_bitmap(
        &bitmaps,
        "events",
        "sealed",
        RoaringBitmap::from_iter([0, 1]),
    )
    .unwrap();
    let hot = Arc::new(MutableSegment::new_with_upsert(schema(), 0, 0));
    hot.append(batch(&[10, 20]), 2).unwrap();
    let cache = Arc::new(ParquetMetadataCache::new(0));
    let provider = MutableTableProvider::new(
        schema(),
        Arc::new(SegmentTable::new(schema(), Vec::new(), Arc::clone(&cache))),
        Arc::new(RwLock::new(vec![Arc::clone(&hot)])),
        cache,
    )
    .unwrap()
    .with_bitmap_registry(Arc::clone(&bitmaps));
    provider.refresh_from_catalog(&catalog, "events").unwrap();

    // A reader takes one snapshot: the sealed segment is valid at both rows and
    // the hot tier has two upsert rows.
    let before = provider.reader().snapshot().unwrap();
    assert_eq!(before.sealed_metadata().len(), 1);
    assert_eq!(
        before
            .validity()
            .unwrap()
            .segment("sealed")
            .unwrap()
            .len(),
        2
    );
    assert_eq!(ids(&before.materialize_mutable(None).unwrap()), vec![10, 20]);

    // One writer batch appends a new hot row and invalidates both the first hot
    // row and the first sealed row. It publishes exactly one next snapshot.
    hot.append(batch(&[30]), 3).unwrap();
    hot.invalidate_row(0).unwrap();
    let mut sealed_invalidations = std::collections::HashMap::new();
    sealed_invalidations.insert("sealed".to_owned(), RoaringBitmap::from_iter([0]));
    invalidate_rows(&bitmaps, "events", &sealed_invalidations).unwrap();
    provider.publish_current("events").unwrap();

    // The captured snapshot is unchanged: old sealed validity, old hot validity
    // and only the rows visible when it was taken.
    assert_eq!(
        before
            .validity()
            .unwrap()
            .segment("sealed")
            .unwrap()
            .len(),
        2
    );
    assert_eq!(ids(&before.materialize_mutable(None).unwrap()), vec![10, 20]);

    // A fresh snapshot sees the whole writer batch: the sealed invalidation, the
    // hot invalidation and the new row together.
    let after = provider.reader().snapshot().unwrap();
    assert_eq!(
        after
            .validity()
            .unwrap()
            .segment("sealed")
            .unwrap()
            .len(),
        1
    );
    assert_eq!(ids(&after.materialize_mutable(None).unwrap()), vec![20, 30]);
}
