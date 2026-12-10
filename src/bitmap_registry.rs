// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! In-memory bitmap registry for upsert invalidation.
//!
//! The one validity store: bitmaps for immutable segments live in memory only, so
//! upsert invalidations flip bits without per-row I/O. Nothing is persisted; the
//! registry is rebuilt from the committed Iceberg rows at startup by
//! `committed_recovery` and updated live as segments seal or load.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};
use roaring::RoaringBitmap;

use crate::catalog::Catalog;

/// Shared registry mapping `table_name → segment_id → live bitmap`.
///
/// Used by the ingestion path to perform in-memory bit flips during upsert
/// invalidation. In memory only; rebuilt from Iceberg at startup.
pub type BitmapRegistry = Arc<RwLock<HashMap<String, HashMap<String, Arc<RwLock<RoaringBitmap>>>>>>;

/// Create a new empty bitmap registry.
pub fn new_bitmap_registry() -> BitmapRegistry {
    Arc::new(RwLock::new(HashMap::new()))
}

/// Insert a bitmap for a `(table_name, segment_id)` pair.
///
/// Used when a new segment is flushed (to register the initial all-valid
/// bitmap) and when the startup rebuild registers a segment's validity.
pub fn register_bitmap(
    registry: &BitmapRegistry,
    table_name: &str,
    segment_id: &str,
    bitmap: RoaringBitmap,
) -> Result<()> {
    let mut reg = registry
        .write()
        .map_err(|e| anyhow::anyhow!("bitmap registry lock poisoned: {e}"))?;

    reg.entry(table_name.to_owned())
        .or_default()
        .insert(segment_id.to_owned(), Arc::new(RwLock::new(bitmap)));
    drop(reg);

    Ok(())
}

/// Invalidate one row of an immutable segment by clearing its bit in the registry.
///
/// # Errors
/// The segment has no bitmap in the registry (every upsert segment registers one
/// when it is sealed, loaded or rebuilt at startup), or the bitmap lock is poisoned.
pub fn invalidate_row(
    registry: &BitmapRegistry,
    table_name: &str,
    segment_id: &str,
    doc_id: u32,
) -> Result<()> {
    let bitmap_lock = get_bitmap(registry, table_name, segment_id).with_context(|| {
        format!(
            "no bitmap in registry for segment '{segment_id}' in table '{table_name}' — \
             bitmap should have been registered when the segment was sealed, loaded or rebuilt"
        )
    })?;
    bitmap_lock
        .write()
        .map_err(|e| anyhow::anyhow!("bitmap lock poisoned for segment '{segment_id}': {e}"))?
        .remove(doc_id);
    Ok(())
}

/// Publish initial validity and catalog membership as one storage transaction.
///
/// Upsert ingestion must retain its publication-manager guard around this call.
/// Admission takes
/// catalog before registry, so it cannot observe membership without the
/// corresponding live bitmap. The immutable UUID fences DROP/recreate.
pub fn publish_segment(
    catalog: &Arc<RwLock<Catalog>>,
    registry: &BitmapRegistry,
    table_name: &str,
    table_uuid: &str,
    meta: crate::catalog::SegmentMetadata,
    initial_bitmap: Option<RoaringBitmap>,
) -> Result<()> {
    let mut catalog = catalog
        .write()
        .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?;
    catalog.ensure_publication_ready()?;
    anyhow::ensure!(
        catalog
            .get_table(table_name)
            .is_some_and(|table| table.table_uuid() == table_uuid),
        "ingestion table generation closed before native publication"
    );
    // Catalog segment IDs are idempotent. A replay must retain the original
    // live bitmap, including invalidations made after initial publication.
    if let Some(existing) = catalog.get_table(table_name).and_then(|table| {
        table
            .segments()
            .iter()
            .find(|segment| segment.id == meta.id)
    }) {
        anyhow::ensure!(
            existing.parquet_location == meta.parquet_location
                && existing.row_count == meta.row_count
                && existing.size_bytes == meta.size_bytes,
            "segment publication replay conflicts with committed physical identity"
        );
        let result = catalog
            .save()
            .context("failed to save replayed segment catalog");
        drop(catalog);
        return result;
    }
    let mut registry = initial_bitmap
        .as_ref()
        .map(|_| {
            registry
                .write()
                .map_err(|error| anyhow::anyhow!("bitmap registry lock poisoned: {error}"))
        })
        .transpose()?;
    let segment_id = meta.id.clone();
    catalog
        .add_segment(table_name, meta)
        .context("failed to add segment to catalog")?;
    if let Err(error) = catalog.save() {
        if error.is::<crate::catalog::CatalogPublicationUncertain>() {
            if let (Some(registry), Some(bitmap)) = (&mut registry, initial_bitmap) {
                registry
                    .entry(table_name.to_owned())
                    .or_default()
                    .insert(segment_id, Arc::new(RwLock::new(bitmap)));
            }
            return Err(error);
        }
        catalog.remove_segment(table_name, &segment_id)?;
        return Err(error).context("failed to publish segment catalog");
    }
    if let (Some(registry), Some(bitmap)) = (&mut registry, initial_bitmap) {
        registry
            .entry(table_name.to_owned())
            .or_default()
            .insert(segment_id, Arc::new(RwLock::new(bitmap)));
    }
    drop(registry);
    drop(catalog);
    Ok(())
}

/// Look up a bitmap by `(table_name, segment_id)`.
///
/// Returns the shared `Arc<RwLock<RoaringBitmap>>` so callers see live upsert
/// invalidations, or `None` if no bitmap is registered for the given pair.
pub fn get_bitmap(
    registry: &BitmapRegistry,
    table_name: &str,
    segment_id: &str,
) -> Option<Arc<RwLock<RoaringBitmap>>> {
    let reg = registry.read().ok()?;
    reg.get(table_name)
        .and_then(|table_bitmaps| table_bitmaps.get(segment_id))
        .map(Arc::clone)
}

/// Remove a single segment's bitmap from the registry.
///
/// Must be called when a segment is deleted (e.g. when its table is
/// dropped) so the registry never holds a bitmap for a deleted segment.
pub fn remove_segment_bitmap(
    registry: &BitmapRegistry,
    table_name: &str,
    segment_id: &str,
) -> Result<()> {
    let mut reg = registry
        .write()
        .map_err(|e| anyhow::anyhow!("bitmap registry lock poisoned: {e}"))?;

    if let Some(table_bitmaps) = reg.get_mut(table_name) {
        table_bitmaps.remove(segment_id);
    }
    drop(reg);
    Ok(())
}

/// Remove all bitmaps for a table from the registry.
pub fn remove_table_bitmaps(registry: &BitmapRegistry, table_name: &str) -> Result<()> {
    let mut reg = registry
        .write()
        .map_err(|e| anyhow::anyhow!("bitmap registry lock poisoned: {e}"))?;

    reg.remove(table_name);
    drop(reg);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn register_and_get_bitmap() {
        let registry = new_bitmap_registry();
        let mut bm = RoaringBitmap::new();
        bm.insert_range(0..100);

        register_bitmap(&registry, "orders", "seg_001", bm).unwrap();

        let retrieved = get_bitmap(&registry, "orders", "seg_001");
        assert!(retrieved.is_some(), "bitmap should be found after register");

        let bitmap_lock = retrieved.unwrap();
        let bitmap = bitmap_lock.read().unwrap();
        assert_eq!(bitmap.len(), 100, "bitmap should contain 100 entries");
    }

    #[test]
    fn get_missing_bitmap_returns_none() {
        let registry = new_bitmap_registry();
        assert!(
            get_bitmap(&registry, "orders", "seg_001").is_none(),
            "missing bitmap should return None"
        );
    }

    #[test]
    fn remove_table_bitmaps_clears_all() {
        let registry = new_bitmap_registry();

        let bm = RoaringBitmap::new();
        register_bitmap(&registry, "orders", "seg_001", bm.clone()).unwrap();
        register_bitmap(&registry, "orders", "seg_002", bm).unwrap();

        remove_table_bitmaps(&registry, "orders").unwrap();

        assert!(
            get_bitmap(&registry, "orders", "seg_001").is_none(),
            "bitmap should be gone after removal"
        );
        assert!(
            get_bitmap(&registry, "orders", "seg_002").is_none(),
            "bitmap should be gone after removal"
        );
    }

    #[test]
    fn invalidate_via_registry() {
        let registry = new_bitmap_registry();
        let mut bm = RoaringBitmap::new();
        bm.insert_range(0..10);
        register_bitmap(&registry, "events", "seg_a", bm).unwrap();

        // Simulate invalidation: remove doc_id 5.
        let bitmap_lock = get_bitmap(&registry, "events", "seg_a").unwrap();
        bitmap_lock.write().unwrap().remove(5);

        // Verify.
        let bitmap = bitmap_lock.read().unwrap();
        assert!(!bitmap.contains(5), "doc_id 5 should be invalidated");
        assert!(bitmap.contains(4), "doc_id 4 should remain valid");
        assert_eq!(bitmap.len(), 9, "9 valid docs should remain");
    }
}
