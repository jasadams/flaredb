// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! In-memory bitmap registry for upsert invalidation.
//!
//! Stores validity bitmaps for immutable segments in memory so that upsert
//! invalidations can flip bits without per-row disk I/O. Bitmaps are flushed
//! to disk atomically during segment flush for crash consistency.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};
use roaring::RoaringBitmap;

use crate::catalog::Catalog;
use crate::parquet_segment::ParquetSegment;

/// Shared registry mapping `table_name → segment_id → live bitmap`.
///
/// Used by the ingestion path to perform in-memory bit flips during upsert
/// invalidation instead of per-row disk I/O. Bitmaps are periodically
/// flushed to disk alongside offset checkpoints.
pub type BitmapRegistry = Arc<RwLock<HashMap<String, HashMap<String, Arc<RwLock<RoaringBitmap>>>>>>;

/// Create a new empty bitmap registry.
pub fn new_bitmap_registry() -> BitmapRegistry {
    Arc::new(RwLock::new(HashMap::new()))
}

/// Insert a bitmap for a `(table_name, segment_id)` pair.
///
/// Used when a new segment is flushed (to register the initial all-valid
/// bitmap) and when loading existing bitmaps from disk at startup.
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

/// Publish initial validity and catalog membership as one storage transaction.
///
/// Upsert ingestion must retain its publication-manager guard around this call.
/// Initial bitmap disk preparation precedes this transaction. Admission and
/// compaction take catalog before registry, so neither can observe membership
/// without the corresponding live bitmap. The immutable UUID fences DROP/recreate.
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

/// Resolve a segment's upsert validity bitmap.
///
/// In-memory registry first (so the caller sees live upsert invalidations), else
/// the local `valid_docs.bitmap` sidecar. `None` ⇒ no bitmap ⇒ every physical
/// row is valid (append-only).
///
/// This is the single source of truth for validity resolution shared by every
/// read path that builds a [`ParquetSegment`] over committed data:
/// `OlapSchema::table` (the catalog-backed `SegmentTable`) and
/// `MutableTableProvider::refresh_immutable_from_catalog` (the streaming
/// override). Keeping them on one function prevents the two paths from drifting
/// — a divergence is exactly how FLA-127 (the streaming override served
/// physical, un-deduplicated counts) arose.
///
/// A local-load failure is surfaced (logged) and treated as "no bitmap" rather
/// than aborting the query: a missing/corrupt sidecar must not wedge a read, but
/// it must not be silent either.
#[must_use]
pub fn resolve_validity(
    registry: Option<&BitmapRegistry>,
    table_name: &str,
    segment_id: &str,
    segment_dir: &Path,
) -> Option<Arc<RwLock<RoaringBitmap>>> {
    if let Some(registry) = registry
        && let Some(lock) = get_bitmap(registry, table_name, segment_id)
    {
        return Some(lock);
    }
    match ParquetSegment::load_bitmap(segment_dir) {
        Ok(Some(bm)) => Some(Arc::new(RwLock::new(bm))),
        Ok(None) => None,
        Err(e) => {
            tracing::warn!(
                segment_id = %segment_id,
                error = %e,
                "failed to load validity bitmap; treating segment as all-valid"
            );
            None
        }
    }
}

/// Flush all bitmaps for a table to disk and update the catalog's
/// `invalid_row_count` for each segment.
///
/// For each registered bitmap in the table:
/// 1. Read-lock the bitmap and serialize to `valid_docs.bitmap` via atomic
///    write (`.tmp` then rename)
/// 2. Compute the invalid row count and update the catalog
///
/// This runs during segment flush — not per-row — so flushing all bitmaps
/// for the table is acceptable.
///
/// The registry snapshot is taken while holding the catalog write lock:
/// compaction holds that lock across its directory swap and registry bitmap
/// replacement, so snapshotting under it guarantees we never write a
/// pre-compaction (old `doc_id` space) bitmap into a post-compaction segment
/// directory (FLA-89).
///
/// Returns the `(segment_id, bitmap)` pairs actually written (those still
/// referenced by the catalog). The ingestion flush path uses this to also
/// publish each as a shared, immutable validity version (Phase 5c.2) — the
/// validity bitmap is the one piece of owned-segment state that is not
/// rebuildable from the Parquet, so for stateless/multi-writer it must reach the
/// shared store. Synchronous (local write only); the async publish happens at the
/// call site from the returned pairs.
#[allow(clippy::significant_drop_tightening)]
pub fn flush_dirty_bitmaps(
    registry: &BitmapRegistry,
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    table_name: &str,
) -> Result<Vec<(String, RoaringBitmap)>> {
    let mut cat = catalog
        .write()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

    let bitmaps_snapshot: Vec<(String, RoaringBitmap)> = {
        let reg = registry
            .read()
            .map_err(|e| anyhow::anyhow!("bitmap registry lock poisoned: {e}"))?;

        let Some(table_bitmaps) = reg.get(table_name) else {
            return Ok(Vec::new());
        };

        table_bitmaps
            .iter()
            .map(|(segment_id, bitmap_lock)| {
                let bitmap = bitmap_lock.read().map_err(|error| {
                    anyhow::anyhow!("validity bitmap poisoned for '{segment_id}': {error}")
                })?;
                Ok((segment_id.clone(), bitmap.clone()))
            })
            .collect::<Result<Vec<_>>>()?
    };

    if bitmaps_snapshot.is_empty() {
        return Ok(Vec::new());
    }

    let mut flushed: Vec<(String, RoaringBitmap)> = Vec::with_capacity(bitmaps_snapshot.len());
    for (segment_id, bitmap) in &bitmaps_snapshot {
        // Only flush bitmaps for segments the catalog still references, checked
        // under the catalog write lock we hold here. `delete_dead_segment`
        // removes a segment's catalog entry and its registry bitmap atomically
        // under this same lock, but if a stale registry entry ever outlives its
        // catalog entry, the segment directory may already have been removed by
        // the orphan sweep — and writing its now-moot validity bitmap there
        // would fail the flush and HALT the table's consumer (FLA-88). A segment
        // absent from the catalog has no live data, so its bitmap is irrelevant;
        // skip it rather than letting one deleted segment wedge ingestion.
        let Some(total_rows) = cat
            .get_table(table_name)
            .and_then(|t| t.segments().iter().find(|s| s.id == *segment_id))
            .map(|s| s.row_count)
        else {
            continue;
        };

        let segment_dir = data_dir.join("tables").join(table_name).join(segment_id);

        // Atomic write: serialize to .tmp, then rename.
        let bitmap_path = segment_dir.join("valid_docs.bitmap");
        let tmp_path = segment_dir.join("valid_docs.bitmap.tmp");
        {
            let file = std::fs::File::create(&tmp_path).with_context(|| {
                format!("failed to create temp bitmap file: {}", tmp_path.display())
            })?;
            let mut writer = std::io::BufWriter::new(file);
            bitmap
                .serialize_into(&mut writer)
                .with_context(|| format!("failed to serialize bitmap to {}", tmp_path.display()))?;
            std::io::Write::flush(&mut writer).context("failed to flush validity bitmap")?;
            writer
                .get_ref()
                .sync_all()
                .context("failed to sync validity bitmap")?;
        }
        std::fs::rename(&tmp_path, &bitmap_path).with_context(|| {
            format!(
                "failed to rename {} to {}",
                tmp_path.display(),
                bitmap_path.display()
            )
        })?;

        std::fs::File::open(&segment_dir)?.sync_all()?;

        // Update the catalog's invalid_row_count for this segment.
        let valid_rows = usize::try_from(bitmap.len()).context("bitmap length exceeds usize")?;
        let invalid_count = total_rows.saturating_sub(valid_rows);
        cat.update_segment_invalid_rows(table_name, segment_id, invalid_count)?;

        flushed.push((segment_id.clone(), bitmap.clone()));
    }

    cat.save()
        .context("failed to save catalog after bitmap flush")?;
    drop(cat);

    Ok(flushed)
}

/// Remove a single segment's bitmap from the registry.
///
/// Must be called when a segment is deleted (e.g. by compaction removing a
/// fully-dead segment) so that subsequent [`flush_dirty_bitmaps`] calls do
/// not attempt to write into the deleted segment directory.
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
