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
//!
//! Validity is copy-on-write. A segment's bitmap is an immutable
//! `Arc<RoaringBitmap>`; the writer never clears bits in place. A reader takes
//! one [`TableValidity`] generation ([`table_validity`]) and keeps the `Arc`s it
//! was given for its whole query, so it needs no copy under the publication
//! fence. The writer builds the next generation for a whole admission batch and
//! installs every segment's touched bitmap under one registry write lock
//! ([`invalidate_rows`]), so a reader sees all of a batch's invalidations or
//! none.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};
use roaring::RoaringBitmap;

use crate::catalog::Catalog;

/// One segment's immutable validity bitmap for a reader's lifetime.
pub type SegmentValidity = Arc<RoaringBitmap>;

/// A reader's immutable view of one table's validity: `segment_id → bitmap`.
///
/// Cloned from the registry under one read lock; the bitmaps are shared `Arc`s,
/// not copies. `None` for a segment (or a table with no registry entry) means
/// every row is valid.
#[derive(Debug, Clone, Default)]
pub struct TableValidity {
    segments: HashMap<String, SegmentValidity>,
}

impl TableValidity {
    const fn with(segments: HashMap<String, SegmentValidity>) -> Self {
        Self { segments }
    }

    /// The generation's bitmap for one segment.
    #[must_use]
    pub fn segment(&self, segment_id: &str) -> Option<SegmentValidity> {
        self.segments.get(segment_id).map(Arc::clone)
    }

    /// How many segments this generation carries a bitmap for.
    #[cfg(test)]
    #[must_use]
    pub fn len(&self) -> usize {
        self.segments.len()
    }
}

/// Shared registry mapping `table_name → segment_id → immutable validity bitmap`.
///
/// Used by the ingestion path to publish in-memory bitmaps and by readers to take
/// the generation a query started with. In memory only; rebuilt from Iceberg at
/// startup.
pub type BitmapRegistry = Arc<RwLock<HashMap<String, HashMap<String, SegmentValidity>>>>;

/// Create a new empty bitmap registry.
pub fn new_bitmap_registry() -> BitmapRegistry {
    Arc::new(RwLock::new(HashMap::new()))
}

/// Insert one bitmap for a `(table_name, segment_id)` pair.
///
/// Used when a new segment is flushed (to register the initial all-valid
/// bitmap) and when the startup rebuild registers a segment's validity.
pub fn register_bitmap(
    registry: &BitmapRegistry,
    table_name: &str,
    segment_id: &str,
    bitmap: RoaringBitmap,
) -> Result<()> {
    register_bitmaps(
        registry,
        table_name,
        std::iter::once((segment_id.to_owned(), bitmap)),
    )
}

/// Insert a batch of `(segment_id, bitmap)` entries under one registry lock.
///
/// Startup recovery rebuilds every committed segment at once; publishing them
/// together means a reader never observes half a table's rebuilt validity.
pub fn register_bitmaps(
    registry: &BitmapRegistry,
    table_name: &str,
    bitmaps: impl IntoIterator<Item = (String, RoaringBitmap)>,
) -> Result<()> {
    let mut reg = registry
        .write()
        .map_err(|e| anyhow::anyhow!("bitmap registry lock poisoned: {e}"))?;
    let table = reg.entry(table_name.to_owned()).or_default();
    for (segment_id, bitmap) in bitmaps {
        table.insert(segment_id, Arc::new(bitmap));
    }
    drop(reg);
    Ok(())
}

/// Publish a whole admission batch's invalidations as one generation.
///
/// `invalidations` maps each touched segment to the row positions the batch
/// clears. Every touched bitmap is copied at most once, then all of them are
/// installed under one registry write lock, so a reader either sees the whole
/// batch or none of it.
///
/// # Errors
/// The table or a touched segment has no registered validity, the registry lock
/// is poisoned, or the poisoned table exists without the segment.
pub fn invalidate_rows<S: std::hash::BuildHasher>(
    registry: &BitmapRegistry,
    table_name: &str,
    invalidations: &HashMap<String, RoaringBitmap, S>,
) -> Result<()> {
    let mut reg = registry
        .write()
        .map_err(|e| anyhow::anyhow!("bitmap registry lock poisoned: {e}"))?;
    let table = reg
        .get_mut(table_name)
        .with_context(|| format!("no validity registered for table '{table_name}'"))?;
    apply_invalidations(table, table_name, invalidations)?;
    drop(reg);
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
    invalidations: impl IntoIterator<Item = (String, RoaringBitmap)>,
) -> Result<()> {
    let invalidations: HashMap<String, RoaringBitmap> = invalidations.into_iter().collect();
    let mut catalog = catalog
        .write()
        .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?;
    anyhow::ensure!(
        catalog
            .get_table(table_name)
            .is_some_and(|table| table.table_uuid() == table_uuid),
        "ingestion table generation closed before native publication"
    );
    // Catalog segment IDs are idempotent. A replay must retain the original
    // live bitmap, including invalidations made after initial publication.
    let replay = catalog
        .get_table(table_name)
        .and_then(|table| {
            table
                .segments()
                .iter()
                .find(|segment| segment.id == meta.id)
        })
        .cloned();
    if let Some(existing) = &replay {
        anyhow::ensure!(
            existing.parquet_location == meta.parquet_location
                && existing.row_count == meta.row_count
                && existing.size_bytes == meta.size_bytes,
            "segment publication replay conflicts with committed physical identity"
        );
    }
    let publish_initial = replay.is_none();
    let segment_id = meta.id.clone();
    if publish_initial {
        catalog
            .add_segment(table_name, meta)
            .context("failed to add segment to catalog")?;
    }
    // Keep the catalog write through the registry update: membership and every
    // validity change this publication makes become visible together, including
    // the rows of already-sealed segments the new one supersedes. A reader takes
    // catalog before registry, so it can never see the new row without the
    // invalidations that hide the old one.
    if (publish_initial && initial_bitmap.is_some()) || !invalidations.is_empty() {
        let mut reg = registry
            .write()
            .map_err(|error| anyhow::anyhow!("bitmap registry lock poisoned: {error}"))?;
        let table = reg.entry(table_name.to_owned()).or_default();
        if publish_initial && let Some(bitmap) = initial_bitmap {
            table.insert(segment_id, Arc::new(bitmap));
        }
        apply_invalidations(table, table_name, &invalidations)?;
        drop(reg);
    }
    drop(catalog);
    Ok(())
}

/// Apply one batch's invalidations to a table's bitmaps.
///
/// Every touched segment is validated before any changes, so a failed batch
/// leaves the generation whole instead of half-invalidated. The caller holds
/// the registry write lock, which is what makes the batch atomic for readers.
fn apply_invalidations<S: std::hash::BuildHasher>(
    table: &mut HashMap<String, SegmentValidity>,
    table_name: &str,
    invalidations: &HashMap<String, RoaringBitmap, S>,
) -> Result<()> {
    for segment_id in invalidations.keys() {
        anyhow::ensure!(
            table.contains_key(segment_id),
            "no bitmap in registry for segment '{segment_id}' in table '{table_name}' —              bitmap should have been registered when the segment was sealed, loaded or rebuilt"
        );
    }
    for (segment_id, removed) in invalidations {
        let bitmap = table
            .get_mut(segment_id)
            .expect("every touched segment was validated above");
        // Copy at most once per touched segment per batch. The registry's `Arc`
        // is shared with every reader that took this generation, so `make_mut`
        // clones instead of mutating the bitmap those readers hold.
        let updated = Arc::make_mut(bitmap);
        *updated -= removed;
    }
    Ok(())
}

/// Clone one table's current validity generation.
///
/// This is the reader's capture: one read lock, then the query owns the `Arc`s
/// for as long as it needs them. Returns `None` when the table has no registered
/// validity (append-only).
///
/// # Errors
/// The registry lock is poisoned.
pub fn table_validity(
    registry: &BitmapRegistry,
    table_name: &str,
) -> Result<Option<TableValidity>> {
    let reg = registry
        .read()
        .map_err(|e| anyhow::anyhow!("bitmap registry lock poisoned: {e}"))?;
    Ok(reg
        .get(table_name)
        .map(|table| TableValidity::with(table.clone())))
}

/// One registry-to-generation helper for every reader.
///
/// `None` registry or no entry for the table means all rows valid. The caller
/// maps the error to its own type.
///
/// # Errors
/// The registry lock is poisoned.
pub fn current_table_validity(
    registry: Option<&BitmapRegistry>,
    table_name: &str,
) -> Result<Option<TableValidity>> {
    registry
        .map(|registry| table_validity(registry, table_name))
        .transpose()
        .map(Option::flatten)
}

/// Freeze one table's validity generation into a private registry.
///
/// The admitted native scan path hands its segments a registry that holds only
/// the generation the query captured, so every segment lookup resolves to that
/// version and no later publication is visible to the query.
#[must_use]
pub fn frozen_registry(table_name: &str, validity: &TableValidity) -> BitmapRegistry {
    let mut tables = HashMap::new();
    tables.insert(table_name.to_owned(), validity.segments.clone());
    Arc::new(RwLock::new(tables))
}

/// Look up a bitmap by `(table_name, segment_id)`.
///
/// Returns the generation's immutable bitmap. Readers that need a coherent
/// multi-segment view call [`table_validity`] once instead of looking segments up
/// one at a time.
pub fn get_bitmap(
    registry: &BitmapRegistry,
    table_name: &str,
    segment_id: &str,
) -> Option<SegmentValidity> {
    let reg = registry.read().ok()?;
    reg.get(table_name)?.get(segment_id).map(Arc::clone)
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

    fn range(start: u32, end: u32) -> RoaringBitmap {
        (start..end).collect()
    }

    #[test]
    fn register_and_get_bitmap() {
        let registry = new_bitmap_registry();
        register_bitmap(&registry, "orders", "seg_001", range(0, 100)).unwrap();

        let retrieved = get_bitmap(&registry, "orders", "seg_001");
        assert!(retrieved.is_some(), "bitmap should be found after register");
        assert_eq!(
            retrieved.unwrap().len(),
            100,
            "bitmap should contain 100 entries"
        );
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

    /// FLA-238: one admission batch's invalidations across several segments are
    /// published as one generation. A reader that took the previous generation
    /// keeps it unchanged, and the new generation has the whole batch.
    #[test]
    fn batch_invalidations_publish_one_generation_across_segments() -> Result<()> {
        let registry = new_bitmap_registry();
        register_bitmap(&registry, "events", "seg_a", range(0, 10))?;
        register_bitmap(&registry, "events", "seg_b", range(0, 10))?;
        register_bitmap(&registry, "events", "seg_c", range(0, 10))?;

        // The reader starts its query on this generation.
        let reader = table_validity(&registry, "events")?.expect("reader generation");

        // The writer applies one batch touching two segments and leaves the
        // third untouched.
        let mut invalidations = HashMap::new();
        invalidations.insert("seg_a".to_owned(), range(0, 3));
        invalidations.insert("seg_b".to_owned(), range(7, 10));
        invalidate_rows(&registry, "events", &invalidations)?;

        // The version the reader holds is unchanged for every segment.
        for segment in ["seg_a", "seg_b", "seg_c"] {
            assert_eq!(
                reader.segment(segment).expect("reader segment").len(),
                10,
                "reader's generation must not change for {segment}"
            );
        }

        // The published generation has the whole batch, atomically.
        let published = table_validity(&registry, "events")?.expect("published generation");
        assert_eq!(published.segment("seg_a").expect("seg_a").len(), 7);
        assert_eq!(published.segment("seg_b").expect("seg_b").len(), 7);
        assert_eq!(
            published.segment("seg_c").expect("seg_c").len(),
            10,
            "an untouched segment keeps its bitmap"
        );
        assert_eq!(published.len(), 3);
        Ok(())
    }

    /// FLA-238: a reader's held bitmap is never mutated by a later writer batch,
    /// even though both name the same segment.
    #[test]
    fn writer_never_mutates_a_bitmap_a_reader_holds() -> Result<()> {
        let registry = new_bitmap_registry();
        register_bitmap(&registry, "events", "seg_a", range(0, 10))?;
        let held = get_bitmap(&registry, "events", "seg_a").expect("held bitmap");

        let mut invalidations = HashMap::new();
        invalidations.insert("seg_a".to_owned(), range(0, 5));
        invalidate_rows(&registry, "events", &invalidations)?;

        assert_eq!(held.len(), 10, "the reader's bitmap must be unchanged");
        assert!(
            held.contains(0),
            "the reader's bitmap still contains an invalidated row"
        );
        let published = get_bitmap(&registry, "events", "seg_a").expect("published bitmap");
        assert_eq!(published.len(), 5);
        assert!(!published.contains(0));
        Ok(())
    }

    #[test]
    fn invalidate_rows_rejects_unknown_segment() {
        let registry = new_bitmap_registry();
        register_bitmap(&registry, "events", "seg_a", range(0, 10)).unwrap();
        let before = get_bitmap(&registry, "events", "seg_a").expect("seg_a bitmap");

        // The known segment leads the batch: a missing segment later in the
        // same batch must not publish the earlier change.
        let mut invalidations = HashMap::new();
        invalidations.insert("seg_a".to_owned(), range(0, 3));
        invalidations.insert("missing".to_owned(), range(0, 1));
        let error = invalidate_rows(&registry, "events", &invalidations).unwrap_err();
        assert!(
            error.to_string().contains("no bitmap in registry"),
            "unexpected error: {error:#}"
        );
        let after = get_bitmap(&registry, "events", "seg_a").expect("seg_a bitmap");
        assert!(
            Arc::ptr_eq(&before, &after),
            "a rejected batch leaves the previous generation intact"
        );
        assert_eq!(
            after.len(),
            10,
            "no earlier change in the batch was published"
        );
    }
}
