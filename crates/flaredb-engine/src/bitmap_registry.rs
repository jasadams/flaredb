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
//! was given for its whole query, so it needs no copy and holds no lock.
//!
//! The generation is a persistent map (`imbl::HashMap`, an `Arc`-backed HAMT):
//! a reader's capture is an O(1) clone that shares its nodes, and publishing a
//! batch path-copies only the entries it touches. The writer builds the next generation for a
//! whole admission batch and installs every segment's touched bitmap under one
//! registry write lock ([`invalidate_rows`]), so a reader sees all of a batch's
//! invalidations or none.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use imbl::HashMap as PersistentMap;
use roaring::RoaringBitmap;

use crate::catalog::Catalog;

/// One segment's immutable validity bitmap for a reader's lifetime.
pub type SegmentValidity = Arc<RoaringBitmap>;

/// A reader's immutable view of one table's validity: `segment_id → bitmap`.
///
/// The map is persistent (`imbl::HashMap`): cloning a generation shares its
/// nodes in O(1), and a publication path-copies only the entries it touches, so
/// a generation a reader holds is never mutated. `None` for a segment (or a
/// table with no registry entry) means every row is valid.
#[derive(Debug, Clone, Default)]
pub struct TableValidity {
    segments: PersistentMap<String, SegmentValidity>,
}

impl TableValidity {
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

    /// The map to publish into: a path-copying update of the shared generation.
    const fn segments_mut(&mut self) -> &mut PersistentMap<String, SegmentValidity> {
        &mut self.segments
    }
}

/// Shared registry mapping `table_name → current validity generation`.
///
/// Used by the ingestion path to publish in-memory bitmaps and by readers to take
/// the generation a query started with. In memory only; rebuilt from Iceberg at
/// startup.
pub type BitmapRegistry = Arc<ValidityRegistry>;

/// The registry's tables and, in the server, the one pool consumer that counts
/// the bitmaps they hold.
///
/// The consumer is grown (never refused) as bitmaps are registered or grow, and
/// shrunk as they are replaced or dropped, so the shared pool and the decoded
/// column cache see validity memory. Bitmaps a reader's generation still holds
/// after a copy-on-write replacement are transient and not counted.
#[derive(Debug, Default)]
pub struct ValidityRegistry {
    tables: RwLock<HashMap<String, TableValidity>>,
    account: Option<MemoryReservation>,
}

impl ValidityRegistry {
    const fn new(
        tables: HashMap<String, TableValidity>,
        account: Option<MemoryReservation>,
    ) -> Self {
        Self {
            tables: RwLock::new(tables),
            account,
        }
    }

    /// Read the tables.
    pub fn read(
        &self,
    ) -> std::sync::LockResult<std::sync::RwLockReadGuard<'_, HashMap<String, TableValidity>>> {
        self.tables.read()
    }

    /// Write the tables. Callers keep the accounting in step through this
    /// module's functions.
    pub fn write(
        &self,
    ) -> std::sync::LockResult<std::sync::RwLockWriteGuard<'_, HashMap<String, TableValidity>>>
    {
        self.tables.write()
    }

    /// Bytes the registry's bitmaps are counted as in the pool.
    #[must_use]
    pub fn accounted_bytes(&self) -> usize {
        self.account.as_ref().map_or(0, MemoryReservation::size)
    }

    fn grow(&self, bytes: usize) {
        if let Some(account) = &self.account {
            account.grow(bytes);
        }
    }

    /// Follow a bitmap's size change: an invalidation can shrink a bitmap or,
    /// when removals split its run containers, grow it.
    fn resize(&self, before: usize, after: usize) {
        if after >= before {
            self.grow(after - before);
        } else {
            self.shrink(before - after);
        }
    }

    fn shrink(&self, bytes: usize) {
        if let Some(account) = &self.account {
            account.shrink(bytes.min(account.size()));
        }
    }
}

/// What one bitmap costs: its serialized size.
fn bitmap_bytes(bitmap: &RoaringBitmap) -> usize {
    bitmap.serialized_size()
}

fn table_bytes(table: &TableValidity) -> usize {
    table
        .segments
        .values()
        .map(|bitmap| bitmap_bytes(bitmap))
        .sum()
}

/// Create a new empty bitmap registry that does not report to a pool.
pub fn new_bitmap_registry() -> BitmapRegistry {
    Arc::new(ValidityRegistry::new(HashMap::new(), None))
}

/// Create an empty bitmap registry whose bitmaps are counted in `pool` by one
/// consumer.
pub fn new_accounted_bitmap_registry(pool: &Arc<dyn MemoryPool>) -> BitmapRegistry {
    Arc::new(ValidityRegistry::new(
        HashMap::new(),
        Some(MemoryConsumer::new("upsert-validity-bitmaps").register(pool)),
    ))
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
    let segments = table.segments_mut();
    let (mut added, mut replaced) = (0, 0);
    for (segment_id, bitmap) in bitmaps {
        added += bitmap_bytes(&bitmap);
        if let Some(old) = segments.insert(segment_id, Arc::new(bitmap)) {
            replaced += bitmap_bytes(&old);
        }
    }
    drop(reg);
    registry.grow(added);
    registry.shrink(replaced);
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
    validate_invalidations(reg.get(table_name), table_name, invalidations)?;
    let table = reg
        .get_mut(table_name)
        .with_context(|| format!("no validity registered for table '{table_name}'"))?;
    let (before, after) = apply_invalidations(table, invalidations);
    drop(reg);
    registry.resize(before, after);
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
    let needs_registry = (publish_initial && initial_bitmap.is_some()) || !invalidations.is_empty();
    let mut registry_guard = needs_registry
        .then(|| {
            registry
                .write()
                .map_err(|error| anyhow::anyhow!("bitmap registry lock poisoned: {error}"))
        })
        .transpose()?;
    // Validate every invalidation before membership changes: a rejected batch
    // must leave the catalog and every published generation exactly as they were.
    if let Some(reg) = &registry_guard {
        validate_invalidations(reg.get(table_name), table_name, &invalidations)?;
    }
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
    if let Some(reg) = &mut registry_guard {
        let table = reg.entry(table_name.to_owned()).or_default();
        if publish_initial && let Some(bitmap) = initial_bitmap {
            registry.grow(bitmap_bytes(&bitmap));
            if let Some(old) = table.segments_mut().insert(segment_id, Arc::new(bitmap)) {
                registry.shrink(bitmap_bytes(&old));
            }
        }
        let (before, after) = apply_invalidations(table, &invalidations);
        registry.resize(before, after);
    }
    drop(registry_guard);
    drop(catalog);
    Ok(())
}

/// Check every touched segment has a registered bitmap.
///
/// Runs before a publication changes membership or a generation.
fn validate_invalidations<S: std::hash::BuildHasher>(
    table: Option<&TableValidity>,
    table_name: &str,
    invalidations: &HashMap<String, RoaringBitmap, S>,
) -> Result<()> {
    for segment_id in invalidations.keys() {
        anyhow::ensure!(
            table.is_some_and(|table| table.segment(segment_id).is_some()),
            "no bitmap in registry for segment '{segment_id}' in table '{table_name}' — \
             bitmap should have been registered when the segment was sealed, loaded or rebuilt"
        );
    }
    Ok(())
}

/// Apply one already-validated batch of invalidations to a table's bitmaps.
///
/// The caller holds the registry write lock, which is what makes the batch
/// atomic for readers, and ran [`validate_invalidations`] first. Each touched
/// entry is copied once; the persistent map shares every untouched entry with
/// the generations readers already hold. Returns the touched bitmaps' counted
/// size before and after: scattered removals split run containers, so it can
/// grow.
fn apply_invalidations<S: std::hash::BuildHasher>(
    table: &mut TableValidity,
    invalidations: &HashMap<String, RoaringBitmap, S>,
) -> (usize, usize) {
    let (mut before_total, mut after_total) = (0, 0);
    let segments = table.segments_mut();
    for (segment_id, removed) in invalidations {
        let bitmap = segments
            .get_mut(segment_id)
            .expect("invalidations were validated before publication");
        // Copy at most once per touched segment per batch. The registry's `Arc`
        // is shared with every reader that took this generation, so `make_mut`
        // clones instead of mutating the bitmap those readers hold.
        let updated = Arc::make_mut(bitmap);
        let before = bitmap_bytes(updated);
        *updated -= removed;
        before_total += before;
        after_total += bitmap_bytes(updated);
    }
    (before_total, after_total)
}

/// Clone one table's current validity generation.
///
/// This is the reader's capture: one read lock, then the query owns the
/// generation for as long as it needs it. Cloning the generation is an O(1)
/// shared-node clone, independent of how many segments the table has. Returns
/// `None` when the table has no registered validity (append-only).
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
    Ok(reg.get(table_name).cloned())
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
    tables.insert(table_name.to_owned(), validity.clone());
    Arc::new(ValidityRegistry::new(tables, None))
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
    reg.get(table_name)?.segment(segment_id)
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

    let removed = reg
        .get_mut(table_name)
        .and_then(|table_bitmaps| table_bitmaps.segments_mut().remove(segment_id));
    drop(reg);
    if let Some(removed) = removed {
        registry.shrink(bitmap_bytes(&removed));
    }
    Ok(())
}

/// Remove all bitmaps for a table from the registry.
pub fn remove_table_bitmaps(registry: &BitmapRegistry, table_name: &str) -> Result<()> {
    let mut reg = registry
        .write()
        .map_err(|e| anyhow::anyhow!("bitmap registry lock poisoned: {e}"))?;

    let removed = reg.remove(table_name);
    drop(reg);
    if let Some(removed) = removed {
        registry.shrink(table_bytes(&removed));
    }
    Ok(())
}

/// Put a table's validity back as `captured` found it (`None`: no entry), with
/// the pool accounting following.
///
/// # Errors
/// The registry lock is poisoned.
pub fn restore_table_validity(
    registry: &BitmapRegistry,
    table_name: &str,
    captured: Option<TableValidity>,
) -> Result<()> {
    let mut reg = registry
        .write()
        .map_err(|e| anyhow::anyhow!("bitmap registry lock poisoned: {e}"))?;
    let grown = captured.as_ref().map_or(0, table_bytes);
    let current = match captured {
        Some(previous) => reg.insert(table_name.to_owned(), previous),
        None => reg.remove(table_name),
    };
    drop(reg);
    registry.grow(grown);
    if let Some(current) = current {
        registry.shrink(table_bytes(&current));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::execution::memory_pool::MemoryPool;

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

    /// Validity is counted in the shared pool as bitmaps are registered,
    /// invalidated and dropped, and is never refused: a pool already over its
    /// limit still grows.
    #[test]
    fn validity_bytes_are_counted_in_the_pool_and_never_refused() {
        let pool: Arc<dyn MemoryPool> =
            Arc::new(datafusion::execution::memory_pool::GreedyMemoryPool::new(1));
        let registry = new_accounted_bitmap_registry(&pool);
        let full = range(0, 100_000);
        let size = full.serialized_size();
        register_bitmap(&registry, "orders", "seg_001", full.clone()).unwrap();
        register_bitmap(&registry, "orders", "seg_002", full).unwrap();
        assert_eq!(registry.accounted_bytes(), 2 * size);
        assert_eq!(
            pool.reserved(),
            2 * size,
            "over the 1-byte limit, not refused"
        );

        let mut cleared = HashMap::new();
        cleared.insert("seg_001".to_owned(), range(0, 99_000));
        invalidate_rows(&registry, "orders", &cleared).unwrap();
        let after = get_bitmap(&registry, "orders", "seg_001")
            .unwrap()
            .serialized_size();
        assert!(after < size);
        assert_eq!(registry.accounted_bytes(), size + after);

        remove_segment_bitmap(&registry, "orders", "seg_002").unwrap();
        assert_eq!(registry.accounted_bytes(), after);
        remove_table_bitmaps(&registry, "orders").unwrap();
        assert_eq!(registry.accounted_bytes(), 0);
        assert_eq!(pool.reserved(), 0);
    }

    /// A sealed segment's bitmap is built with `insert_range` (run containers);
    /// scattered invalidations split the runs and the bitmap grows. The count
    /// follows it, and the segment's removal returns exactly what was counted,
    /// so other segments' counts are never touched.
    #[test]
    fn validity_growth_from_split_runs_is_counted() {
        let pool: Arc<dyn MemoryPool> =
            Arc::new(datafusion::execution::memory_pool::UnboundedMemoryPool::default());
        let registry = new_accounted_bitmap_registry(&pool);
        let rows = 1_000_000_u32;
        let sealed = |_: ()| {
            let mut bitmap = RoaringBitmap::new();
            bitmap.insert_range(0..rows);
            bitmap
        };
        register_bitmap(&registry, "orders", "seg_a", sealed(())).unwrap();
        register_bitmap(&registry, "orders", "seg_b", sealed(())).unwrap();
        let whole = sealed(()).serialized_size();
        assert_eq!(registry.accounted_bytes(), 2 * whole);

        // 2,000 scattered removals per 65,536-row chunk of seg_a.
        let scattered: RoaringBitmap = (0..rows).filter(|row| row % 32 == 0).collect();
        let mut batch = HashMap::new();
        batch.insert("seg_a".to_owned(), scattered);
        invalidate_rows(&registry, "orders", &batch).unwrap();
        let split = get_bitmap(&registry, "orders", "seg_a")
            .unwrap()
            .serialized_size();
        assert!(split > whole, "removals split the runs: {split} > {whole}");
        assert_eq!(
            registry.accounted_bytes(),
            split + whole,
            "growth is counted"
        );

        remove_segment_bitmap(&registry, "orders", "seg_a").unwrap();
        assert_eq!(
            registry.accounted_bytes(),
            whole,
            "seg_b keeps its own count"
        );
        remove_table_bitmaps(&registry, "orders").unwrap();
        assert_eq!(registry.accounted_bytes(), 0);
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

    /// FLA-249: a reader's capture clones the persistent map, which shares its
    /// nodes, so its cost does not grow with the table's sealed-segment count.
    #[test]
    fn a_reader_capture_shares_the_generation_map() -> Result<()> {
        let registry = new_bitmap_registry();
        for index in 0..1_000_u32 {
            register_bitmap(&registry, "events", &format!("seg_{index:04}"), range(0, 4))?;
        }

        let first = table_validity(&registry, "events")?.expect("first capture");
        let second = table_validity(&registry, "events")?.expect("second capture");

        assert!(
            first.segments.ptr_eq(&second.segments),
            "a capture must share the generation's map, not copy it"
        );
        assert_eq!(second.len(), 1_000);
        Ok(())
    }

    /// FLA-249: at 1,000+ segments a batch copies only the bitmaps it touches.
    /// The generation a reader already holds is unchanged, every untouched
    /// bitmap is the same `Arc`, and the published generation has the whole
    /// batch.
    #[test]
    fn a_thousand_segment_generation_shares_untouched_bitmaps_after_a_batch() -> Result<()> {
        let registry = new_bitmap_registry();
        let ids: Vec<String> = (0..1_000).map(|index| format!("seg_{index:04}")).collect();
        for id in &ids {
            register_bitmap(&registry, "events", id, range(0, 10))?;
        }
        let reader = table_validity(&registry, "events")?.expect("reader generation");

        let mut invalidations = HashMap::new();
        invalidations.insert(ids[0].clone(), range(0, 4));
        invalidations.insert(ids[500].clone(), range(4, 10));
        invalidate_rows(&registry, "events", &invalidations)?;

        let published = table_validity(&registry, "events")?.expect("published generation");
        assert_eq!(published.len(), 1_000, "every segment is still published");
        assert_eq!(
            published.segment(&ids[0]).expect("touched").len(),
            6,
            "the batch invalidates only the rows it names"
        );
        assert_eq!(published.segment(&ids[500]).expect("touched").len(), 4);

        assert!(
            !reader.segments.ptr_eq(&published.segments),
            "publishing over a generation a reader holds must not mutate it"
        );
        for (index, id) in ids.iter().enumerate() {
            let held = reader.segment(id).expect("reader segment");
            assert_eq!(held.len(), 10, "the reader's generation is unchanged");
            if index != 0 && index != 500 {
                let current = published.segment(id).expect("published segment");
                assert!(
                    Arc::ptr_eq(&held, &current),
                    "an untouched segment keeps the reader's bitmap for {id}"
                );
            }
        }
        assert!(
            !Arc::ptr_eq(
                &reader.segment(&ids[0]).expect("reader touched"),
                &published.segment(&ids[0]).expect("published touched")
            ),
            "a touched segment is copy-on-write"
        );
        Ok(())
    }

    fn catalog_with_published_segment_a() -> anyhow::Result<(
        tempfile::TempDir,
        Arc<RwLock<Catalog>>,
        String,
        crate::catalog::SegmentMetadata,
    )> {
        let root = tempfile::tempdir()?;
        let mut catalog = Catalog::new(root.path());
        catalog.create_table(
            "events",
            Arc::new(datafusion::arrow::datatypes::Schema::empty()),
        )?;
        let uuid = catalog
            .get_table("events")
            .expect("table")
            .table_uuid()
            .to_owned();
        let meta = crate::catalog::SegmentMetadata {
            sorted: None,
            id: "seg_a".into(),
            row_count: 3,
            size_bytes: 1,
            parquet_location: "seg_a.parquet".into(),
            indexes: Default::default(),
        };
        catalog.add_segment("events", meta.clone())?;
        Ok((root, Arc::new(RwLock::new(catalog)), uuid, meta))
    }

    fn segment_b() -> crate::catalog::SegmentMetadata {
        crate::catalog::SegmentMetadata {
            sorted: None,
            id: "seg_b".into(),
            row_count: 1,
            size_bytes: 1,
            parquet_location: "seg_b.parquet".into(),
            indexes: Default::default(),
        }
    }

    /// FLA-238 review: the new segment and the rows it supersedes become one
    /// visible state. A generation captured before has neither; the current one
    /// has both.
    #[test]
    fn publish_segment_makes_membership_and_invalidations_visible_together() -> Result<()> {
        let (_root, catalog, uuid, _) = catalog_with_published_segment_a()?;
        let registry = new_bitmap_registry();
        register_bitmap(&registry, "events", "seg_a", range(0, 3))?;
        let before = table_validity(&registry, "events")?.expect("generation before");

        let mut invalidations = HashMap::new();
        invalidations.insert("seg_a".to_owned(), std::iter::once(1u32).collect());
        publish_segment(
            &catalog,
            &registry,
            "events",
            &uuid,
            segment_b(),
            Some(range(0, 1)),
            invalidations,
        )?;

        assert!(
            before.segment("seg_b").is_none(),
            "the earlier generation must not gain the new segment"
        );
        assert_eq!(
            before.segment("seg_a").expect("seg_a").len(),
            3,
            "the earlier generation keeps its rows"
        );

        let after = table_validity(&registry, "events")?.expect("generation after");
        assert_eq!(
            after.segment("seg_b").expect("seg_b").len(),
            1,
            "the new segment is published"
        );
        let seg_a = after.segment("seg_a").expect("seg_a");
        assert_eq!(seg_a.len(), 2, "the superseded row is hidden");
        assert!(seg_a.contains(0) && seg_a.contains(2) && !seg_a.contains(1));
        assert!(
            catalog
                .read()
                .expect("catalog")
                .get_table("events")
                .expect("table")
                .segments()
                .iter()
                .any(|segment| segment.id == "seg_b"),
            "catalog membership moved with the validity"
        );
        Ok(())
    }

    /// FLA-238 review: with the writer's catalog-then-registry order, a reader
    /// that takes both locks can never see the new membership without the
    /// invalidations that hide the superseded rows.
    #[test]
    fn a_reader_never_sees_new_membership_without_its_invalidations() -> Result<()> {
        let (_root, catalog, uuid, _) = catalog_with_published_segment_a()?;
        let registry = new_bitmap_registry();
        register_bitmap(&registry, "events", "seg_a", range(0, 3))?;

        let blocker = registry.write().expect("registry write");
        let publisher = {
            let catalog = Arc::clone(&catalog);
            let registry = Arc::clone(&registry);
            std::thread::spawn(move || {
                let mut invalidations = HashMap::new();
                invalidations.insert("seg_a".to_owned(), std::iter::once(1u32).collect());
                publish_segment(
                    &catalog,
                    &registry,
                    "events",
                    &uuid,
                    segment_b(),
                    Some(range(0, 1)),
                    invalidations,
                )
            })
        };
        // Wait until the publisher owns the catalog write and is waiting for the
        // registry write this test holds.
        loop {
            match catalog.try_read() {
                Err(std::sync::TryLockError::WouldBlock) => break,
                Err(std::sync::TryLockError::Poisoned(error)) => {
                    panic!("catalog poisoned: {error}")
                }
                Ok(guard) => drop(guard),
            }
            std::thread::yield_now();
        }
        let reader = {
            let catalog = Arc::clone(&catalog);
            let registry = Arc::clone(&registry);
            std::thread::spawn(move || -> Result<(bool, Option<TableValidity>)> {
                let has_new = catalog
                    .read()
                    .expect("catalog read")
                    .get_table("events")
                    .expect("table")
                    .segments()
                    .iter()
                    .any(|segment| segment.id == "seg_b");
                let generation = table_validity(&registry, "events")?;
                Ok((has_new, generation))
            })
        };
        drop(blocker);
        publisher
            .join()
            .expect("publisher thread")
            .expect("publish segment");
        let (has_new, generation) = reader.join().expect("reader thread")?;
        assert!(has_new, "the reader runs after publication");
        let generation = generation.expect("generation");
        assert_eq!(
            generation.segment("seg_a").expect("seg_a").len(),
            2,
            "new membership always arrives with its invalidations"
        );
        assert!(
            generation.segment("seg_b").is_some(),
            "the new segment is in the same generation"
        );
        Ok(())
    }

    /// An unknown invalidation target rejects the publication before membership
    /// or any bitmap changes.
    #[test]
    fn publish_segment_rejects_unknown_invalidation_before_membership_changes() -> Result<()> {
        let (_root, catalog, uuid, _) = catalog_with_published_segment_a()?;
        let registry = new_bitmap_registry();
        register_bitmap(&registry, "events", "seg_a", range(0, 3))?;
        let before = get_bitmap(&registry, "events", "seg_a").expect("seg_a bitmap");

        let mut invalidations = HashMap::new();
        invalidations.insert("missing".to_owned(), std::iter::once(0u32).collect());
        let error = publish_segment(
            &catalog,
            &registry,
            "events",
            &uuid,
            segment_b(),
            Some(range(0, 1)),
            invalidations,
        )
        .unwrap_err();
        assert!(
            error.to_string().contains("no bitmap in registry"),
            "unexpected error: {error:#}"
        );
        let table = catalog
            .read()
            .expect("catalog")
            .get_table("events")
            .expect("table")
            .segments()
            .to_vec();
        assert_eq!(table.len(), 1, "the new segment must not be published");
        assert_eq!(table[0].id, "seg_a");
        let after = get_bitmap(&registry, "events", "seg_a").expect("seg_a bitmap");
        assert!(
            Arc::ptr_eq(&before, &after),
            "the failed publication must not replace a bitmap"
        );
        assert_eq!(after.len(), 3, "the failed publication changed no bits");
        Ok(())
    }

    #[test]
    fn invalidate_rows_rejects_unknown_segment() {
        let registry = new_bitmap_registry();
        register_bitmap(&registry, "events", "seg_a", range(0, 10)).unwrap();
        let before = get_bitmap(&registry, "events", "seg_a").expect("seg_a bitmap");

        // A missing segment anywhere in the batch, alongside a known one, must
        // reject the batch without publishing the known segment's change.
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
