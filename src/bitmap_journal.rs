// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
// SPDX-License-Identifier: Apache-2.0

//! Storage-local preallocation ownership for pending validity changes.

use std::borrow::Borrow;
use std::collections::HashMap;
use std::fmt::Debug;
use std::hash::{Hash, Hasher};
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::{Context, Result};
use roaring::RoaringBitmap;

/// The worker supplies fallible byte admission; storage owns its drop lifetime.
pub trait BitmapAllocator: Debug + Send + Sync {
    fn reserve(&self, bytes: usize) -> Result<Box<dyn Debug + Send + Sync>>;

    /// Admit ordinary startup/ingress working memory separately from ownership.
    fn reserve_transient(&self, bytes: usize) -> Result<Box<dyn Debug + Send + Sync>> {
        self.reserve(bytes)
    }

    /// Admit explicitly scheduled seal capture/serialization scratch.
    fn reserve_seal_scratch(&self, bytes: usize) -> Result<Box<dyn Debug + Send + Sync>> {
        self.reserve_transient(bytes)
    }
}

pub type Allocator = Option<Arc<dyn BitmapAllocator>>;
pub type Grant = Option<Box<dyn Debug + Send + Sync>>;

pub fn reserve(allocator: &Allocator, bytes: usize) -> Result<Grant> {
    allocator
        .as_ref()
        .map(|policy| policy.reserve(bytes))
        .transpose()
}

pub fn reserve_transient(allocator: &Allocator, bytes: usize) -> Result<Grant> {
    allocator
        .as_ref()
        .map(|policy| policy.reserve_transient(bytes))
        .transpose()
}

pub fn reserve_seal_scratch(allocator: &Allocator, bytes: usize) -> Result<Grant> {
    allocator
        .as_ref()
        .map(|policy| policy.reserve_seal_scratch(bytes))
        .transpose()
}

#[derive(Debug)]
pub struct ChargedKey {
    text: String,
    _grant: Grant,
}

impl ChargedKey {
    pub fn new(text: &str, allocator: &Allocator) -> Result<Self> {
        let grant = reserve(allocator, text.len())?;
        Ok(Self {
            text: text.to_owned(),
            _grant: grant,
        })
    }
    pub fn as_str(&self) -> &str {
        &self.text
    }
}
impl Borrow<str> for ChargedKey {
    fn borrow(&self) -> &str {
        &self.text
    }
}
impl Hash for ChargedKey {
    fn hash<H: Hasher>(&self, hasher: &mut H) {
        self.text.hash(hasher);
    }
}
impl PartialEq for ChargedKey {
    fn eq(&self, other: &Self) -> bool {
        self.text == other.text
    }
}
impl Eq for ChargedKey {}

/// Replacement table admission includes old/new coexistence. Individual string
/// keys carry their own grant, so removing entries cannot uncharge live capacity.
#[derive(Debug)]
pub struct ChargedMap<K, V> {
    map: HashMap<K, V>,
    table_grant: Grant,
}
impl<K, V> Default for ChargedMap<K, V> {
    fn default() -> Self {
        Self {
            map: HashMap::new(),
            table_grant: None,
        }
    }
}
impl<K, V> Deref for ChargedMap<K, V> {
    type Target = HashMap<K, V>;
    fn deref(&self) -> &Self::Target {
        &self.map
    }
}
impl<K, V> DerefMut for ChargedMap<K, V> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.map
    }
}
impl<K: Eq + Hash, V> ChargedMap<K, V> {
    pub fn admit_insert(&mut self, allocator: &Allocator) -> Result<()> {
        self.reserve_additional(1, allocator)
    }

    pub fn reserve_additional(&mut self, additional: usize, allocator: &Allocator) -> Result<()> {
        let entries = self
            .map
            .len()
            .checked_add(additional)
            .context("validity journal capacity overflow")?;
        if entries <= self.map.capacity() {
            return Ok(());
        }
        let buckets = entries
            .checked_mul(8)
            .and_then(|n| n.checked_add(6))
            .map(|n| n / 7)
            .and_then(usize::checked_next_power_of_two)
            .context("validity journal capacity overflow")?
            .max(4);
        let width = std::mem::size_of::<(K, V)>()
            .checked_add(1)
            .context("validity journal slot overflow")?;
        let bytes = buckets
            .checked_mul(width)
            .and_then(|n| n.checked_add(16))
            .context("validity journal allocation overflow")?;
        let new_grant = reserve(allocator, bytes)?;
        let mut replacement = HashMap::with_capacity(entries);
        replacement.extend(self.map.drain());
        let old_map = std::mem::replace(&mut self.map, replacement);
        let old_grant = std::mem::replace(&mut self.table_grant, new_grant);
        drop(old_map);
        drop(old_grant);
        Ok(())
    }
}

/// Immutable bitmap snapshot. Sharing its owner avoids a second clone at ack.
#[derive(Debug)]
pub struct JournalBitmap {
    bitmap: RoaringBitmap,
    grant: Arc<Grant>,
    // Last field: a reusable generation is released only after bitmap storage.
    usage: Option<GenerationUse>,
}

#[derive(Debug)]
struct GenerationUse(Arc<AtomicBool>);
impl Drop for GenerationUse {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

#[derive(Debug)]
struct MovedGenerationCharge {
    _grant: Arc<Grant>,
    _usage: Option<GenerationUse>,
}
impl Deref for JournalBitmap {
    type Target = RoaringBitmap;
    fn deref(&self) -> &Self::Target {
        &self.bitmap
    }
}
impl PartialEq for JournalBitmap {
    fn eq(&self, other: &Self) -> bool {
        self.bitmap == other.bitmap
    }
}
impl Eq for JournalBitmap {}

impl JournalBitmap {
    pub fn all_valid(rows: usize, allocator: &Allocator) -> Result<Arc<Self>> {
        u32::try_from(rows).context("validity rows exceed u32")?;
        let containers = rows
            .checked_add(65535)
            .context("validity extent overflow")?
            / 65536;
        let bytes = containers
            .checked_mul(
                262_144 + 2 * (std::mem::size_of::<Vec<u16>>() + 2 * std::mem::size_of::<usize>()),
            )
            .and_then(|n| {
                n.checked_add(
                    std::mem::size_of::<Self>()
                        + std::mem::size_of::<Grant>()
                        + 4 * std::mem::size_of::<usize>(),
                )
            })
            .context("initial validity allocation overflow")?;
        let grant = reserve(allocator, bytes)?;
        Self::all_valid_with_charge(rows, grant)
    }

    /// Transfer a producer's already admitted future-validity quota. The caller
    /// must cover the physical bitmap and owner before calling this constructor;
    /// retaining its shared grant permits exact failed-seal retry without readmission.
    pub fn all_valid_with_charge(rows: usize, grant: Grant) -> Result<Arc<Self>> {
        let end = u32::try_from(rows).context("validity rows exceed u32")?;
        let mut bitmap = RoaringBitmap::new();
        bitmap.insert_range(0..end);
        Ok(Arc::new(Self {
            bitmap,
            grant: Arc::new(grant),
            usage: None,
        }))
    }

    pub fn into_parts(self) -> (RoaringBitmap, Grant) {
        let grant = (self.grant.as_ref().is_some() || self.usage.is_some()).then(|| {
            Box::new(MovedGenerationCharge {
                _grant: self.grant,
                _usage: self.usage,
            }) as Box<dyn Debug + Send + Sync>
        });
        (self.bitmap, grant)
    }

    /// Fund immutable generation creation and every bounded Run split shape.
    ///
    /// A 16-bit container has at most 32,768 disjoint intervals, each two u16s.
    /// Vec growth from arbitrary cloned capacity can retain 65,536 intervals.
    /// Two maximum-length buffers therefore cover the retained capacity; capture
    /// separately funds the old clone buffer from transient scratch. Each pinned
    /// generation retains its own lease and container/owner overhead.
    pub fn generation_bound(source: &RoaringBitmap) -> Result<usize> {
        usize::try_from(source.statistics().n_containers)?
            .checked_mul(
                2 * 32_768 * std::mem::size_of::<(u16, u16)>()
                    + 2 * std::mem::size_of::<Vec<u16>>()
                    + 4 * std::mem::size_of::<usize>(),
            )
            .and_then(|bytes| bytes.checked_add(8_192))
            .context("validity generation extent overflow")
    }

    pub fn generation_scratch_bound(source: &RoaringBitmap) -> Result<usize> {
        usize::try_from(source.statistics().n_containers)?
            .checked_mul(32_768 * std::mem::size_of::<(u16, u16)>())
            .context("validity generation scratch extent overflow")
    }

    pub fn capture_preowned(
        source: &RoaringBitmap,
        removed: impl Iterator<Item = u32>,
        grant: Arc<Grant>,
        busy: Arc<AtomicBool>,
    ) -> Arc<Self> {
        busy.store(true, Ordering::Release);
        let usage = GenerationUse(busy);
        let mut bitmap = source.clone();
        for doc in removed {
            bitmap.remove(doc);
        }
        Arc::new(Self {
            bitmap,
            grant,
            usage: Some(usage),
        })
    }

    pub fn capture(
        source: &RoaringBitmap,
        allocator: &Allocator,
        removed: impl ExactSizeIterator<Item = u32>,
    ) -> Result<Arc<Self>> {
        let bytes = Self::capture_bytes(source, removed.len())?;
        let grant = reserve(allocator, bytes)?;
        let mut bitmap = source.clone();
        for doc in removed {
            bitmap.remove(doc);
        }
        Ok(Arc::new(Self {
            bitmap,
            grant: Arc::new(grant),
            usage: None,
        }))
    }

    /// Clone temporary maintenance output using explicit seal scratch. Baseline
    /// and future committed generations continue to use resident grants.
    pub fn capture_seal_scratch(
        source: &RoaringBitmap,
        allocator: &Allocator,
        removed: impl ExactSizeIterator<Item = u32>,
    ) -> Result<Arc<Self>> {
        let grant = reserve_seal_scratch(allocator, Self::capture_bytes(source, removed.len())?)?;
        let mut bitmap = source.clone();
        for doc in removed {
            bitmap.remove(doc);
        }
        Ok(Arc::new(Self {
            bitmap,
            grant: Arc::new(grant),
            usage: None,
        }))
    }

    fn capture_bytes(source: &RoaringBitmap, removed_count: usize) -> Result<usize> {
        let stats = source.statistics();
        let payload = stats
            .n_bytes_array_containers
            .checked_add(stats.n_bytes_bitset_containers)
            .and_then(|n| n.checked_add(stats.n_bytes_run_containers))
            .context("validity clone payload overflow")?;
        let containers = usize::try_from(stats.n_containers)?
            .checked_mul(std::mem::size_of::<Vec<u16>>() + 2 * std::mem::size_of::<usize>())
            .context("validity clone container overflow")?;
        // Removing a bit may split a run (Vec growth retaining its old storage)
        // or convert a bitset to an array. Fund those concrete representations
        // before the clone/mutations, including both old and replacement buffers.
        let mutation = if removed_count == 0 {
            0
        } else {
            usize::try_from(stats.n_bytes_run_containers)?
                .checked_mul(2)
                .and_then(|n| n.checked_add(usize::try_from(stats.n_bytes_bitset_containers).ok()?))
                .and_then(|n| n.checked_add(removed_count.checked_mul(16)?))
                .context("validity removal allocation overflow")?
        };
        let bytes = usize::try_from(payload)?
            .checked_add(containers)
            .and_then(|n| n.checked_add(mutation))
            .and_then(|n| {
                n.checked_add(
                    std::mem::size_of::<Self>()
                        + std::mem::size_of::<Grant>()
                        + 4 * std::mem::size_of::<usize>(),
                )
            })
            .context("validity snapshot allocation overflow")?;
        Ok(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct CheckReleaseOrder(Arc<AtomicBool>);
    impl Drop for CheckReleaseOrder {
        fn drop(&mut self) {
            assert!(self.0.load(Ordering::Acquire));
        }
    }

    #[test]
    fn generation_slot_releases_after_payload_charge() {
        let busy = Arc::new(AtomicBool::new(false));
        let grant: Grant = Some(Box::new(CheckReleaseOrder(Arc::clone(&busy))));
        let bitmap = JournalBitmap::capture_preowned(
            &(0..10).collect(),
            std::iter::once(0),
            Arc::new(grant),
            Arc::clone(&busy),
        );
        assert!(busy.load(Ordering::Acquire));
        drop(bitmap);
        assert!(!busy.load(Ordering::Acquire));
    }

    #[test]
    fn moved_generation_keeps_slot_busy_until_owner_drops() {
        let busy = Arc::new(AtomicBool::new(false));
        let grant: Grant = Some(Box::new(CheckReleaseOrder(Arc::clone(&busy))));
        let snapshot = JournalBitmap::capture_preowned(
            &(0..10).collect(),
            std::iter::once(0),
            Arc::new(grant),
            Arc::clone(&busy),
        );
        let (bitmap, charge) = Arc::try_unwrap(snapshot).unwrap().into_parts();
        assert!(busy.load(Ordering::Acquire));
        drop(bitmap);
        assert!(busy.load(Ordering::Acquire));
        drop(charge);
        assert!(!busy.load(Ordering::Acquire));
    }
}
