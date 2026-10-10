//! Storage-owned authoritative primary-key state. Cache eviction never deletes
//! a key. Mutable transactions are Kafka-recoverable; checkpoint flushes fsync.
use std::fmt::Debug;
use std::path::Path;
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result, ensure};
use redb::{
    Database, Durability, ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition,
};
use serde::{Deserialize, Serialize};
use xxhash_rust::xxh64::xxh64;

use super::identity::{ComparisonValue, PrimaryKey};

const MAX_SEGMENT_NAME_BYTES: usize = 4096;

const LATEST: TableDefinition<&[u8], &[u8]> = TableDefinition::new("pk_latest_v1");
const PENDING: TableDefinition<&[u8], &[u8]> = TableDefinition::new("pk_pending_v1");
const REVERSE: TableDefinition<&[u8], ()> = TableDefinition::new("pk_segment_keys_v1");
const SEGMENTS: TableDefinition<&str, u64> = TableDefinition::new("pk_segment_handles_v1");
const NAMES: TableDefinition<u64, &[u8]> = TableDefinition::new("pk_segment_names_v1");
const ORDERING: TableDefinition<&[u8], &[u8]> = TableDefinition::new("pk_ordering_v1");
const TOMBSTONES: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("pk_retention_tombstones_v2");
const RETIRE_KEYS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("pk_retiring_keys_v1");
const RETIRING: TableDefinition<u64, ()> = TableDefinition::new("pk_retiring_segments_v1");
const SEAL_SOURCES: TableDefinition<u64, u64> = TableDefinition::new("pk_seal_sources_v1");
const REWRITES: TableDefinition<u64, ()> = TableDefinition::new("pk_rewrites_v1");
const REWRITE_KEYS: TableDefinition<&[u8], ()> = TableDefinition::new("pk_rewrite_keys_v1");
const COVERAGE: TableDefinition<i32, i64> = TableDefinition::new("pk_committed_coverage_v1");
const EVENTS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("pk_event_order_v1");
const META: TableDefinition<&str, u64> = TableDefinition::new("pk_metadata_v1");

/// Opaque storage allocation grants keep worker scheduling out of this module.
pub trait PkMemoryBudget: Debug + Send + Sync {
    fn reserve(&self, bytes: usize) -> Result<Box<dyn Debug + Send + Sync>>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoreConfig {
    pub cache_bytes: usize,
    pub page_cache_bytes: usize,
    pub rebuild_batch_bytes: usize,
    pub max_key_bytes: usize,
    pub max_mutable_segments: usize,
}
impl Default for StoreConfig {
    fn default() -> Self {
        Self {
            cache_bytes: 8 * 1024 * 1024,
            page_cache_bytes: 8 * 1024 * 1024,
            rebuild_batch_bytes: 1024 * 1024,
            max_key_bytes: 256 * 1024,
            max_mutable_segments: 1024,
        }
    }
}

impl StoreConfig {
    pub fn from_env() -> Result<Self> {
        let defaults = Self::default();
        Ok(Self {
            cache_bytes: env_bytes("FLAREDB_PK_CACHE_BYTES", defaults.cache_bytes)?,
            page_cache_bytes: env_bytes("FLAREDB_PK_PAGE_CACHE_BYTES", defaults.page_cache_bytes)?,
            rebuild_batch_bytes: env_bytes(
                "FLAREDB_PK_REBUILD_BATCH_BYTES",
                defaults.rebuild_batch_bytes,
            )?,
            max_key_bytes: env_bytes("FLAREDB_PK_MAX_KEY_BYTES", defaults.max_key_bytes)?,
            max_mutable_segments: env_bytes(
                "FLAREDB_PK_MAX_MUTABLE_SEGMENTS",
                defaults.max_mutable_segments,
            )?,
        })
    }
    /// Two live bounded rebuild vectors plus the incoming/cursor/reverse key
    /// copies and bounded numeric record serialization are admitted up front.
    fn reservation_bytes(self) -> Result<usize> {
        self.cache_bytes
            .checked_add(self.page_cache_bytes)
            .and_then(|v| v.checked_add(self.rebuild_batch_bytes.checked_mul(4)?))
            .and_then(|v| v.checked_add(self.max_key_bytes.checked_mul(4)?))
            .and_then(|v| v.checked_add(MAX_SEGMENT_NAME_BYTES.checked_mul(14)?))
            .and_then(|v| v.checked_add(4096))
            .context("primary-key allocation budget overflow")
    }
}
fn env_bytes(name: &str, default: usize) -> Result<usize> {
    match std::env::var(name) {
        Ok(value) => value
            .parse()
            .with_context(|| format!("{name} must be an integer byte count")),
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(error).with_context(|| format!("read {name}")),
    }
}

/// Adapter for the existing worker memory pool.
///
/// This unspillable owned reservation releases with the store. Newer worker
/// policy attributes it to resident metadata; it does not cap total process RSS.
#[derive(Debug)]
pub struct SharedPkMemoryBudget {
    pool: Arc<crate::cache_memory_pool::SharedCacheMemoryPool>,
}
impl SharedPkMemoryBudget {
    pub const fn new(pool: Arc<crate::cache_memory_pool::SharedCacheMemoryPool>) -> Self {
        Self { pool }
    }
}
impl PkMemoryBudget for SharedPkMemoryBudget {
    fn reserve(&self, bytes: usize) -> Result<Box<dyn Debug + Send + Sync>> {
        Ok(Box::new(self.pool.try_reserve(
            crate::cache_memory_pool::WorkerMemoryKind::ResidentMetadata,
            bytes,
        )?))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SegmentHandle(pub u64);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SegmentIdentity {
    pub name: String,
    pub mutable: bool,
    pub owner_partition: Option<i32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Arrival {
    pub partition: i32,
    pub offset: i64,
    pub row: u32,
    pub sequence: u64,
}
impl Arrival {
    pub const fn same_source(self, other: Self) -> bool {
        self.partition == other.partition && self.offset == other.offset && self.row == other.row
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowAddress {
    pub segment: SegmentHandle,
    pub doc_id: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredRecord {
    pub segment: SegmentHandle,
    pub doc_id: u32,
    pub comparison: Option<ComparisonValue>,
    pub arrival: Arrival,
    pub immutable_predecessor: Option<RowAddress>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
struct EventOrdering {
    comparison: Option<ComparisonValue>,
    sequence: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrepareOutcome {
    Accepted {
        before: Option<StoredRecord>,
        after: StoredRecord,
    },
    Stale,
    Replay,
}

#[derive(Debug)]
enum Slot {
    Empty,
    Entry {
        hash: u64,
        key: Box<[u8]>,
        record: StoredRecord,
        referenced: bool,
    },
}

fn cache_bucket(hash: u64, buckets: usize) -> usize {
    let mut native = [0; std::mem::size_of::<usize>()];
    let bytes = hash.to_le_bytes();
    native.copy_from_slice(&bytes[..std::mem::size_of::<usize>()]);
    usize::from_le_bytes(native) % buckets
}

/// Fixed bucket vector plus explicitly charged key payloads. No implicit hash
/// table reallocation or duplicate LRU queue can grow beyond the byte limit.
#[derive(Debug)]
struct HotCache {
    slots: Vec<Slot>,
    clock: usize,
    bytes: usize,
    limit: usize,
    entries: usize,
    hits: u64,
    misses: u64,
    evictions: u64,
}
impl HotCache {
    fn new(limit: usize) -> Self {
        let count = limit / (2 * std::mem::size_of::<Slot>());
        let slots = (0..count).map(|_| Slot::Empty).collect::<Vec<_>>();
        let bytes = slots.capacity() * std::mem::size_of::<Slot>();
        Self {
            slots,
            clock: 0,
            bytes,
            limit,
            entries: 0,
            hits: 0,
            misses: 0,
            evictions: 0,
        }
    }
    fn find(&self, key: &[u8], hash: u64) -> Option<usize> {
        self.find_with_probes(key, hash).0
    }
    fn find_with_probes(&self, key: &[u8], hash: u64) -> (Option<usize>, usize) {
        if self.slots.is_empty() {
            return (None, 0);
        }
        let start = cache_bucket(hash, self.slots.len().div_ceil(4)) * 4;
        let end = (start + 4).min(self.slots.len());
        for (probes, index) in (start..end).enumerate() {
            if let Slot::Entry {
                hash: found,
                key: found_key,
                ..
            } = &self.slots[index]
                && *found == hash
                && found_key.as_ref() == key
            {
                return (Some(index), probes + 1);
            }
        }
        (None, end - start)
    }
    fn get(&mut self, key: &[u8]) -> Option<StoredRecord> {
        let found = self.find(key, xxh64(key, 0));
        if let Some(index) = found
            && let Slot::Entry {
                record, referenced, ..
            } = &mut self.slots[index]
        {
            *referenced = true;
            self.hits += 1;
            return Some(*record);
        }
        self.misses += 1;
        None
    }
    fn remove(&mut self, key: &[u8]) {
        if let Some(index) = self.find(key, xxh64(key, 0)) {
            if let Slot::Entry { key, .. } = &self.slots[index] {
                self.bytes -= key.len();
            }
            self.slots[index] = Slot::Empty;
            self.entries -= 1;
        }
    }
    fn evict_one(&mut self) -> bool {
        if self.entries == 0 {
            return false;
        }
        loop {
            let index = self.clock;
            self.clock = (self.clock + 1) % self.slots.len();
            if let Slot::Entry {
                key, referenced, ..
            } = &mut self.slots[index]
            {
                if *referenced {
                    *referenced = false;
                    continue;
                }
                self.bytes -= key.len();
                self.slots[index] = Slot::Empty;
                self.entries -= 1;
                self.evictions += 1;
                return true;
            }
        }
    }
    fn insert(&mut self, key: &[u8], record: StoredRecord) {
        self.remove(key);
        if self.slots.is_empty()
            || key.len()
                > self
                    .limit
                    .saturating_sub(self.slots.capacity() * std::mem::size_of::<Slot>())
        {
            return;
        }
        let hash = xxh64(key, 0);
        let start = cache_bucket(hash, self.slots.len().div_ceil(4)) * 4;
        let end = (start + 4).min(self.slots.len());
        let empty = (start..end).find(|index| matches!(self.slots[*index], Slot::Empty));
        let index = if let Some(empty) = empty {
            empty
        } else {
            let mut victim = start;
            for index in start..end {
                if let Slot::Entry { referenced, .. } = &mut self.slots[index] {
                    if !*referenced {
                        victim = index;
                        break;
                    }
                    *referenced = false;
                }
            }
            if let Slot::Entry { key, .. } = &self.slots[victim] {
                self.bytes -= key.len();
            }
            self.slots[victim] = Slot::Empty;
            self.entries -= 1;
            self.evictions += 1;
            victim
        };
        // A full global payload quota may bypass a new optional copy. We never
        // scan other sets or remove the authoritative disk record to make room.
        if self.bytes + key.len() > self.limit {
            return;
        }
        self.slots[index] = Slot::Entry {
            hash,
            key: key.into(),
            record,
            referenced: true,
        };
        self.bytes += key.len();
        self.entries += 1;
    }
    fn clear(&mut self) {
        for slot in &mut self.slots {
            *slot = Slot::Empty;
        }
        self.bytes = self.slots.capacity() * std::mem::size_of::<Slot>();
        self.entries = 0;
    }
}

#[derive(Debug, Clone, Copy)]
pub struct CacheStats {
    pub bytes: usize,
    pub limit: usize,
    pub entries: usize,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    /// redb's observed page payload counter; excludes cache metadata, pinned
    /// pages outside the cache, and transaction workspace.
    pub page_payload_bytes: usize,
    pub page_payload_target: usize,
}

#[derive(Debug)]
pub struct PrimaryKeyStore {
    database: Database,
    cache: Mutex<HotCache>,
    config: StoreConfig,
    operation: Mutex<()>,
    _memory: Option<Box<dyn Debug + Send + Sync>>,
}
impl PrimaryKeyStore {
    pub fn open(
        path: &Path,
        config: StoreConfig,
        memory: Option<&Arc<dyn PkMemoryBudget>>,
    ) -> Result<Self> {
        ensure!(
            config.page_cache_bytes >= 4096,
            "primary-key page cache must be at least 4096 bytes"
        );
        ensure!(
            config.max_key_bytes > 0
                && config
                    .max_key_bytes
                    .checked_add(2 * std::mem::size_of::<(PrimaryKey, StoredRecord)>())
                    .is_some_and(|needed| needed <= config.rebuild_batch_bytes),
            "primary-key rebuild batch must cover maximum key bytes"
        );
        let bytes = config.reservation_bytes()?;
        let charge = memory.map(|budget| budget.reserve(bytes)).transpose()?;
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let database = Database::builder()
            .set_cache_size(config.page_cache_bytes)
            .create(path)?;
        let write = database.begin_write()?;
        write.open_table(LATEST)?;
        write.open_table(PENDING)?;
        write.open_table(REVERSE)?;
        write.open_table(SEGMENTS)?;
        write.open_table(NAMES)?;
        write.open_table(META)?;
        write.open_table(ORDERING)?;
        write.open_table(TOMBSTONES)?;
        write.open_table(RETIRING)?;
        write.open_table(RETIRE_KEYS)?;
        write.open_table(SEAL_SOURCES)?;
        write.open_table(REWRITES)?;
        write.open_table(REWRITE_KEYS)?;
        write.open_table(COVERAGE)?;
        write.open_table(EVENTS)?;
        write.commit()?;
        let cache = HotCache::new(config.cache_bytes);
        ensure!(
            cache.bytes <= config.cache_bytes,
            "cache bucket allocation exceeds byte budget"
        );
        Ok(Self {
            database,
            cache: Mutex::new(cache),
            config,
            operation: Mutex::new(()),
            _memory: charge,
        })
    }
    fn cache(&self) -> Result<std::sync::MutexGuard<'_, HotCache>> {
        self.cache
            .lock()
            .map_err(|e| anyhow::anyhow!("primary-key cache lock poisoned: {e}"))
    }
    pub fn cache_stats(&self) -> Result<CacheStats> {
        let c = self.cache()?;
        Ok(CacheStats {
            bytes: c.bytes,
            limit: c.limit,
            entries: c.entries,
            hits: c.hits,
            misses: c.misses,
            evictions: c.evictions,
            page_payload_bytes: self.database.cache_stats().used_bytes(),
            page_payload_target: self.config.page_cache_bytes,
        })
    }
    pub const fn config(&self) -> StoreConfig {
        self.config
    }
    fn operation(&self) -> Result<std::sync::MutexGuard<'_, ()>> {
        self.operation
            .lock()
            .map_err(|e| anyhow::anyhow!("primary-key operation lock poisoned: {e}"))
    }
    pub fn lookup(&self, key: &PrimaryKey) -> Result<Option<StoredRecord>> {
        let _operation = self.operation()?;
        self.lookup_locked(key)
    }
    fn lookup_locked(&self, key: &PrimaryKey) -> Result<Option<StoredRecord>> {
        let cached = self.cache()?.get(key.as_bytes());
        if let Some(record) = cached {
            return Ok(Some(record));
        }
        let read = self.database.begin_read()?;
        let table = read.open_table(LATEST)?;
        let record = table
            .get(key.as_bytes())?
            .map(|value| serde_json::from_slice(value.value()))
            .transpose()?;
        if let Some(record) = record {
            self.cache()?.insert(key.as_bytes(), record);
        }
        Ok(record)
    }
    pub fn len(&self) -> Result<usize> {
        usize::try_from(self.database.begin_read()?.open_table(LATEST)?.len()?)
            .context("primary-key cardinality exceeds usize")
    }
    pub fn is_empty(&self) -> Result<bool> {
        Ok(self.len()? == 0)
    }
    pub fn segment_handle(&self, identity: &SegmentIdentity) -> Result<SegmentHandle> {
        ensure!(
            identity.name.len() <= MAX_SEGMENT_NAME_BYTES,
            "primary-key segment descriptor exceeds maximum name bytes"
        );
        let mut write = self.database.begin_write()?;
        write.set_durability(Durability::None)?;
        let mut names = write.open_table(SEGMENTS)?;
        let found = names.get(identity.name.as_str())?.map(|v| v.value());
        if let Some(handle) = found {
            return Ok(SegmentHandle(handle));
        }
        let mut meta = write.open_table(META)?;
        let next = meta
            .get("segment_sequence")?
            .map_or(0, |v| v.value())
            .checked_add(1)
            .context("segment handle overflow")?;
        meta.insert("segment_sequence", next)?;
        names.insert(identity.name.as_str(), next)?;
        write
            .open_table(NAMES)?
            .insert(next, serde_json::to_vec(identity)?.as_slice())?;
        drop(meta);
        drop(names);
        write.commit()?;
        Ok(SegmentHandle(next))
    }
    pub fn ordering(
        &self,
        segment: SegmentHandle,
        key: &PrimaryKey,
    ) -> Result<Option<StoredRecord>> {
        let read = self.database.begin_read()?;
        let table = read.open_table(ORDERING)?;
        table
            .get(reverse_key(segment, key).as_slice())?
            .map(|value| serde_json::from_slice(value.value()))
            .transpose()
            .map_err(Into::into)
    }
    pub fn segment_identity(&self, handle: SegmentHandle) -> Result<SegmentIdentity> {
        let read = self.database.begin_read()?;
        let table = read.open_table(NAMES)?;
        let value = table
            .get(handle.0)?
            .context("primary-key location has unknown segment handle")?;
        serde_json::from_slice(value.value()).context("decode primary-key segment identity")
    }
    /// A prepared change remains retryable until old-row invalidation succeeds.
    pub fn pending(&self, key: &PrimaryKey) -> Result<Option<Option<StoredRecord>>> {
        let read = self.database.begin_read()?;
        let table = read.open_table(PENDING)?;
        table
            .get(key.as_bytes())?
            .map(|v| serde_json::from_slice(v.value()))
            .transpose()
            .map_err(Into::into)
    }
    pub fn has_pending(&self) -> Result<bool> {
        Ok(self
            .database
            .begin_read()?
            .open_table(PENDING)?
            .iter()?
            .next()
            .transpose()?
            .is_some())
    }
    pub fn has_pending_for_segment(&self, segment: SegmentHandle) -> Result<bool> {
        let read = self.database.begin_read()?;
        let pending = read.open_table(PENDING)?;
        let latest = read.open_table(LATEST)?;
        for row in pending.iter()? {
            let (key, before) = row?;
            let before: Option<StoredRecord> = serde_json::from_slice(before.value())?;
            if before.is_some_and(|record| record.segment == segment) {
                return Ok(true);
            }
            if let Some(after) = latest.get(key.value())? {
                let after: StoredRecord = serde_json::from_slice(after.value())?;
                if after.segment == segment {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
    pub fn prepare(&self, key: &PrimaryKey, mut candidate: StoredRecord) -> Result<PrepareOutcome> {
        ensure!(
            key.as_bytes().len() <= self.config.max_key_bytes,
            "primary-key identity exceeds configured maximum bytes"
        );
        let _operation = self.operation()?;
        ensure!(
            self.pending(key)?.is_none(),
            "complete pending invalidation before preparing another update"
        );
        if self
            .covered_offset(candidate.arrival.partition)?
            .is_some_and(|offset| candidate.arrival.offset <= offset)
        {
            return Ok(PrepareOutcome::Replay);
        }
        let event_key = event_key(candidate.arrival, key);
        let read = self.database.begin_read()?;
        let previous_event = read
            .open_table(EVENTS)?
            .get(event_key.as_slice())?
            .map(|value| serde_json::from_slice::<EventOrdering>(value.value()))
            .transpose()?;
        drop(read);
        if let Some(previous) = previous_event {
            ensure!(
                previous.comparison == candidate.comparison,
                "Kafka replay changed its comparison value"
            );
        }
        if let Some(expired) = self.expired_record(key)? {
            let mut ordered = candidate;
            ordered.arrival.sequence = previous_event.map_or(u64::MAX, |event| event.sequence);
            if !record_order(ordered, expired)?.is_gt() {
                return Ok(PrepareOutcome::Stale);
            }
        }
        let before = self.lookup_locked(key)?;
        if let Some(old) = before {
            if old.arrival.same_source(candidate.arrival) {
                return Ok(PrepareOutcome::Replay);
            }
            if let (Some(new), Some(old)) = (candidate.comparison, old.comparison)
                && new.compare(old)?.is_lt()
            {
                return Ok(PrepareOutcome::Stale);
            }
            let equal_comparison = match (candidate.comparison, old.comparison) {
                (Some(new), Some(previous)) => new.compare(previous)?.is_eq(),
                _ => true,
            };
            if equal_comparison
                && previous_event.is_some_and(|event| event.sequence < old.arrival.sequence)
            {
                return Ok(PrepareOutcome::Stale);
            }
        }
        candidate.immutable_predecessor = before
            .map(|old| -> Result<Option<RowAddress>> {
                let identity = self.segment_identity(old.segment)?;
                Ok(if identity.mutable {
                    old.immutable_predecessor
                } else {
                    Some(RowAddress {
                        segment: old.segment,
                        doc_id: old.doc_id,
                    })
                })
            })
            .transpose()?
            .flatten();
        self.persist_prepared(key, before, candidate, previous_event)
    }
    /// Caller retains the operation guard through admission and this commit.
    fn persist_prepared(
        &self,
        key: &PrimaryKey,
        before: Option<StoredRecord>,
        mut candidate: StoredRecord,
        previous_event: Option<EventOrdering>,
    ) -> Result<PrepareOutcome> {
        let mut write = self.database.begin_write()?;
        write.set_durability(Durability::None)?;
        candidate.arrival.sequence = if let Some(previous) = previous_event {
            previous.sequence
        } else {
            let mut meta = write.open_table(META)?;
            let sequence = meta
                .get("arrival_sequence")?
                .map_or(0, |value| value.value())
                .checked_add(1)
                .context("primary-key arrival sequence overflow")?;
            meta.insert("arrival_sequence", sequence)?;
            sequence
        };
        write.open_table(EVENTS)?.insert(
            event_key(candidate.arrival, key).as_slice(),
            serde_json::to_vec(&EventOrdering {
                comparison: candidate.comparison,
                sequence: candidate.arrival.sequence,
            })?
            .as_slice(),
        )?;
        write
            .open_table(PENDING)?
            .insert(key.as_bytes(), serde_json::to_vec(&before)?.as_slice())?;
        write
            .open_table(LATEST)?
            .insert(key.as_bytes(), serde_json::to_vec(&candidate)?.as_slice())?;
        write.open_table(ORDERING)?.insert(
            reverse_key(candidate.segment, key).as_slice(),
            serde_json::to_vec(&candidate)?.as_slice(),
        )?;
        let mut reverse = write.open_table(REVERSE)?;
        if let Some(old) = before {
            reverse.remove(reverse_key(old.segment, key).as_slice())?;
        }
        reverse.insert(reverse_key(candidate.segment, key).as_slice(), ())?;
        drop(reverse);
        write.commit()?;
        self.cache()?.insert(key.as_bytes(), candidate);
        Ok(PrepareOutcome::Accepted {
            before,
            after: candidate,
        })
    }
    pub fn complete(&self, key: &PrimaryKey) -> Result<()> {
        let _operation = self.operation()?;
        let mut write = self.database.begin_write()?;
        write.set_durability(Durability::None)?;
        write.open_table(PENDING)?.remove(key.as_bytes())?;
        write.commit()?;
        Ok(())
    }
    /// One bounded rebuild/remap write transaction; cache is derivative.
    pub fn put_rebuilt(&self, rows: &[(PrimaryKey, StoredRecord)]) -> Result<()> {
        let _operation = self.operation()?;
        let bytes = rows.iter().try_fold(0usize, |sum, (key, _)| {
            sum.checked_add(
                key.as_bytes().len() + 2 * std::mem::size_of::<(PrimaryKey, StoredRecord)>(),
            )
            .context("rebuild batch overflow")
        })?;
        ensure!(
            bytes <= self.config.rebuild_batch_bytes,
            "rebuild batch exceeds byte limit"
        );
        let write = self.database.begin_write()?;
        let mut latest = write.open_table(LATEST)?;
        let mut reverse = write.open_table(REVERSE)?;
        let mut ordering = write.open_table(ORDERING)?;
        for (key, record) in rows {
            let mut record = *record;
            if record.arrival.sequence == 0 {
                // Legacy physical rows have no arrival ledger. Assign a stable
                // migration order in the caller's declared oldest-first stream,
                // retaining it on every later rebuild and advancing future events.
                let previous = ordering
                    .get(reverse_key(record.segment, key).as_slice())?
                    .map(|value| serde_json::from_slice::<StoredRecord>(value.value()))
                    .transpose()?;
                record.arrival.sequence = if let Some(previous) =
                    previous.filter(|previous| previous.arrival.sequence > 0)
                {
                    previous.arrival.sequence
                } else {
                    next_arrival_sequence(&write)?
                };
            }
            advance_arrival_sequence(&write, record.arrival.sequence)?;
            if write.open_table(REWRITES)?.get(record.segment.0)?.is_some() {
                write
                    .open_table(REWRITE_KEYS)?
                    .insert(reverse_key(record.segment, key).as_slice(), ())?;
            }
            ordering.insert(
                reverse_key(record.segment, key).as_slice(),
                serde_json::to_vec(&record)?.as_slice(),
            )?;
            let expired = write
                .open_table(TOMBSTONES)?
                .get(key.as_bytes())?
                .map(|value| serde_json::from_slice::<StoredRecord>(value.value()))
                .transpose()?;
            if let Some(expired) = expired
                && !record_order(record, expired)?.is_gt()
            {
                continue;
            }
            let old: Option<StoredRecord> = latest
                .get(key.as_bytes())?
                .map(|v| serde_json::from_slice(v.value()))
                .transpose()?;
            if let Some(old) = old {
                if record_order(record, old)?.is_lt() {
                    continue;
                }
                reverse.remove(reverse_key(old.segment, key).as_slice())?;
            }
            latest.insert(key.as_bytes(), serde_json::to_vec(&record)?.as_slice())?;
            reverse.insert(reverse_key(record.segment, key).as_slice(), ())?;
        }
        drop(ordering);
        drop(reverse);
        drop(latest);
        write.commit()?;
        // A skipped stale rebuild must never poison the hot cache.
        let mut cache = self.cache()?;
        for (key, _) in rows {
            cache.remove(key.as_bytes());
        }
        drop(cache);
        Ok(())
    }
    /// Startup discards all uncheckpointed locations before ground-truth rebuild.
    pub fn clear_for_rebuild(&self) -> Result<()> {
        let _operation = self.operation()?;
        self.empty_table(LATEST)?;
        self.empty_table(PENDING)?;
        self.empty_table(REVERSE)?;
        self.empty_table(REWRITES)?;
        self.empty_table(REWRITE_KEYS)?;
        self.cache()?.clear();
        Ok(())
    }
    pub fn is_rebuilding(&self) -> Result<bool> {
        Ok(self
            .database
            .begin_read()?
            .open_table(META)?
            .get("rebuilding")?
            .is_some_and(|value| value.value() != 0))
    }
    pub fn set_rebuilding(&self, rebuilding: bool) -> Result<()> {
        let write = self.database.begin_write()?;
        write
            .open_table(META)?
            .insert("rebuilding", u64::from(rebuilding))?;
        write.commit()?;
        Ok(())
    }
    /// redb `delete_table` collects the whole table's page IDs before freeing.
    /// Bounded removal transactions avoid that history-sized temporary vector;
    /// Immediate durability also drains redb's unpersisted freed-page journal.
    fn empty_table<K: redb::Key + 'static, V: redb::Value + 'static>(
        &self,
        definition: TableDefinition<'_, K, V>,
    ) -> Result<()> {
        loop {
            let write = self.database.begin_write()?;
            let mut table = write.open_table(definition)?;
            let mut removed = 0;
            for _ in 0..self.rebuild_capacity() {
                if table.pop_first()?.is_none() {
                    break;
                }
                removed += 1;
            }
            drop(table);
            if removed == 0 {
                break;
            }
            write.commit()?;
        }
        Ok(())
    }
    /// Fsync the store before acknowledging the durable segment/offset watermark.
    pub fn covered_offset(&self, partition: i32) -> Result<Option<i64>> {
        Ok(self
            .database
            .begin_read()?
            .open_table(COVERAGE)?
            .get(partition)?
            .map(|value| value.value()))
    }
    /// The coordinator supplies a contiguous consumed prefix only after data,
    /// validity, and the selected provider are durable and published. Retention
    /// never removes this proof; rebuild never derives it from retained files.
    pub fn commit_coverage(&self, partition: i32, offset: i64) -> Result<()> {
        ensure!(
            partition >= 0 && offset >= 0,
            "committed Kafka coverage requires a real source position"
        );
        let write = self.database.begin_write()?;
        let previous = write
            .open_table(COVERAGE)?
            .get(partition)?
            .map(|value| value.value());
        write.open_table(COVERAGE)?.insert(
            partition,
            previous.map_or(offset, |previous| previous.max(offset)),
        )?;
        write.commit()?;
        Ok(())
    }
    pub fn flush(&self) -> Result<()> {
        let mut write = self.database.begin_write()?;
        write.set_durability(Durability::Immediate)?;
        write.commit()?;
        Ok(())
    }
    pub fn trim_cache_entries(&self, max: usize) -> Result<usize> {
        let mut cache = self.cache()?;
        let before = cache.entries;
        while cache.entries > max {
            cache.evict_one();
        }
        Ok(before - cache.entries)
    }
    /// Segment-local reverse index keeps remaps/removal off the global key set.
    pub fn segment_rows(
        &self,
        handle: SegmentHandle,
        after: Option<&PrimaryKey>,
    ) -> Result<Vec<(PrimaryKey, StoredRecord)>> {
        let prefix = handle.0.to_be_bytes();
        let start = after.map_or_else(|| prefix.to_vec(), |key| reverse_key(handle, key));
        let read = self.database.begin_read()?;
        let reverse = read.open_table(REVERSE)?;
        let latest = read.open_table(LATEST)?;
        let mut rows = Vec::with_capacity(self.rebuild_capacity());
        let mut bytes = 0usize;
        for entry in reverse.range(start.as_slice()..)? {
            let (key, _) = entry?;
            let encoded = key.value();
            if !encoded.starts_with(&prefix) {
                break;
            }
            let key = PrimaryKey::from_encoded(&encoded[8..]);
            if after.is_some_and(|previous| key <= *previous) {
                continue;
            }
            let needed =
                key.as_bytes().len() + 2 * std::mem::size_of::<(PrimaryKey, StoredRecord)>();
            ensure!(
                needed <= self.config.rebuild_batch_bytes,
                "indivisible primary-key rebuild entry exceeds batch budget"
            );
            if bytes + needed > self.config.rebuild_batch_bytes {
                break;
            }
            let record = latest
                .get(key.as_bytes())?
                .context("segment reverse index has no authoritative record")?;
            rows.push((key, serde_json::from_slice(record.value())?));
            bytes += needed;
        }
        Ok(rows)
    }
    fn ordering_rows(
        &self,
        handle: SegmentHandle,
        after: Option<&PrimaryKey>,
    ) -> Result<Vec<(PrimaryKey, StoredRecord)>> {
        self.record_rows(ORDERING, handle, after)
    }
    fn record_rows(
        &self,
        definition: TableDefinition<'_, &[u8], &[u8]>,
        handle: SegmentHandle,
        after: Option<&PrimaryKey>,
    ) -> Result<Vec<(PrimaryKey, StoredRecord)>> {
        let prefix = handle.0.to_be_bytes();
        let start = after.map_or_else(|| prefix.to_vec(), |key| reverse_key(handle, key));
        let read = self.database.begin_read()?;
        let ordering = read.open_table(definition)?;
        let mut rows = Vec::with_capacity(self.rebuild_capacity());
        let mut bytes = 0;
        for entry in ordering.range(start.as_slice()..)? {
            let (key, record) = entry?;
            if !key.value().starts_with(&prefix) {
                break;
            }
            let key = PrimaryKey::from_encoded(&key.value()[8..]);
            if after.is_some_and(|previous| key <= *previous) {
                continue;
            }
            let needed =
                key.as_bytes().len() + 2 * std::mem::size_of::<(PrimaryKey, StoredRecord)>();
            ensure!(
                needed <= self.config.rebuild_batch_bytes,
                "ordering entry exceeds rebuild budget"
            );
            if bytes + needed > self.config.rebuild_batch_bytes {
                break;
            }
            rows.push((key, serde_json::from_slice(record.value())?));
            bytes += needed;
        }
        Ok(rows)
    }
    pub const fn rebuild_capacity(&self) -> usize {
        self.config.rebuild_batch_bytes / (2 * std::mem::size_of::<(PrimaryKey, StoredRecord)>())
    }
    /// Source ordering becomes durable before immutable data is made visible.
    pub fn begin_seal(&self, source: SegmentHandle, target: SegmentHandle) -> Result<()> {
        let write = self.database.begin_write()?;
        let previous = write
            .open_table(SEAL_SOURCES)?
            .get(target.0)?
            .map(|value| value.value());
        if let Some(previous) = previous {
            let previous_identity = self.segment_identity(SegmentHandle(previous))?;
            let current_identity = self.segment_identity(source)?;
            ensure!(
                previous_identity.mutable
                    && current_identity.mutable
                    && previous_identity.owner_partition == current_identity.owner_partition,
                "seal target belongs to a different source partition"
            );
        } else {
            write.open_table(SEAL_SOURCES)?.insert(target.0, source.0)?;
        }
        write.commit()?;
        Ok(())
    }
    pub fn sealed_ordering(
        &self,
        target: SegmentHandle,
        key: &PrimaryKey,
    ) -> Result<Option<StoredRecord>> {
        if let Some(record) = self.ordering(target, key)? {
            return Ok(Some(record));
        }
        let read = self.database.begin_read()?;
        let source = read
            .open_table(SEAL_SOURCES)?
            .get(target.0)?
            .map(|value| SegmentHandle(value.value()));
        source
            .map(|source| self.ordering(source, key))
            .transpose()
            .map(Option::flatten)
    }
    pub fn cancel_rewrite(&self, target: SegmentHandle) -> Result<()> {
        self.clear_rewrite_keys(target)?;
        let write = self.database.begin_write()?;
        write.open_table(REWRITES)?.remove(target.0)?;
        write.commit()?;
        Ok(())
    }
    pub fn has_rewrite(&self) -> Result<bool> {
        Ok(self
            .database
            .begin_read()?
            .open_table(REWRITES)?
            .iter()?
            .next()
            .transpose()?
            .is_some())
    }
    pub fn begin_rewrite(&self, target: SegmentHandle) -> Result<()> {
        self.clear_rewrite_keys(target)?;
        let write = self.database.begin_write()?;
        write.open_table(REWRITES)?.insert(target.0, ())?;
        write.commit()?;
        Ok(())
    }
    /// Inspect only this physical segment's ordering ledger. A mutable successor
    /// cannot justify reclaiming its durable predecessor yet.
    pub fn ensure_durable_successors(&self, target: SegmentHandle) -> Result<()> {
        let prefix = target.0.to_be_bytes();
        let read = self.database.begin_read()?;
        let ordering = read.open_table(ORDERING)?;
        let latest = read.open_table(LATEST)?;
        let names = read.open_table(NAMES)?;
        for entry in ordering.range(prefix.as_slice()..)? {
            let (key, _) = entry?;
            if !key.value().starts_with(&prefix) {
                break;
            }
            if let Some(record) = latest.get(&key.value()[8..])? {
                let record: StoredRecord = serde_json::from_slice(record.value())?;
                let identity = names
                    .get(record.segment.0)?
                    .context("latest PK has no segment descriptor")?;
                let identity: SegmentIdentity = serde_json::from_slice(identity.value())?;
                ensure!(
                    !identity.mutable,
                    "segment has an uncheckpointed mutable successor"
                );
            }
        }
        Ok(())
    }
    /// Complete a rewrite without retention tombstones: only omitted keys
    /// still owned by this target are removed. The fence survives any error.
    pub fn finish_rewrite(&self, target: SegmentHandle) -> Result<()> {
        let _operation = self.operation()?;
        if self
            .database
            .begin_read()?
            .open_table(REWRITES)?
            .get(target.0)?
            .is_none()
        {
            return Ok(());
        }
        let mut cursor = None;
        loop {
            let rows = self.ordering_rows(target, cursor.as_ref())?;
            if rows.is_empty() {
                break;
            }
            let mut write = self.database.begin_write()?;
            write.set_durability(Durability::None)?;
            for (key, _) in &rows {
                let reverse_key = reverse_key(target, key);
                if write
                    .open_table(REWRITE_KEYS)?
                    .get(reverse_key.as_slice())?
                    .is_none()
                {
                    let latest = write
                        .open_table(LATEST)?
                        .get(key.as_bytes())?
                        .map(|record| serde_json::from_slice::<StoredRecord>(record.value()))
                        .transpose()?;
                    if latest.is_some_and(|record| record.segment == target) {
                        write.open_table(LATEST)?.remove(key.as_bytes())?;
                        write.open_table(REVERSE)?.remove(reverse_key.as_slice())?;
                    }
                    write.open_table(ORDERING)?.remove(reverse_key.as_slice())?;
                }
            }
            write.commit()?;
            let mut cache = self.cache()?;
            for (key, _) in &rows {
                cache.remove(key.as_bytes());
            }
            drop(cache);
            cursor = rows.last().map(|(key, _)| key.clone());
        }
        self.clear_rewrite_keys(target)?;
        let write = self.database.begin_write()?;
        write.open_table(REWRITES)?.remove(target.0)?;
        write.commit()?;
        Ok(())
    }
    fn clear_rewrite_keys(&self, target: SegmentHandle) -> Result<()> {
        let prefix = target.0.to_be_bytes();
        loop {
            let read = self.database.begin_read()?;
            let table = read.open_table(REWRITE_KEYS)?;
            let mut keys = Vec::with_capacity(self.rebuild_capacity());
            let mut bytes = 0;
            for entry in table.range(prefix.as_slice()..)? {
                let (key, _) = entry?;
                if !key.value().starts_with(&prefix) {
                    break;
                }
                let needed =
                    key.value().len() + 2 * std::mem::size_of::<(PrimaryKey, StoredRecord)>();
                ensure!(
                    needed <= self.config.rebuild_batch_bytes,
                    "rewrite key exceeds batch budget"
                );
                if bytes + needed > self.config.rebuild_batch_bytes {
                    break;
                }
                keys.push(PrimaryKey::from_encoded(&key.value()[8..]));
                bytes += needed;
            }
            drop(table);
            drop(read);
            if keys.is_empty() {
                break;
            }
            let mut write = self.database.begin_write()?;
            write.set_durability(Durability::None)?;
            for key in &keys {
                write
                    .open_table(REWRITE_KEYS)?
                    .remove(reverse_key(target, key).as_slice())?;
            }
            write.commit()?;
        }
        Ok(())
    }
    /// Persist retirement intent before catalog mutation. It does not delete
    /// current keys until the coordinator confirms catalog retirement.
    pub fn prepare_retirement(&self, handle: SegmentHandle) -> Result<()> {
        let _operation = self.operation()?;
        self.prepare_retirement_locked(handle)
    }
    fn prepare_retirement_locked(&self, handle: SegmentHandle) -> Result<()> {
        if self
            .database
            .begin_read()?
            .open_table(RETIRING)?
            .get(handle.0)?
            .is_some()
        {
            return Ok(());
        }
        self.clear_retirement_keys(handle)?;
        let mut cursor = None;
        loop {
            let rows = self.segment_rows(handle, cursor.as_ref())?;
            if rows.is_empty() {
                break;
            }
            let write = self.database.begin_write()?;
            for (key, record) in &rows {
                write.open_table(RETIRE_KEYS)?.insert(
                    reverse_key(handle, key).as_slice(),
                    serde_json::to_vec(record)?.as_slice(),
                )?;
            }
            write.commit()?;
            cursor = rows.last().map(|(key, _)| key.clone());
        }
        // Catalog retirement may begin only after the exact winner journal is durable.
        let write = self.database.begin_write()?;
        write.open_table(RETIRING)?.insert(handle.0, ())?;
        write.commit()?;
        Ok(())
    }
    fn clear_retirement_keys(&self, handle: SegmentHandle) -> Result<()> {
        loop {
            let rows = self.record_rows(RETIRE_KEYS, handle, None)?;
            if rows.is_empty() {
                return Ok(());
            }
            let write = self.database.begin_write()?;
            for (key, _) in rows {
                write
                    .open_table(RETIRE_KEYS)?
                    .remove(reverse_key(handle, &key).as_slice())?;
            }
            write.commit()?;
        }
    }
    fn expired_record(&self, key: &PrimaryKey) -> Result<Option<StoredRecord>> {
        self.database
            .begin_read()?
            .open_table(TOMBSTONES)?
            .get(key.as_bytes())?
            .map(|value| serde_json::from_slice(value.value()))
            .transpose()
            .map_err(Into::into)
    }
    pub fn next_retirement(&self, after: Option<SegmentHandle>) -> Result<Option<SegmentHandle>> {
        let read = self.database.begin_read()?;
        let table = read.open_table(RETIRING)?;
        let start = after.map_or(0, |handle| handle.0);
        for entry in table.range(start..)? {
            let (handle, _) = entry?;
            if after.is_none_or(|previous| handle.value() > previous.0) {
                return Ok(Some(SegmentHandle(handle.value())));
            }
        }
        Ok(None)
    }
    pub fn cancel_retirement(&self, handle: SegmentHandle) -> Result<()> {
        let write = self.database.begin_write()?;
        write.open_table(RETIRING)?.remove(handle.0)?;
        write.commit()?;
        self.clear_retirement_keys(handle)
    }
    pub fn remove_segment(&self, handle: SegmentHandle) -> Result<()> {
        let _operation = self.operation()?;
        self.prepare_retirement_locked(handle)?;
        // The exact pre-catalog winner journal survives a partially cleared rebuild.
        while let rows = self.record_rows(RETIRE_KEYS, handle, None)?
            && !rows.is_empty()
        {
            let write = self.database.begin_write()?;
            let mut latest = write.open_table(LATEST)?;
            let mut reverse = write.open_table(REVERSE)?;
            let mut tombstones = write.open_table(TOMBSTONES)?;
            for (key, record) in &rows {
                let previous = tombstones
                    .get(key.as_bytes())?
                    .map(|value| serde_json::from_slice::<StoredRecord>(value.value()))
                    .transpose()?;
                let proof = if let Some(previous) = previous
                    && record_order(previous, *record)?.is_gt()
                {
                    previous
                } else {
                    *record
                };
                tombstones.insert(key.as_bytes(), serde_json::to_vec(&proof)?.as_slice())?;
                write
                    .open_table(RETIRE_KEYS)?
                    .remove(reverse_key(handle, key).as_slice())?;
                let current = latest
                    .get(key.as_bytes())?
                    .map(|value| serde_json::from_slice::<StoredRecord>(value.value()))
                    .transpose()?;
                if current.is_some_and(|current| current.segment == handle) {
                    latest.remove(key.as_bytes())?;
                }
                reverse.remove(reverse_key(handle, key).as_slice())?;
            }
            drop(tombstones);
            drop(reverse);
            drop(latest);
            write.commit()?;
            let mut cache = self.cache()?;
            for (key, _) in &rows {
                cache.remove(key.as_bytes());
            }
            drop(cache);
        }
        self.cancel_retirement(handle)?;
        Ok(())
    }
}
fn record_order(new: StoredRecord, old: StoredRecord) -> Result<std::cmp::Ordering> {
    let comparison = match (new.comparison, old.comparison) {
        (Some(new), Some(old)) => new.compare(old)?,
        _ => std::cmp::Ordering::Equal,
    };
    Ok(comparison.then_with(|| new.arrival.sequence.cmp(&old.arrival.sequence)))
}
fn event_key(arrival: Arrival, key: &PrimaryKey) -> Vec<u8> {
    let mut encoded = Vec::with_capacity(16 + key.as_bytes().len());
    encoded.extend_from_slice(&arrival.partition.to_be_bytes());
    encoded.extend_from_slice(&arrival.offset.to_be_bytes());
    encoded.extend_from_slice(&arrival.row.to_be_bytes());
    encoded.extend_from_slice(key.as_bytes());
    encoded
}
fn next_arrival_sequence(write: &redb::WriteTransaction) -> Result<u64> {
    let mut meta = write.open_table(META)?;
    let sequence = meta
        .get("arrival_sequence")?
        .map_or(0, |value| value.value())
        .checked_add(1)
        .context("primary-key arrival sequence overflow")?;
    meta.insert("arrival_sequence", sequence)?;
    Ok(sequence)
}
fn advance_arrival_sequence(write: &redb::WriteTransaction, sequence: u64) -> Result<()> {
    let mut meta = write.open_table(META)?;
    let previous = meta
        .get("arrival_sequence")?
        .map_or(0, |value| value.value());
    if sequence > previous {
        meta.insert("arrival_sequence", sequence)?;
    }
    Ok(())
}
fn reverse_key(handle: SegmentHandle, key: &PrimaryKey) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(8 + key.as_bytes().len());
    bytes.extend_from_slice(&handle.0.to_be_bytes());
    bytes.extend_from_slice(key.as_bytes());
    bytes
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::common::ScalarValue;

    fn config() -> StoreConfig {
        StoreConfig {
            cache_bytes: 512,
            page_cache_bytes: 4096,
            rebuild_batch_bytes: 1024,
            max_key_bytes: 64,
            max_mutable_segments: 16,
        }
    }
    fn key(value: i64) -> PrimaryKey {
        PrimaryKey::from_scalars(&[ScalarValue::Int64(Some(value))]).expect("typed key")
    }
    fn segment(store: &PrimaryKeyStore, name: &str, mutable: bool) -> SegmentHandle {
        store
            .segment_handle(&SegmentIdentity {
                name: name.into(),
                mutable,
                owner_partition: Some(0),
            })
            .expect("segment handle")
    }
    fn record(segment: SegmentHandle, row: u32) -> StoredRecord {
        StoredRecord {
            segment,
            doc_id: row,
            comparison: None,
            immutable_predecessor: None,
            arrival: Arrival {
                partition: 0,
                offset: i64::from(row),
                row: 0,
                sequence: 0,
            },
        }
    }
    fn accept(store: &PrimaryKeyStore, key: &PrimaryKey, candidate: StoredRecord) -> StoredRecord {
        let PrepareOutcome::Accepted { after, .. } =
            store.prepare(key, candidate).expect("prepare update")
        else {
            panic!("expected accepted update");
        };
        store.complete(key).expect("complete invalidation");
        after
    }
    #[test]
    fn disabled_cache_preserves_durable_authority_and_cold_updates() {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("pk.redb");
        let config = StoreConfig {
            cache_bytes: 0,
            ..config()
        };
        let store = PrimaryKeyStore::open(&path, config, None).expect("store");
        let handle = segment(&store, "cold", false);
        accept(&store, &key(1), record(handle, 1));
        let latest = accept(&store, &key(1), record(handle, 2));
        assert_eq!(store.cache_stats().expect("stats").bytes, 0);
        store.flush().expect("durable checkpoint");
        drop(store);
        let store = PrimaryKeyStore::open(&path, config, None).expect("restart");
        assert_eq!(store.lookup(&key(1)).expect("cold lookup"), Some(latest));
        assert_eq!(store.cache_stats().expect("stats").entries, 0);
    }
    #[test]
    fn tiny_cache_eviction_and_restart_preserve_authoritative_misses() {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("pk.redb");
        let store = PrimaryKeyStore::open(&path, config(), None).expect("store");
        let handle = segment(&store, "sealed", false);
        for row in 0..200 {
            accept(&store, &key(i64::from(row)), record(handle, row));
        }
        assert_eq!(store.len().expect("count"), 200);
        assert!(store.cache_stats().expect("stats").evictions > 0);
        let mut previous = store
            .lookup(&key(0))
            .expect("cold lookup")
            .expect("historical row");
        assert_eq!(previous.doc_id, 0);
        previous.arrival.offset = 201;
        previous.doc_id = 201;
        accept(&store, &key(0), previous);
        assert!(store.cache_stats().expect("stats").bytes <= config().cache_bytes);
        store.flush().expect("durable checkpoint");
        drop(store);
        let store = PrimaryKeyStore::open(&path, config(), None).expect("reopen");
        assert_eq!(
            store
                .lookup(&key(0))
                .expect("disk miss")
                .expect("latest")
                .doc_id,
            201
        );
        assert_eq!(store.len().expect("count"), 200);
        for row in 0..200 {
            assert!(
                store
                    .lookup(&key(i64::from(row)))
                    .expect("lookup")
                    .is_some()
            );
        }
        assert!(store.cache_stats().expect("stats").bytes <= config().cache_bytes);
    }
    #[test]
    fn cache_hash_collision_compares_complete_identity() {
        let mut cache = HotCache::new(2048);
        let first = key(1);
        let second = key(2);
        cache.insert(first.as_bytes(), record(SegmentHandle(1), 1));
        let hash = xxh64(first.as_bytes(), 0);
        assert!(cache.find(first.as_bytes(), hash).is_some());
        assert!(
            cache.find(second.as_bytes(), hash).is_none(),
            "same hash cannot match a different complete key"
        );
    }
    #[test]
    fn oversized_update_does_not_change_existing_state() {
        let directory = tempfile::tempdir().expect("directory");
        let store = PrimaryKeyStore::open(&directory.path().join("pk.redb"), config(), None)
            .expect("store");
        let handle = segment(&store, "sealed", false);
        let before = accept(&store, &key(1), record(handle, 1));
        let oversized =
            PrimaryKey::from_scalars(&[ScalarValue::Utf8(Some("x".repeat(100)))]).expect("key");
        assert!(store.prepare(&oversized, record(handle, 2)).is_err());
        assert_eq!(store.len().expect("count"), 1);
        assert_eq!(store.lookup(&key(1)).expect("lookup"), Some(before));
    }
    #[test]
    fn pending_intent_blocks_overwrite_and_is_recoverable() {
        let directory = tempfile::tempdir().expect("directory");
        let store = PrimaryKeyStore::open(&directory.path().join("pk.redb"), config(), None)
            .expect("store");
        let handle = segment(&store, "sealed", false);
        let before = accept(&store, &key(1), record(handle, 1));
        store
            .prepare(&key(1), record(handle, 2))
            .expect("pending update");
        assert_eq!(store.pending(&key(1)).expect("intent"), Some(Some(before)));
        assert!(store.prepare(&key(1), record(handle, 3)).is_err());
        store.complete(&key(1)).expect("acknowledge invalidation");
        assert!(matches!(
            store.prepare(&key(1), record(handle, 2)).expect("replay"),
            PrepareOutcome::Replay
        ));
    }
    #[test]
    fn older_uncheckpointed_replay_cannot_replace_a_committed_equal_winner() {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("pk.redb");
        let store = PrimaryKeyStore::open(&path, config(), None).expect("store");
        let source = segment(&store, "mutable", true);
        let mut first = record(source, 7);
        first.comparison = Some(ComparisonValue::Signed(5));
        let first = accept(&store, &key(1), first);
        let mut second = record(source, 8);
        second.arrival.partition = 1;
        second.comparison = first.comparison;
        let second = accept(&store, &key(1), second);
        let committed = segment(&store, "committed", false);
        store
            .begin_seal(source, committed)
            .expect("durable selected ordering");
        let winner = StoredRecord {
            segment: committed,
            doc_id: 0,
            ..second
        };
        store
            .put_rebuilt(&[(key(1), winner)])
            .expect("visible committed row");
        store
            .commit_coverage(1, 8)
            .expect("only winner's consumed prefix");
        drop(store);
        let store = PrimaryKeyStore::open(&path, config(), None).expect("restart");
        store.clear_for_rebuild().expect("working-state reset");
        store
            .put_rebuilt(&[(key(1), winner)])
            .expect("selected physical winner");
        let replay = segment(&store, "replay", true);
        assert!(matches!(
            store
                .prepare(
                    &key(1),
                    StoredRecord {
                        segment: replay,
                        ..first
                    }
                )
                .expect("older uncheckpointed replay"),
            PrepareOutcome::Stale
        ));
        assert_eq!(store.lookup(&key(1)).expect("latest"), Some(winner));
    }
    #[test]
    fn historical_nonwinner_retirement_cannot_hide_comparison_winner() {
        let directory = tempfile::tempdir().expect("directory");
        let store = PrimaryKeyStore::open(&directory.path().join("pk.redb"), config(), None)
            .expect("store");
        let winner_handle = segment(&store, "winner", false);
        let historical = segment(&store, "historical", false);
        let mut winner = record(winner_handle, 1);
        winner.comparison = Some(ComparisonValue::Signed(100));
        winner.arrival.sequence = 10;
        let mut loser = record(historical, 2);
        loser.comparison = Some(ComparisonValue::Signed(5));
        loser.arrival.sequence = 20;
        store
            .put_rebuilt(&[(key(1), winner), (key(1), loser)])
            .expect("physical history");
        store
            .prepare_retirement(historical)
            .expect("nonwinner intent");
        store.clear_for_rebuild().expect("reset latest locations");
        store.remove_segment(historical).expect("historical expiry");
        store
            .put_rebuilt(&[(key(1), winner)])
            .expect("retained comparison winner");
        assert_eq!(store.lookup(&key(1)).expect("current row"), Some(winner));
    }
    #[test]
    fn expiry_proof_uses_comparison_then_arrival_in_rebuild_and_runtime() {
        let directory = tempfile::tempdir().expect("directory");
        let store = PrimaryKeyStore::open(&directory.path().join("pk.redb"), config(), None)
            .expect("store");
        let old = segment(&store, "old", false);
        let expired = segment(&store, "expired", false);
        let source = segment(&store, "producer", true);
        let mut retained = record(old, 2);
        retained.comparison = Some(ComparisonValue::Signed(5));
        retained.arrival.sequence = 20;
        let mut winner = record(expired, 1);
        winner.comparison = Some(ComparisonValue::Signed(100));
        winner.arrival.sequence = 10;
        store
            .put_rebuilt(&[(key(1), retained), (key(1), winner)])
            .expect("physical history");
        store.prepare_retirement(expired).expect("winner intent");
        store.clear_for_rebuild().expect("reset latest locations");
        store.remove_segment(expired).expect("latest expiry");
        store
            .put_rebuilt(&[(key(1), retained)])
            .expect("older surviving physical row");
        assert_eq!(store.lookup(&key(1)).expect("expired row"), None);
        let mut stale = record(source, 30);
        stale.comparison = Some(ComparisonValue::Signed(50));
        assert!(matches!(
            store
                .prepare(&key(1), stale)
                .expect("lower incoming version"),
            PrepareOutcome::Stale
        ));
        let mut newer = record(source, 31);
        newer.comparison = Some(ComparisonValue::Signed(101));
        let current = accept(&store, &key(1), newer);
        assert_eq!(
            store.lookup(&key(1)).expect("newer incoming version"),
            Some(current)
        );
    }
    #[test]
    fn retirement_after_reset_preserves_deletion_proof_and_other_segment_latest() {
        let directory = tempfile::tempdir().expect("directory");
        let store = PrimaryKeyStore::open(&directory.path().join("pk.redb"), config(), None)
            .expect("store");
        let old = segment(&store, "old", false);
        let expired = segment(&store, "expired", false);
        let current = segment(&store, "current", false);
        let old_row = accept(&store, &key(1), record(old, 1));
        accept(&store, &key(1), record(expired, 2));
        let latest = accept(&store, &key(2), record(current, 3));
        store
            .prepare_retirement(expired)
            .expect("pre-catalog intent");
        store
            .clear_for_rebuild()
            .expect("interrupted reset removed latest/reverse");
        store
            .remove_segment(expired)
            .expect("ledger-based retirement retry");
        store
            .put_rebuilt(&[(key(1), old_row), (key(2), latest)])
            .expect("retained physical rows");
        assert_eq!(store.lookup(&key(1)).expect("expired key"), None);
        assert_eq!(store.lookup(&key(2)).expect("unrelated key"), Some(latest));
    }
    #[test]
    fn legacy_migration_order_survives_retiring_an_older_version() {
        let directory = tempfile::tempdir().expect("directory");
        let store = PrimaryKeyStore::open(&directory.path().join("pk.redb"), config(), None)
            .expect("store");
        let old = segment(&store, "old", false);
        let new = segment(&store, "new", false);
        store
            .put_rebuilt(&[(key(1), record(old, 1))])
            .expect("legacy oldest");
        store
            .put_rebuilt(&[(key(1), record(new, 2))])
            .expect("legacy newest");
        let latest = store.lookup(&key(1)).expect("latest").expect("row");
        assert!(latest.arrival.sequence > 0);
        store
            .remove_segment(old)
            .expect("expire older physical version");
        store.clear_for_rebuild().expect("restart rebuild");
        store
            .put_rebuilt(&[(key(1), latest)])
            .expect("surviving newest row");
        assert_eq!(
            store.lookup(&key(1)).expect("no resurrection or deletion"),
            Some(latest)
        );
    }
    #[test]
    fn committed_coverage_survives_retirement_and_rebuild_without_resurrection() {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("pk.redb");
        let store = PrimaryKeyStore::open(&path, config(), None).expect("store");
        let old = segment(&store, "old", false);
        accept(&store, &key(1), record(old, 5));
        assert_eq!(store.covered_offset(0).expect("unpublished"), None);
        store.commit_coverage(0, 5).expect("published prefix");
        store
            .commit_coverage(0, 3)
            .expect("older checkpoint cannot regress");
        store.remove_segment(old).expect("retention");
        drop(store);
        let store = PrimaryKeyStore::open(&path, config(), None).expect("restart");
        store.clear_for_rebuild().expect("empty retained snapshot");
        assert_eq!(
            store.covered_offset(0).expect("independent coverage"),
            Some(5)
        );
        let source = segment(&store, "replay", true);
        assert!(matches!(
            store
                .prepare(&key(1), record(source, 5))
                .expect("covered replay"),
            PrepareOutcome::Replay
        ));
        assert_eq!(store.lookup(&key(1)).expect("expired latest"), None);
    }
    #[test]
    fn uncheckpointed_cross_partition_replay_keeps_original_arrival_order() {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("pk.redb");
        let store = PrimaryKeyStore::open(&path, config(), None).expect("store");
        let source = segment(&store, "mutable", true);
        let first = accept(&store, &key(1), record(source, 7));
        let mut second = record(source, 8);
        second.arrival.partition = 1;
        let second = accept(&store, &key(1), second);
        assert!(second.arrival.sequence > first.arrival.sequence);
        store.flush().expect("persist event ledger");
        drop(store);
        let store = PrimaryKeyStore::open(&path, config(), None).expect("restart");
        store
            .clear_for_rebuild()
            .expect("discard uncheckpointed mutable rows");
        let source = segment(&store, "replayed-mutable", true);
        let second = accept(
            &store,
            &key(1),
            StoredRecord {
                segment: source,
                ..second
            },
        );
        assert!(matches!(
            store
                .prepare(
                    &key(1),
                    StoredRecord {
                        segment: source,
                        ..first
                    }
                )
                .expect("reverse replay scheduling"),
            PrepareOutcome::Stale
        ));
        assert_eq!(store.lookup(&key(1)).expect("latest"), Some(second));
        assert_eq!(store.covered_offset(0).expect("no publication"), None);
    }
    #[test]
    fn stale_comparison_and_arrival_ties_survive_rebuild_order() {
        let directory = tempfile::tempdir().expect("directory");
        let store = PrimaryKeyStore::open(&directory.path().join("pk.redb"), config(), None)
            .expect("store");
        let older = segment(&store, "old", false);
        let newer = segment(&store, "new", false);
        let mut old = record(older, 1);
        old.comparison = Some(ComparisonValue::Unsigned(u64::MAX));
        let old = accept(&store, &key(1), old);
        let mut new = record(newer, 2);
        new.comparison = old.comparison;
        let new = accept(&store, &key(1), new);
        let mut stale = record(older, 3);
        stale.comparison = Some(ComparisonValue::Unsigned(u64::MAX - 1));
        assert!(matches!(
            store.prepare(&key(1), stale).expect("stale"),
            PrepareOutcome::Stale
        ));
        store.clear_for_rebuild().expect("reset working state");
        store
            .put_rebuilt(&[(key(1), new)])
            .expect("new physical rows");
        store
            .put_rebuilt(&[(key(1), old)])
            .expect("old physical rows");
        assert_eq!(store.lookup(&key(1)).expect("latest"), Some(new));
    }
    #[test]
    fn seal_source_ordering_is_durable_before_target_rebuild() {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("pk.redb");
        let store = PrimaryKeyStore::open(&path, config(), None).expect("store");
        let source = segment(&store, "mutable", true);
        let target = segment(&store, "committed", false);
        let accepted = accept(&store, &key(1), record(source, 7));
        store
            .begin_seal(source, target)
            .expect("durable prewrite seal intent");
        drop(store);
        let store = PrimaryKeyStore::open(&path, config(), None).expect("reopen");
        store.clear_for_rebuild().expect("discard mutable state");
        let ordering = store
            .sealed_ordering(target, &key(1))
            .expect("ledger")
            .expect("captured ordering");
        assert_eq!(ordering.arrival, accepted.arrival);
        let rebuilt = StoredRecord {
            segment: target,
            doc_id: 0,
            ..ordering
        };
        store
            .put_rebuilt(&[(key(1), rebuilt)])
            .expect("post-sort physical row");
        assert_eq!(store.lookup(&key(1)).expect("lookup"), Some(rebuilt));
    }
    #[test]
    fn segment_rewrite_removes_only_omitted_owned_keys() {
        let directory = tempfile::tempdir().expect("directory");
        let store = PrimaryKeyStore::open(&directory.path().join("pk.redb"), config(), None)
            .expect("store");
        let target = segment(&store, "target", false);
        let unrelated = segment(&store, "unrelated", false);
        let surviving = accept(&store, &key(1), record(target, 1));
        accept(&store, &key(2), record(target, 2));
        let independent = accept(&store, &key(3), record(unrelated, 3));
        store.begin_rewrite(target).expect("fence");
        assert!(store.has_rewrite().expect("fence state"));
        let surviving = StoredRecord {
            doc_id: 0,
            ..surviving
        };
        store
            .put_rebuilt(&[(key(1), surviving)])
            .expect("rewritten rows");
        store.finish_rewrite(target).expect("complete rewrite");
        assert!(!store.has_rewrite().expect("fence cleared"));
        assert_eq!(store.lookup(&key(1)).expect("survivor"), Some(surviving));
        assert!(store.lookup(&key(2)).expect("omitted").is_none());
        assert_eq!(store.lookup(&key(3)).expect("unrelated"), Some(independent));
    }
    #[test]
    fn mutable_successor_cannot_reclaim_durable_predecessor() {
        let directory = tempfile::tempdir().expect("directory");
        let store = PrimaryKeyStore::open(&directory.path().join("pk.redb"), config(), None)
            .expect("store");
        let old = segment(&store, "sealed", false);
        let mutable = segment(&store, "mutable", true);
        accept(&store, &key(1), record(old, 1));
        accept(&store, &key(1), record(mutable, 2));
        assert!(store.ensure_durable_successors(old).is_err());
        let durable = segment(&store, "new-sealed", false);
        let latest = store.lookup(&key(1)).expect("lookup").expect("new row");
        store
            .put_rebuilt(&[(
                key(1),
                StoredRecord {
                    segment: durable,
                    ..latest
                },
            )])
            .expect("seal successor");
        store
            .ensure_durable_successors(old)
            .expect("reclaim after durable successor");
    }
    #[test]
    fn retention_tombstone_prevents_older_physical_resurrection() {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("pk.redb");
        let store = PrimaryKeyStore::open(&path, config(), None).expect("store");
        let old = segment(&store, "old", false);
        let expired = segment(&store, "expired", false);
        let old_row = accept(&store, &key(1), record(old, 1));
        accept(&store, &key(1), record(expired, 2));
        store
            .prepare_retirement(expired)
            .expect("durable catalog retirement intent");
        drop(store);
        let store = PrimaryKeyStore::open(&path, config(), None).expect("restart");
        assert_eq!(store.next_retirement(None).expect("intent"), Some(expired));
        store
            .remove_segment(expired)
            .expect("catalog removal confirmed");
        store.clear_for_rebuild().expect("rebuild");
        store
            .put_rebuilt(&[(key(1), old_row)])
            .expect("older retained physical row");
        assert!(store.lookup(&key(1)).expect("no resurrection").is_none());
        accept(&store, &key(1), record(old, 3));
        assert!(store.lookup(&key(1)).expect("future update").is_some());
    }
    #[test]
    fn crash_child() {
        let Some(directory) = std::env::var_os("FLAREDB_PK_CRASH_CHILD") else {
            return;
        };
        let directory = std::path::PathBuf::from(directory);
        let store =
            PrimaryKeyStore::open(&directory.join("pk.redb"), config(), None).expect("child store");
        let old = segment(&store, "old", false);
        accept(&store, &key(1), record(old, 1));
        store.flush().expect("old durable ground truth");
        let source = segment(&store, "mutable", true);
        match std::env::var("FLAREDB_PK_CRASH_PHASE")
            .expect("phase")
            .as_str()
        {
            "pending" => {
                store
                    .prepare(&key(1), record(source, 2))
                    .expect("prepared before validity acknowledgement");
                store.flush().expect("force pending state durable");
            }
            "seal" => {
                accept(&store, &key(1), record(source, 2));
                let target = segment(&store, "committed", false);
                store
                    .begin_seal(source, target)
                    .expect("durable before Parquet commit");
            }
            _ => panic!("unknown crash fixture"),
        }
        let ready = std::fs::File::create(directory.join("ready")).expect("ready marker");
        ready.sync_all().expect("persist ready marker");
        loop {
            std::thread::park();
        }
    }
    #[test]
    fn killed_process_recovers_pending_or_previsibility_seal_without_mutable_coverage() {
        use std::process::{Command, Stdio};
        use std::time::{Duration, Instant};
        for phase in ["pending", "seal"] {
            let directory = tempfile::tempdir().expect("directory");
            let mut child = Command::new(std::env::current_exe().expect("test executable"))
                .args([
                    "--exact",
                    "upsert::store::tests::crash_child",
                    "--nocapture",
                ])
                .env("FLAREDB_PK_CRASH_CHILD", directory.path())
                .env("FLAREDB_PK_CRASH_PHASE", phase)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("crash child");
            let started = Instant::now();
            while !directory.path().join("ready").exists() {
                if started.elapsed() > Duration::from_secs(10)
                    || child.try_wait().expect("child state").is_some()
                {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("crash fixture did not reach injection point");
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            child.kill().expect("inject abrupt crash");
            child.wait().expect("reap crashed child");
            let store = PrimaryKeyStore::open(&directory.path().join("pk.redb"), config(), None)
                .expect("recover redb after kill");
            let old = segment(&store, "old", false);
            let old_record = store
                .ordering(old, &key(1))
                .expect("old ledger")
                .expect("ground truth ordering");
            store
                .clear_for_rebuild()
                .expect("discard persisted mutable coverage");
            if phase == "pending" {
                store
                    .put_rebuilt(&[(key(1), old_record)])
                    .expect("only old physical data is committed");
                assert_eq!(store.lookup(&key(1)).expect("lookup"), Some(old_record));
            } else {
                let target = segment(&store, "committed", false);
                let captured = store
                    .sealed_ordering(target, &key(1))
                    .expect("previsibility ledger")
                    .expect("captured arrival");
                let captured = StoredRecord {
                    segment: target,
                    doc_id: 0,
                    ..captured
                };
                store
                    .put_rebuilt(&[(key(1), captured)])
                    .expect("committed target physical row");
                store
                    .put_rebuilt(&[(key(1), old_record)])
                    .expect("older file visited later");
                assert_eq!(store.lookup(&key(1)).expect("lookup"), Some(captured));
            }
            assert!(
                store
                    .pending(&key(1))
                    .expect("intent cleared for replay")
                    .is_none()
            );
        }
    }
    #[test]
    #[ignore = "manual disk/cardinality/RSS experiment; emits observations without equating cache quota to process RSS"]
    fn fixed_cache_cardinality_growth_observations() {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("pk.redb");
        let store = PrimaryKeyStore::open(&path, config(), None).expect("store");
        let handle = segment(&store, "cold", false);
        let started = std::time::Instant::now();
        let mut first = 0;
        for cardinality in [1_000, 10_000, 100_000] {
            for row in first..cardinality {
                accept(&store, &key(i64::from(row)), record(handle, row));
            }
            store.flush().expect("checkpoint");
            let stats = store.cache_stats().expect("cache stats");
            assert!(stats.bytes <= config().cache_bytes);
            let rss = std::fs::read_to_string("/proc/self/status")
                .expect("Linux process metrics")
                .lines()
                .find(|line| line.starts_with("VmRSS:"))
                .expect("RSS field")
                .to_owned();
            eprintln!(
                "keys={cardinality} hot_bytes={} hot_limit={} redb_page_payload_bytes={} redb_page_payload_target={} disk_bytes={} elapsed_seconds={} {rss}",
                stats.bytes,
                stats.limit,
                stats.page_payload_bytes,
                stats.page_payload_target,
                std::fs::metadata(&path).expect("database metadata").len(),
                started.elapsed().as_secs_f64()
            );
            first = cardinality;
        }
    }
    #[test]
    fn cache_churn_keeps_cold_miss_probes_bounded() {
        let mut cache = HotCache::new(32 * 1024);
        for value in 0..10_000 {
            let identity = key(value);
            cache.insert(identity.as_bytes(), record(SegmentHandle(1), 0));
            if value % 2 == 0 {
                cache.remove(identity.as_bytes());
            }
            let missing = key(-value - 1);
            let (found, probes) =
                cache.find_with_probes(missing.as_bytes(), xxh64(missing.as_bytes(), 0));
            assert!(found.is_none());
            assert!(probes <= 4, "cold lookup must not scale with cache buckets");
            assert!(cache.bytes <= cache.limit);
        }
    }
}
