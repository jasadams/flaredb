//! The upsert primary-key map's store (FLA-251, open decision 4).
//!
//! One [fjall](https://docs.rs/fjall) database per process under the data
//! directory, one keyspace per upsert table. A key is the hashed primary key
//! (8 bytes, big-endian so the bulk load can write them in order); a value is
//! the key's latest `(segment, row)` location. Hot keys stay in fjall's memtable
//! and block cache within a fixed budget; the rest live on local disk and are
//! found through fjall's bloom filters.
//!
//! The store is a disposable cache. The write-ahead log is fjall's default
//! (buffered, no fsync), there is no recovery logic, and the directory is deleted
//! and rebuilt from Iceberg at every start. Reusing it across restarts would
//! need extra bookkeeping for the mutable rows Kafka replays, so it is out of
//! scope.
//!
//! # Memory
//!
//! `--upsert-key-memory` is reserved once from the shared pool when the store
//! opens, and split between fjall's block cache and its memtables
//! ([`UpsertKeyBudget`]). Nothing else in the store is accounted: fjall's
//! write-buffer cap is deprecated and never read, so only each keyspace's
//! `max_memtable_size` bounds memtables.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result, anyhow, bail};
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use fjall::{Database, Keyspace, KeyspaceCreateOptions};

/// Smallest `--upsert-key-memory`.
pub const MIN_BUDGET_BYTES: usize = 64 * 1024 * 1024;

/// Fraction of `--memory-limit` that is the default budget, as a divisor (10%).
const DEFAULT_BUDGET_DIVISOR: usize = 10;

/// fjall's target table size (`lsm-tree` leveled compaction): 64 MiB.
const TABLE_TARGET_BYTES: u64 = 64 * 1024 * 1024;

/// Smallest table bytes per key FLA-250 measured (17.31 B/key, bulk-ingested
/// 1M keys), in thousandths. The densest table holds the most keys and so has
/// the largest filter block.
const TABLE_MILLIBYTES_PER_KEY: u64 = 17_310;

/// Bloom filter bits per key (`lsm-tree` default).
const FILTER_BITS_PER_KEY: u64 = 10;

/// A block is admitted to the cache only up to 4/5 of one shard (`lsm-tree`
/// `.hot_allocation(0.8)`), so a shard must be 5/4 of the block.
const SHARD_FOR_BLOCK_NUMERATOR: u64 = 5;
const SHARD_FOR_BLOCK_DENOMINATOR: u64 = 4;

/// Cache shards per CPU (`quick_cache`: `CPUs x 4`, rounded up to a power of two).
const SHARDS_PER_CPU: usize = 4;

/// A memtable's heap is this many times its configured size once the flushed
/// memtable held until the next rotation is counted (2 x 136 B / 112 B, FLA-250).
const MEMTABLE_HEAP_NUMERATOR: u64 = 12;
const MEMTABLE_HEAP_DENOMINATOR: u64 = 5;

/// Room for memtables the default budget leaves above the cache need.
pub const DEFAULT_MEMTABLE_HEADROOM_BYTES: usize = 32 * 1024 * 1024;

/// CPUs this process sees (fjall's cache shard count follows it).
#[must_use]
pub fn available_cpus() -> usize {
    std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get)
}

/// What fjall's block cache needs to keep the largest filter block for `cpus`
/// CPUs: 80% of one of `next_power_of_two(CPUs x 4)` shards must hold it.
#[must_use]
pub fn cache_need_bytes(cpus: usize) -> usize {
    let shards = (cpus.max(1) * SHARDS_PER_CPU).next_power_of_two();
    let keys_in_table = TABLE_TARGET_BYTES * 1000 / TABLE_MILLIBYTES_PER_KEY;
    let filter_bytes = keys_in_table * FILTER_BITS_PER_KEY / 8;
    let shard_bytes = filter_bytes * SHARD_FOR_BLOCK_NUMERATOR / SHARD_FOR_BLOCK_DENOMINATOR;
    usize::try_from(shard_bytes * shards as u64).unwrap_or(usize::MAX)
}

/// The default `--upsert-key-memory`: 10% of the memory limit, but at least the
/// cache need plus 32 MiB of memtables (and 64 MiB).
///
/// `memory_limit` is zero when the process has no limit. A default the pool cannot cover is refused at
/// startup like an explicit value; there is no smaller fallback.
#[must_use]
pub fn default_budget_bytes(memory_limit: usize, cpus: usize) -> usize {
    (memory_limit / DEFAULT_BUDGET_DIVISOR)
        .max(cache_need_bytes(cpus).saturating_add(DEFAULT_MEMTABLE_HEADROOM_BYTES))
        .max(MIN_BUDGET_BYTES)
}

/// How the one reservation is divided between fjall's block cache and its
/// memtables, derived from FLA-250's measured causes; nothing is tuned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UpsertKeyBudget {
    /// The whole reservation.
    pub total: usize,
    /// fjall's block cache size.
    pub cache: usize,
    /// What the cache needs to keep the largest filter block, for this CPU count.
    pub cache_need: usize,
    /// Cache shards (`next_power_of_two(CPUs x 4)`).
    pub shards: usize,
    /// The memtable share (`total - cache`).
    pub memtable: usize,
    /// Every keyspace's `max_memtable_size`: one table's share divided by 2.4.
    pub max_memtable_size: u64,
}

impl UpsertKeyBudget {
    /// Split `total` bytes for a machine with `cpus` CPUs.
    ///
    /// When the budget is at least the cache need plus 32 MiB the cache gets its
    /// full need and memtables get the rest. Below that (an explicit flag only)
    /// the cache is capped at half the budget.
    #[must_use]
    pub fn new(total: usize, cpus: usize) -> Self {
        let shards = (cpus.max(1) * SHARDS_PER_CPU).next_power_of_two();
        let cache_need = cache_need_bytes(cpus);
        let cache = if total >= cache_need.saturating_add(DEFAULT_MEMTABLE_HEADROOM_BYTES) {
            cache_need
        } else {
            cache_need.min(total / 2)
        };
        let memtable = total - cache;
        let max_memtable_size =
            memtable as u64 * MEMTABLE_HEAP_DENOMINATOR / MEMTABLE_HEAP_NUMERATOR;
        Self {
            total,
            cache,
            cache_need,
            shards,
            memtable,
            max_memtable_size,
        }
    }

    /// The memory one table's memtables hold: `2.4 x max_memtable_size`.
    #[must_use]
    pub const fn table_memtable_bytes(&self) -> usize {
        (self.max_memtable_size * MEMTABLE_HEAP_NUMERATOR / MEMTABLE_HEAP_DENOMINATOR) as usize
    }

    /// Whether the cache is below what keeps the largest filter block.
    #[must_use]
    pub const fn below_cache_need(&self) -> bool {
        self.cache < self.cache_need
    }
}

/// The shared pool refused memory the key store needs after startup: a table's
/// memtable memory or a rebuild's working memory. Startup treats it as fatal.
#[derive(Debug)]
pub struct PoolRefusal(String);

impl std::fmt::Display for PoolRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for PoolRefusal {}

/// One process's key store.
pub struct UpsertKeyStore {
    db: Database,
    dir: PathBuf,
    budget: UpsertKeyBudget,
    pool: Arc<dyn MemoryPool>,
    /// The budget's memtable share covers the first table; later tables reserve
    /// their own. `true` while no table holds it.
    allowance_free: Mutex<bool>,
    /// Reservations of keyspaces whose deletion failed: they still hold memory.
    undeleted: Mutex<Vec<MemoryReservation>>,
    next_keyspace: AtomicU64,
    /// Held for the store's life; dropping it returns the budget to the pool.
    _reservation: MemoryReservation,
    /// The store directory's process lock, released after the database closes.
    _lock: std::fs::File,
    /// A temporary store's directory, removed after the database closes
    /// (fields drop in declaration order).
    temp: Option<tempfile::TempDir>,
}

impl std::fmt::Debug for UpsertKeyStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UpsertKeyStore")
            .field("dir", &self.dir)
            .field("budget", &self.budget)
            .field("temporary", &self.temp.is_some())
            .finish_non_exhaustive()
    }
}

fn pool_limit_text(pool: &Arc<dyn MemoryPool>) -> String {
    match pool.memory_limit() {
        MemoryLimit::Finite(limit) if limit != usize::MAX => format!("{limit} bytes"),
        _ => "no finite limit".to_owned(),
    }
}

impl UpsertKeyStore {
    /// Delete `dir`, reserve `total_bytes` from `pool` and open an empty store.
    ///
    /// # Errors
    /// The budget is zero, the pool cannot cover it (the message names the
    /// budget, the pool's limit and what is already reserved), or the directory
    /// cannot be recreated.
    pub fn open(dir: &Path, total_bytes: usize, pool: &Arc<dyn MemoryPool>) -> Result<Arc<Self>> {
        if total_bytes == 0 {
            bail!("--upsert-key-memory must be greater than zero");
        }
        let budget = UpsertKeyBudget::new(total_bytes, available_cpus());
        let reservation = MemoryConsumer::new("upsert-key-store").register(pool);
        reservation.try_grow(total_bytes).map_err(|_| {
            anyhow!(
                "cannot reserve --upsert-key-memory: {total_bytes} bytes wanted, the shared pool \
                 (--memory-limit) is {} and {} bytes are already reserved; raise --memory-limit or \
                 lower --upsert-key-memory",
                pool_limit_text(pool),
                pool.reserved()
            )
        })?;
        // One process owns the store directory: the lock is taken before the old
        // store is deleted, so a second process cannot delete a live one.
        let lock_path = dir.with_extension("lock");
        if let Some(parent) = lock_path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("create '{}'", parent.display()))?;
        }
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&lock_path)
            .with_context(|| format!("open the lock file '{}'", lock_path.display()))?;
        lock.try_lock().map_err(|error| {
            anyhow!(
                "another FlareDB process holds the upsert key store '{}' ({error})",
                dir.display()
            )
        })?;
        match std::fs::remove_dir_all(dir) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(error).with_context(|| {
                    format!("delete the old upsert key store '{}'", dir.display())
                });
            }
        }
        if budget.below_cache_need() {
            tracing::warn!(
                budget_bytes = budget.total,
                cache_bytes = budget.cache,
                cache_need_bytes = budget.cache_need,
                cache_shards = budget.shards,
                "--upsert-key-memory is below what the block cache needs to keep fjall's largest \
                 filter block (80% of one of {} shards); lookups of keys on disk re-read it and are \
                 much slower, results stay correct",
                budget.shards
            );
        }
        let db = Database::builder(dir)
            .cache_size(budget.cache as u64)
            .open()
            .with_context(|| format!("open the upsert key store '{}'", dir.display()))?;
        tracing::info!(
            budget_bytes = budget.total,
            cache_bytes = budget.cache,
            memtable_bytes = budget.memtable,
            max_memtable_size = budget.max_memtable_size,
            "upsert key store opened ({} cache shards)",
            budget.shards
        );
        Ok(Arc::new(Self {
            db,
            dir: dir.to_path_buf(),
            budget,
            pool: Arc::clone(pool),
            allowance_free: Mutex::new(true),
            undeleted: Mutex::new(Vec::new()),
            next_keyspace: AtomicU64::new(0),
            _reservation: reservation,
            _lock: lock,
            temp: None,
        }))
    }

    /// A store in a temporary directory with an unlimited pool, removed when the
    /// store is dropped. For tests and tools that have no data directory.
    ///
    /// # Errors
    /// The directory or the store cannot be created.
    pub fn open_temporary(total_bytes: usize) -> Result<Arc<Self>> {
        let temp = tempfile::Builder::new()
            .prefix("flaredb-upsert-keys-")
            .tempdir()
            .context("create a temporary upsert key store directory")?;
        let pool: Arc<dyn MemoryPool> =
            Arc::new(datafusion::execution::memory_pool::UnboundedMemoryPool::default());
        let mut store =
            Self::open(&temp.path().join("upsert-keys"), total_bytes, &pool).map(|store| {
                Arc::try_unwrap(store).map_err(|_| anyhow!("temporary key store is shared"))
            })??;
        store.temp = Some(temp);
        Ok(Arc::new(store))
    }

    /// The shared pool the store reserved from.
    #[must_use]
    pub const fn pool(&self) -> &Arc<dyn MemoryPool> {
        &self.pool
    }

    /// A write batch on the store's database (buffered write-ahead log, no fsync).
    #[must_use]
    pub fn batch(&self) -> fjall::OwnedWriteBatch {
        self.db.batch()
    }

    /// The budget split this store was opened with.
    #[must_use]
    pub const fn budget(&self) -> &UpsertKeyBudget {
        &self.budget
    }

    /// What fjall accounts for in memory right now: the write buffer (active and
    /// sealed memtables, by fjall's own counter) and the block cache's size.
    #[must_use]
    pub fn accounted_memory(&self) -> AccountedMemory {
        AccountedMemory {
            write_buffer: self.db.write_buffer_size(),
            cache: self.db.cache_size(),
        }
    }

    /// How many keyspaces (upsert tables) the database holds.
    #[must_use]
    pub fn keyspace_count(&self) -> usize {
        self.db.keyspace_count()
    }

    /// Bytes the store's keyspaces hold on disk, and the journal's.
    ///
    /// # Errors
    /// The journal's size cannot be read.
    pub fn disk_bytes(&self) -> Result<u64> {
        Ok(self.db.disk_space()?)
    }

    /// Create an upsert table's keyspace and reserve its memtable memory.
    ///
    /// The first table is covered by the budget's memtable share; each further
    /// table reserves its own `2.4 x max_memtable_size` from the pool.
    ///
    /// # Errors
    /// The pool refuses the reservation (the message names the numbers) or the
    /// keyspace cannot be created.
    pub fn open_table(&self) -> Result<TableKeys> {
        let need = self.budget.table_memtable_bytes();
        let reservation = MemoryConsumer::new("upsert-memtables").register(&self.pool);
        let holds_allowance = {
            let mut free = self
                .allowance_free
                .lock()
                .map_err(|e| anyhow!("upsert key store lock poisoned: {e}"))?;
            std::mem::replace(&mut *free, false)
        };
        if !holds_allowance && reservation.try_grow(need).is_err() {
            return Err(anyhow::Error::new(PoolRefusal(format!(
                "cannot reserve the memtable memory of another upsert table: {need} bytes wanted \
                 (2.4 x the {}-byte max memtable size), the shared pool (--memory-limit) is {} and \
                 {} bytes are already reserved",
                self.budget.max_memtable_size,
                pool_limit_text(&self.pool),
                self.pool.reserved()
            ))));
        }
        let name = format!("t{}", self.next_keyspace.fetch_add(1, Ordering::Relaxed));
        let max_memtable_size = self.budget.max_memtable_size;
        let keyspace = self
            .db
            .keyspace(&name, || {
                KeyspaceCreateOptions::default().max_memtable_size(max_memtable_size)
            })
            .map_err(|error| {
                self.return_allowance(holds_allowance);
                anyhow!("create the upsert keyspace '{name}': {error}")
            })?;
        Ok(TableKeys {
            keyspace,
            reservation,
            holds_allowance,
        })
    }

    fn return_allowance(&self, held: bool) {
        if held && let Ok(mut free) = self.allowance_free.lock() {
            *free = true;
        }
    }

    /// Reserve transient working memory from the shared pool, for a startup
    /// rebuild.
    ///
    /// # Errors
    /// The pool refuses; the message names `what`, the bytes wanted, the pool's
    /// limit and what is reserved.
    pub fn reserve_working_memory(&self, bytes: usize, what: &str) -> Result<MemoryReservation> {
        let reservation = MemoryConsumer::new("upsert-key-rebuild").register(&self.pool);
        reservation.try_grow(bytes).map_err(|_| {
            anyhow::Error::new(PoolRefusal(format!(
                "cannot reserve {bytes} bytes for {what}: the shared pool (--memory-limit) is {} \
                 and {} bytes are already reserved",
                pool_limit_text(&self.pool),
                self.pool.reserved()
            )))
        })?;
        Ok(reservation)
    }

    /// Delete a table's keyspace and give its memtable memory back.
    ///
    /// # Errors
    /// The keyspace cannot be deleted.
    pub fn retire_table(&self, keys: TableKeys) -> Result<()> {
        let TableKeys {
            keyspace,
            reservation,
            holds_allowance,
        } = keys;
        let name = keyspace.name().to_string();
        match self.db.delete_keyspace(keyspace) {
            Ok(()) => {
                reservation.free();
                self.return_allowance(holds_allowance);
                Ok(())
            }
            Err(error) => {
                // The keyspace and its memtables are still there: its memory
                // stays reserved (and its allowance taken) for the store's life.
                self.undeleted
                    .lock()
                    .map_err(|e| anyhow!("upsert key store lock poisoned: {e}"))?
                    .push(reservation);
                Err(anyhow!("delete the upsert keyspace '{name}': {error}"))
            }
        }
    }
}

/// What fjall counts as in use (see [`UpsertKeyStore::accounted_memory`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AccountedMemory {
    /// Active plus sealed memtables, by fjall's per-entry accounting.
    pub write_buffer: u64,
    /// Bytes in the block cache.
    pub cache: u64,
}

impl AccountedMemory {
    /// The two together.
    #[must_use]
    pub const fn total(&self) -> u64 {
        self.write_buffer + self.cache
    }
}

/// One table's keyspace and the memtable memory reserved for it.
pub struct TableKeys {
    keyspace: Keyspace,
    reservation: MemoryReservation,
    holds_allowance: bool,
}

impl std::fmt::Debug for TableKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TableKeys")
            .field("keyspace", self.keyspace.name())
            .field("reserved_bytes", &self.reservation.size())
            .field("holds_allowance", &self.holds_allowance)
            .finish()
    }
}

impl TableKeys {
    /// The keyspace.
    #[must_use]
    pub const fn keyspace(&self) -> &Keyspace {
        &self.keyspace
    }

    /// Whether this table's memtable memory is the budget's own share.
    #[must_use]
    pub const fn holds_allowance(&self) -> bool {
        self.holds_allowance
    }
}

// ---------------------------------------------------------------------------
// Key and value encoding.
// ---------------------------------------------------------------------------

const TAG_MUTABLE: u8 = 0;
const TAG_IMMUTABLE: u8 = 1;

/// Where a key's latest row lives, as stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoredLocation {
    /// A row of a mutable segment, named by the manager's process-local id.
    Mutable { segment: u64, doc_id: u32 },
    /// A row of a sealed segment.
    Immutable { segment_id: String, doc_id: u32 },
}

impl StoredLocation {
    /// `tag, doc_id (LE), segment`.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        match self {
            Self::Mutable { segment, doc_id } => {
                let mut out = Vec::with_capacity(13);
                out.push(TAG_MUTABLE);
                out.extend_from_slice(&doc_id.to_le_bytes());
                out.extend_from_slice(&segment.to_le_bytes());
                out
            }
            Self::Immutable { segment_id, doc_id } => {
                let mut out = Vec::with_capacity(5 + segment_id.len());
                out.push(TAG_IMMUTABLE);
                out.extend_from_slice(&doc_id.to_le_bytes());
                out.extend_from_slice(segment_id.as_bytes());
                out
            }
        }
    }

    /// Decode a stored value.
    ///
    /// # Errors
    /// The bytes are not a value this module wrote.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let (&tag, rest) = bytes.split_first().context("empty upsert key value")?;
        let (doc, rest) = rest
            .split_first_chunk::<4>()
            .context("truncated upsert key value")?;
        let doc_id = u32::from_le_bytes(*doc);
        match tag {
            TAG_MUTABLE => {
                let segment = u64::from_le_bytes(
                    *rest
                        .first_chunk::<8>()
                        .context("truncated mutable upsert key value")?,
                );
                Ok(Self::Mutable { segment, doc_id })
            }
            TAG_IMMUTABLE => Ok(Self::Immutable {
                segment_id: String::from_utf8(rest.to_vec())
                    .context("segment id in an upsert key value is not UTF-8")?,
                doc_id,
            }),
            other => bail!("unknown upsert key value tag {other}"),
        }
    }
}

/// The stored form of a primary-key hash.
#[must_use]
pub const fn encode_key(hash: u64) -> [u8; 8] {
    hash.to_be_bytes()
}

/// A primary-key hash from its stored form.
///
/// # Errors
/// The key is not 8 bytes.
pub fn decode_key(bytes: &[u8]) -> Result<u64> {
    Ok(u64::from_be_bytes(bytes.try_into().map_err(|_| {
        anyhow!("upsert key is {} bytes, not 8", bytes.len())
    })?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn location_round_trips() {
        for location in [
            StoredLocation::Mutable {
                segment: 7,
                doc_id: 9,
            },
            StoredLocation::Immutable {
                segment_id: "orders__p0__o1234".to_owned(),
                doc_id: u32::MAX,
            },
        ] {
            assert_eq!(
                StoredLocation::decode(&location.encode()).unwrap(),
                location
            );
        }
        assert!(StoredLocation::decode(&[]).is_err());
        assert!(StoredLocation::decode(&[9, 0, 0, 0, 0]).is_err());
    }

    #[test]
    fn budget_arithmetic_follows_the_named_causes() {
        // 10 CPUs: 64 shards; the 3.88M-key table's 4.85 MB filter needs 80% of a shard.
        let budget = UpsertKeyBudget::new(1 << 30, 10);
        assert_eq!(budget.shards, 64);
        assert!(
            (386_000_000..390_000_000).contains(&budget.cache_need),
            "{}",
            budget.cache_need
        );
        assert_eq!(budget.cache, budget.cache_need);
        assert_eq!(budget.cache + budget.memtable, budget.total);
        assert!(!budget.below_cache_need());

        // The default at 10 CPUs: the full need and 32 MiB of memtables.
        let default = UpsertKeyBudget::new(default_budget_bytes(0, 10), 10);
        assert_eq!(default.cache, default.cache_need);
        assert_eq!(default.memtable, DEFAULT_MEMTABLE_HEADROOM_BYTES);
        assert!((415_000_000..425_000_000).contains(&default.total));
        assert_eq!(default.max_memtable_size, default.memtable as u64 * 5 / 12);

        // Just under need + 32 MiB (explicit flag): half and half.
        let under =
            UpsertKeyBudget::new(budget.cache_need + DEFAULT_MEMTABLE_HEADROOM_BYTES - 1, 10);
        assert_eq!(under.cache, under.total / 2);
        assert!(under.below_cache_need());

        // 64 MiB cannot hold it: the cache is capped at half the budget.
        let small = UpsertKeyBudget::new(MIN_BUDGET_BYTES, 10);
        assert_eq!(small.cache, MIN_BUDGET_BYTES / 2);
        assert!(small.below_cache_need());
        assert!(small.table_memtable_bytes() <= small.memtable);

        // 2 CPUs: 8 shards, an eighth of the need.
        let two = UpsertKeyBudget::new(1 << 30, 2);
        assert_eq!(two.shards, 8);
        assert!(two.cache_need < budget.cache_need / 7);
        let two_default = UpsertKeyBudget::new(default_budget_bytes(0, 2), 2);
        assert!((75_000_000..90_000_000).contains(&two_default.total));
        assert_eq!(two_default.cache, two_default.cache_need);
        assert_eq!(two_default.memtable, DEFAULT_MEMTABLE_HEADROOM_BYTES);
    }

    /// The first table is covered by the budget; the next one reserves its own
    /// memtable memory, is refused when the pool cannot cover it, and gives it
    /// back when it goes.
    #[test]
    fn a_second_table_reserves_its_own_memtables_and_can_be_refused() {
        let budget = 4 << 20;
        let need = UpsertKeyBudget::new(budget, 1).table_memtable_bytes();
        let pool: Arc<dyn MemoryPool> = Arc::new(
            datafusion::execution::memory_pool::GreedyMemoryPool::new(budget + need - 1),
        );
        let dir = tempfile::tempdir().unwrap();
        let store = UpsertKeyStore::open(&dir.path().join("keys"), budget, &pool).unwrap();
        assert_eq!(pool.reserved(), budget);
        let first = store.open_table().unwrap();
        assert!(first.holds_allowance());
        assert_eq!(
            pool.reserved(),
            budget,
            "the first table is inside the budget"
        );
        let error = store.open_table().expect_err("one byte short");
        assert!(error.downcast_ref::<PoolRefusal>().is_some());
        let message = format!("{error:#}");
        assert!(message.contains(&need.to_string()) && message.contains("--memory-limit"));
        assert_eq!(
            store.keyspace_count(),
            1,
            "a refused table creates no keyspace"
        );
        store.retire_table(first).unwrap();
        assert_eq!(store.keyspace_count(), 0);
        let again = store.open_table().unwrap();
        assert!(again.holds_allowance(), "the allowance is back");
    }

    #[test]
    fn default_budget_is_ten_percent_or_the_cache_need_plus_headroom() {
        let floor = cache_need_bytes(10) + DEFAULT_MEMTABLE_HEADROOM_BYTES;
        assert_eq!(default_budget_bytes(0, 10), floor);
        assert_eq!(default_budget_bytes(100 << 20, 10), floor);
        assert_eq!(default_budget_bytes(10 << 30, 10), 1 << 30);
        assert_eq!(default_budget_bytes(0, 1), MIN_BUDGET_BYTES);
    }

    /// The default is refused, naming the numbers, when the pool cannot cover it.
    #[test]
    fn a_default_the_pool_cannot_cover_is_refused() {
        let default = default_budget_bytes(200 << 20, 10);
        let pool: Arc<dyn MemoryPool> = Arc::new(
            datafusion::execution::memory_pool::GreedyMemoryPool::new(200 << 20),
        );
        let dir = tempfile::tempdir().unwrap();
        let error = UpsertKeyStore::open(&dir.path().join("keys"), default, &pool)
            .expect_err("the default exceeds a 200 MiB pool");
        let message = format!("{error:#}");
        assert!(
            message.contains(&default.to_string()) && message.contains("--memory-limit"),
            "{message}"
        );
    }
}
