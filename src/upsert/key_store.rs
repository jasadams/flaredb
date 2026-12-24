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
//! `--upsert-key-memory` is one limit shared by all upsert tables; nothing is
//! reserved for a table that holds nothing. The pool is charged with what the
//! store holds ([`MemoryUse`]), through one consumer that grows and shrinks.
//! fjall's block cache has a fixed capacity ([`UpsertKeyBudget::cache`]); the
//! rest of the limit is for memtables. fjall's own database-wide write-buffer
//! cap is deprecated and never read, so before a write the store flushes early
//! when the live memtables' share is nearly used (`flush_if_near_limit`), and
//! holds writers while flushing is behind (`wait_for_room`).
//! The limit is not a hard cap. A write is checked before it is added, so an
//! active memtable can pass half the share by one batch before it is rotated,
//! and fjall keeps that flushed copy while the next active one fills the same
//! way: one table being written can hold the limit plus two batches. Writers
//! waiting for a slow flush add their own batches.
//! Pinned filter and index blocks are charged on top of the limit: flushing
//! cannot free them.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use fjall::{AbstractTree, Database, Keyspace, KeyspaceCreateOptions, PersistMode};
use lsm_tree::Memtable;

/// The floor of the default limit, before its 60% cap. An explicit
/// `--upsert-key-memory` may be smaller.
pub const MIN_BUDGET_BYTES: usize = 64 * 1024 * 1024;

/// Fraction of `--memory-limit` that is the default limit, as a divisor (10%).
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

/// A memtable's heap per byte of its accounted size: 136 B against the 112 B
/// per entry that `Memtable::size` counts (FLA-250).
const MEMTABLE_HEAP_NUMERATOR: u64 = 136;
const MEMTABLE_HEAP_DENOMINATOR: u64 = 112;

/// The smallest memtable flushed early at the first threshold (`StarRocks`
/// `l0_min_mem_usage`).
const MIN_EARLY_FLUSH_BYTES: u64 = 2 * 1024 * 1024;

/// How often a stalled writer looks again.
const STALL_POLL: Duration = Duration::from_millis(5);

/// The least time between two log lines about stalled writers.
const STALL_LOG_EVERY: Duration = Duration::from_secs(10);

/// Room for memtables the default limit leaves above the cache need.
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

/// The default `--upsert-key-memory`.
///
/// 10% of the memory limit, but at least the cache need plus 32 MiB of
/// memtables (and 64 MiB), and never more than 60% of the memory limit
/// (`StarRocks` `update_memory_limit_percent`).
#[must_use]
pub fn default_budget_bytes(memory_limit: usize, cpus: usize) -> usize {
    (memory_limit / DEFAULT_BUDGET_DIVISOR)
        .max(cache_need_bytes(cpus).saturating_add(DEFAULT_MEMTABLE_HEADROOM_BYTES))
        .max(MIN_BUDGET_BYTES)
        .min((memory_limit / 5).saturating_mul(3))
}

/// How the shared limit is divided between fjall's block cache and memtables.
/// Neither part is reserved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UpsertKeyBudget {
    /// The shared limit.
    pub total: usize,
    /// fjall's block cache capacity.
    pub cache: usize,
    /// What the cache needs to keep the largest filter block, for this CPU count.
    pub cache_need: usize,
    /// Cache shards (`next_power_of_two(CPUs x 4)`).
    pub shards: usize,
    /// The memtable share (`total - cache`).
    pub write_buffer: usize,
}

impl UpsertKeyBudget {
    /// Split `total` bytes for a machine with `cpus` CPUs.
    ///
    /// The cache and the memtables get half each (Flink's shared `RocksDB`
    /// `write-buffer-ratio` is 0.5). When the limit is at least the cache need
    /// plus 32 MiB the cache gets no less than its need.
    #[must_use]
    pub fn new(total: usize, cpus: usize) -> Self {
        let shards = (cpus.max(1) * SHARDS_PER_CPU).next_power_of_two();
        let cache_need = cache_need_bytes(cpus);
        let cache = if total >= cache_need.saturating_add(DEFAULT_MEMTABLE_HEADROOM_BYTES) {
            cache_need.max(total / 2)
        } else {
            total / 2
        };
        Self {
            total,
            cache,
            cache_need,
            shards,
            write_buffer: total - cache,
        }
    }

    /// Whether the cache is below what keeps the largest filter block.
    #[must_use]
    pub const fn below_cache_need(&self) -> bool {
        self.cache < self.cache_need
    }
}

/// The shared pool refused a startup rebuild's working memory. Startup treats
/// it as fatal.
#[derive(Debug)]
pub struct PoolRefusal(String);

impl std::fmt::Display for PoolRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for PoolRefusal {}

/// What the store holds in memory, in bytes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MemoryUse {
    /// Heap of every memtable still alive: active, waiting to flush, and flushed
    /// but still kept by fjall (see `flush_if_near_limit`).
    pub memtables: u64,
    /// Bytes in the block cache.
    pub cache: u64,
    /// Filter and index blocks fjall keeps pinned outside the cache.
    pub pinned: u64,
}

impl MemoryUse {
    /// What the pool is charged.
    #[must_use]
    pub const fn charged(&self) -> u64 {
        self.memtables + self.cache + self.pinned
    }
}

const fn memtable_heap(accounted: u64) -> u64 {
    accounted * MEMTABLE_HEAP_NUMERATOR / MEMTABLE_HEAP_DENOMINATOR
}

/// One live table's keyspace, with its pinned bytes as of one disk version.
struct Tracked {
    keyspace: Keyspace,
    /// The tree's version id the bytes were read at. Pinning is decided when a
    /// disk table is opened, and every flush, merge, move, drop or bulk load
    /// changes the id.
    version: Option<u64>,
    pinned: u64,
}

impl Tracked {
    /// Pinned filter and index bytes, re-read only when the disk tables changed
    /// (reading them walks every disk table).
    fn pinned_bytes(&mut self) -> u64 {
        // The id is read first: a change in between is read again next time.
        let version = self.keyspace.tree.current_version().id();
        if self.version != Some(version) {
            let tree = &self.keyspace.tree;
            self.pinned = (tree.pinned_filter_size() + tree.pinned_block_index_size()) as u64;
            self.version = Some(version);
        }
        self.pinned
    }
}

/// What the store tracks to measure and bound its memory.
struct Accounting {
    /// The live tables.
    tables: Vec<Tracked>,
    /// Every memtable seen that is still alive, by address. fjall's
    /// `write_buffer_size` drops a memtable once it is flushed, although fjall
    /// still keeps it (see `flush_if_near_limit`).
    memtables: HashMap<usize, Weak<Memtable>>,
    /// The pool's charge for the store. It only grows and shrinks; it is never
    /// refused.
    reservation: MemoryReservation,
    /// When stalled writers were last logged.
    stall_logged: Option<Instant>,
}

impl Accounting {
    /// Remember every table's active memtable, forget the freed ones, and
    /// return each table's active heap.
    fn observe(&mut self) -> Vec<u64> {
        let active = self
            .tables
            .iter()
            .map(|table| {
                let memtable = table.keyspace.tree.active_memtable();
                let weak = Arc::downgrade(&memtable);
                self.memtables.insert(weak.as_ptr() as usize, weak);
                memtable_heap(memtable.size())
            })
            .collect();
        self.memtables.retain(|_, weak| weak.strong_count() > 0);
        active
    }

    /// Heap of every memtable seen that is still alive.
    fn memtable_bytes(&self) -> u64 {
        memtable_heap(
            self.memtables
                .values()
                .filter_map(Weak::upgrade)
                .map(|memtable| memtable.size())
                .sum(),
        )
    }

    /// Whether a writer has to wait before adding to the memtables: together
    /// they are over their share, and a table has one still to be flushed. The
    /// second condition ends the wait once fjall's workers have caught up,
    /// although flushed copies it keeps may still be over the share.
    fn must_stall(&self, write_buffer: u64) -> bool {
        self.tables
            .iter()
            .any(|table| table.keyspace.tree.sealed_memtable_count() > 0)
            && self.memtable_bytes() > write_buffer
    }

    fn measure(&mut self, db: &Database) -> MemoryUse {
        self.observe();
        let pinned = self.tables.iter_mut().map(Tracked::pinned_bytes).sum();
        MemoryUse {
            memtables: self.memtable_bytes(),
            cache: db.cache_size(),
            pinned,
        }
    }

    /// Rotate the largest active memtables while the write share is nearly used.
    ///
    /// From half the share, one of at least 2 MiB is rotated. Half is stricter
    /// than `RocksDB`'s `WriteBufferManager::ShouldFlush`, which flushes at half
    /// only once total use is also at the full buffer size: fjall keeps the
    /// flushed copy until the next rotation of any upsert table (a rotation
    /// runs version maintenance on every keyspace, so idle tables' copies do
    /// not add up), and the other half is its room. The check runs before the
    /// write, so the copy and the active memtable can each be a batch larger
    /// than half. From
    /// 7/8 of the share (`ShouldFlush`'s `mutable_limit_`) the largest is rotated
    /// whatever its size, as `RocksDB` and Cassandra have no floor, so many small
    /// tables' active memtables cannot add up past 7/8 of the share and the
    /// batch being written.
    fn flush_if_near_limit(&mut self, write_buffer: u64) -> Result<()> {
        let active = self.observe();
        let mut total: u64 = active.iter().sum();
        let mut largest: Vec<(u64, usize)> = active.into_iter().zip(0..).collect();
        largest.sort_unstable_by(|a, b| b.cmp(a));
        for (bytes, table) in largest {
            let above_half = total >= write_buffer / 2 && bytes >= MIN_EARLY_FLUSH_BYTES;
            if bytes == 0 || !(above_half || total > write_buffer / 8 * 7) {
                break;
            }
            // fjall swaps in an empty memtable and a worker flushes this one;
            // writes go on.
            self.tables[table]
                .keyspace
                .rotate_memtable()
                .context("flush an upsert table's memtable early")?;
            total -= bytes;
        }
        Ok(())
    }
}

/// One process's key store.
pub struct UpsertKeyStore {
    db: Database,
    dir: PathBuf,
    budget: UpsertKeyBudget,
    pool: Arc<dyn MemoryPool>,
    accounting: Mutex<Accounting>,
    next_keyspace: AtomicU64,
    /// Nanoseconds writers have spent stalled, summed over writers.
    stalled_nanos: AtomicU64,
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
        MemoryLimit::Finite(limit) => format!("{limit} bytes"),
        _ => "no finite limit".to_owned(),
    }
}

impl UpsertKeyStore {
    /// Delete `dir` and open an empty store limited to `total_bytes`, charged
    /// to `pool` as it is used.
    ///
    /// # Errors
    /// The limit is zero, or the directory cannot be recreated.
    pub fn open(dir: &Path, total_bytes: usize, pool: &Arc<dyn MemoryPool>) -> Result<Arc<Self>> {
        if total_bytes == 0 {
            bail!("--upsert-key-memory must be greater than zero");
        }
        let budget = UpsertKeyBudget::new(total_bytes, available_cpus());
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
            limit_bytes = budget.total,
            cache_capacity_bytes = budget.cache,
            write_buffer_bytes = budget.write_buffer,
            "upsert key store opened ({} cache shards)",
            budget.shards
        );
        Ok(Arc::new(Self {
            db,
            dir: dir.to_path_buf(),
            budget,
            pool: Arc::clone(pool),
            accounting: Mutex::new(Accounting {
                tables: Vec::new(),
                memtables: HashMap::new(),
                reservation: MemoryConsumer::new("upsert-key-store").register(pool),
                stall_logged: None,
            }),
            next_keyspace: AtomicU64::new(0),
            stalled_nanos: AtomicU64::new(0),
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

    /// The shared pool the store is charged to.
    #[must_use]
    pub const fn pool(&self) -> &Arc<dyn MemoryPool> {
        &self.pool
    }

    /// A write batch on the store's database (buffered write-ahead log, no fsync).
    #[must_use]
    pub fn batch(&self) -> fjall::OwnedWriteBatch {
        self.db.batch()
    }

    /// Commit a write batch: flush early first if the write share is nearly
    /// used, wait while flushing is behind (`wait_for_room`), then charge the
    /// pool with what the store holds.
    ///
    /// # Errors
    /// fjall cannot flush or write, including after one of its workers failed,
    /// in which case nothing of the batch was written; or the store's
    /// accounting lock is poisoned, which can be found after the write.
    pub fn commit(&self, batch: fjall::OwnedWriteBatch) -> Result<()> {
        self.wait_for_room()?;
        batch.commit().context("commit an upsert key batch")?;
        self.charge()?;
        Ok(())
    }

    /// Flush early if the write share is nearly used, and wait while the
    /// memtables are over it with one still to be flushed (`RocksDB`
    /// `WriteBufferManager`'s `allow_stall`). fjall's workers drain those; if
    /// one fails or panics it poisons the database, which ends the wait with an
    /// error. The accounting lock is not held while waiting. Writers already
    /// past this check add their own batches on top, as can the flushed copies
    /// fjall keeps.
    fn wait_for_room(&self) -> Result<()> {
        let write_buffer = self.budget.write_buffer as u64;
        let mut stalled_since = None;
        loop {
            let mut accounting = self.accounting()?;
            accounting.flush_if_near_limit(write_buffer)?;
            if !accounting.must_stall(write_buffer) {
                break;
            }
            let held = accounting.memtable_bytes();
            let log = accounting
                .stall_logged
                .is_none_or(|at| at.elapsed() >= STALL_LOG_EVERY);
            if log {
                accounting.stall_logged = Some(Instant::now());
            }
            drop(accounting);
            if log {
                tracing::warn!(
                    memtable_bytes = held,
                    write_buffer_bytes = write_buffer,
                    "upsert writes are waiting for key memtables to flush; --upsert-key-memory \
                     is too small for the write rate, or the disk is slow"
                );
            }
            // Fails once a failed worker has poisoned the database: its
            // memtable will never be flushed.
            self.db
                .persist(PersistMode::Buffer)
                .context("upsert key memtables cannot be flushed")?;
            stalled_since.get_or_insert_with(Instant::now);
            std::thread::sleep(STALL_POLL);
        }
        if let Some(since) = stalled_since {
            let nanos = u64::try_from(since.elapsed().as_nanos()).unwrap_or(u64::MAX);
            self.stalled_nanos.fetch_add(nanos, Ordering::Relaxed);
        }
        Ok(())
    }

    /// How long writers have waited for memtables to flush, summed over writers.
    #[must_use]
    pub fn stalled(&self) -> Duration {
        Duration::from_nanos(self.stalled_nanos.load(Ordering::Relaxed))
    }

    /// Measure what the store holds and set the pool's charge to it.
    ///
    /// # Errors
    /// The store's lock is poisoned.
    pub fn charge(&self) -> Result<MemoryUse> {
        let mut accounting = self.accounting()?;
        let held = accounting.measure(&self.db);
        accounting
            .reservation
            .resize(usize::try_from(held.charged()).context("upsert key memory exceeds usize")?);
        drop(accounting);
        Ok(held)
    }

    /// What the pool is charged for the store, as of the last measurement.
    ///
    /// # Errors
    /// The store's lock is poisoned.
    pub fn charged_bytes(&self) -> Result<usize> {
        Ok(self.accounting()?.reservation.size())
    }

    fn accounting(&self) -> Result<MutexGuard<'_, Accounting>> {
        self.accounting
            .lock()
            .map_err(|e| anyhow!("upsert key store lock poisoned: {e}"))
    }

    /// fjall's own write-buffer counter (active and sealed memtables). It does
    /// not include a flushed memtable fjall still holds, and keeps what a
    /// deleted keyspace held.
    #[must_use]
    pub fn write_buffer_size(&self) -> u64 {
        self.db.write_buffer_size()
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

    /// Create an upsert table's keyspace. It costs what it holds; its memtable
    /// flushes at fjall's default size, or early near the shared limit.
    ///
    /// # Errors
    /// The keyspace cannot be created.
    pub fn open_table(&self) -> Result<TableKeys> {
        let name = format!("t{}", self.next_keyspace.fetch_add(1, Ordering::Relaxed));
        let keyspace = self
            .db
            .keyspace(&name, KeyspaceCreateOptions::default)
            .with_context(|| format!("create the upsert keyspace '{name}'"))?;
        self.accounting()?.tables.push(Tracked {
            keyspace: keyspace.clone(),
            version: None,
            pinned: 0,
        });
        self.charge()?;
        Ok(TableKeys { keyspace })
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

    /// Delete a table's keyspace. Its memtables stay charged until fjall frees
    /// them.
    ///
    /// # Errors
    /// The keyspace cannot be deleted.
    pub fn retire_table(&self, keys: TableKeys) -> Result<()> {
        let name = keys.keyspace.name().clone();
        // Seen once more, so the charge follows its memtables until they go.
        self.charge()?;
        self.db
            .delete_keyspace(keys.keyspace)
            .with_context(|| format!("delete the upsert keyspace '{name}'"))?;
        self.accounting()?
            .tables
            .retain(|table| *table.keyspace.name() != name);
        self.charge()?;
        Ok(())
    }
}

/// One table's keyspace.
pub struct TableKeys {
    keyspace: Keyspace,
}

impl std::fmt::Debug for TableKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TableKeys")
            .field("keyspace", self.keyspace.name())
            .finish()
    }
}

impl TableKeys {
    /// The keyspace.
    #[must_use]
    pub const fn keyspace(&self) -> &Keyspace {
        &self.keyspace
    }
}

// ---------------------------------------------------------------------------
// Key and value encoding.
// ---------------------------------------------------------------------------

const TAG_MUTABLE: u8 = 0;
const TAG_IMMUTABLE: u8 = 1;

/// A row of a sealed segment, at its position in the committed data file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedRow {
    pub segment_id: String,
    pub doc_id: u32,
}

/// Where a key's latest row lives, as stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoredLocation {
    /// A row of a mutable segment, named by the manager's process-local id.
    Mutable {
        segment: u64,
        doc_id: u32,
        /// The committed row of this key that the unsaved row replaces. The seal
        /// that commits a row of the key deletes it in the same commit. A newer
        /// unsaved row carries it forward.
        replaced: Option<CommittedRow>,
    },
    /// A row of a sealed segment.
    Immutable { segment_id: String, doc_id: u32 },
}

impl StoredLocation {
    /// The key's row that is committed and not yet deleted, if it has one.
    #[must_use]
    pub fn committed_row(self) -> Option<CommittedRow> {
        match self {
            Self::Mutable { replaced, .. } => replaced,
            Self::Immutable { segment_id, doc_id } => Some(CommittedRow { segment_id, doc_id }),
        }
    }

    /// `tag, doc_id (LE)`, then `segment id` for a sealed row, or `segment (LE)`
    /// and, when the row replaces a committed one, that row's `doc_id (LE),
    /// segment id`.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        match self {
            Self::Mutable {
                segment,
                doc_id,
                replaced,
            } => {
                let extra = replaced.as_ref().map_or(0, |row| 4 + row.segment_id.len());
                let mut out = Vec::with_capacity(13 + extra);
                out.push(TAG_MUTABLE);
                out.extend_from_slice(&doc_id.to_le_bytes());
                out.extend_from_slice(&segment.to_le_bytes());
                if let Some(row) = replaced {
                    out.extend_from_slice(&row.doc_id.to_le_bytes());
                    out.extend_from_slice(row.segment_id.as_bytes());
                }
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
                let (segment, rest) = rest
                    .split_first_chunk::<8>()
                    .context("truncated mutable upsert key value")?;
                let replaced = if rest.is_empty() {
                    None
                } else {
                    let (doc, id) = rest
                        .split_first_chunk::<4>()
                        .context("truncated replaced row in an upsert key value")?;
                    Some(CommittedRow {
                        segment_id: decode_segment_id(id)?,
                        doc_id: u32::from_le_bytes(*doc),
                    })
                };
                Ok(Self::Mutable {
                    segment: u64::from_le_bytes(*segment),
                    doc_id,
                    replaced,
                })
            }
            TAG_IMMUTABLE => Ok(Self::Immutable {
                segment_id: decode_segment_id(rest)?,
                doc_id,
            }),
            other => bail!("unknown upsert key value tag {other}"),
        }
    }
}

fn decode_segment_id(bytes: &[u8]) -> Result<String> {
    String::from_utf8(bytes.to_vec()).context("segment id in an upsert key value is not UTF-8")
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
                replaced: Some(CommittedRow {
                    segment_id: "events__p0__o9".to_owned(),
                    doc_id: 3,
                }),
                segment: 9,
                doc_id: 2,
            },
            StoredLocation::Mutable {
                replaced: None,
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
    fn the_limit_is_split_between_the_cache_and_the_write_share() {
        // 10 CPUs: 64 shards; the 3.88M-key table's 4.85 MB filter needs 80% of a shard.
        let need = cache_need_bytes(10);
        assert!((386_000_000..390_000_000).contains(&need), "{need}");

        // The 4 GiB default: the cache need, and the rest for memtables.
        let default = UpsertKeyBudget::new(default_budget_bytes(4 << 30, 10), 10);
        assert_eq!((default.shards, default.cache), (64, need));
        assert_eq!(default.cache + default.write_buffer, default.total);

        // A large limit is not mostly memtables.
        let large = UpsertKeyBudget::new(default_budget_bytes(24 << 30, 10), 10);
        assert_eq!(large.cache, large.total / 2);
        assert!(!large.below_cache_need());

        // Below the need: half each.
        let small = UpsertKeyBudget::new(default_budget_bytes(256 << 20, 10), 10);
        assert_eq!(small.cache, small.total / 2);
        assert!(small.below_cache_need());
    }

    #[test]
    fn the_default_is_ten_percent_or_the_cache_need_within_sixty_percent() {
        let floor = cache_need_bytes(10) + DEFAULT_MEMTABLE_HEADROOM_BYTES;
        assert_eq!(default_budget_bytes(1 << 30, 10), floor);
        assert_eq!(default_budget_bytes(10 << 30, 10), 1 << 30);
        assert_eq!(default_budget_bytes(1 << 30, 1), 107_374_182);
        assert_eq!(default_budget_bytes(200 << 20, 10), 120 << 20);
    }

    const MIB: u64 = 1024 * 1024;

    /// A store of `limit` bytes over a pool far larger than it.
    fn limited(limit: u64) -> (tempfile::TempDir, Arc<dyn MemoryPool>, Arc<UpsertKeyStore>) {
        let dir = tempfile::tempdir().unwrap();
        let pool: Arc<dyn MemoryPool> = Arc::new(
            datafusion::execution::memory_pool::GreedyMemoryPool::new(1 << 30),
        );
        let store = UpsertKeyStore::open(
            &dir.path().join("keys"),
            usize::try_from(limit).unwrap(),
            &pool,
        )
        .unwrap();
        (dir, pool, store)
    }

    fn write(store: &UpsertKeyStore, table: &TableKeys, keys: std::ops::Range<u64>) {
        let mut batch = store.batch();
        for key in keys {
            batch.insert(table.keyspace(), encode_key(key), key.to_le_bytes());
        }
        store.commit(batch).unwrap();
    }

    /// The memtable heap of one batch of `keys` writes, measured in an
    /// otherwise empty store.
    fn batch_heap(keys: u64) -> u64 {
        let (_dir, _pool, store) = limited(64 * MIB);
        let table = store.open_table().unwrap();
        write(&store, &table, 0..keys);
        store.charge().unwrap().memtables
    }

    /// Memtables and cache are inside the limit plus `over` bytes, fjall's own
    /// counter agrees, and the pool is charged exactly what is held. Pinned
    /// blocks are on top.
    ///
    /// `over` is two batches where one table is being written: the active
    /// memtable and the flushed copy fjall keeps can each pass half the share
    /// by a batch, as a write is checked before it is added. The tests that
    /// spread writes over many tables pass nothing.
    fn within(
        store: &UpsertKeyStore,
        pool: &Arc<dyn MemoryPool>,
        limit: u64,
        over: u64,
    ) -> MemoryUse {
        let bound = limit + over;
        let held = store.charge().unwrap();
        assert!(
            held.memtables + held.cache <= bound,
            "{held:?} over {bound}"
        );
        assert!(store.write_buffer_size() <= limit, "{held:?}");
        assert_eq!(pool.reserved() as u64, held.charged());
        held
    }

    fn assert_reads(table: &TableKeys, keys: std::ops::Range<u64>) {
        for key in keys {
            let value = table.keyspace().get(encode_key(key)).unwrap();
            assert_eq!(value.as_deref(), Some(&key.to_le_bytes()[..]), "key {key}");
        }
    }

    #[test]
    fn a_store_with_no_upsert_table_charges_nothing() {
        let (_dir, pool, store) = limited(64 * MIB);
        assert_eq!(store.charge().unwrap(), MemoryUse::default());
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn small_tables_cost_what_they_hold_beside_a_busy_one() {
        let limit = 64 * MIB;
        let (_dir, pool, store) = limited(limit);
        let over = 2 * batch_heap(5_000);
        let busy = store.open_table().unwrap();
        let small: Vec<TableKeys> = (0..100).map(|_| store.open_table().unwrap()).collect();
        assert!(
            within(&store, &pool, limit, over).charged() < MIB,
            "empty tables"
        );
        for table in &small {
            write(&store, table, 0..1_000);
        }
        // 100,000 keys of about 100 heap bytes each.
        let small_cost = within(&store, &pool, limit, over).charged();
        assert!((8 * MIB..14 * MIB).contains(&small_cost), "{small_cost}");
        for chunk in 0..100 {
            write(&store, &busy, chunk * 5_000..(chunk + 1) * 5_000);
            within(&store, &pool, limit, over);
        }
        assert!(busy.keyspace().table_count() > 0, "the busy table flushed");
        assert!(
            small
                .iter()
                .all(|table| table.keyspace().table_count() == 0),
            "buffers under 2 MiB are left alone while the busy one can be flushed"
        );
        assert_reads(&busy, 0..500_000);
        for table in &small {
            assert_reads(table, 0..1_000);
        }
    }

    #[test]
    fn several_busy_tables_flush_early_and_stay_within_the_limit() {
        let limit = 64 * MIB;
        let (_dir, pool, store) = limited(limit);
        let tables: Vec<TableKeys> = (0..4).map(|_| store.open_table().unwrap()).collect();
        for chunk in 0..60 {
            for table in &tables {
                write(&store, table, chunk * 5_000..(chunk + 1) * 5_000);
                within(&store, &pool, limit, 0);
            }
        }
        for table in &tables {
            assert!(table.keyspace().table_count() > 0, "flushed early");
            assert_reads(table, 0..300_000);
            within(&store, &pool, limit, 0);
        }
    }

    /// No buffer reaches the 2 MiB floor, together they are far over the
    /// write share: the 7/8 threshold flushes them anyway.
    #[test]
    fn many_tables_under_the_floor_stay_within_the_limit() {
        let limit = 16 * MIB;
        let (_dir, pool, store) = limited(limit);
        let tables: Vec<TableKeys> = (0..40).map(|_| store.open_table().unwrap()).collect();
        for chunk in 0..10 {
            for table in &tables {
                write(&store, table, chunk * 1_000..(chunk + 1) * 1_000);
                within(&store, &pool, limit, 0);
            }
        }
        assert!(
            tables
                .iter()
                .any(|table| table.keyspace().table_count() > 0),
            "something was flushed"
        );
        for table in &tables {
            assert_reads(table, 0..10_000);
        }
    }

    /// Tables filled one after another: fjall frees an idle table's flushed
    /// copy at the next rotation of any table, so the copies do not add up. The
    /// limit depends on that.
    #[test]
    fn tables_written_one_after_another_leave_no_flushed_copies_behind() {
        let limit = 8 * MIB;
        let (_dir, pool, store) = limited(limit);
        // Each table leaves a flushed copy of about 2 MiB: six would not fit.
        let tables: Vec<TableKeys> = (0..6).map(|_| store.open_table().unwrap()).collect();
        // An odd multiplier spreads the keys as hashing does, without repeats.
        let key = |n: u64| n.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        for table in &tables {
            let mut memtables = std::collections::HashSet::new();
            for chunk in 0..14 {
                let mut batch = store.batch();
                for n in chunk * 5_000..(chunk + 1) * 5_000 {
                    batch.insert(table.keyspace(), encode_key(key(n)), n.to_le_bytes());
                }
                store.commit(batch).unwrap();
                memtables.insert(table.keyspace().tree.active_memtable().id());
            }
            assert!(memtables.len() > 2, "flushed more than once");
            within(&store, &pool, limit, 0);
        }
    }

    /// Many writers at once while flushing is held back: the memtables waiting
    /// to flush hold the writers, so the store exceeds its limit by no more
    /// than the batches in flight.
    #[test]
    fn writers_at_once_stay_within_the_limit_and_their_batches_in_flight() {
        const WRITERS: u64 = 16;
        const KEYS: u64 = 2_000;
        let limit = 8 * MIB;
        let (_dir, _pool, store) = limited(limit);
        let tables: Vec<TableKeys> = (0..WRITERS).map(|_| store.open_table().unwrap()).collect();
        write(&store, &tables[0], 0..KEYS);
        let batch_heap = store.charge().unwrap().memtables;
        let keyspaces: Vec<Keyspace> = tables.iter().map(|t| t.keyspace().clone()).collect();
        let held = std::thread::scope(|scope| {
            let flush_locks: Vec<_> = keyspaces
                .iter()
                .map(|keyspace| keyspace.tree.get_flush_lock())
                .collect();
            for table in &tables {
                let store = &store;
                // Far more than the limit holds, if nothing made them wait.
                scope.spawn(move || {
                    for chunk in 1..7 {
                        write(store, table, chunk * KEYS..(chunk + 1) * KEYS);
                    }
                });
            }
            // Nothing is flushed, so what is held only grows until the writers
            // stop.
            std::thread::sleep(Duration::from_millis(1_500));
            let held = store.charge().unwrap();
            drop(flush_locks);
            held
        });
        let bound = limit + WRITERS * batch_heap;
        assert!(
            held.memtables + held.cache <= bound,
            "{held:?} over {bound}"
        );
        assert!(store.stalled() > Duration::ZERO);
        for table in &tables {
            assert_reads(table, KEYS..7 * KEYS);
        }
    }

    /// A writer of one table waiting on another table's memtable, which a held
    /// flush lock keeps from being flushed.
    struct Stalled {
        /// Dropping it releases the flush lock. Declared first: the store's
        /// close waits for the worker that lock holds up.
        unlock: std::sync::mpsc::Sender<()>,
        stuck: TableKeys,
        stuck_keyspace: Keyspace,
        outcome: std::sync::mpsc::Receiver<Result<()>>,
        store: Arc<UpsertKeyStore>,
        _dir: tempfile::TempDir,
    }

    fn batch_of(
        store: &UpsertKeyStore,
        table: &TableKeys,
        keys: std::ops::Range<u64>,
    ) -> fjall::OwnedWriteBatch {
        let mut batch = store.batch();
        for key in keys {
            batch.insert(table.keyspace(), encode_key(key), key.to_le_bytes());
        }
        batch
    }

    /// Set up the wait and check that it holds; `release` then ends it.
    fn stalled(release: impl FnOnce(Stalled)) {
        let (dir, _pool, store) = limited(8 * MIB);
        let stuck = store.open_table().unwrap();
        let waiting = store.open_table().unwrap();
        let stuck_keyspace = stuck.keyspace().clone();
        write(&store, &stuck, 0..25_000);
        let lock_owner = stuck_keyspace.clone();
        // Held on its own thread, so that `release` chooses when to let go.
        let (unlock, held) = std::sync::mpsc::channel::<()>();
        let (locked, is_locked) = std::sync::mpsc::channel();
        let holder = std::thread::spawn(move || {
            let _flush_lock = lock_owner.tree.get_flush_lock();
            locked.send(()).unwrap();
            let _ = held.recv();
        });
        is_locked.recv().unwrap();
        stuck_keyspace.rotate_memtable().unwrap();
        write(&store, &waiting, 0..20_000);
        let (finished, outcome) = std::sync::mpsc::channel();
        let writer = Arc::clone(&store);
        let writer_thread = std::thread::spawn(move || {
            let batch = batch_of(&writer, &waiting, 20_000..21_000);
            finished.send(writer.commit(batch)).unwrap();
        });
        assert!(
            outcome.recv_timeout(Duration::from_millis(300)).is_err(),
            "the writer waits for the memtable that cannot be flushed"
        );
        release(Stalled {
            unlock,
            stuck,
            stuck_keyspace,
            outcome,
            store,
            _dir: dir,
        });
        writer_thread.join().unwrap();
        holder.join().unwrap();
    }

    #[test]
    fn dropping_the_table_that_is_behind_ends_the_wait() {
        stalled(|stalled| {
            stalled.store.retire_table(stalled.stuck).unwrap();
            stalled
                .outcome
                .recv_timeout(Duration::from_secs(30))
                .expect("the writer goes on once the table is gone")
                .unwrap();
        });
    }

    /// A flush that fails stops fjall's worker, which poisons the database: the
    /// memtable will never be flushed, so the waiting commit fails.
    #[test]
    fn a_failed_flush_worker_ends_the_wait_with_an_error() {
        stalled(|stalled| {
            // A file where the table's disk tables go makes the flush fail.
            let tables = stalled.stuck_keyspace.path().join("tables");
            std::fs::remove_dir_all(&tables).unwrap();
            std::fs::write(&tables, b"").unwrap();
            drop(stalled.unlock);
            let error = stalled
                .outcome
                .recv_timeout(Duration::from_secs(30))
                .expect("the wait ends")
                .unwrap_err();
            assert!(
                format!("{error:#}").contains("cannot be flushed"),
                "{error:#}"
            );
            assert!(
                stalled.store.commit(stalled.store.batch()).is_err(),
                "and every later commit fails too"
            );
        });
    }

    #[test]
    fn a_dropped_table_stops_being_charged() {
        let (_dir, pool, store) = limited(64 * MIB);
        let dropped = store.open_table().unwrap();
        let kept = store.open_table().unwrap();
        write(&store, &dropped, 0..20_000);
        write(&store, &kept, 0..10);
        let before = store.charge().unwrap().charged();
        store.retire_table(dropped).unwrap();
        assert_eq!(store.keyspace_count(), 1);
        // fjall frees the memtable at once or at the next rotation of any table.
        kept.keyspace().rotate_memtable().unwrap();
        let after = store.charge().unwrap().charged();
        assert!(after < before / 10, "{before} -> {after}");
        assert_eq!(pool.reserved() as u64, after);
    }

    /// The charged pinned bytes follow the disk tables through a flush, a
    /// compaction and a bulk load.
    #[test]
    fn pinned_blocks_are_charged_as_the_disk_tables_change() {
        let (_dir, _pool, store) = limited(64 * MIB);
        let walk = |table: &TableKeys| {
            let tree = &table.keyspace().tree;
            (tree.pinned_filter_size() + tree.pinned_block_index_size()) as u64
        };
        let table = store.open_table().unwrap();
        write(&store, &table, 0..20_000);
        assert_eq!(store.charge().unwrap().pinned, 0);
        table.keyspace().rotate_memtable_and_wait().unwrap();
        let flushed = store.charge().unwrap().pinned;
        assert!(flushed > 0);
        assert_eq!(flushed, walk(&table));
        table.keyspace().major_compact().unwrap();
        let compacted = store.charge().unwrap().pinned;
        assert_ne!(compacted, flushed);
        assert_eq!(compacted, walk(&table));

        let loaded = store.open_table().unwrap();
        store.charge().unwrap();
        let mut ingestion = loaded.keyspace().start_ingestion().unwrap();
        for key in 0..20_000_u64 {
            ingestion.write(encode_key(key), key.to_le_bytes()).unwrap();
        }
        ingestion.finish().unwrap();
        loaded.keyspace().major_compact().unwrap();
        let both = store.charge().unwrap().pinned;
        assert_eq!(both, walk(&table) + walk(&loaded));
        assert!(both > compacted);
    }
}
