use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use anyhow::{Context, Result, anyhow, bail};
use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::record_batch::RecordBatch;
use fjall::Keyspace;
use roaring::RoaringBitmap;
use xxhash_rust::xxh64::xxh64;

use super::key_store::{StoredLocation, TableKeys, UpsertKeyStore, decode_key, encode_key};
use crate::ingestion::mutable_segment::MutableSegment;

const COLUMN_SEPARATOR: u8 = 0xFF;
const NULL_MARKER: u8 = 0x00;

/// Entries written to fjall in one write batch when a whole segment or an
/// eviction is applied: about a record batch, so the active memtable overshoots
/// its size check by at most one small batch (a batch is checked for rotation only
/// after it lands).
const WRITE_CHUNK: usize = 1_000;

/// Identifies which segment holds a record.
#[derive(Debug, Clone)]
pub enum SegmentRef {
    Mutable(Arc<MutableSegment>),
    Immutable { segment_id: String },
}

/// Pinpoints a record's location: which segment and which row.
#[derive(Debug, Clone)]
pub struct RecordLocation {
    pub segment_ref: SegmentRef,
    pub doc_id: u32,
}

/// One sealed segment's index entries, built before catalog membership and
/// applied after it.
#[derive(Debug)]
pub struct StagedSegment {
    segment_id: String,
    /// The last row of each key in the file wins.
    winners: HashMap<u64, u32>,
}

impl StagedSegment {
    /// Drop keys whose newest row is not in this file; returns the file positions
    /// of their rows here, which are born invalid.
    pub fn exclude_keys(&mut self, hashes: &[u64]) -> RoaringBitmap {
        hashes
            .iter()
            .filter_map(|hash| self.winners.remove(hash))
            .collect()
    }
}

/// Per-table primary key index for upsert deduplication.
///
/// Maps each hashed primary key to its current location across all segments
/// (mutable and immutable) of the table, in a fjall keyspace
/// ([`UpsertKeyStore`]). Only the mutable segments' `Arc`s stay in memory, one
/// per live segment, because a stored location names a mutable segment by a
/// process-local id.
#[derive(Debug)]
pub struct PartitionUpsertManager {
    primary_key_columns: Vec<String>,
    store: Arc<UpsertKeyStore>,
    /// `None` once the table is dropped.
    keys: Option<TableKeys>,
    mutables: Vec<(u64, Arc<MutableSegment>)>,
    next_mutable: u64,
    /// Distinct keys in the keyspace, kept exact by every write.
    entries: u64,
}

impl Drop for PartitionUpsertManager {
    /// A manager that goes away without a DROP (a failed rebuild, a refused
    /// start) gives its keyspace and its memtable reservation back.
    fn drop(&mut self) {
        if let Err(error) = self.retire() {
            tracing::warn!("upsert key index cleanup failed: {error:#}");
        }
    }
}

impl PartitionUpsertManager {
    /// An empty index with its own keyspace.
    ///
    /// # Errors
    /// The keyspace cannot be created.
    pub fn new(store: &Arc<UpsertKeyStore>, primary_key_columns: Vec<String>) -> Result<Self> {
        Ok(Self {
            primary_key_columns,
            store: Arc::clone(store),
            keys: Some(store.open_table()?),
            mutables: Vec::new(),
            next_mutable: 0,
            entries: 0,
        })
    }

    /// An empty index in its own temporary store (64 MiB, unlimited pool), for
    /// tests and tools that have no data directory.
    ///
    /// # Errors
    /// The temporary store cannot be created.
    pub fn new_in_temporary_store(primary_key_columns: Vec<String>) -> Result<Self> {
        Self::new(
            &UpsertKeyStore::open_temporary(super::key_store::MIN_BUDGET_BYTES)?,
            primary_key_columns,
        )
    }

    fn keyspace(&self) -> Result<&Keyspace> {
        self.keys
            .as_ref()
            .map(TableKeys::keyspace)
            .context("the upsert table's key index was dropped")
    }

    /// The keyspace's handle, for tests and DROP checks.
    #[must_use]
    pub const fn table_keys(&self) -> Option<&TableKeys> {
        self.keys.as_ref()
    }

    /// The store this index lives in.
    #[must_use]
    pub const fn store(&self) -> &Arc<UpsertKeyStore> {
        &self.store
    }

    /// Delete the table's keyspace. The manager is unusable afterwards.
    ///
    /// # Errors
    /// The keyspace cannot be deleted.
    pub fn retire(&mut self) -> Result<()> {
        self.mutables.clear();
        self.entries = 0;
        match self.keys.take() {
            Some(keys) => self.store.retire_table(keys),
            None => Ok(()),
        }
    }

    /// The process-local id a stored location uses for a mutable segment.
    pub(crate) fn mutable_id(&mut self, segment: &Arc<MutableSegment>) -> u64 {
        if let Some((id, _)) = self
            .mutables
            .iter()
            .find(|(_, candidate)| Arc::ptr_eq(candidate, segment))
        {
            return *id;
        }
        let id = self.next_mutable;
        self.next_mutable += 1;
        self.mutables.push((id, Arc::clone(segment)));
        id
    }

    /// Stop tracking a mutable segment that is sealed: every entry that named it
    /// was overwritten by the sealed segment's entries. A stop uses
    /// [`Self::discard_mutables`], which also removes the entries.
    pub fn forget_mutable(&mut self, segment: &Arc<MutableSegment>) {
        self.mutables
            .retain(|(_, candidate)| !Arc::ptr_eq(candidate, segment));
    }

    /// The stored form of a location.
    #[cfg(test)]
    pub(crate) fn stored(&mut self, segment_ref: &SegmentRef, doc_id: u32) -> StoredLocation {
        match segment_ref {
            SegmentRef::Mutable(segment) => StoredLocation::Mutable {
                segment: self.mutable_id(segment),
                doc_id,
            },
            SegmentRef::Immutable { segment_id } => StoredLocation::Immutable {
                segment_id: segment_id.clone(),
                doc_id,
            },
        }
    }

    /// A stored location as a record location. `None` for a location in a
    /// mutable segment that was retired (a stop discarded its rows): the row no
    /// longer exists, so the entry is stale and the key is replaced like any other.
    pub(crate) fn resolve(&self, stored: StoredLocation) -> Option<RecordLocation> {
        match stored {
            StoredLocation::Immutable { segment_id, doc_id } => Some(RecordLocation {
                segment_ref: SegmentRef::Immutable { segment_id },
                doc_id,
            }),
            StoredLocation::Mutable { segment, doc_id } => self
                .mutables
                .iter()
                .find(|(id, _)| *id == segment)
                .map(|(_, mutable)| RecordLocation {
                    segment_ref: SegmentRef::Mutable(Arc::clone(mutable)),
                    doc_id,
                }),
        }
    }

    /// The stored location of a key.
    ///
    /// # Errors
    /// fjall cannot read, or the stored value is corrupt.
    pub(crate) fn lookup_stored(&self, pk_hash: u64) -> Result<Option<StoredLocation>> {
        self.keyspace()?
            .get(encode_key(pk_hash))
            .context("read the upsert key index")?
            .map(|value| StoredLocation::decode(&value))
            .transpose()
    }

    /// Write locations in one atomic batch. `added` is how many of the keys
    /// were absent before.
    ///
    /// # Errors
    /// fjall cannot write.
    pub(crate) fn write_stored(
        &mut self,
        writes: impl IntoIterator<Item = (u64, StoredLocation)>,
        added: u64,
    ) -> Result<()> {
        let keyspace = self.keyspace()?.clone();
        let mut batch = self.store.batch();
        for (hash, location) in writes {
            batch.insert(&keyspace, encode_key(hash), location.encode());
        }
        self.store
            .commit(batch)
            .context("write the upsert key index")?;
        self.entries += added;
        Ok(())
    }

    /// Put each key back as it was: its prior location, or removed.
    ///
    /// # Errors
    /// fjall cannot write.
    pub(crate) fn restore_stored(
        &mut self,
        undo: Vec<(u64, Option<StoredLocation>)>,
        added: u64,
    ) -> Result<()> {
        let keyspace = self.keyspace()?.clone();
        let mut batch = self.store.batch();
        for (hash, previous) in undo {
            match previous {
                Some(location) => batch.insert(&keyspace, encode_key(hash), location.encode()),
                None => batch.remove(&keyspace, encode_key(hash)),
            }
        }
        self.store
            .commit(batch)
            .context("restore the upsert key index")?;
        self.entries -= added;
        Ok(())
    }

    /// Insert or replace a record in the PK index.
    ///
    /// Returns the old `RecordLocation` if the PK already existed (caller must
    /// invalidate that row), or `None` if this is a new PK.
    ///
    /// # Errors
    /// fjall cannot read or write.
    #[cfg(test)]
    pub(crate) fn add_record(
        &mut self,
        pk_hash: u64,
        segment_ref: SegmentRef,
        doc_id: u32,
    ) -> Result<Option<RecordLocation>> {
        let previous = self.lookup_stored(pk_hash)?;
        let stored = self.stored(&segment_ref, doc_id);
        self.write_stored([(pk_hash, stored)], u64::from(previous.is_none()))?;
        Ok(previous.and_then(|previous| self.resolve(previous)))
    }

    /// Hash the primary key columns for a specific row in a batch.
    ///
    /// Concatenates each PK column's value with a 0xFF separator byte,
    /// then hashes the result with xxhash64.
    pub fn hash_primary_key(&self, batch: &RecordBatch, row: usize) -> Result<u64> {
        hash_primary_key(&self.primary_key_columns, batch, row)
    }

    /// The number of distinct keys.
    pub fn len(&self) -> usize {
        usize::try_from(self.entries).unwrap_or(usize::MAX)
    }

    /// Whether the PK index is empty.
    pub const fn is_empty(&self) -> bool {
        self.entries == 0
    }

    /// Apply the table's `max_entries` cap, if it has one, and log what it evicted.
    ///
    /// # Errors
    /// fjall cannot read or write.
    pub fn enforce_max_entries(
        &mut self,
        max_entries: Option<usize>,
        table_name: &str,
    ) -> Result<()> {
        if let Some(max_entries) = max_entries {
            let evicted = self.evict_if_over_cap(max_entries, table_name)?;
            if evicted > 0 {
                tracing::info!(
                    table = table_name,
                    evicted,
                    remaining = self.len(),
                    max_entries,
                    "evicted PK index entries for oldest segments",
                );
            }
        }
        Ok(())
    }

    /// Evict PK index entries for the oldest segments when the index exceeds
    /// `max_entries`.
    ///
    /// Segments are sorted lexicographically by ID — this works for both the
    /// deterministic `{table}__p{partition}__o{offset}` format (higher offsets
    /// are newer) and legacy ULID-based IDs (ULIDs are time-ordered). Starting
    /// from the oldest segment, all entries for that segment are removed until
    /// the index is at or below the cap. The keyspace is scanned only when the
    /// index is over the cap.
    ///
    /// Returns the total number of entries evicted. Mutable segment entries are
    /// never evicted (they represent in-flight data not yet flushed).
    ///
    /// # Errors
    /// fjall cannot read or write.
    pub fn evict_if_over_cap(&mut self, max_entries: usize, table_name: &str) -> Result<usize> {
        if self.len() <= max_entries {
            return Ok(0);
        }
        // Pass 1 counts each immutable segment's keys (a small map).
        let keyspace = self.keyspace()?.clone();
        let mut per_segment: BTreeMap<String, usize> = BTreeMap::new();
        for guard in keyspace.iter() {
            let value = guard.value().context("scan the upsert key index")?;
            if let StoredLocation::Immutable { segment_id, .. } = StoredLocation::decode(&value)? {
                *per_segment.entry(segment_id).or_default() += 1;
            }
        }
        // The oldest segments, until the index is back under the cap.
        let mut remaining = self.len();
        let mut evict = BTreeSet::new();
        for (segment_id, keys) in per_segment {
            if remaining <= max_entries {
                break;
            }
            remaining = remaining.saturating_sub(keys);
            evict.insert(segment_id);
        }
        // Pass 2 removes them all in one scan.
        let total_evicted = self.remove_entries_of(&evict)?;
        tracing::info!(
            table = table_name,
            segments = evict.len(),
            entries_removed = total_evicted,
            remaining = self.len(),
            "evicted PK index entries for old segments",
        );
        if total_evicted > 0 {
            metrics::counter!(
                "flaredb_pk_index_evictions_total",
                "table" => table_name.to_owned()
            )
            .increment(total_evicted as u64);
        }
        Ok(total_evicted)
    }

    /// Remove every key whose location is in one of `segment_ids`, in one scan;
    /// returns how many.
    fn remove_entries_of(&mut self, segment_ids: &BTreeSet<String>) -> Result<usize> {
        if segment_ids.is_empty() {
            return Ok(0);
        }
        self.remove_entries_where(|location| {
            matches!(
                location,
                StoredLocation::Immutable { segment_id, .. } if segment_ids.contains(segment_id)
            )
        })
    }

    /// A stop discards these mutable segments' unsealed rows: remove the keys
    /// whose latest row was in one (one scan; a stop is rare) and stop tracking
    /// the segments, so neither their buffers nor stale entries stay. Returns how
    /// many keys were removed.
    ///
    /// # Errors
    /// fjall cannot read or write.
    pub fn discard_mutables(&mut self, segments: &[Arc<MutableSegment>]) -> Result<usize> {
        let ids: Vec<u64> = self
            .mutables
            .iter()
            .filter(|(_, tracked)| segments.iter().any(|segment| Arc::ptr_eq(segment, tracked)))
            .map(|(id, _)| *id)
            .collect();
        let removed = if ids.is_empty() {
            0
        } else {
            self.remove_entries_where(|location| {
                matches!(location, StoredLocation::Mutable { segment, .. } if ids.contains(segment))
            })?
        };
        for segment in segments {
            self.forget_mutable(segment);
        }
        Ok(removed)
    }

    /// Remove every key whose location satisfies `matches`, in one scan, in write
    /// batches; the key count follows each committed batch.
    fn remove_entries_where(&mut self, matches: impl Fn(&StoredLocation) -> bool) -> Result<usize> {
        let keyspace = self.keyspace()?.clone();
        let mut removed = 0_usize;
        let mut pending: Vec<[u8; 8]> = Vec::new();
        let store = Arc::clone(&self.store);
        let entries = &mut self.entries;
        let mut flush = |pending: &mut Vec<[u8; 8]>| -> Result<()> {
            let mut batch = store.batch();
            let count = pending.len() as u64;
            for key in pending.drain(..) {
                batch.remove(&keyspace, key);
            }
            store
                .commit(batch)
                .context("remove from the upsert key index")?;
            *entries -= count;
            Ok(())
        };
        for guard in keyspace.iter() {
            let (key, value) = guard.into_inner().context("scan the upsert key index")?;
            if matches(&StoredLocation::decode(&value)?) {
                pending.push(encode_key(decode_key(&key)?));
                removed += 1;
                if pending.len() >= WRITE_CHUNK {
                    flush(&mut pending)?;
                }
            }
        }
        flush(&mut pending)?;
        Ok(removed)
    }

    /// Look up the record location for a given PK hash.
    ///
    /// Returns `None` if the key is not in the index.
    ///
    /// # Errors
    /// fjall cannot read.
    pub fn lookup(&self, pk_hash: u64) -> Result<Option<RecordLocation>> {
        Ok(self
            .lookup_stored(pk_hash)?
            .and_then(|stored| self.resolve(stored)))
    }

    /// Convenience wrapper around [`hash_pk_bytes`] for callers that have a
    /// manager instance.
    pub fn hash_pk_values(&self, values: &[&[u8]]) -> u64 {
        hash_pk_bytes(values)
    }

    /// Get the primary key column names.
    pub fn primary_key_columns(&self) -> &[String] {
        &self.primary_key_columns
    }

    /// Index a single segment's (PK-projected) record batches into the PK index.
    ///
    /// Doc IDs are assigned by row position in file order across the batches;
    /// rows whose bit is cleared in `bitmap` (superseded by later upserts) are
    /// skipped. Newer segments must be indexed after older ones so their entries
    /// win (last-writer-wins).
    ///
    /// # Errors
    /// A primary key column is missing, a row cannot be hashed, or fjall fails.
    pub fn index_segment_batches(
        &mut self,
        segment_id: &str,
        batches: &[RecordBatch],
        bitmap: Option<&RoaringBitmap>,
    ) -> Result<()> {
        let staged = self.stage_segment_index(segment_id, batches, bitmap)?;
        let mut added = 0_u64;
        for hash in staged.winners.keys() {
            added += u64::from(self.lookup_stored(*hash)?.is_none());
        }
        self.write_staged(&staged, added)
    }

    /// Re-index one immutable segment from its rows.
    ///
    /// # Errors
    /// A primary key column is missing, a row cannot be hashed, or fjall fails.
    pub fn rebuild_segment_index_from_batches(
        &mut self,
        segment_id: &str,
        batches: &[RecordBatch],
        bitmap: Option<&RoaringBitmap>,
    ) -> Result<()> {
        self.remove_entries_of(&BTreeSet::from([segment_id.to_owned()]))?;
        self.index_segment_batches(segment_id, batches, bitmap)
    }

    /// Build one immutable segment's index entries without changing the live
    /// index.
    ///
    /// A seal stages the entries before catalog membership, then applies them
    /// after membership succeeds, so a failed publication cannot leave the key
    /// index pointing at a segment the catalog does not contain. Doc ids are
    /// assigned by row position in file order across the batches; rows whose
    /// bit is cleared in `bitmap` are skipped.
    ///
    /// # Errors
    /// A primary key column is missing or a row cannot be hashed.
    pub fn stage_segment_index(
        &self,
        segment_id: &str,
        batches: &[RecordBatch],
        bitmap: Option<&RoaringBitmap>,
    ) -> Result<StagedSegment> {
        let mut global_row: u32 = 0;
        let mut winners = HashMap::new();
        for batch in batches {
            let num_rows = batch.num_rows();
            for row_offset in 0..num_rows {
                let doc_id = global_row
                    .checked_add(
                        u32::try_from(row_offset).context("row offset overflow in rebuild")?,
                    )
                    .context("doc_id overflow in rebuild")?;
                if let Some(bm) = bitmap
                    && !bm.contains(doc_id)
                {
                    continue;
                }
                let pk_hash = self.hash_primary_key(batch, row_offset).with_context(|| {
                    format!("failed to hash PK for row {doc_id} in segment '{segment_id}'")
                })?;
                // Newer rows of the same key overwrite older ones.
                winners.insert(pk_hash, doc_id);
            }
            global_row = global_row
                .checked_add(
                    u32::try_from(num_rows).context("batch row count overflow in rebuild")?,
                )
                .context("global row offset overflow in rebuild")?;
        }
        Ok(StagedSegment {
            segment_id: segment_id.to_owned(),
            winners,
        })
    }

    /// Point the staged keys at their sealed segment.
    ///
    /// A seal publishes rows that were all admitted through this index, so each
    /// staged key already has an entry (naming the mutable source) and the key
    /// count does not change.
    ///
    /// # Errors
    /// fjall cannot write.
    pub fn apply_staged_segment_index(&mut self, staged: &StagedSegment) -> Result<()> {
        self.write_staged(staged, 0)
    }

    fn write_staged(&mut self, staged: &StagedSegment, added: u64) -> Result<()> {
        let keyspace = self.keyspace()?.clone();
        let mut entries = staged.winners.iter();
        loop {
            let mut batch = self.store.batch();
            let mut count = 0;
            for (hash, doc_id) in entries.by_ref().take(WRITE_CHUNK) {
                batch.insert(
                    &keyspace,
                    encode_key(*hash),
                    StoredLocation::Immutable {
                        segment_id: staged.segment_id.clone(),
                        doc_id: *doc_id,
                    }
                    .encode(),
                );
                count += 1;
            }
            if count == 0 {
                break;
            }
            self.store
                .commit(batch)
                .context("write the sealed segment's key entries")?;
        }
        self.entries += added;
        Ok(())
    }

    /// Load an empty keyspace from keys in strictly ascending order with fjall's
    /// bulk ingestion, then compact it (fjall opens ingested tables unpinned;
    /// FLA-250 measured new-key inserts 4.7x slower until a compaction).
    ///
    /// # Errors
    /// The keyspace is not empty or fjall fails.
    ///
    /// # Panics
    /// `entries` is not in strictly ascending key order (fjall asserts it).
    pub(crate) fn bulk_load(
        &mut self,
        entries: impl Iterator<Item = (u64, StoredLocation)>,
    ) -> Result<()> {
        anyhow::ensure!(self.entries == 0, "bulk load needs an empty key index");
        let keyspace = self.keyspace()?.clone();
        let mut ingestion = keyspace
            .start_ingestion()
            .context("start the key index bulk load")?;
        let mut count = 0_u64;
        for (hash, location) in entries {
            ingestion
                .write(encode_key(hash), location.encode())
                .context("bulk load the key index")?;
            count += 1;
        }
        ingestion
            .finish()
            .context("finish the key index bulk load")?;
        if count > 0 {
            keyspace
                .major_compact()
                .context("compact the key index after the bulk load")?;
        }
        self.entries = count;
        self.store.charge()?;
        Ok(())
    }

    /// Whether any entry names a mutable segment. Test support: a full scan.
    ///
    /// # Errors
    /// fjall cannot read.
    pub fn count_entries_scanning(&self) -> Result<(u64, u64)> {
        let (mut total, mut mutable) = (0, 0);
        for guard in self.keyspace()?.iter() {
            let value = guard.value().context("scan the upsert key index")?;
            total += 1;
            mutable += u64::from(matches!(
                StoredLocation::decode(&value)?,
                StoredLocation::Mutable { .. }
            ));
        }
        Ok((total, mutable))
    }
}

#[cfg(test)]
impl PartitionUpsertManager {
    /// Remove all entries pointing at a given immutable segment.
    pub(crate) fn remove_segment(&mut self, segment_id: &str) -> Result<()> {
        self.remove_entries_of(&BTreeSet::from([segment_id.to_owned()]))
            .map(drop)
    }
}

/// Hash a row's primary key columns with xxhash64, columns separated by 0xFF.
///
/// # Errors
/// The row is out of bounds, a column is missing or a column's type cannot be hashed.
pub fn hash_primary_key(columns: &[String], batch: &RecordBatch, row: usize) -> Result<u64> {
    if row >= batch.num_rows() {
        bail!(
            "row index {row} out of bounds for batch with {} rows",
            batch.num_rows()
        );
    }
    let mut buf = Vec::with_capacity(64);
    for (i, col_name) in columns.iter().enumerate() {
        if i > 0 {
            buf.push(COLUMN_SEPARATOR);
        }
        let col_idx = batch
            .schema()
            .index_of(col_name)
            .map_err(|_| anyhow!("primary key column '{col_name}' not found in batch"))?;
        let array = batch.column(col_idx);
        if array.is_null(row) {
            buf.push(NULL_MARKER);
            continue;
        }
        append_value_to_buf(array.as_ref(), row, &mut buf)
            .with_context(|| format!("failed to hash PK column '{col_name}'"))?;
    }
    Ok(xxh64(&buf, 0))
}

/// Compute a PK hash from raw byte slices, using the same algorithm
/// as [`PartitionUpsertManager::hash_primary_key`].
///
/// Values must be provided for ALL PK columns, in PK column order. Each
/// value is the byte representation produced by `to_le_bytes` (for numeric
/// types) or raw UTF-8 bytes (for string types). The values are separated
/// by `0xFF` bytes, then hashed with xxh64.
pub fn hash_pk_bytes(values: &[&[u8]]) -> u64 {
    let mut buf = Vec::with_capacity(64);
    for (i, val) in values.iter().enumerate() {
        if i > 0 {
            buf.push(COLUMN_SEPARATOR);
        }
        buf.extend_from_slice(val);
    }
    xxh64(&buf, 0)
}

fn append_value_to_buf(array: &dyn Array, row: usize, buf: &mut Vec<u8>) -> Result<()> {
    match array.data_type() {
        DataType::Int8 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::Int8Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::Int16 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::Int16Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::Int32 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::Int32Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::Int64 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::Int64Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::UInt8 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::UInt8Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::UInt16 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::UInt16Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::UInt32 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::UInt32Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::UInt64 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::UInt64Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::Float32 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::Float32Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::Float64 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::Float64Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::Boolean => {
            let arr = array.as_boolean();
            buf.push(u8::from(arr.value(row)));
        }
        DataType::Utf8 => {
            buf.extend_from_slice(array.as_string::<i32>().value(row).as_bytes());
        }
        DataType::LargeUtf8 => {
            buf.extend_from_slice(array.as_string::<i64>().value(row).as_bytes());
        }
        DataType::Utf8View => {
            buf.extend_from_slice(array.as_string_view().value(row).as_bytes());
        }
        DataType::Date32 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::Date32Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::Date64 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::Date64Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::Timestamp(unit, _) => {
            append_timestamp(array, row, *unit, buf);
        }
        other => bail!("unsupported PK column type: {other}"),
    }
    Ok(())
}

fn append_timestamp(
    array: &dyn Array,
    row: usize,
    unit: datafusion::arrow::datatypes::TimeUnit,
    buf: &mut Vec<u8>,
) {
    use datafusion::arrow::datatypes::{
        TimeUnit, TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
        TimestampSecondType,
    };
    match unit {
        TimeUnit::Second => {
            let arr = array.as_primitive::<TimestampSecondType>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        TimeUnit::Millisecond => {
            let arr = array.as_primitive::<TimestampMillisecondType>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        TimeUnit::Microsecond => {
            let arr = array.as_primitive::<TimestampMicrosecondType>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        TimeUnit::Nanosecond => {
            let arr = array.as_primitive::<TimestampNanosecondType>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
    }
}

/// What one record's admission works on: the table's live mutable segment, the
/// key index (`None` for an append-only table), the validity registry, and the
/// provider whose snapshot this batch publishes.
pub struct Admission<'a> {
    provider: &'a crate::ingestion::mutable_table_provider::MutableTableProvider,
    segment: &'a Arc<MutableSegment>,
    manager: Option<&'a std::sync::Mutex<PartitionUpsertManager>>,
    bitmaps: &'a crate::bitmap_registry::BitmapRegistry,
    table_name: &'a str,
}

impl std::fmt::Debug for Admission<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Admission")
            .field("table_name", &self.table_name)
            .field("upsert", &self.manager.is_some())
            .finish_non_exhaustive()
    }
}

/// Add one hot row to its segment's batched invalidation list.
pub(crate) fn push_hot_invalidation(
    invalidations: &mut Vec<(Arc<MutableSegment>, Vec<u32>)>,
    segment: &Arc<MutableSegment>,
    doc_id: u32,
) {
    if let Some((_, rows)) = invalidations
        .iter_mut()
        .find(|(candidate, _)| Arc::ptr_eq(candidate, segment))
    {
        rows.push(doc_id);
    } else {
        invalidations.push((Arc::clone(segment), vec![doc_id]));
    }
}

impl<'a> Admission<'a> {
    pub const fn new(
        provider: &'a crate::ingestion::mutable_table_provider::MutableTableProvider,
        segment: &'a Arc<MutableSegment>,
        manager: Option<&'a std::sync::Mutex<PartitionUpsertManager>>,
        bitmaps: &'a crate::bitmap_registry::BitmapRegistry,
        table_name: &'a str,
    ) -> Self {
        Self {
            provider,
            segment,
            manager,
            bitmaps,
            table_name,
        }
    }

    /// Admit one record: append it and invalidate any earlier row with its key.
    ///
    /// For an upsert table the append, the invalidated rows and the published
    /// snapshot are one step under the table's writer lock, and it is the
    /// admission the ingestion task runs for every record. A reader sees the new
    /// row and the invalidated old row together or neither. On any failure the
    /// append and the index changes are rolled back.
    ///
    /// # Errors
    /// A poisoned lock, a primary key that cannot be hashed, a missing validity
    /// bitmap for a prior row, a failed key-index read or write, or a failed append.
    pub fn append(&self, batch: &RecordBatch, offset: i64) -> Result<()> {
        // Expensive batch preparation happens before the table-wide writer
        // lock; only the owning partition mutates this segment.
        let prepared = self.segment.prepare_append(batch.clone(), offset)?;
        // One writer at a time per table: an append can never interleave with a
        // seal's row retirement, and every successful batch publishes one
        // snapshot with its rows and the validity they superseded.
        let writer = self.provider.publication_writer()?;
        let previous_offset = self.segment.latest_offset();
        let mut manager = self
            .manager
            .map(|mutex| {
                mutex
                    .lock()
                    .map_err(|e| anyhow::anyhow!("upsert manager poisoned: {e}"))
            })
            .transpose()?;
        // Validate everything that can fail before the append is published: the
        // keys, the prior rows' validity and that every prior location resolves.
        // Each distinct key is read from the key index once.
        let keys = manager
            .as_mut()
            .map(|mgr| {
                u32::try_from(batch.num_rows()).context("record has more than u32::MAX rows")?;
                let hashes = (0..batch.num_rows())
                    .map(|row| mgr.hash_primary_key(batch, row))
                    .collect::<Result<Vec<_>>>()?;
                let mut prior: HashMap<u64, Option<StoredLocation>> =
                    HashMap::with_capacity(hashes.len());
                for hash in &hashes {
                    if let std::collections::hash_map::Entry::Vacant(slot) = prior.entry(*hash) {
                        slot.insert(mgr.lookup_stored(*hash)?);
                    }
                }
                self.validate_prior_validity(&prior)?;
                mgr.mutable_id(self.segment);
                Ok::<_, anyhow::Error>((hashes, prior))
            })
            .transpose()?;
        let start_row = self.segment.append_prepared(prepared)?;
        let sealed_changed =
            if let (Some(manager), Some((hashes, prior))) = (manager.as_mut(), keys) {
                match self.publish_upsert_rows(manager, hashes, prior, start_row) {
                    Ok(changed) => changed,
                    Err(error) => {
                        // Whatever failed, the rows are not published: take them out
                        // again, after the index and hot validity were put back.
                        self.segment
                            .rollback_append(start_row, previous_offset)
                            .context("roll back the unpublished append")?;
                        return Err(error);
                    }
                }
            } else {
                false
            };
        self.provider
            .publish_mutable_locked_with(self.table_name, !sealed_changed)?;
        drop(manager);
        drop(writer);
        Ok(())
    }

    fn validate_prior_validity(&self, prior: &HashMap<u64, Option<StoredLocation>>) -> Result<()> {
        for old in prior.values().flatten() {
            if let StoredLocation::Immutable { segment_id, .. } = old {
                crate::bitmap_registry::get_bitmap(self.bitmaps, self.table_name, segment_id)
                    .context("prior row bitmap missing")?;
            }
        }
        Ok(())
    }

    /// Update the key index and the validity of the rows this record replaces.
    ///
    /// On an error everything this function changed is put back (hot validity and
    /// the key index); the append is the caller's to roll back.
    fn publish_upsert_rows(
        &self,
        mgr: &mut PartitionUpsertManager,
        hashes: Vec<u64>,
        mut prior: HashMap<u64, Option<StoredLocation>>,
        start_row: u32,
    ) -> Result<bool> {
        let segment_id = mgr.mutable_id(self.segment);
        // What the key index will hold after this batch (the last row of a key
        // wins) and what to put back if the batch does not publish.
        let mut writes: HashMap<u64, StoredLocation> = HashMap::with_capacity(hashes.len());
        let mut undo: Vec<(u64, Option<StoredLocation>)> = Vec::new();
        let mut added = 0_u64;
        // One batch's sealed-segment invalidations, published together after
        // every row has been admitted. Keyed by segment so each bitmap is
        // copied once no matter how many rows of the batch touch it.
        let mut invalidations: HashMap<String, RoaringBitmap> = HashMap::new();
        // The same batching for hot rows: one copy per touched mutable segment.
        let mut hot_invalidations: Vec<(Arc<MutableSegment>, Vec<u32>)> = Vec::new();
        for (row, hash) in hashes.into_iter().enumerate() {
            let previous = writes.get(&hash).cloned().map_or_else(
                || {
                    // First row of this key in the batch: its prior is what the
                    // index held.
                    let stored = prior.remove(&hash).flatten();
                    added += u64::from(stored.is_none());
                    undo.push((hash, stored.clone()));
                    stored
                },
                Some,
            );
            writes.insert(
                hash,
                StoredLocation::Mutable {
                    segment: segment_id,
                    doc_id: start_row + u32::try_from(row)?,
                },
            );
            match previous {
                Some(StoredLocation::Immutable {
                    segment_id: sealed,
                    doc_id,
                }) => {
                    invalidations.entry(sealed).or_default().insert(doc_id);
                }
                Some(stored @ StoredLocation::Mutable { .. }) => {
                    // A retired segment's row is gone: nothing to invalidate.
                    if let Some(RecordLocation {
                        segment_ref: SegmentRef::Mutable(old),
                        doc_id,
                    }) = mgr.resolve(stored)
                    {
                        push_hot_invalidation(&mut hot_invalidations, &old, doc_id);
                    }
                }
                None => {}
            }
        }
        // The whole batch's hot invalidations: at most one bitmap copy per
        // touched segment.
        let applied_hot = invalidate_hot_rows(hot_invalidations)?;
        // The key index moves before the sealed validity is published: the
        // index write is the step that can be put back, the validity
        // generation is not.
        if let Err(error) = mgr.write_stored(writes, added) {
            Self::restore_hot(&applied_hot)?;
            return Err(error.context("unpublished upsert key index change dropped"));
        }
        // Publish the whole batch's sealed-segment invalidations as one
        // generation, so a reader sees all of them or none.
        if !invalidations.is_empty()
            && let Err(error) = crate::bitmap_registry::invalidate_rows(
                self.bitmaps,
                self.table_name,
                &invalidations,
            )
        {
            let restored = mgr.restore_stored(undo, added);
            Self::restore_hot(&applied_hot)?;
            restored.context("restore the key index after an unpublished batch")?;
            return Err(error.context("unpublished upsert validity rolled back"));
        }
        Ok(!invalidations.is_empty())
    }

    /// Mark the hot rows a failed batch had invalidated valid again.
    fn restore_hot(applied_hot: &[HotRows]) -> Result<()> {
        restore_hot_rows(applied_hot)
    }
}

/// The rows of one mutable segment a batch invalidates.
pub(crate) type HotRows = (Arc<MutableSegment>, Vec<u32>);

/// Invalidate each segment's rows (one bitmap copy per segment). On a failure
/// the ones already done are made valid again before the error returns.
pub(crate) fn invalidate_hot_rows(hot: Vec<HotRows>) -> Result<Vec<HotRows>> {
    let mut applied: Vec<HotRows> = Vec::with_capacity(hot.len());
    for (segment, rows) in hot {
        if let Err(error) = segment.invalidate_rows(&rows) {
            restore_hot_rows(&applied)?;
            return Err(error.context("unpublished upsert validity rolled back"));
        }
        applied.push((segment, rows));
    }
    Ok(applied)
}

/// Mark rows a failed publication had invalidated valid again.
pub(crate) fn restore_hot_rows(applied: &[HotRows]) -> Result<()> {
    for (segment, rows) in applied {
        segment.mark_rows_valid(rows)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{Field, Schema};

    use super::*;

    fn pk_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("tenant_id", DataType::Utf8, false),
            Field::new("user_id", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]))
    }

    fn make_batch(
        schema: &Arc<Schema>,
        tenants: &[&str],
        users: &[&str],
        values: &[i64],
    ) -> RecordBatch {
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(StringArray::from(tenants.to_vec())),
                Arc::new(StringArray::from(users.to_vec())),
                Arc::new(Int64Array::from(values.to_vec())),
            ],
        )
        .expect("failed to create test batch")
    }

    #[test]
    fn add_record_new_pk_returns_none() {
        let mut mgr = PartitionUpsertManager::new_in_temporary_store(vec![
            "tenant_id".into(),
            "user_id".into(),
        ])
        .unwrap();
        let result = mgr
            .add_record(
                123,
                SegmentRef::Immutable {
                    segment_id: "seg1".into(),
                },
                0,
            )
            .unwrap();
        assert!(result.is_none(), "new PK should return None");
        assert_eq!(mgr.len(), 1);
    }

    #[test]
    fn add_record_existing_pk_returns_old_location() {
        let mut mgr =
            PartitionUpsertManager::new_in_temporary_store(vec!["tenant_id".into()]).unwrap();
        mgr.add_record(
            42,
            SegmentRef::Immutable {
                segment_id: "seg1".into(),
            },
            5,
        )
        .unwrap();

        let old = mgr
            .add_record(
                42,
                SegmentRef::Immutable {
                    segment_id: "seg2".into(),
                },
                10,
            )
            .unwrap();
        assert!(old.is_some(), "existing PK should return old location");

        let old = old.unwrap();
        assert_eq!(old.doc_id, 5);
        assert!(
            matches!(old.segment_ref, SegmentRef::Immutable { segment_id } if segment_id == "seg1")
        );
        assert_eq!(mgr.len(), 1);
    }

    /// Single-copy step 4.1c: `rebuild_segment_index_from_batches` re-indexes a
    /// segment from in-memory batches (the M3 PK rebuild reads these back from the
    /// Iceberg copy) — assigning batch-order `doc_id`s, replacing the segment's
    /// stale entries, and leaving other segments' entries intact.
    #[test]
    fn rebuild_segment_index_from_batches_replaces_stale_and_assigns_doc_ids() {
        let schema = pk_schema();
        let mut mgr = PartitionUpsertManager::new_in_temporary_store(vec![
            "tenant_id".into(),
            "user_id".into(),
        ])
        .unwrap();
        let batch = make_batch(&schema, &["t1", "t2"], &["u1", "u2"], &[10, 20]);
        let h0 = mgr.hash_primary_key(&batch, 0).expect("hash row 0");
        let h1 = mgr.hash_primary_key(&batch, 1).expect("hash row 1");

        // Seed a STALE seg1 entry (wrong doc_id) + a DIFFERENT-segment entry.
        mgr.add_record(
            h0,
            SegmentRef::Immutable {
                segment_id: "seg1".into(),
            },
            99,
        )
        .unwrap();
        mgr.add_record(
            424_242,
            SegmentRef::Immutable {
                segment_id: "seg2".into(),
            },
            7,
        )
        .unwrap();

        mgr.rebuild_segment_index_from_batches("seg1", std::slice::from_ref(&batch), None)
            .expect("rebuild from batches");

        // seg1's rows now carry batch-order doc_ids (0, 1), replacing the stale 99.
        let l0 = mgr.lookup(h0).unwrap().expect("t1/u1 present");
        assert_eq!(l0.doc_id, 0, "row 0 must be re-indexed at doc_id 0");
        assert!(
            matches!(&l0.segment_ref, SegmentRef::Immutable { segment_id } if segment_id == "seg1")
        );
        assert_eq!(
            mgr.lookup(h1).unwrap().expect("t2/u2 present").doc_id,
            1,
            "row 1 must be re-indexed at doc_id 1"
        );
        // The other segment's entry must survive the rebuild.
        assert!(
            mgr.lookup(424_242).unwrap().is_some(),
            "seg2 entry must survive"
        );
    }

    #[test]
    fn hash_primary_key_consistent_for_same_values() {
        let schema = pk_schema();
        let batch = make_batch(&schema, &["t1", "t1"], &["u1", "u1"], &[100, 200]);
        let mgr = PartitionUpsertManager::new_in_temporary_store(vec![
            "tenant_id".into(),
            "user_id".into(),
        ])
        .unwrap();

        let h1 = mgr
            .hash_primary_key(&batch, 0)
            .expect("hash should succeed");
        let h2 = mgr
            .hash_primary_key(&batch, 1)
            .expect("hash should succeed");
        assert_eq!(h1, h2, "same PK values should produce same hash");
    }

    #[test]
    fn hash_primary_key_differs_for_different_values() {
        let schema = pk_schema();
        let batch = make_batch(&schema, &["t1", "t2"], &["u1", "u1"], &[100, 100]);
        let mgr = PartitionUpsertManager::new_in_temporary_store(vec![
            "tenant_id".into(),
            "user_id".into(),
        ])
        .unwrap();

        let h1 = mgr
            .hash_primary_key(&batch, 0)
            .expect("hash should succeed");
        let h2 = mgr
            .hash_primary_key(&batch, 1)
            .expect("hash should succeed");
        assert_ne!(
            h1, h2,
            "different PK values should produce different hashes"
        );
    }

    #[test]
    fn hash_composite_pk_column_order_matters() {
        let schema = pk_schema();
        let batch = make_batch(&schema, &["a", "b"], &["b", "a"], &[1, 1]);

        let mgr_ab = PartitionUpsertManager::new_in_temporary_store(vec![
            "tenant_id".into(),
            "user_id".into(),
        ])
        .unwrap();
        let h1 = mgr_ab
            .hash_primary_key(&batch, 0)
            .expect("hash should succeed");
        let h2 = mgr_ab
            .hash_primary_key(&batch, 1)
            .expect("hash should succeed");
        assert_ne!(h1, h2, "swapped values should produce different hashes");
    }

    #[test]
    fn hash_primary_key_out_of_bounds() {
        let schema = pk_schema();
        let batch = make_batch(&schema, &["t1"], &["u1"], &[1]);
        let mgr = PartitionUpsertManager::new_in_temporary_store(vec!["tenant_id".into()]).unwrap();

        let result = mgr.hash_primary_key(&batch, 5);
        assert!(result.is_err(), "out of bounds should fail");
    }

    #[test]
    fn hash_primary_key_missing_column() {
        let schema = pk_schema();
        let batch = make_batch(&schema, &["t1"], &["u1"], &[1]);
        let mgr =
            PartitionUpsertManager::new_in_temporary_store(vec!["nonexistent".into()]).unwrap();

        let result = mgr.hash_primary_key(&batch, 0);
        assert!(result.is_err(), "missing column should fail");
    }

    #[test]
    fn hash_int_pk() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![42, 42, 99])),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
            ],
        )
        .unwrap();

        let mgr = PartitionUpsertManager::new_in_temporary_store(vec!["id".into()]).unwrap();
        let h1 = mgr.hash_primary_key(&batch, 0).unwrap();
        let h2 = mgr.hash_primary_key(&batch, 1).unwrap();
        let h3 = mgr.hash_primary_key(&batch, 2).unwrap();

        assert_eq!(h1, h2, "same int PK should hash the same");
        assert_ne!(h1, h3, "different int PK should hash differently");
    }

    #[test]
    fn remove_segment_clears_matching_entries() {
        let mut mgr = PartitionUpsertManager::new_in_temporary_store(vec!["id".into()]).unwrap();
        mgr.add_record(
            1,
            SegmentRef::Immutable {
                segment_id: "seg-a".into(),
            },
            0,
        )
        .unwrap();
        mgr.add_record(
            2,
            SegmentRef::Immutable {
                segment_id: "seg-a".into(),
            },
            1,
        )
        .unwrap();
        mgr.add_record(
            3,
            SegmentRef::Immutable {
                segment_id: "seg-b".into(),
            },
            0,
        )
        .unwrap();

        assert_eq!(mgr.len(), 3);
        mgr.remove_segment("seg-a").unwrap();
        assert_eq!(mgr.len(), 1, "should only keep seg-b entries");
    }

    #[test]
    fn remove_segment_leaves_mutable_entries() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let seg = Arc::new(MutableSegment::new_with_upsert(schema, 0, 0));

        let mut mgr = PartitionUpsertManager::new_in_temporary_store(vec!["v".into()]).unwrap();
        mgr.add_record(1, SegmentRef::Mutable(Arc::clone(&seg)), 0)
            .unwrap();
        mgr.add_record(
            2,
            SegmentRef::Immutable {
                segment_id: "seg-x".into(),
            },
            0,
        )
        .unwrap();

        mgr.remove_segment("seg-x").unwrap();
        assert_eq!(mgr.len(), 1, "mutable entry should remain");
    }

    #[test]
    fn hash_then_upsert_end_to_end() {
        let schema = pk_schema();
        let batch1 = make_batch(&schema, &["t1", "t2"], &["u1", "u2"], &[100, 200]);
        let batch2 = make_batch(&schema, &["t1"], &["u1"], &[300]);

        let mut mgr = PartitionUpsertManager::new_in_temporary_store(vec![
            "tenant_id".into(),
            "user_id".into(),
        ])
        .unwrap();

        let h0 = mgr.hash_primary_key(&batch1, 0).unwrap();
        let h1 = mgr.hash_primary_key(&batch1, 1).unwrap();
        assert!(
            mgr.add_record(
                h0,
                SegmentRef::Immutable {
                    segment_id: "s1".into()
                },
                0
            )
            .unwrap()
            .is_none()
        );
        assert!(
            mgr.add_record(
                h1,
                SegmentRef::Immutable {
                    segment_id: "s1".into()
                },
                1
            )
            .unwrap()
            .is_none()
        );
        assert_eq!(mgr.len(), 2);

        let h_update = mgr.hash_primary_key(&batch2, 0).unwrap();
        assert_eq!(
            h_update, h0,
            "same PK should produce same hash across batches"
        );

        let old = mgr
            .add_record(
                h_update,
                SegmentRef::Immutable {
                    segment_id: "s2".into(),
                },
                0,
            )
            .unwrap();
        assert!(old.is_some(), "should replace existing entry");
        assert_eq!(old.unwrap().doc_id, 0);
        assert_eq!(mgr.len(), 2, "count should stay the same after replacement");
    }

    // ─── evict_if_over_cap tests ─────────────────────────────────────

    #[test]
    fn evict_no_op_when_under_cap() {
        let mut mgr = PartitionUpsertManager::new_in_temporary_store(vec!["id".into()]).unwrap();
        for i in 0..10u64 {
            mgr.add_record(
                i,
                SegmentRef::Immutable {
                    segment_id: "seg_a".into(),
                },
                i as u32,
            )
            .unwrap();
        }
        assert_eq!(mgr.len(), 10);

        let evicted = mgr.evict_if_over_cap(100, "test_table").unwrap();
        assert_eq!(evicted, 0, "should not evict when under cap");
        assert_eq!(mgr.len(), 10, "all entries should remain");
    }

    #[test]
    fn evict_no_op_when_exactly_at_cap() {
        let mut mgr = PartitionUpsertManager::new_in_temporary_store(vec!["id".into()]).unwrap();
        for i in 0..50u64 {
            mgr.add_record(
                i,
                SegmentRef::Immutable {
                    segment_id: "seg_a".into(),
                },
                i as u32,
            )
            .unwrap();
        }
        assert_eq!(mgr.len(), 50);

        let evicted = mgr.evict_if_over_cap(50, "test_table").unwrap();
        assert_eq!(evicted, 0, "should not evict when exactly at cap");
        assert_eq!(mgr.len(), 50);
    }

    #[test]
    fn evict_removes_oldest_segment_first() {
        let mut mgr = PartitionUpsertManager::new_in_temporary_store(vec!["id".into()]).unwrap();

        // Segment A (oldest): 20 entries with hashes 0..20.
        for i in 0..20u64 {
            mgr.add_record(
                i,
                SegmentRef::Immutable {
                    segment_id: "table__p0__o0000000100".into(),
                },
                i as u32,
            )
            .unwrap();
        }
        // Segment B (middle): 20 entries with hashes 20..40.
        for i in 20..40u64 {
            mgr.add_record(
                i,
                SegmentRef::Immutable {
                    segment_id: "table__p0__o0000000200".into(),
                },
                (i - 20) as u32,
            )
            .unwrap();
        }
        // Segment C (newest): 20 entries with hashes 40..60.
        for i in 40..60u64 {
            mgr.add_record(
                i,
                SegmentRef::Immutable {
                    segment_id: "table__p0__o0000000300".into(),
                },
                (i - 40) as u32,
            )
            .unwrap();
        }

        assert_eq!(mgr.len(), 60);

        // Cap at 50 — should evict segment A (20 entries), leaving 40.
        let evicted = mgr.evict_if_over_cap(50, "test_table").unwrap();
        assert_eq!(evicted, 20, "should evict 20 entries from oldest segment");
        assert_eq!(mgr.len(), 40, "should have 40 remaining");

        // Verify segment A entries are gone.
        for i in 0..20u64 {
            assert!(
                mgr.lookup(i).unwrap().is_none(),
                "entry {i} from oldest segment should be evicted"
            );
        }
        // Segments B and C should still exist.
        for i in 20..60u64 {
            assert!(
                mgr.lookup(i).unwrap().is_some(),
                "entry {i} from newer segments should remain"
            );
        }
    }

    #[test]
    fn evict_removes_multiple_segments_until_under_cap() {
        let mut mgr = PartitionUpsertManager::new_in_temporary_store(vec!["id".into()]).unwrap();

        // 5 segments, 20 entries each = 100 total.
        let segment_ids = [
            "table__p0__o0000000100",
            "table__p0__o0000000200",
            "table__p0__o0000000300",
            "table__p0__o0000000400",
            "table__p0__o0000000500",
        ];
        for (seg_idx, seg_id) in segment_ids.iter().enumerate() {
            let base = (seg_idx * 20) as u64;
            for i in 0..20u64 {
                mgr.add_record(
                    base + i,
                    SegmentRef::Immutable {
                        segment_id: (*seg_id).to_owned(),
                    },
                    i as u32,
                )
                .unwrap();
            }
        }
        assert_eq!(mgr.len(), 100);

        // Cap at 50 — need to evict 3 oldest segments (60 entries) to get to 40.
        // After evicting segment 0 (20 removed → 80), segment 1 (20 removed → 60),
        // segment 2 (20 removed → 40). 40 <= 50, done.
        let evicted = mgr.evict_if_over_cap(50, "test_table").unwrap();
        assert_eq!(evicted, 60, "should evict entries from 3 oldest segments");
        assert_eq!(mgr.len(), 40, "should have 40 remaining (segments 3 and 4)");

        // Verify oldest 3 segments are gone.
        for i in 0..60u64 {
            assert!(
                mgr.lookup(i).unwrap().is_none(),
                "entry {i} from evicted segments should be gone"
            );
        }
        // Newest 2 segments remain.
        for i in 60..100u64 {
            assert!(
                mgr.lookup(i).unwrap().is_some(),
                "entry {i} from newest segments should remain"
            );
        }
    }

    #[test]
    fn evict_skips_mutable_entries() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let seg = Arc::new(MutableSegment::new_with_upsert(schema, 0, 0));

        let mut mgr = PartitionUpsertManager::new_in_temporary_store(vec!["id".into()]).unwrap();

        // 10 mutable entries.
        for i in 0..10u64 {
            mgr.add_record(i, SegmentRef::Mutable(Arc::clone(&seg)), i as u32)
                .unwrap();
        }
        // 10 immutable entries.
        for i in 10..20u64 {
            mgr.add_record(
                i,
                SegmentRef::Immutable {
                    segment_id: "seg_old".into(),
                },
                (i - 10) as u32,
            )
            .unwrap();
        }

        assert_eq!(mgr.len(), 20);

        // Cap at 5 — evict all immutable entries but mutable entries remain.
        let evicted = mgr.evict_if_over_cap(5, "test_table").unwrap();
        assert_eq!(evicted, 10, "should evict all 10 immutable entries");
        assert_eq!(
            mgr.len(),
            10,
            "10 mutable entries should remain (never evicted)"
        );

        // Mutable entries still present.
        for i in 0..10u64 {
            assert!(
                mgr.lookup(i).unwrap().is_some(),
                "mutable entry {i} should remain"
            );
        }
    }

    #[test]
    fn evict_returns_total_evicted_count() {
        let mut mgr = PartitionUpsertManager::new_in_temporary_store(vec!["id".into()]).unwrap();

        for i in 0..30u64 {
            let seg_id = if i < 10 {
                "seg_a"
            } else if i < 20 {
                "seg_b"
            } else {
                "seg_c"
            };
            mgr.add_record(
                i,
                SegmentRef::Immutable {
                    segment_id: seg_id.into(),
                },
                (i % 10) as u32,
            )
            .unwrap();
        }

        // Cap at 15 — evict seg_a (10), leaving 20. Still over 15, evict
        // seg_b (10), leaving 10.
        let evicted = mgr.evict_if_over_cap(15, "test_table").unwrap();
        assert_eq!(evicted, 20, "should evict 20 entries total (seg_a + seg_b)");
        assert_eq!(mgr.len(), 10, "only seg_c should remain");
    }
}
