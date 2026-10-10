//! Forward-index storage for the mutable segment — Pinot's consuming-segment
//! data model, adapted to safe Rust.
//!
//! Each string column is stored as ONE segment-level dictionary
//! ([`MutableDictionary`], a monotonic value→id interner whose IDs never
//! change) plus a forward index of dict IDs. Because the dictionary spans the
//! whole segment, a given string always maps to the same ID for every row —
//! which lets the query path group on integer IDs without ever materializing
//! strings (the dict→Utf8 cast that dominates today's path).
//!
//! **Chunked frozen-keys model.** Dict keys are accumulated in a mutable
//! `active_keys: Vec<i32>` during ingestion. When the segment freezes a batch,
//! `freeze_active()` converts `active_keys` into an `Arc<Int32Array>` (with
//! `NULL_ID` mapped to null validity bits) and pushes it to a `frozen_keys`
//! vec. Subsequent queries that align to frozen-chunk boundaries get a
//! zero-copy `Arc::clone` instead of copying keys into a fresh array on every
//! read. The mutable tail (`active_keys`) is at most one batch wide (~10K
//! rows), so the rare copy there is negligible.
//!
//! **Concurrency note.** The buffer is still behind the existing `RwLock` —
//! fixed chunks give us zero-copy reads, not lock-free reads. Unsafe memory
//! access for lock-free iteration is forbidden by `docs/CODING_STANDARDS.md`.

use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::Arc;

use anyhow::{Context, Result};
use datafusion::arrow::array::{Array, ArrayRef, DictionaryArray, Int32Array, StringArray};
use datafusion::arrow::datatypes::Int32Type;

/// Sentinel dict ID marking a null row in the forward index.
const NULL_ID: i32 = -1;

fn hash_slot(hasher: &RandomState, value: &str, slots: usize) -> usize {
    let mask = u64::try_from(slots - 1).expect("slot count fits u64");
    usize::try_from(hasher.hash_one(value) & mask).expect("masked hash fits slot count")
}

const fn arc_value_bytes(bytes: usize) -> usize {
    let word = std::mem::size_of::<usize>();
    (bytes + 2 * word).div_ceil(word) * word
}

/// Monotonic value→id interner for a single string column. IDs are assigned in
/// first-seen order and never change for the life of the segment (mirrors
/// Pinot's `BaseOnHeapMutableDictionary`).
#[derive(Debug, Default)]
pub(crate) struct MutableDictionary {
    // Explicit open-address table makes allocation capacity observable without
    // depending on private std/hashbrown bucket and control-byte layouts.
    slots: Vec<usize>,
    hasher: RandomState,
    id_to_value: Vec<Arc<str>>,
    value_bytes: usize,
    payload_bytes: usize,
}

impl MutableDictionary {
    fn lookup(&self, value: &str) -> Option<i32> {
        if self.slots.is_empty() {
            return None;
        }
        let mut slot = hash_slot(&self.hasher, value, self.slots.len());
        loop {
            let id = self.slots[slot];
            if id == usize::MAX {
                return None;
            }
            if self.id_to_value[id].as_ref() == value {
                return i32::try_from(id).ok();
            }
            slot = (slot + 1) & (self.slots.len() - 1);
        }
    }

    fn reserve_values(&mut self, additional: usize) {
        let entries = self.id_to_value.len() + additional;
        if entries > self.id_to_value.capacity() {
            let capacity = entries.max(4).next_power_of_two();
            self.id_to_value
                .reserve_exact(capacity - self.id_to_value.len());
        }
        let slots = (entries.max(1) * 2).next_power_of_two();
        if slots > self.slots.len() {
            let mut replacement = vec![usize::MAX; slots];
            for (id, value) in self.id_to_value.iter().enumerate() {
                let mut slot = hash_slot(&self.hasher, value.as_ref(), slots);
                while replacement[slot] != usize::MAX {
                    slot = (slot + 1) & (slots - 1);
                }
                replacement[slot] = id;
            }
            self.slots = replacement;
        }
    }

    /// IDs stay stable; the table remains at most half full for bounded probing.
    fn intern(&mut self, value: &str) -> Result<i32> {
        if let Some(id) = self.lookup(value) {
            return Ok(id);
        }
        let id = i32::try_from(self.id_to_value.len())
            .context("string column cardinality exceeds i32::MAX")?;
        self.reserve_values(1);
        let shared: Arc<str> = Arc::from(value);
        self.value_bytes += arc_value_bytes(value.len());
        self.payload_bytes += value.len();
        let mut slot = hash_slot(&self.hasher, value, self.slots.len());
        while self.slots[slot] != usize::MAX {
            slot = (slot + 1) & (self.slots.len() - 1);
        }
        self.slots[slot] = self.id_to_value.len();
        self.id_to_value.push(shared);
        Ok(id)
    }

    /// Arrow `StringArray` of the dictionary values, ordered by ID: position
    /// `i` holds the value whose dict ID is `i`.
    fn values_array(&self) -> StringArray {
        let bytes = self.id_to_value.iter().map(|value| value.len()).sum();
        let mut builder =
            datafusion::arrow::array::StringBuilder::with_capacity(self.id_to_value.len(), bytes);
        for value in &self.id_to_value {
            builder.append_value(value);
        }
        builder.finish()
    }

    /// Allocated vector/table capacities and owned string payload/header bytes.
    const fn memory_bytes(&self) -> usize {
        self.slots.capacity() * std::mem::size_of::<usize>()
            + self.id_to_value.capacity() * std::mem::size_of::<Arc<str>>()
            + self.value_bytes
    }

    fn append_allocation_bound(&self, arr: &StringArray) -> Result<usize> {
        let potential = arr
            .iter()
            .flatten()
            .filter(|value| self.lookup(value).is_none())
            .count();
        let entries = self
            .id_to_value
            .len()
            .checked_add(potential)
            .context("dictionary size overflow")?;
        i32::try_from(entries).context("string column cardinality exceeds i32::MAX")?;
        let slots = entries
            .max(1)
            .checked_mul(2)
            .and_then(usize::checked_next_power_of_two)
            .context("dictionary capacity overflow")?;
        let values = arr
            .iter()
            .flatten()
            .filter(|value| self.lookup(value).is_none())
            .try_fold(0usize, |total, value| {
                total
                    .checked_add(arc_value_bytes(value.len()))
                    .context("dictionary payload overflow")
            })?;
        // Reserve the full replacement table/vector as transient reallocation
        // scratch while their old allocations are still alive.
        Ok(values
            + if slots > self.slots.len() {
                slots * std::mem::size_of::<usize>()
            } else {
                0
            }
            + if entries > self.id_to_value.capacity() {
                entries.max(4).next_power_of_two() * std::mem::size_of::<Arc<str>>()
            } else {
                0
            })
    }
}

/// One string column: a segment dictionary plus a chunked forward index of
/// dict IDs (`NULL_ID` marks a null row).
///
/// Frozen chunks are immutable `Arc<Int32Array>` — queries that align to chunk
/// boundaries get zero-copy `Arc::clone` instead of copying keys. The mutable
/// tail (`active_keys`) holds rows since the last freeze.
#[derive(Debug, Default)]
pub(crate) struct DictColumn {
    dict: MutableDictionary,
    /// Frozen key chunks, each produced by [`Self::freeze_active`].
    frozen_keys: Vec<Arc<Int32Array>>,
    /// Total row count across all frozen chunks (sum of their lengths).
    frozen_row_count: usize,
    /// Mutable keys for the current (un-frozen) batch.
    active_keys: Vec<i32>,
    active_utf8_bytes: usize,
    frozen_utf8_bytes: usize,
    frozen_capacity_bytes: usize,
}

impl DictColumn {
    /// Append every row of an Arrow `StringArray` (nulls preserved), interning
    /// values into the segment dictionary.
    pub(crate) fn append_string_array(&mut self, arr: &StringArray) -> Result<()> {
        let required = self
            .active_keys
            .len()
            .checked_add(arr.len())
            .context("key row overflow")?;
        if required > self.active_keys.capacity() {
            let capacity = required
                .checked_next_power_of_two()
                .context("key capacity overflow")?;
            self.active_keys
                .reserve_exact(capacity - self.active_keys.len());
        }
        self.active_utf8_bytes += arr.iter().flatten().map(str::len).sum::<usize>();
        for i in 0..arr.len() {
            if arr.is_null(i) {
                self.active_keys.push(NULL_ID);
            } else {
                let id = self.dict.intern(arr.value(i))?;
                self.active_keys.push(id);
            }
        }
        Ok(())
    }

    /// Upper bound for dictionary growth, a geometrically sized replacement
    /// key vector, and optional immutable key conversion. Old allocations stay
    /// charged while replacements are allocated; no Arrow data is cloned here.
    pub(crate) fn append_allocation_bound(&self, arr: &StringArray) -> Result<usize> {
        let rows = self
            .active_keys
            .len()
            .checked_add(arr.len())
            .context("key row overflow")?;
        let keys = if rows > self.active_keys.capacity() {
            rows.checked_next_power_of_two()
                .context("key capacity overflow")?
                * std::mem::size_of::<i32>()
        } else {
            0
        };
        let validity = rows.div_ceil(8).div_ceil(64) * 64;
        let chunks = if self.frozen_keys.len() == self.frozen_keys.capacity() {
            (self.frozen_keys.len() + 1) * std::mem::size_of::<Arc<Int32Array>>()
        } else {
            0
        };
        Ok(self.dict.append_allocation_bound(arr)?
            + chunks
            + keys
            + (rows * std::mem::size_of::<i32>()).div_ceil(64) * 64
            + validity
            + 2 * crate::cache_memory_pool::SharedCacheMemoryPool::buffer_claim_header_bytes())
    }

    pub(crate) const fn retained_memory_bytes(&self) -> usize {
        self.active_keys.capacity() * std::mem::size_of::<i32>()
            + self.frozen_keys.capacity() * std::mem::size_of::<Arc<Int32Array>>()
            + self.dict.memory_bytes()
    }

    pub(crate) const fn dictionary_array_bytes(&self) -> usize {
        (self.dict.id_to_value.len() + 1) * std::mem::size_of::<i32>()
            + self.dict.payload_bytes.div_ceil(64) * 64
    }

    pub(crate) fn prospective_capture_bytes(&self, arr: &StringArray) -> Result<usize> {
        let payload = arr.iter().flatten().try_fold(0usize, |total, value| {
            total
                .checked_add(value.len())
                .context("capture string payload overflow")
        })?;
        let new_values = arr
            .iter()
            .flatten()
            .filter(|value| self.dict.lookup(value).is_none())
            .count();
        let dictionary = self.dictionary_array_bytes()
            + new_values * std::mem::size_of::<i32>()
            + payload.div_ceil(64) * 64;
        let expanded = self.expanded_utf8_bytes()
            + (arr.len() + 1) * std::mem::size_of::<i32>()
            + payload.div_ceil(64) * 64
            + arr.len().div_ceil(8).div_ceil(64) * 64;
        Ok(dictionary + expanded)
    }

    pub(crate) fn point_snapshot_bytes(&self) -> usize {
        let payload = self
            .dict
            .id_to_value
            .iter()
            .map(|value| value.len())
            .max()
            .unwrap_or(0);
        // One output string (two offsets), a possible key/validity buffer,
        // and one independently rounded Utf8 data/validity allocation.
        2 * std::mem::size_of::<i32>()
            + std::mem::size_of::<i32>()
            + 2 * 64
            + payload.div_ceil(64) * 64
    }

    pub(crate) const fn expanded_utf8_bytes(&self) -> usize {
        self.frozen_utf8_bytes
            + if self.active_keys.is_empty() {
                0
            } else {
                (self.active_keys.len() + 1) * std::mem::size_of::<i32>()
                    + self.active_utf8_bytes.div_ceil(64) * 64
                    + self.active_keys.len().div_ceil(8).div_ceil(64) * 64
            }
    }

    /// Reset to empty (used when the segment is frozen/flushed).
    pub(crate) fn clear(&mut self) {
        self.dict = MutableDictionary::default();
        self.frozen_keys.clear();
        self.frozen_row_count = 0;
        self.active_keys.clear();
        self.active_utf8_bytes = 0;
        self.frozen_utf8_bytes = 0;
        self.frozen_capacity_bytes = 0;
    }

    /// Freeze the current `active_keys` into an immutable `Arc<Int32Array>`
    /// chunk. After this call, queries spanning the frozen range get zero-copy
    /// `Arc::clone` reads. No-op if `active_keys` is empty.
    pub(crate) fn freeze_active(&mut self) {
        if self.active_keys.is_empty() {
            return;
        }
        let mut builder =
            datafusion::arrow::array::Int32Builder::with_capacity(self.active_keys.len());
        for &key in &self.active_keys {
            builder.append_option((key != NULL_ID).then_some(key));
        }
        let array = builder.finish();
        self.frozen_capacity_bytes += array.get_array_memory_size();
        self.frozen_utf8_bytes += (array.len() + 1) * std::mem::size_of::<i32>()
            + self.active_utf8_bytes.div_ceil(64) * 64
            + array.len().div_ceil(8).div_ceil(64) * 64;
        self.active_utf8_bytes = 0;
        self.frozen_row_count += array.len();
        self.frozen_keys.reserve_exact(1);
        self.frozen_keys.push(Arc::new(array));
        self.active_keys.clear();
    }

    pub(crate) fn claim_frozen_keys_with_plan(
        &mut self,
        pool: &Arc<crate::cache_memory_pool::SharedCacheMemoryPool>,
        charge: &mut crate::cache_memory_pool::WorkerMemoryReservation,
        plan: &mut crate::cache_memory_pool::BufferRegistryPlan,
    ) -> Result<()> {
        if let Some(last) = self.frozen_keys.last_mut() {
            let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
                datafusion::arrow::datatypes::Field::new(
                    "keys",
                    datafusion::arrow::datatypes::DataType::Int32,
                    true,
                ),
            ]));
            let batch = datafusion::arrow::array::RecordBatch::try_new(
                schema,
                vec![Arc::clone(last) as ArrayRef],
            )?;
            let claimed = pool.claim_batch_with_reservation_and_plan(batch, charge, plan)?;
            self.frozen_capacity_bytes +=
                pool.array_owner_header_bytes(&claimed.column(0).to_data());
            *last = Arc::new(
                claimed
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .context("claimed keys have wrong type")?
                    .clone(),
            );
        }
        Ok(())
    }

    pub(crate) const fn frozen_memory_bytes(
        &self,
        _pool: Option<&crate::cache_memory_pool::SharedCacheMemoryPool>,
    ) -> usize {
        self.frozen_capacity_bytes
    }

    /// Dict IDs for rows `[start, start+len)` as an `Arc<Int32Array>` (nulls
    /// marked via the validity buffer).
    ///
    /// Fast paths (zero-copy):
    /// - Exact match on a frozen chunk: `Arc::clone`.
    /// - Sub-range within one frozen chunk: Arrow `slice` (shared buffers).
    /// - Entirely within `active_keys`: build a new array (~10K rows max).
    ///
    /// Slow path (copy): range spans a chunk boundary — rare in practice
    /// because `frozen_lens` iteration aligns to chunk boundaries.
    pub(crate) fn keys_slice(&self, start: usize, len: usize) -> Arc<Int32Array> {
        if len == 0 {
            return Arc::new(Int32Array::from(Vec::<Option<i32>>::new()));
        }
        let end = start + len;

        // Entirely within the active (un-frozen) tail.
        if start >= self.frozen_row_count {
            let local = start - self.frozen_row_count;
            let slice = &self.active_keys[local..local + len];
            return Arc::new(slice.iter().map(|&k| (k != NULL_ID).then_some(k)).collect());
        }

        // Locate which frozen chunk `start` falls into.
        let mut chunk_start = 0usize;
        for chunk in &self.frozen_keys {
            let chunk_end = chunk_start + chunk.len();
            if start >= chunk_start && start < chunk_end {
                let local = start - chunk_start;
                let avail = chunk_end - start;

                if local == 0 && len == chunk.len() {
                    // Exact match: zero-copy Arc clone.
                    return Arc::clone(chunk);
                }

                if len <= avail {
                    // Sub-range within this single chunk: zero-copy slice.
                    let sliced = chunk.slice(local, len);
                    // Arrow's PrimitiveArray::slice returns the same concrete
                    // type, so this downcast is infallible.
                    return Arc::new(sliced);
                }

                // Range spans beyond this chunk — fall through to the
                // cross-boundary copy path.
                break;
            }
            chunk_start = chunk_end;
        }

        // Cross-boundary fallback: gather from frozen chunks + active tail.
        let mut builder: Vec<Option<i32>> = Vec::with_capacity(len);
        let mut pos = start;
        let mut c_start = 0usize;
        for chunk in &self.frozen_keys {
            let c_end = c_start + chunk.len();
            if pos >= c_end {
                c_start = c_end;
                continue;
            }
            if pos >= end {
                break;
            }
            let local = pos - c_start;
            let take = (c_end - pos).min(end - pos);
            for i in local..local + take {
                if chunk.is_null(i) {
                    builder.push(None);
                } else {
                    builder.push(Some(chunk.value(i)));
                }
            }
            pos += take;
            c_start = c_end;
        }
        // Remaining rows from active tail.
        if pos < end {
            let local = pos - self.frozen_row_count;
            let take = end - pos;
            for &k in &self.active_keys[local..local + take] {
                builder.push((k != NULL_ID).then_some(k));
            }
        }
        Arc::new(Int32Array::from(builder))
    }

    /// Return a [`RoaringBitmap`] of all row indices whose dict key equals
    /// `target_id`. Iterates through frozen chunks and the active tail without
    /// allocating an intermediate array — O(rows) time, O(1) extra memory
    /// (beyond the bitmap itself).
    pub(crate) fn matching_row_ids(&self, target_id: i32) -> roaring::RoaringBitmap {
        let mut bitmap = roaring::RoaringBitmap::new();
        let mut row_offset = 0u32;

        // Scan frozen chunks.
        for chunk in &self.frozen_keys {
            for i in 0..chunk.len() {
                if !chunk.is_null(i) && chunk.value(i) == target_id {
                    bitmap.insert(row_offset + u32::try_from(i).expect("row index within u32"));
                }
            }
            row_offset += u32::try_from(chunk.len()).expect("chunk length within u32");
        }

        // Scan active (un-frozen) tail.
        for (i, &key) in self.active_keys.iter().enumerate() {
            if key == target_id {
                bitmap.insert(row_offset + u32::try_from(i).expect("row index within u32"));
            }
        }

        bitmap
    }

    /// Arrow `StringArray` of the full dictionary values, ordered by ID.
    /// Callers that need multiple slices from the same dictionary should call
    /// this once and pass the result to [`dictionary_slice_with_values`] to
    /// avoid rebuilding the values array per batch.
    pub(crate) fn values_array(&self) -> ArrayRef {
        Arc::new(self.dict.values_array())
    }

    /// `DictionaryArray<Int32, Utf8>` for rows `[start, start+len)`, using a
    /// pre-built values array (avoids rebuilding values per batch).
    pub(crate) fn dictionary_slice_with_values(
        &self,
        start: usize,
        len: usize,
        values: &ArrayRef,
    ) -> Result<DictionaryArray<Int32Type>> {
        let keys_arc = self.keys_slice(start, len);
        // Clone is O(1) — Arrow arrays share underlying `Arc<Buffer>`s.
        let keys = (*keys_arc).clone();
        DictionaryArray::try_new(keys, Arc::clone(values))
            .context("failed to build DictionaryArray from forward index")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Array;
    use datafusion::arrow::datatypes::DataType;

    fn col_of(values: &[Option<&str>]) -> DictColumn {
        let mut col = DictColumn::default();
        col.append_string_array(&StringArray::from(values.to_vec()))
            .unwrap();
        col
    }

    /// Reconstruct rows `[start, start+len)` as a plain `Vec<Option<String>>`.
    fn materialize(col: &DictColumn, start: usize, len: usize) -> Vec<Option<String>> {
        let values = col.values_array();
        let dict = col
            .dictionary_slice_with_values(start, len, &values)
            .expect("dict slice");
        let utf8 = datafusion::arrow::compute::cast(&dict, &DataType::Utf8).expect("cast");
        let arr = utf8.as_any().downcast_ref::<StringArray>().expect("Utf8");
        (0..arr.len())
            .map(|i| (!arr.is_null(i)).then(|| arr.value(i).to_owned()))
            .collect()
    }

    #[test]
    fn active_key_growth_is_amortized_and_replacement_is_funded() {
        let mut column = DictColumn::default();
        let mut growths = 0;
        for row in 0..4000 {
            let input = StringArray::from(vec![if row % 2 == 0 { Some("value") } else { None }]);
            let old = column.active_keys.capacity();
            let bound = column.append_allocation_bound(&input).unwrap();
            column.append_string_array(&input).unwrap();
            let new = column.active_keys.capacity();
            if new != old {
                growths += 1;
                // The old allocation remains charged by its resident owner;
                // the append grant funds the complete replacement, not delta.
                assert!(bound >= new * std::mem::size_of::<i32>());
            }
        }
        assert_eq!(growths, 13);
        assert_eq!(column.active_keys.capacity(), 4096);
        assert_eq!(column.keys_slice(0, 4000).null_count(), 2000);
    }

    #[test]
    fn intern_assigns_stable_monotonic_ids() {
        let mut d = MutableDictionary::default();
        assert_eq!(d.intern("a").unwrap(), 0);
        assert_eq!(d.intern("b").unwrap(), 1);
        assert_eq!(d.intern("a").unwrap(), 0, "repeat value keeps its ID");
        assert_eq!(d.intern("c").unwrap(), 2);
        assert_eq!(d.intern("b").unwrap(), 1);
    }

    #[test]
    fn append_and_reconstruct_round_trips() {
        let want = ["14", "07", "23", "14", "07"];
        let col = col_of(&want.map(Some));
        assert_eq!(
            materialize(&col, 0, 5),
            want.iter()
                .map(|s| Some((*s).to_owned()))
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn ids_stable_regardless_of_value_order() {
        // The exact case that breaks naive per-batch dictionaries: the same
        // values appear in DIFFERENT orders across appends, but IDs must stay
        // consistent so grouping on keys is correct across the whole segment.
        let mut col = DictColumn::default();
        col.append_string_array(&StringArray::from(vec!["14", "07"]))
            .unwrap(); // 14->0, 07->1
        col.append_string_array(&StringArray::from(vec!["07", "99", "14"]))
            .unwrap(); // 07 stays 1, 99->2, 14 stays 0
        assert_eq!(
            col.keys_slice(0, 5).values(),
            &[0, 1, 1, 2, 0],
            "dict IDs must be stable across appends in any order"
        );
        assert_eq!(materialize(&col, 0, 5)[3], Some("99".to_owned()));
    }

    #[test]
    fn nulls_reconstruct_and_mark_keys() {
        let col = col_of(&[Some("x"), None, Some("x"), None]);
        let keys = col.keys_slice(0, 4);
        assert!(
            keys.is_null(1) && keys.is_null(3),
            "null rows have null keys"
        );
        assert!(keys.is_valid(0) && keys.is_valid(2));
        assert_eq!(
            materialize(&col, 0, 4),
            vec![Some("x".to_owned()), None, Some("x".to_owned()), None]
        );
    }

    #[test]
    fn slice_spans_null_and_append_boundary() {
        let mut col = DictColumn::default();
        col.append_string_array(&StringArray::from(vec![Some("a"), None, Some("b")]))
            .unwrap();
        col.append_string_array(&StringArray::from(vec![Some("b"), Some("a")]))
            .unwrap();
        // slice [1,4) spans the null and crosses the append boundary.
        assert_eq!(
            materialize(&col, 1, 3),
            vec![None, Some("b".to_owned()), Some("b".to_owned())]
        );
        col.clear();
        assert!(col.keys_slice(0, 0).is_empty());
    }

    // ---- Frozen-chunk tests ----

    #[test]
    fn frozen_chunk_exact_match_is_zero_copy() {
        let mut col = DictColumn::default();
        col.append_string_array(&StringArray::from(vec!["a", "b", "c"]))
            .unwrap();
        col.freeze_active();

        // Request the exact range [0, 3) — should be the same Arc allocation.
        let slice1 = col.keys_slice(0, 3);
        let slice2 = col.keys_slice(0, 3);
        assert!(
            Arc::ptr_eq(&slice1, &col.frozen_keys[0]),
            "exact-match slice must return the same Arc (zero-copy)"
        );
        assert!(
            Arc::ptr_eq(&slice1, &slice2),
            "repeated exact-match slices must be the same Arc"
        );
    }

    #[test]
    fn active_tail_readable_after_freeze() {
        let mut col = DictColumn::default();
        col.append_string_array(&StringArray::from(vec!["x", "y"]))
            .unwrap();
        col.freeze_active();

        // Append more rows into the active tail.
        col.append_string_array(&StringArray::from(vec!["z", "x"]))
            .unwrap();

        // Frozen chunk: [x=0, y=1]
        assert_eq!(col.keys_slice(0, 2).values(), &[0, 1]);
        // Active tail: [z=2, x=0]
        assert_eq!(col.keys_slice(2, 2).values(), &[2, 0]);
        // Full range round-trip.
        assert_eq!(
            materialize(&col, 0, 4),
            vec![
                Some("x".to_owned()),
                Some("y".to_owned()),
                Some("z".to_owned()),
                Some("x".to_owned()),
            ]
        );
    }

    #[test]
    fn cross_boundary_read_falls_back() {
        let mut col = DictColumn::default();
        // First batch: 10 rows, values cycling 0..5.
        let batch1: Vec<&str> = (0..10).map(|i| ["a", "b", "c", "d", "e"][i % 5]).collect();
        col.append_string_array(&StringArray::from(batch1)).unwrap();
        col.freeze_active();

        // Second batch: 10 more rows.
        let batch2: Vec<&str> = (0..10).map(|i| ["e", "d", "c", "b", "a"][i % 5]).collect();
        col.append_string_array(&StringArray::from(batch2)).unwrap();
        col.freeze_active();

        // Request range [8, 12) — spans the boundary between chunk 0 and chunk 1.
        // Chunk 0 keys: [0,1,2,3,4,0,1,2,3,4] (a=0,b=1,c=2,d=3,e=4)
        // Chunk 1 keys: [4,3,2,1,0,4,3,2,1,0] (e,d,c,b,a cycling)
        // Row 8 = chunk0[8] = 3 (d), Row 9 = chunk0[9] = 4 (e)
        // Row 10 = chunk1[0] = 4 (e), Row 11 = chunk1[1] = 3 (d)
        let keys = col.keys_slice(8, 4);
        assert_eq!(keys.len(), 4);
        assert_eq!(keys.values(), &[3, 4, 4, 3]);

        // Full round-trip to verify values.
        let mat = materialize(&col, 8, 4);
        assert_eq!(
            mat,
            vec![
                Some("d".to_owned()),
                Some("e".to_owned()),
                Some("e".to_owned()),
                Some("d".to_owned()),
            ]
        );
    }

    #[test]
    fn clear_resets_frozen_and_active() {
        let mut col = DictColumn::default();
        col.append_string_array(&StringArray::from(vec!["a", "b"]))
            .unwrap();
        col.freeze_active();
        col.append_string_array(&StringArray::from(vec!["c"]))
            .unwrap();

        assert_eq!(col.frozen_keys.len(), 1);
        assert_eq!(col.frozen_row_count, 2);
        assert_eq!(col.active_keys.len(), 1);

        col.clear();

        assert!(col.frozen_keys.is_empty());
        assert_eq!(col.frozen_row_count, 0);
        assert!(col.active_keys.is_empty());
        assert!(col.keys_slice(0, 0).is_empty());
    }

    #[test]
    fn freeze_empty_is_noop() {
        let mut col = DictColumn::default();
        col.freeze_active();
        assert!(col.frozen_keys.is_empty());
        assert_eq!(col.frozen_row_count, 0);
    }

    #[test]
    fn sub_range_within_frozen_chunk() {
        let mut col = DictColumn::default();
        col.append_string_array(&StringArray::from(vec!["a", "b", "c", "d", "e"]))
            .unwrap();
        col.freeze_active();

        // Sub-range [1, 3) within the single frozen chunk.
        let keys = col.keys_slice(1, 3);
        assert_eq!(keys.values(), &[1, 2, 3]);
        assert_eq!(keys.len(), 3);
    }
}
