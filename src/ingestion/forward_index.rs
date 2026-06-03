//! Forward-index storage for the mutable segment — Pinot's consuming-segment
//! data model, adapted to safe Rust.
//!
//! Each string column is stored as ONE segment-level dictionary
//! ([`MutableDictionary`], a monotonic value→id interner whose IDs never
//! change) plus a flat array of dict IDs (the "forward index"). Because the
//! dictionary spans the whole segment, a given string always maps to the same
//! ID for every row — which lets the query path group on integer IDs without
//! ever materializing strings (the dict→Utf8 cast that dominates today's path).
//!
//! **Concurrency note.** Pinot keeps its forward index in fixed off-heap chunks
//! so readers can walk it lock-free via a volatile doc count. That relies on
//! unsafe memory access, which this project forbids (`CODING_STANDARDS.md`), so
//! we keep the buffer behind the existing `RwLock` and use a plain growing
//! `Vec<i32>`. The lock was never the bottleneck — the cost was the dict→Utf8
//! cast plus string hashing — so the win here is the segment-wide dictionary,
//! not lock-free reads. Fixed chunks would be cargo-culting without the
//! lock-free read they exist to enable.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result};
use datafusion::arrow::array::{Array, ArrayRef, DictionaryArray, Int32Array, StringArray};
use datafusion::arrow::datatypes::Int32Type;

/// Sentinel dict ID marking a null row in the forward index.
const NULL_ID: i32 = -1;

/// Monotonic value→id interner for a single string column. IDs are assigned in
/// first-seen order and never change for the life of the segment (mirrors
/// Pinot's `BaseOnHeapMutableDictionary`).
#[derive(Debug, Default)]
pub(crate) struct MutableDictionary {
    value_to_id: HashMap<Arc<str>, i32>,
    id_to_value: Vec<Arc<str>>,
}

impl MutableDictionary {
    /// Intern a value, returning its stable dict ID (assigning a new one if
    /// previously unseen).
    fn intern(&mut self, value: &str) -> Result<i32> {
        if let Some(&id) = self.value_to_id.get(value) {
            return Ok(id);
        }
        let id = i32::try_from(self.id_to_value.len())
            .context("string column cardinality exceeds i32::MAX")?;
        let shared: Arc<str> = Arc::from(value);
        self.id_to_value.push(Arc::clone(&shared));
        self.value_to_id.insert(shared, id);
        Ok(id)
    }

    /// Arrow `StringArray` of the dictionary values, ordered by ID: position
    /// `i` holds the value whose dict ID is `i`.
    fn values_array(&self) -> StringArray {
        StringArray::from_iter_values(self.id_to_value.iter().map(|s| &**s))
    }

    /// Approximate heap size: the value bytes plus per-entry map/vec overhead.
    fn memory_bytes(&self) -> usize {
        let value_bytes: usize = self.id_to_value.iter().map(|s| s.len()).sum();
        // Each distinct value is held once (Arc<str>) and referenced from both
        // the map and the vec; ~24 bytes/entry of pointer + hash bookkeeping.
        value_bytes + self.id_to_value.len() * 24
    }
}

/// One string column: a segment dictionary plus a flat forward index of dict
/// IDs (`NULL_ID` marks a null row).
#[derive(Debug, Default)]
pub(crate) struct DictColumn {
    dict: MutableDictionary,
    keys: Vec<i32>,
}

impl DictColumn {
    /// Append every row of an Arrow `StringArray` (nulls preserved), interning
    /// values into the segment dictionary.
    pub(crate) fn append_string_array(&mut self, arr: &StringArray) -> Result<()> {
        self.keys.reserve(arr.len());
        for i in 0..arr.len() {
            if arr.is_null(i) {
                self.keys.push(NULL_ID);
            } else {
                let id = self.dict.intern(arr.value(i))?;
                self.keys.push(id);
            }
        }
        Ok(())
    }

    /// Reset to empty (used when the segment is frozen/flushed).
    pub(crate) fn clear(&mut self) {
        self.dict = MutableDictionary::default();
        self.keys.clear();
    }

    /// Dict IDs for rows `[start, start+len)` as an `Int32Array` (nulls marked
    /// via the validity buffer).
    pub(crate) fn keys_slice(&self, start: usize, len: usize) -> Int32Array {
        let slice = &self.keys[start..start + len];
        slice.iter().map(|&k| (k != NULL_ID).then_some(k)).collect()
    }

    /// Approximate in-memory size: forward-index keys plus the dictionary.
    pub(crate) fn memory_bytes(&self) -> usize {
        self.keys.capacity() * std::mem::size_of::<i32>() + self.dict.memory_bytes()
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
        let keys = self.keys_slice(start, len);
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
}
