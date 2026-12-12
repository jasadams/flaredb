//! Stable dictionary IDs with exact admitted value, lookup and key backing.
use super::managed_backing::{Directory, bitmap_set};
use super::managed_primitive::CHUNK_ROWS;
use crate::memory_budget::{AllocationClass, AllocationTag, Budget, OwnedBytes, OwnedMutableBytes};
use anyhow::{Context, Result};
use datafusion::arrow::array::ArrayData;
use datafusion::arrow::array::{Array, ArrayRef, Int32Array, StringArray, make_array};
use datafusion::arrow::datatypes::DataType;
use std::sync::Arc;

const SLOT_BYTES: usize = 16;
#[derive(Debug)]
struct Value {
    bytes: OwnedBytes,
    hash: u64,
}
impl Drop for Value {
    fn drop(&mut self) {
        self.bytes.allocation_tag().retire();
    }
}
impl Value {
    fn as_str(&self) -> &str {
        std::str::from_utf8(self.bytes.as_slice()).expect("dictionary preserves Utf8")
    }
}
#[derive(Debug)]
struct FrozenKeys {
    array: Arc<Int32Array>,
    start: usize,
    tags: [AllocationTag; 2],
}
impl Drop for FrozenKeys {
    fn drop(&mut self) {
        for tag in &self.tags {
            tag.retire();
        }
    }
}
impl std::ops::Deref for FrozenKeys {
    type Target = Int32Array;
    fn deref(&self) -> &Int32Array {
        &self.array
    }
}
#[derive(Debug)]
struct Keys {
    values: OwnedMutableBytes,
    nulls: OwnedMutableBytes,
    len: usize,
}
#[derive(Debug)]
pub struct ManagedDictionary {
    budget: Budget,
    values: Directory<Value>,
    lookup: Option<OwnedMutableBytes>,
    active: Option<Keys>,
    frozen: Directory<FrozenKeys>,
    frozen_rows: usize,
}
#[derive(Debug)]
pub struct PreparedDictionary {
    values: Directory<Value>,
    value_directory: Option<Directory<Value>>,
    lookup: Option<OwnedMutableBytes>,
    keys: Directory<Keys>,
    frozen_directory: Option<Directory<FrozenKeys>>,
}
impl ManagedDictionary {
    pub(crate) fn empty_required<'a>(
        source: &impl datafusion::arrow::array::StringArrayType<'a>,
    ) -> Result<usize> {
        let unique: std::collections::HashSet<&str> = source.iter().flatten().collect();
        let count = unique.len();
        let mut bytes = unique.iter().try_fold(0_usize, |sum, value| {
            sum.checked_add(
                crate::memory_budget::mutable_backing_capacity(value.len())
                    .context("dictionary byte overflow")?,
            )
            .context("dictionary byte overflow")
        })?;
        if count > 0 {
            let directory = count
                .checked_next_power_of_two()
                .and_then(|count| count.checked_mul(std::mem::size_of::<Value>()))
                .context("dictionary directory overflow")?;
            let slots = count
                .checked_mul(2)
                .context("dictionary lookup overflow")?
                .max(16)
                .checked_next_power_of_two()
                .context("dictionary lookup overflow")?;
            bytes = bytes
                .checked_add(
                    directory
                        .checked_mul(2)
                        .context("dictionary preparation overflow")?,
                )
                .and_then(|bytes| bytes.checked_add(slots.checked_mul(SLOT_BYTES)?))
                .context("dictionary capacity overflow")?;
        }
        let chunks = source.len().div_ceil(CHUNK_ROWS);
        if chunks > 0 {
            bytes = bytes
                .checked_add(
                    chunks
                        .checked_mul(CHUNK_ROWS * 4 + CHUNK_ROWS / 8)
                        .context("dictionary keys overflow")?,
                )
                .and_then(|bytes| {
                    bytes.checked_add(
                        chunks
                            .checked_next_power_of_two()?
                            .checked_mul(std::mem::size_of::<Keys>())?,
                    )
                })
                .context("dictionary capacity overflow")?;
        }
        let frozen = source.len() / CHUNK_ROWS;
        if frozen > 0 {
            bytes = bytes
                .checked_add(
                    frozen
                        .checked_next_power_of_two()
                        .and_then(|count| count.checked_mul(std::mem::size_of::<FrozenKeys>()))
                        .context("key directory overflow")?,
                )
                .context("dictionary capacity overflow")?;
        }
        Ok(bytes)
    }
    pub(crate) fn new(budget: Budget) -> Self {
        Self {
            budget: budget.with_class(AllocationClass::MutableInput),
            values: Directory::default(),
            lookup: None,
            active: None,
            frozen: Directory::default(),
            frozen_rows: 0,
        }
    }
    fn hash(value: &str) -> u64 {
        xxhash_rust::xxh64::xxh64(value.as_bytes(), 0)
    }
    fn slot(table: &OwnedMutableBytes, slot: usize) -> (u64, usize) {
        let data = &table.as_slice()[slot * SLOT_BYTES..(slot + 1) * SLOT_BYTES];
        (
            u64::from_ne_bytes(data[..8].try_into().expect("hash width")),
            usize::try_from(u64::from_ne_bytes(data[8..].try_into().expect("ID width")))
                .expect("dictionary ID fits usize"),
        )
    }
    fn insert(table: &mut OwnedMutableBytes, hash: u64, id: usize) {
        let count = table.len() / SLOT_BYTES;
        let mut index = usize::try_from(hash % u64::try_from(count).expect("slot count fits u64"))
            .expect("slot index fits usize");
        while Self::slot(table, index).1 != 0 {
            index = (index + 1) % count;
        }
        let data = &mut table.as_mut_slice()[index * SLOT_BYTES..(index + 1) * SLOT_BYTES];
        data[..8].copy_from_slice(&hash.to_ne_bytes());
        data[8..].copy_from_slice(
            &u64::try_from(id + 1)
                .expect("dictionary ID fits u64")
                .to_ne_bytes(),
        );
    }
    pub(crate) fn lookup_id(&self, value: &str) -> Option<i32> {
        self.id(value)
    }
    fn id(&self, value: &str) -> Option<i32> {
        let table = self.lookup.as_ref()?;
        let hash = Self::hash(value);
        let count = table.len() / SLOT_BYTES;
        let mut index = usize::try_from(hash % u64::try_from(count).ok()?).ok()?;
        loop {
            let (stored_hash, id) = Self::slot(table, index);
            if id == 0 {
                return None;
            }
            if hash == stored_hash && self.values.as_slice()[id - 1].as_str() == value {
                return i32::try_from(id - 1).ok();
            }
            index = (index + 1) % count;
        }
    }
    pub(crate) fn prepare(&self, source: &StringArray) -> Result<PreparedDictionary> {
        // The borrowed set is bounded transient preparation, not retained source
        // input. Every distinct retained value is allocated only after admission.
        let mut unique = std::collections::HashSet::new();
        for value in source.iter().flatten() {
            if self.id(value).is_none() {
                unique.insert(value);
            }
        }
        let new_count = unique.len();
        let needed = self
            .values
            .len()
            .checked_add(new_count)
            .context("dictionary cardinality overflow")?;
        i32::try_from(needed).context("dictionary cardinality exceeds i32")?;
        let value_directory = self.values.prepare_growth(&self.budget, new_count)?;
        let mut values = Directory::default();
        let growth = values.prepare_growth(&self.budget, new_count)?;
        values.install_growth(growth);
        // Source order, rather than hash iteration order, determines stable IDs.
        for value in source.iter().flatten() {
            if unique.remove(value) {
                let mut bytes = self.budget.try_allocate_mutable(value.len())?;
                bytes.as_mut_slice().copy_from_slice(value.as_bytes());
                values.push(Value {
                    bytes: bytes.freeze(),
                    hash: Self::hash(value),
                });
            }
        }
        let existing_slots = self
            .lookup
            .as_ref()
            .map_or(0, |table| table.len() / SLOT_BYTES);
        let minimum_slots = needed
            .checked_mul(2)
            .context("dictionary lookup overflow")?
            .max(16);
        let lookup = if new_count > 0 && minimum_slots > existing_slots {
            let slots = minimum_slots
                .checked_next_power_of_two()
                .context("dictionary lookup capacity overflow")?;
            let mut table = self.budget.try_allocate_mutable(
                slots
                    .checked_mul(SLOT_BYTES)
                    .context("dictionary lookup size overflow")?,
            )?;
            for (id, value) in self.values.as_slice().iter().enumerate() {
                Self::insert(&mut table, value.hash, id);
            }
            Some(table)
        } else {
            None
        };
        let available = self.active.as_ref().map_or(0, |keys| CHUNK_ROWS - keys.len);
        let count = source.len().saturating_sub(available).div_ceil(CHUNK_ROWS);
        let frozen_count =
            (self.active.as_ref().map_or(0, |keys| keys.len) + source.len()) / CHUNK_ROWS;
        let frozen_directory = self.frozen.prepare_growth(&self.budget, frozen_count)?;
        let mut keys = Directory::default();
        let growth = keys.prepare_growth(&self.budget, count)?;
        keys.install_growth(growth);
        for _ in 0..count {
            keys.push(Keys {
                values: self.budget.try_allocate_mutable(CHUNK_ROWS * 4)?,
                nulls: self.budget.try_allocate_mutable(CHUNK_ROWS / 8)?,
                len: 0,
            });
        }
        Ok(PreparedDictionary {
            values,
            value_directory,
            lookup,
            keys,
            frozen_directory,
        })
    }
    pub(crate) fn commit_values(&mut self, prepared: &mut PreparedDictionary) {
        self.values.install_growth(prepared.value_directory.take());
        self.frozen.install_growth(prepared.frozen_directory.take());
        if let Some(table) = prepared.lookup.take() {
            self.lookup = Some(table);
        }
        for value in prepared.values.drain() {
            let id = self.values.len();
            Self::insert(
                self.lookup.as_mut().expect("prepared dictionary lookup"),
                value.hash,
                id,
            );
            self.values.push(value);
        }
    }
    pub(crate) fn append_window(
        &mut self,
        source: &StringArray,
        start: usize,
        len: usize,
        prepared: &mut PreparedDictionary,
    ) {
        if self.active.is_none() {
            self.active = Some(prepared.keys.pop_last());
        }
        for index in start..start + len {
            let id = if source.is_null(index) {
                -1
            } else {
                self.id(source.value(index))
                    .expect("prepared dictionary value")
            };
            let keys = self.active.as_mut().expect("prepared active keys");
            assert!(keys.len < CHUNK_ROWS);
            keys.values.as_mut_slice()[keys.len * 4..(keys.len + 1) * 4]
                .copy_from_slice(&id.to_ne_bytes());
            bitmap_set(&mut keys.nulls, keys.len, id != -1);
            keys.len += 1;
        }
    }
    pub(crate) fn freeze(&mut self) -> Result<()> {
        let Some(keys) = self.active.take() else {
            return Ok(());
        };
        let values = keys.values.freeze();
        let nulls = keys.nulls.freeze();
        let tags = [values.allocation_tag(), nulls.allocation_tag()];
        let data = ArrayData::builder(DataType::Int32)
            .len(keys.len)
            .add_buffer(values.arrow_view())
            .null_bit_buffer(Some(nulls.arrow_view()))
            .build()?;
        let array = make_array(data);
        let array = array
            .as_any()
            .downcast_ref::<Int32Array>()
            .context("managed keys type")?
            .clone();
        self.frozen.push(FrozenKeys {
            array: Arc::new(array),
            start: self.frozen_rows,
            tags,
        });
        self.frozen_rows += keys.len;
        Ok(())
    }
    pub(crate) fn keys_slice(&self, start: usize, len: usize) -> Result<Arc<Int32Array>> {
        let mut offset = 0;
        for keys in self.frozen.as_slice() {
            if start >= offset && start + len <= offset + keys.len() {
                if start == offset && len == keys.len() {
                    return Ok(Arc::clone(&keys.array));
                }
                return Ok(Arc::new(keys.slice(start - offset, len)));
            }
            offset += keys.len();
        }
        let mut values = self.budget.try_allocate_mutable_class(
            len.checked_mul(4).context("key slice overflow")?,
            AllocationClass::SnapshotCache,
        )?;
        let mut nulls = self
            .budget
            .try_allocate_mutable_class(len.div_ceil(8), AllocationClass::SnapshotCache)?;
        for index in 0..len {
            let row = start + index;
            let (id, valid) = self.key_at(row);
            values.as_mut_slice()[index * 4..(index + 1) * 4].copy_from_slice(&id.to_ne_bytes());
            bitmap_set(&mut nulls, index, valid);
        }
        let array = make_array(
            ArrayData::builder(DataType::Int32)
                .len(len)
                .add_buffer(values.freeze().arrow_view())
                .null_bit_buffer(Some(nulls.freeze().arrow_view()))
                .build()?,
        );
        Ok(Arc::new(
            array
                .as_any()
                .downcast_ref::<Int32Array>()
                .context("managed keys type")?
                .clone(),
        ))
    }
    fn key_at(&self, row: usize) -> (i32, bool) {
        if row < self.frozen_rows {
            let index = self.frozen.partition_point(|keys| keys.start <= row) - 1;
            let keys = &self.frozen[index];
            return (
                keys.value(row - keys.start),
                keys.is_valid(row - keys.start),
            );
        }
        let keys = self.active.as_ref().expect("active dictionary key");
        let local = row - self.frozen_rows;
        let id = i32::from_ne_bytes(
            keys.values.as_slice()[local * 4..(local + 1) * 4]
                .try_into()
                .expect("key width"),
        );
        (id, id != -1)
    }
    pub(crate) fn values_array(&self) -> Result<ArrayRef> {
        let size = self
            .values
            .as_slice()
            .iter()
            .try_fold(0_usize, |sum, value| {
                sum.checked_add(value.bytes.len())
                    .context("dictionary value bytes overflow")
            })?;
        i32::try_from(size).context("dictionary Utf8 offsets overflow")?;
        let mut bytes = self
            .budget
            .try_allocate_mutable_class(size, AllocationClass::SnapshotCache)?;
        let mut offsets = self.budget.try_allocate_mutable_class(
            (self.values.len() + 1)
                .checked_mul(4)
                .context("dictionary offsets overflow")?,
            AllocationClass::SnapshotCache,
        )?;
        let mut offset = 0;
        for (index, value) in self.values.as_slice().iter().enumerate() {
            let end = offset + value.bytes.len();
            bytes.as_mut_slice()[offset..end].copy_from_slice(value.bytes.as_slice());
            offset = end;
            offsets.as_mut_slice()[(index + 1) * 4..(index + 2) * 4]
                .copy_from_slice(&i32::try_from(offset)?.to_ne_bytes());
        }
        Ok(make_array(
            ArrayData::builder(DataType::Utf8)
                .len(self.values.len())
                .add_buffer(offsets.freeze().arrow_view())
                .add_buffer(bytes.freeze().arrow_view())
                .build()?,
        ))
    }
    pub(crate) fn matching_row_ids(&self, target: i32) -> roaring::RoaringBitmap {
        let mut rows = roaring::RoaringBitmap::new();
        for keys in self.frozen.as_slice() {
            for index in 0..keys.len() {
                if keys.is_valid(index) && keys.value(index) == target {
                    rows.insert(u32::try_from(keys.start + index).expect("validated row count"));
                }
            }
        }
        if let Some(keys) = &self.active {
            for index in 0..keys.len {
                let id = i32::from_ne_bytes(
                    keys.values.as_slice()[index * 4..(index + 1) * 4]
                        .try_into()
                        .expect("key width"),
                );
                if id == target && id != -1 {
                    rows.insert(
                        u32::try_from(self.frozen_rows + index).expect("validated row count"),
                    );
                }
            }
        }
        rows
    }
    pub(crate) fn value_view(&self, value: &str) -> bytes::Bytes {
        let id = self.id(value).expect("prepared dictionary stat value");
        self.values.as_slice()[usize::try_from(id).expect("nonnegative dictionary ID")]
            .bytes
            .bytes_view()
    }
    pub(crate) fn value_at(&self, row: usize) -> Option<&str> {
        let (id, valid) = self.key_at(row);
        valid.then(|| {
            self.values.as_slice()[usize::try_from(id).expect("nonnegative dictionary ID")].as_str()
        })
    }
    pub(crate) fn truncate(&mut self, rows: usize) {
        let mut kept = 0;
        let mut count = 0;
        for keys in self.frozen.as_slice() {
            if kept + keys.len() > rows {
                break;
            }
            kept += keys.len();
            count += 1;
        }
        if kept < rows && count < self.frozen.len() {
            self.frozen.truncate(count + 1);
            let keys = self.frozen.last_mut().expect("retained key chunk");
            keys.array = Arc::new(keys.slice(0, rows - kept));
            self.active = None;
            self.frozen_rows = rows;
        } else {
            self.frozen.truncate(count);
            self.frozen_rows = kept;
            if let Some(keys) = self.active.as_mut() {
                keys.len = rows - kept;
            }
        }
    }
    #[cfg(test)]
    pub(crate) fn clear(&mut self) {
        *self = Self::new(self.budget.clone());
    }
    pub(crate) fn memory_bytes(&self) -> usize {
        self.values.capacity_bytes()
            + self.frozen.capacity_bytes()
            + self
                .values
                .as_slice()
                .iter()
                .map(|value| value.bytes.len())
                .sum::<usize>()
            + self.lookup.as_ref().map_or(0, OwnedMutableBytes::len)
            + self
                .active
                .as_ref()
                .map_or(0, |keys| keys.values.len() + keys.nulls.len())
            + self
                .frozen
                .as_slice()
                .iter()
                .map(|keys| keys.get_buffer_memory_size())
                .sum::<usize>()
    }
}
