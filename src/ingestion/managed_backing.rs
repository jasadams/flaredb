//! Exact retained-input backing adapters. Every destination is admitted before
//! allocation and every Arrow child buffer retains its allocation's owner.

use crate::memory_budget::{
    AllocationClass, AllocationTag, Budget, OwnedMutableBytes, Reservation,
};
use anyhow::{Context, Result};
use datafusion::arrow::array::ArrayData;
use datafusion::arrow::array::{Array, ArrayRef, RecordBatch, make_array};
use datafusion::arrow::buffer::{BooleanBuffer, Buffer, NullBuffer};

pub fn copy_buffer(budget: &Budget, source: &[u8]) -> Result<Buffer> {
    let mut backing =
        budget.try_allocate_mutable_class(source.len(), AllocationClass::SnapshotCache)?;
    backing.as_mut_slice().copy_from_slice(source);
    Ok(backing.freeze().arrow_view())
}

pub fn array_tag_count(source: &dyn Array) -> Result<usize> {
    fn count(data: &ArrayData) -> Result<usize> {
        data.child_data().iter().try_fold(
            data.buffers().len() + usize::from(data.nulls().is_some()),
            |total, child| {
                total
                    .checked_add(count(child)?)
                    .context("snapshot owner directory overflow")
            },
        )
    }
    count(&source.to_data())
}

pub fn copy_array_tagged(
    budget: &Budget,
    source: &dyn Array,
    tags: &mut dyn FnMut(AllocationTag),
) -> Result<ArrayRef> {
    Ok(make_array(copy_data(budget, &source.to_data(), tags)?))
}

fn copy_data(
    budget: &Budget,
    source: &ArrayData,
    tags: &mut dyn FnMut(AllocationTag),
) -> Result<ArrayData> {
    let mut copy = |source: &[u8]| -> Result<Buffer> {
        let mut backing =
            budget.try_allocate_mutable_class(source.len(), AllocationClass::SnapshotCache)?;
        backing.as_mut_slice().copy_from_slice(source);
        let backing = backing.freeze();
        tags(backing.allocation_tag());
        Ok(backing.arrow_view())
    };
    let buffers = source
        .buffers()
        .iter()
        .map(|buffer| copy(buffer.as_slice()))
        .collect::<Result<Vec<_>>>()?;
    let nulls = source
        .nulls()
        .map(|nulls| {
            copy(nulls.buffer().as_slice()).map(|buffer| {
                NullBuffer::new(BooleanBuffer::new(buffer, nulls.offset(), nulls.len()))
            })
        })
        .transpose()?;
    let children = source
        .child_data()
        .iter()
        .map(|child| copy_data(budget, child, tags))
        .collect::<Result<Vec<_>>>()?;
    ArrayData::builder(source.data_type().clone())
        .len(source.len())
        .offset(source.offset())
        .buffers(buffers)
        .nulls(nulls)
        .child_data(children)
        .build()
        .context("invalid managed Arrow backing")
}

pub fn copy_batch_tagged(
    budget: &Budget,
    source: &RecordBatch,
    tags: &mut dyn FnMut(AllocationTag),
) -> Result<RecordBatch> {
    let mut columns = Vec::new();
    columns.try_reserve_exact(source.num_columns())?;
    for array in source.columns() {
        columns.push(copy_array_tagged(budget, array.as_ref(), tags)?);
    }
    let options =
        datafusion::arrow::array::RecordBatchOptions::new().with_row_count(Some(source.num_rows()));
    RecordBatch::try_new_with_options(source.schema(), columns, &options)
        .context("invalid managed retained batch")
}

/// A finite, explicitly admitted Rust directory. Replacement retains the old
/// allocation while preparing the new destination. Metadata objects referenced
/// by entries own their separate Arrow backing, so moving this directory never
/// refunds those buffers.
#[derive(Debug)]
pub struct Directory<T> {
    entries: Vec<T>,
    credit: Option<Reservation>,
}
impl<T> Default for Directory<T> {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
            credit: None,
        }
    }
}
impl<T> Directory<T> {
    pub(crate) fn unmanaged(capacity: usize) -> Self {
        Self {
            entries: Vec::with_capacity(capacity),
            credit: None,
        }
    }
    pub(crate) fn prepare_growth(
        &self,
        budget: &Budget,
        additional: usize,
    ) -> Result<Option<Self>> {
        let needed = self
            .entries
            .len()
            .checked_add(additional)
            .context("directory length overflow")?;
        if needed <= self.entries.capacity() {
            return Ok(None);
        }
        let capacity = needed
            .checked_next_power_of_two()
            .context("directory capacity overflow")?;
        let bytes = capacity
            .checked_mul(std::mem::size_of::<T>())
            .context("directory size overflow")?;
        let credit = budget.try_reserve(bytes)?;
        let mut entries = Vec::new();
        entries
            .try_reserve_exact(capacity)
            .context("directory allocation failed")?;
        anyhow::ensure!(
            entries.capacity() == capacity,
            "directory allocator changed exact capacity"
        );
        Ok(Some(Self {
            entries,
            credit: Some(credit),
        }))
    }
    pub(crate) fn install_growth(&mut self, replacement: Option<Self>) {
        if let Some(mut replacement) = replacement {
            replacement.entries.append(&mut self.entries);
            *self = replacement;
        }
    }
    pub(crate) fn push(&mut self, value: T) {
        assert!(
            self.credit.is_none() || self.entries.len() < self.entries.capacity(),
            "unprepared directory append"
        );
        self.entries.push(value);
    }
    pub(crate) fn pop_last(&mut self) -> T {
        self.entries.pop().expect("prepared directory entry")
    }
    pub(crate) fn drain(&mut self) -> std::vec::Drain<'_, T> {
        self.entries.drain(..)
    }
    pub(crate) fn remove(&mut self, index: usize) -> T {
        self.entries.remove(index)
    }
    pub(crate) fn clear(&mut self) {
        self.entries.clear();
    }
    pub(crate) fn truncate(&mut self, len: usize) {
        self.entries.truncate(len);
    }
    pub(crate) fn as_mut_slice(&mut self) -> &mut [T] {
        &mut self.entries
    }
    pub(crate) fn as_slice(&self) -> &[T] {
        &self.entries
    }
    pub(crate) fn last_mut(&mut self) -> Option<&mut T> {
        self.entries.last_mut()
    }
    pub(crate) const fn len(&self) -> usize {
        self.entries.len()
    }
    pub(crate) fn capacity_bytes(&self) -> usize {
        self.credit.as_ref().map_or(0, Reservation::bytes)
    }
}

pub fn bitmap_set(backing: &mut OwnedMutableBytes, index: usize, valid: bool) {
    let byte = &mut backing.as_mut_slice()[index / 8];
    let bit = 1 << (index % 8);
    if valid {
        *byte |= bit;
    } else {
        *byte &= !bit;
    }
}

impl<T> std::ops::Deref for Directory<T> {
    type Target = [T];
    fn deref(&self) -> &[T] {
        &self.entries
    }
}
impl<'a, T> IntoIterator for &'a Directory<T> {
    type Item = &'a T;
    type IntoIter = std::slice::Iter<'a, T>;
    fn into_iter(self) -> Self::IntoIter {
        self.entries.iter()
    }
}
