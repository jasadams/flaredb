//! Preadmitted, fixed-row List<Utf8> ingestion chunks.
use super::managed_backing::{Directory, bitmap_set};
use super::managed_primitive::CHUNK_ROWS;
use crate::memory_budget::{AllocationClass, AllocationTag, Budget, OwnedMutableBytes};
use anyhow::{Context, Result, ensure};
use datafusion::arrow::array::{Array, ArrayData, ArrayRef, ListArray, StringArray, make_array};
use datafusion::arrow::datatypes::{DataType, FieldRef};

#[derive(Clone, Copy, Debug, Default)]
pub struct ListSize {
    pub children: usize,
    pub bytes: usize,
}
impl ListSize {
    pub fn add(self, other: Self) -> Result<Self> {
        Ok(Self {
            children: self
                .children
                .checked_add(other.children)
                .context("List child count overflow")?,
            bytes: self
                .bytes
                .checked_add(other.bytes)
                .context("List value bytes overflow")?,
        })
    }
    pub fn input(source: &dyn Array) -> Result<Self> {
        let array = source
            .as_any()
            .downcast_ref::<ListArray>()
            .context("expected List<Utf8>")?;
        let strings = array
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .context("expected Utf8 list child")?;
        let mut size = Self::default();
        for row in 0..array.len() {
            if array.is_valid(row) {
                let start = usize::try_from(array.value_offsets()[row])?;
                let end = usize::try_from(array.value_offsets()[row + 1])?;
                size.children = size
                    .children
                    .checked_add(end - start)
                    .context("List child count overflow")?;
                for index in start..end {
                    if strings.is_valid(index) {
                        size.bytes = size
                            .bytes
                            .checked_add(strings.value(index).len())
                            .context("List bytes overflow")?;
                    }
                }
            }
        }
        i32::try_from(size.children).context("List offsets exceed i32")?;
        i32::try_from(size.bytes).context("List Utf8 offsets exceed i32")?;
        Ok(size)
    }
}

#[derive(Debug)]
struct Chunk {
    offsets: OwnedMutableBytes,
    nulls: OwnedMutableBytes,
    child_offsets: OwnedMutableBytes,
    child_nulls: OwnedMutableBytes,
    values: OwnedMutableBytes,
    len: usize,
    size: ListSize,
}
impl Chunk {
    fn capacity(children: usize, bytes: usize) -> Result<ListSize> {
        let capacity = |size: usize| {
            size.max(1)
                .checked_next_power_of_two()
                .context("List capacity overflow")
        };
        Ok(ListSize {
            children: capacity(children)?,
            bytes: capacity(bytes)?,
        })
    }
    fn allocate(budget: &Budget, size: ListSize) -> Result<Self> {
        let capacity = Self::capacity(size.children, size.bytes)?;
        let offsets = capacity
            .children
            .checked_add(1)
            .and_then(|n| n.checked_mul(4))
            .context("List offsets overflow")?;
        Ok(Self {
            offsets: budget.try_allocate_mutable((CHUNK_ROWS + 1) * 4)?,
            nulls: budget.try_allocate_mutable(CHUNK_ROWS / 8)?,
            child_offsets: budget.try_allocate_mutable(offsets)?,
            child_nulls: budget.try_allocate_mutable(capacity.children.div_ceil(8))?,
            values: budget.try_allocate_mutable(capacity.bytes)?,
            len: 0,
            size: ListSize::default(),
        })
    }
    const fn fits(&self, size: ListSize) -> bool {
        size.children < self.child_offsets.len() / 4
            && size.children <= self.child_nulls.len() * 8
            && size.bytes <= self.values.len()
    }
    fn copy_from(&mut self, previous: &Self) {
        for (destination, source) in [
            (&mut self.offsets, &previous.offsets),
            (&mut self.nulls, &previous.nulls),
            (&mut self.child_offsets, &previous.child_offsets),
            (&mut self.child_nulls, &previous.child_nulls),
            (&mut self.values, &previous.values),
        ] {
            destination.as_mut_slice()[..source.len()].copy_from_slice(source.as_slice());
        }
        self.len = previous.len;
        self.size = previous.size;
    }
    fn append(&mut self, source: &ListArray, start: usize, len: usize) {
        let strings = source
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("prepared Utf8 child");
        for row in start..start + len {
            bitmap_set(&mut self.nulls, self.len, source.is_valid(row));
            if source.is_valid(row) {
                let begin =
                    usize::try_from(source.value_offsets()[row]).expect("validated List offset");
                let end = usize::try_from(source.value_offsets()[row + 1])
                    .expect("validated List offset");
                for child in begin..end {
                    bitmap_set(
                        &mut self.child_nulls,
                        self.size.children,
                        strings.is_valid(child),
                    );
                    if strings.is_valid(child) {
                        let value = strings.value(child).as_bytes();
                        let end = self.size.bytes + value.len();
                        self.values.as_mut_slice()[self.size.bytes..end].copy_from_slice(value);
                        self.size.bytes = end;
                    }
                    self.size.children += 1;
                    write_offset(&mut self.child_offsets, self.size.children, self.size.bytes);
                }
            }
            self.len += 1;
            write_offset(&mut self.offsets, self.len, self.size.children);
        }
    }
}
fn write_offset(buffer: &mut OwnedMutableBytes, index: usize, offset: usize) {
    buffer.as_mut_slice()[index * 4..(index + 1) * 4].copy_from_slice(
        &i32::try_from(offset)
            .expect("prepared i32 offset")
            .to_ne_bytes(),
    );
}
fn read_offset(buffer: &OwnedMutableBytes, index: usize) -> usize {
    usize::try_from(i32::from_ne_bytes(
        buffer.as_slice()[index * 4..(index + 1) * 4]
            .try_into()
            .expect("fixed offset width"),
    ))
    .expect("nonnegative List offset")
}

#[derive(Debug)]
pub struct ManagedList {
    field: FieldRef,
    budget: Budget,
    active: Option<Chunk>,
}
#[derive(Debug)]
pub struct PreparedList {
    replacements: Directory<Option<Chunk>>,
    position: usize,
}
impl ManagedList {
    pub fn new(field: FieldRef, budget: Budget) -> Result<Self> {
        ensure!(
            *field.data_type() == DataType::Utf8,
            "managed List supports Utf8 children only"
        );
        Ok(Self {
            field,
            budget: budget.with_class(AllocationClass::MutableInput),
            active: None,
        })
    }
    pub fn empty_required(source: &dyn Array) -> Result<usize> {
        use crate::memory_budget::mutable_backing_capacity;
        let rows = source.len();
        let count = rows
            .div_ceil(CHUNK_ROWS)
            .checked_add(1)
            .context("List directory overflow")?
            .checked_next_power_of_two()
            .context("List directory overflow")?;
        let mut required = count
            .checked_mul(std::mem::size_of::<Option<Chunk>>())
            .context("List directory overflow")?;
        for start in (0..rows).step_by(CHUNK_ROWS) {
            let size =
                ListSize::input(source.slice(start, (rows - start).min(CHUNK_ROWS)).as_ref())?;
            let capacity = Chunk::capacity(size.children, size.bytes)?;
            for bytes in [
                (CHUNK_ROWS + 1) * 4,
                CHUNK_ROWS / 8,
                capacity
                    .children
                    .checked_add(1)
                    .and_then(|n| n.checked_mul(4))
                    .context("List capacity overflow")?,
                capacity.children.div_ceil(8),
                capacity.bytes,
            ] {
                required = required
                    .checked_add(mutable_backing_capacity(bytes).context("List capacity overflow")?)
                    .context("List capacity overflow")?;
            }
        }
        Ok(required)
    }
    pub fn prepare(&self, source: &dyn Array) -> Result<PreparedList> {
        let source = source
            .as_any()
            .downcast_ref::<ListArray>()
            .context("expected native List")?;
        ensure!(
            source.data_type() == &DataType::List(self.field.clone()),
            "List field differs from schema"
        );
        let mut replacements = Directory::default();
        replacements.install_growth(
            replacements.prepare_growth(&self.budget, source.len().div_ceil(CHUNK_ROWS) + 1)?,
        );
        let mut start = 0;
        let mut current_len = self.active.as_ref().map_or(0, |c| c.len);
        let mut previous = self.active.as_ref();
        while start < source.len() {
            let len = (CHUNK_ROWS - current_len).min(source.len() - start);
            let needed = previous
                .map_or_else(ListSize::default, |c| c.size)
                .add(ListSize::input(&source.slice(start, len))?)?;
            i32::try_from(needed.children).context("List offsets exceed i32")?;
            i32::try_from(needed.bytes).context("List bytes exceed i32")?;
            let replacement = if previous.is_none_or(|c| !c.fits(needed)) {
                let capacity = previous.map_or(needed, |old| ListSize {
                    children: needed.children.max(old.child_offsets.len() / 4 - 1),
                    bytes: needed.bytes.max(old.values.len()),
                });
                let mut chunk = Chunk::allocate(&self.budget, capacity)?;
                if let Some(old) = previous {
                    chunk.copy_from(old);
                }
                Some(chunk)
            } else {
                None
            };
            replacements.push(replacement);
            start += len;
            current_len = 0;
            previous = None;
        }
        Ok(PreparedList {
            replacements,
            position: 0,
        })
    }
    pub fn append_window(
        &mut self,
        source: &dyn Array,
        start: usize,
        len: usize,
        prepared: &mut PreparedList,
    ) {
        if let Some(chunk) = prepared.replacements.as_mut_slice()[prepared.position].take() {
            self.active = Some(chunk);
        }
        prepared.position += 1;
        self.active.as_mut().expect("prepared List chunk").append(
            source
                .as_any()
                .downcast_ref::<ListArray>()
                .expect("prepared List source"),
            start,
            len,
        );
    }
    pub fn freeze(&mut self) -> Result<(ArrayRef, [AllocationTag; 5])> {
        let chunk = self.active.take().context("missing active List")?;
        let offsets = chunk.offsets.freeze();
        let nulls = chunk.nulls.freeze();
        let child_offsets = chunk.child_offsets.freeze();
        let child_nulls = chunk.child_nulls.freeze();
        let values = chunk.values.freeze();
        let tags = [
            offsets.allocation_tag(),
            nulls.allocation_tag(),
            child_offsets.allocation_tag(),
            child_nulls.allocation_tag(),
            values.allocation_tag(),
        ];
        let child = ArrayData::builder(DataType::Utf8)
            .len(chunk.size.children)
            .add_buffer(child_offsets.arrow_view())
            .add_buffer(values.arrow_view())
            .null_bit_buffer(Some(child_nulls.arrow_view()))
            .build()?;
        let list = ArrayData::builder(DataType::List(self.field.clone()))
            .len(chunk.len)
            .add_buffer(offsets.arrow_view())
            .null_bit_buffer(Some(nulls.arrow_view()))
            .add_child_data(child)
            .build()?;
        Ok((make_array(list), tags))
    }
    pub fn snapshot(&self) -> Result<ArrayRef> {
        let chunk = self.active.as_ref().context("missing active List")?;
        let copy = |source: &OwnedMutableBytes| {
            super::managed_backing::copy_buffer(&self.budget, source.as_slice())
        };
        let child = ArrayData::builder(DataType::Utf8)
            .len(chunk.size.children)
            .add_buffer(copy(&chunk.child_offsets)?)
            .add_buffer(copy(&chunk.values)?)
            .null_bit_buffer(Some(copy(&chunk.child_nulls)?))
            .build()?;
        Ok(make_array(
            ArrayData::builder(DataType::List(self.field.clone()))
                .len(chunk.len)
                .add_buffer(copy(&chunk.offsets)?)
                .null_bit_buffer(Some(copy(&chunk.nulls)?))
                .add_child_data(child)
                .build()?,
        ))
    }
    pub fn visit_row(
        &self,
        row: usize,
        visitor: &mut dyn FnMut(Option<&str>) -> Result<()>,
    ) -> Result<bool> {
        let chunk = self.active.as_ref().context("missing active List")?;
        let valid = chunk.nulls.as_slice()[row / 8] & (1 << (row % 8)) != 0;
        if valid {
            for index in read_offset(&chunk.offsets, row)..read_offset(&chunk.offsets, row + 1) {
                let child_valid = chunk.child_nulls.as_slice()[index / 8] & (1 << (index % 8)) != 0;
                let value = if child_valid {
                    Some(std::str::from_utf8(
                        &chunk.values.as_slice()[read_offset(&chunk.child_offsets, index)
                            ..read_offset(&chunk.child_offsets, index + 1)],
                    )?)
                } else {
                    None
                };
                visitor(value)?;
            }
        }
        Ok(valid)
    }
    pub fn truncate(&mut self, len: usize) {
        if let Some(chunk) = self.active.as_mut() {
            chunk.len = len;
            chunk.size.children = read_offset(&chunk.offsets, len);
            chunk.size.bytes = read_offset(&chunk.child_offsets, chunk.size.children);
        }
    }
    pub fn reset(&mut self) {
        self.active = None;
    }
    pub fn memory_bytes(&self) -> usize {
        self.active.as_ref().map_or(0, |c| {
            c.offsets.len()
                + c.nulls.len()
                + c.child_offsets.len()
                + c.child_nulls.len()
                + c.values.len()
        })
    }
}
