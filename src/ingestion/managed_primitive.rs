//! Fixed-capacity primitive ingestion chunks.
use super::managed_backing::{Directory, bitmap_set, copy_buffer};
use super::managed_list::{ManagedList, PreparedList};
use crate::memory_budget::{AllocationClass, AllocationTag, Budget, OwnedMutableBytes};
use anyhow::{Context, Result, ensure};
use datafusion::arrow::array::ArrayData;
use datafusion::arrow::array::{Array, ArrayRef, make_array};
use datafusion::arrow::datatypes::DataType;

pub const CHUNK_ROWS: usize = 4096;

/// Whether `data_type` is a fixed-width scalar the mutable segment stores:
/// Boolean (bit-packed), the signed and unsigned integers, Float32/64,
/// Date32/64 and Timestamp. The one list of types shared by the builders, the
/// managed chunks and the capture sizing.
pub(crate) const fn is_scalar_column_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
    )
}

/// Bytes of value storage for `rows` values of a scalar column type: one bit
/// per Boolean, the type's own width for everything else (no widening).
pub(crate) fn scalar_value_bytes(data_type: &DataType, rows: usize) -> Result<usize> {
    debug_assert!(is_scalar_column_type(data_type));
    match data_type.primitive_width() {
        None => Ok(rows.div_ceil(8)),
        Some(width) => rows
            .checked_mul(width)
            .context("scalar value bytes overflow"),
    }
}
#[derive(Debug)]
struct Chunk {
    values: OwnedMutableBytes,
    nulls: OwnedMutableBytes,
    len: usize,
}
#[derive(Debug)]
pub struct Primitive {
    data_type: DataType,
    budget: Budget,
    active: Option<Chunk>,
    list: Option<Box<ManagedList>>,
}
#[derive(Debug)]
pub struct PreparedPrimitive {
    chunks: Directory<Chunk>,
    list: Option<PreparedList>,
}
#[derive(Debug)]
pub enum PrimitiveTags {
    Fixed([AllocationTag; 2]),
    List([AllocationTag; 5]),
}
impl PrimitiveTags {
    pub fn iter(&self) -> std::slice::Iter<'_, AllocationTag> {
        match self {
            Self::Fixed(tags) => tags.iter(),
            Self::List(tags) => tags.iter(),
        }
    }
}
impl Primitive {
    pub(crate) fn empty_required(data_type: &DataType, rows: usize) -> Result<usize> {
        let count = rows.div_ceil(CHUNK_ROWS);
        let directory = if count == 0 {
            0
        } else {
            count
                .checked_next_power_of_two()
                .and_then(|count| count.checked_mul(std::mem::size_of::<Chunk>()))
                .context("primitive directory overflow")?
        };
        let values = scalar_value_bytes(data_type, CHUNK_ROWS)?;
        count
            .checked_mul(values + CHUNK_ROWS / 8)
            .and_then(|bytes| bytes.checked_add(directory))
            .context("primitive capacity overflow")
    }
    pub(crate) fn new(data_type: DataType, budget: Budget) -> Result<Self> {
        if let DataType::List(field) = &data_type {
            return Ok(Self {
                data_type: data_type.clone(),
                budget: budget.clone(),
                active: None,
                // SegmentBuffer preadmits this fixed schema descriptor before construction.
                list: Some(Box::new(ManagedList::new(field.clone(), budget)?)),
            });
        }
        ensure!(
            is_scalar_column_type(&data_type),
            "unsupported managed primitive {data_type}"
        );
        Ok(Self {
            data_type,
            budget: budget.with_class(AllocationClass::MutableInput),
            active: None,
            list: None,
        })
    }
    /// Bytes of value storage in one chunk.
    fn value_bytes(&self) -> usize {
        scalar_value_bytes(&self.data_type, CHUNK_ROWS).expect("chunk bytes fit usize")
    }
    /// Bytes per value; `None` for the bit-packed Boolean.
    fn width(&self) -> Option<usize> {
        self.data_type.primitive_width()
    }
    pub(crate) fn prepare(&self, source: &dyn Array) -> Result<PreparedPrimitive> {
        if let Some(list) = &self.list {
            return Ok(PreparedPrimitive {
                chunks: Directory::default(),
                list: Some(list.prepare(source)?),
            });
        }
        let rows = source.len();
        let available = self
            .active
            .as_ref()
            .map_or(0, |chunk| CHUNK_ROWS - chunk.len);
        let count = rows.saturating_sub(available).div_ceil(CHUNK_ROWS);
        let mut chunks = Directory::default();
        let growth = chunks.prepare_growth(&self.budget, count)?;
        chunks.install_growth(growth);
        for _ in 0..count {
            chunks.push(Chunk {
                values: self.budget.try_allocate_mutable(self.value_bytes())?,
                nulls: self.budget.try_allocate_mutable(CHUNK_ROWS / 8)?,
                len: 0,
            });
        }
        Ok(PreparedPrimitive { chunks, list: None })
    }
    pub(crate) fn append_window(
        &mut self,
        source: &dyn Array,
        start: usize,
        len: usize,
        prepared: &mut PreparedPrimitive,
    ) {
        if let Some(list) = self.list.as_mut() {
            list.append_window(
                source,
                start,
                len,
                prepared.list.as_mut().expect("prepared managed List"),
            );
            return;
        }
        if self.active.is_none() {
            self.active = Some(prepared.chunks.pop_last());
        }
        let chunk = self.active.as_mut().expect("prepared primitive chunk");
        assert!(chunk.len + len <= CHUNK_ROWS);
        let data = source.to_data();
        for index in start..start + len {
            let target = chunk.len;
            let valid = !source.is_null(index);
            bitmap_set(&mut chunk.nulls, target, valid);
            if self.data_type == DataType::Boolean {
                let source_index = data.offset() + index;
                let value =
                    data.buffers()[0].as_slice()[source_index / 8] & (1 << (source_index % 8)) != 0;
                bitmap_set(&mut chunk.values, target, value && valid);
            } else if valid {
                let width = self
                    .data_type
                    .primitive_width()
                    .expect("fixed-width scalar");
                let source_offset = (data.offset() + index) * width;
                chunk.values.as_mut_slice()[target * width..(target + 1) * width].copy_from_slice(
                    &data.buffers()[0].as_slice()[source_offset..source_offset + width],
                );
            }
            chunk.len += 1;
        }
    }
    pub(crate) fn freeze(&mut self) -> Result<ArrayRef> {
        self.freeze_owned().map(|(array, _)| array)
    }
    pub(crate) fn freeze_owned(&mut self) -> Result<(ArrayRef, PrimitiveTags)> {
        if let Some(list) = self.list.as_mut() {
            return list
                .freeze()
                .map(|(array, tags)| (array, PrimitiveTags::List(tags)));
        }
        let chunk = self
            .active
            .take()
            .context("missing managed primitive chunk")?;
        let values = chunk.values.freeze();
        let nulls = chunk.nulls.freeze();
        let tags = [values.allocation_tag(), nulls.allocation_tag()];
        let array = make_array(
            ArrayData::builder(self.data_type.clone())
                .len(chunk.len)
                .add_buffer(values.arrow_view())
                .null_bit_buffer(Some(nulls.arrow_view()))
                .build()?,
        );
        Ok((array, PrimitiveTags::Fixed(tags)))
    }
    pub(crate) fn snapshot(&self) -> Result<ArrayRef> {
        if let Some(list) = &self.list {
            return list.snapshot();
        }
        let chunk = self
            .active
            .as_ref()
            .context("missing active primitive chunk")?;
        let value_bytes = scalar_value_bytes(&self.data_type, chunk.len)?;
        Ok(make_array(
            ArrayData::builder(self.data_type.clone())
                .len(chunk.len)
                .add_buffer(copy_buffer(
                    &self.budget,
                    &chunk.values.as_slice()[..value_bytes],
                )?)
                .null_bit_buffer(Some(copy_buffer(
                    &self.budget,
                    &chunk.nulls.as_slice()[..chunk.len.div_ceil(8)],
                )?))
                .build()?,
        ))
    }
    pub(crate) fn visit_list_row(
        &self,
        row: usize,
        visitor: &mut dyn FnMut(Option<&str>) -> Result<()>,
    ) -> Result<bool> {
        self.list
            .as_ref()
            .context("expected managed List")?
            .visit_row(row, visitor)
    }
    pub(crate) fn write_value(
        &self,
        row: usize,
        target: usize,
        values: &mut OwnedMutableBytes,
        nulls: &mut OwnedMutableBytes,
    ) {
        let chunk = self.active.as_ref().expect("active primitive source");
        let valid = chunk.nulls.as_slice()[row / 8] & (1 << (row % 8)) != 0;
        bitmap_set(nulls, target, valid);
        if self.data_type == DataType::Boolean {
            let value = chunk.values.as_slice()[row / 8] & (1 << (row % 8)) != 0;
            bitmap_set(values, target, valid && value);
        } else if valid {
            let width = self.width().expect("fixed-width scalar");
            values.as_mut_slice()[target * width..(target + 1) * width]
                .copy_from_slice(&chunk.values.as_slice()[row * width..(row + 1) * width]);
        }
    }
    pub(crate) fn truncate(&mut self, len: usize) {
        if let Some(list) = self.list.as_mut() {
            list.truncate(len);
            return;
        }
        if let Some(chunk) = self.active.as_mut() {
            chunk.len = len;
        }
    }
    pub(crate) fn reset(&mut self) {
        if let Some(list) = self.list.as_mut() {
            list.reset();
        }
        self.active = None;
    }
    pub(crate) fn memory_bytes(&self) -> usize {
        if let Some(list) = &self.list {
            return list.memory_bytes();
        }
        self.active
            .as_ref()
            .map_or(0, |chunk| chunk.values.len() + chunk.nulls.len())
    }
}
