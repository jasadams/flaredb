//! Versioned, typed primary-key identity. Hashes are cache hints only.
use anyhow::{Context, Result, bail, ensure};
use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PrimaryKey(Vec<u8>);

pub const fn is_supported_key_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Boolean
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Null
    )
}

impl PrimaryKey {
    pub fn from_batch(batch: &RecordBatch, columns: &[String], row: usize) -> Result<Self> {
        ensure!(row < batch.num_rows(), "primary-key row is outside batch");
        ensure!(
            !columns.is_empty(),
            "primary key requires at least one column"
        );
        let mut bytes = Vec::with_capacity(Self::allocation_bound(batch, columns, row)?);
        bytes.push(1); // identity format version
        bytes.extend_from_slice(&u32::try_from(columns.len())?.to_le_bytes());
        for column in columns {
            let array = batch.column(batch.schema().index_of(column)?);
            append_type(array.data_type(), &mut bytes)?;
            bytes.push(u8::from(!array.is_null(row)));
            let length_position = bytes.len();
            bytes.extend_from_slice(&0u64.to_le_bytes());
            let start = bytes.len();
            if !array.is_null(row) {
                append_value_to_buf(array.as_ref(), row, &mut bytes)?;
            }
            let len = u64::try_from(bytes.len() - start)?.to_le_bytes();
            bytes[length_position..length_position + 8].copy_from_slice(&len);
        }
        Ok(Self(bytes))
    }
    /// Exact encoded bytes, inspected without cloning Arrow layouts or values.
    pub fn allocation_bound(batch: &RecordBatch, columns: &[String], row: usize) -> Result<usize> {
        ensure!(row < batch.num_rows(), "primary-key row is outside batch");
        columns.iter().try_fold(5usize, |total, column| {
            let array = batch.column(batch.schema().index_of(column)?);
            let dt = array.data_type();
            ensure!(
                is_supported_key_type(dt),
                "unsupported primary-key type: {dt}"
            );
            let payload = if array.is_null(row) {
                0
            } else {
                match dt {
                    DataType::Utf8 => array.as_string::<i32>().value(row).len(),
                    DataType::LargeUtf8 => array.as_string::<i64>().value(row).len(),
                    DataType::Utf8View => array.as_string_view().value(row).len(),
                    DataType::Binary => array.as_binary::<i32>().value(row).len(),
                    DataType::LargeBinary => array.as_binary::<i64>().value(row).len(),
                    DataType::BinaryView => array.as_binary_view().value(row).len(),
                    DataType::Boolean => 1,
                    DataType::Null => 0,
                    _ => dt
                        .primitive_width()
                        .context("unsupported primary-key type")?,
                }
            };
            let timezone = if let DataType::Timestamp(_, timezone) = dt {
                6 + timezone.as_ref().map_or(0, |zone| zone.len())
            } else {
                0
            };
            total
                .checked_add(10)
                .and_then(|v| v.checked_add(timezone))
                .and_then(|v| v.checked_add(payload))
                .context("primary-key encoding size overflow")
        })
    }
    pub fn from_scalars(values: &[ScalarValue]) -> Result<Self> {
        let columns = values
            .iter()
            .enumerate()
            .map(|(i, _)| i.to_string())
            .collect::<Vec<_>>();
        let arrays = values
            .iter()
            .map(|value| value.to_array_of_size(1))
            .collect::<datafusion::common::Result<Vec<_>>>()?;
        let fields = values
            .iter()
            .enumerate()
            .map(|(i, value)| {
                datafusion::arrow::datatypes::Field::new(i.to_string(), value.data_type(), true)
            })
            .collect::<Vec<_>>();
        let batch = RecordBatch::try_new(
            std::sync::Arc::new(datafusion::arrow::datatypes::Schema::new(fields)),
            arrays,
        )?;
        Self::from_batch(&batch, &columns, 0)
    }
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
    pub(crate) fn from_encoded(bytes: &[u8]) -> Self {
        Self(bytes.to_vec())
    }
}

fn append_type(dt: &DataType, bytes: &mut Vec<u8>) -> Result<()> {
    let tag = match dt {
        DataType::Int8 => 1,
        DataType::Int16 => 2,
        DataType::Int32 => 3,
        DataType::Int64 => 4,
        DataType::UInt8 => 5,
        DataType::UInt16 => 6,
        DataType::UInt32 => 7,
        DataType::UInt64 => 8,
        DataType::Float32 => 9,
        DataType::Float64 => 10,
        DataType::Boolean => 11,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => 12,
        DataType::Date32 => 13,
        DataType::Date64 => 14,
        DataType::Timestamp(_, _) => 15,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => 16,
        DataType::Null => 17,
        other => bail!("unsupported primary-key type: {other}"),
    };
    bytes.push(tag);
    if let DataType::Timestamp(unit, timezone) = dt {
        bytes.push(match unit {
            TimeUnit::Second => 0,
            TimeUnit::Millisecond => 1,
            TimeUnit::Microsecond => 2,
            TimeUnit::Nanosecond => 3,
        });
        bytes.push(u8::from(timezone.is_some()));
        match timezone {
            Some(timezone) => {
                bytes.extend_from_slice(&u32::try_from(timezone.len())?.to_le_bytes());
                bytes.extend_from_slice(timezone.as_bytes());
            }
            None => bytes.extend_from_slice(&0u32.to_le_bytes()),
        }
    }
    Ok(())
}

/// Ordering value is persisted without lossy numeric/string conversion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ComparisonValue {
    Null,
    Signed(i64),
    Unsigned(u64),
    Float(u64),
}
impl ComparisonValue {
    pub fn from_batch(batch: &RecordBatch, column: &str, row: usize) -> Result<Self> {
        let value =
            ScalarValue::try_from_array(batch.column(batch.schema().index_of(column)?), row)?;
        Self::from_scalar(&value)
    }
    fn from_scalar(value: &ScalarValue) -> Result<Self> {
        if value.is_null() {
            return Ok(Self::Null);
        }
        let result = match value {
            ScalarValue::Int8(Some(v)) => Self::Signed(i64::from(*v)),
            ScalarValue::Int16(Some(v)) => Self::Signed(i64::from(*v)),
            ScalarValue::Int32(Some(v)) | ScalarValue::Date32(Some(v)) => {
                Self::Signed(i64::from(*v))
            }
            ScalarValue::Int64(Some(v))
            | ScalarValue::Date64(Some(v))
            | ScalarValue::TimestampSecond(Some(v), _)
            | ScalarValue::TimestampMillisecond(Some(v), _)
            | ScalarValue::TimestampMicrosecond(Some(v), _)
            | ScalarValue::TimestampNanosecond(Some(v), _) => Self::Signed(*v),
            ScalarValue::UInt8(Some(v)) => Self::Unsigned(u64::from(*v)),
            ScalarValue::UInt16(Some(v)) => Self::Unsigned(u64::from(*v)),
            ScalarValue::UInt32(Some(v)) => Self::Unsigned(u64::from(*v)),
            ScalarValue::UInt64(Some(v)) => Self::Unsigned(*v),
            ScalarValue::Float32(Some(v)) => Self::float(f64::from(*v))?,
            ScalarValue::Float64(Some(v)) => Self::float(*v)?,
            other => bail!("unsupported comparison value: {other:?}"),
        };
        Ok(result)
    }
    fn float(value: f64) -> Result<Self> {
        ensure!(
            !value.is_nan(),
            "NaN cannot order an upsert comparison value"
        );
        Ok(Self::Float(value.to_bits()))
    }
    pub fn compare(self, other: Self) -> Result<std::cmp::Ordering> {
        use std::cmp::Ordering;
        match (self, other) {
            (Self::Null, Self::Null) => Ok(Ordering::Equal),
            (Self::Null, _) => Ok(Ordering::Less),
            (_, Self::Null) => Ok(Ordering::Greater),
            (Self::Signed(a), Self::Signed(b)) => Ok(a.cmp(&b)),
            (Self::Unsigned(a), Self::Unsigned(b)) => Ok(a.cmp(&b)),
            (Self::Float(a), Self::Float(b)) => f64::from_bits(a)
                .partial_cmp(&f64::from_bits(b))
                .context("unordered comparison value"),
            _ => bail!("comparison column type changed across upsert versions"),
        }
    }
}

fn append_numeric_value(array: &dyn Array, row: usize, buf: &mut Vec<u8>) -> Result<bool> {
    macro_rules! append_number {
        ($kind:ident) => {
            buf.extend_from_slice(
                &array
                    .as_primitive::<datafusion::arrow::datatypes::$kind>()
                    .value(row)
                    .to_le_bytes(),
            )
        };
    }
    match array.data_type() {
        DataType::Int8 => append_number!(Int8Type),
        DataType::Int16 => append_number!(Int16Type),
        DataType::Int32 => append_number!(Int32Type),
        DataType::Int64 => append_number!(Int64Type),
        DataType::UInt8 => append_number!(UInt8Type),
        DataType::UInt16 => append_number!(UInt16Type),
        DataType::UInt32 => append_number!(UInt32Type),
        DataType::UInt64 => append_number!(UInt64Type),
        DataType::Float32 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::Float32Type>();
            let value = arr.value(row);
            ensure!(!value.is_nan(), "NaN cannot identify a primary key");
            let bits = value.to_bits();
            let canonical = if bits.trailing_zeros() >= 31 { 0 } else { bits };
            buf.extend_from_slice(&canonical.to_le_bytes());
        }
        DataType::Float64 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::Float64Type>();
            let value = arr.value(row);
            ensure!(!value.is_nan(), "NaN cannot identify a primary key");
            let bits = value.to_bits();
            let canonical = if bits.trailing_zeros() >= 63 { 0 } else { bits };
            buf.extend_from_slice(&canonical.to_le_bytes());
        }
        _ => return Ok(false),
    }
    Ok(true)
}

fn append_value_to_buf(array: &dyn Array, row: usize, buf: &mut Vec<u8>) -> Result<()> {
    if append_numeric_value(array, row, buf)? {
        return Ok(());
    }
    match array.data_type() {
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
        DataType::Binary => buf.extend_from_slice(array.as_binary::<i32>().value(row)),
        DataType::LargeBinary => buf.extend_from_slice(array.as_binary::<i64>().value(row)),
        DataType::BinaryView => buf.extend_from_slice(array.as_binary_view().value(row)),
        DataType::Null => {}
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

#[cfg(test)]
mod tests {
    use super::*;

    fn key(values: &[ScalarValue]) -> PrimaryKey {
        PrimaryKey::from_scalars(values).expect("encode typed identity")
    }
    #[test]
    fn typed_null_and_zero_identities_are_distinct() {
        let keys = [
            key(&[ScalarValue::Int64(None)]),
            key(&[ScalarValue::Int64(Some(0))]),
            key(&[ScalarValue::UInt64(Some(0))]),
            key(&[ScalarValue::Utf8(Some(String::new()))]),
            key(&[ScalarValue::Utf8(None)]),
            key(&[ScalarValue::Binary(Some(Vec::new()))]),
        ];
        for (index, left) in keys.iter().enumerate() {
            for right in &keys[index + 1..] {
                assert_ne!(left, right);
            }
        }
    }
    #[test]
    fn separator_payloads_cannot_alias_composite_boundaries() {
        assert_ne!(
            key(&[
                ScalarValue::Binary(Some(vec![1, 255])),
                ScalarValue::Binary(Some(vec![2]))
            ]),
            key(&[
                ScalarValue::Binary(Some(vec![1])),
                ScalarValue::Binary(Some(vec![255, 2]))
            ]),
        );
        assert_ne!(
            key(&[
                ScalarValue::Utf8(Some("a\0b".into())),
                ScalarValue::Utf8(Some("c".into()))
            ]),
            key(&[
                ScalarValue::Utf8(Some("a".into())),
                ScalarValue::Utf8(Some("b\0c".into()))
            ]),
        );
    }
    #[test]
    fn timestamp_units_and_zones_are_part_of_the_identity() {
        assert_ne!(
            key(&[ScalarValue::TimestampSecond(Some(1), None)]),
            key(&[ScalarValue::TimestampMillisecond(Some(1), None)])
        );
        assert_ne!(
            key(&[ScalarValue::TimestampSecond(Some(1), None)]),
            key(&[ScalarValue::TimestampSecond(Some(1), Some("UTC".into()))])
        );
    }
    #[test]
    fn logical_string_layouts_share_identity() {
        assert_eq!(
            key(&[ScalarValue::Utf8(Some("x".into()))]),
            key(&[ScalarValue::LargeUtf8(Some("x".into()))])
        );
        assert_eq!(
            key(&[ScalarValue::Utf8(Some("x".into()))]),
            key(&[ScalarValue::Utf8View(Some("x".into()))])
        );
    }
    #[test]
    fn floating_key_zero_is_canonical_and_nan_fails_identity_admission() {
        assert_eq!(
            key(&[ScalarValue::Float32(Some(0.0))]),
            key(&[ScalarValue::Float32(Some(-0.0))])
        );
        assert_eq!(
            key(&[ScalarValue::Float64(Some(0.0))]),
            key(&[ScalarValue::Float64(Some(-0.0))])
        );
        assert!(PrimaryKey::from_scalars(&[ScalarValue::Float32(Some(f32::NAN))]).is_err());
        assert!(PrimaryKey::from_scalars(&[ScalarValue::Float64(Some(f64::NAN))]).is_err());
    }
    #[test]
    fn comparison_preserves_unsigned_precision_and_rejects_nan() {
        assert!(
            ComparisonValue::Unsigned(u64::MAX)
                .compare(ComparisonValue::Unsigned(u64::MAX - 1))
                .expect("compare")
                .is_gt()
        );
        assert!(ComparisonValue::from_scalar(&ScalarValue::Float64(Some(f64::NAN))).is_err());
        assert!(
            ComparisonValue::Null
                .compare(ComparisonValue::Signed(0))
                .expect("compare null")
                .is_lt()
        );
        assert!(
            ComparisonValue::Signed(1)
                .compare(ComparisonValue::Unsigned(1))
                .is_err()
        );
    }
}
