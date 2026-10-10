// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Minimal `HyperLogLog` implementation for approximate distinct count estimation.
//!
//! Pure Rust, no external dependencies. Uses `std::hash::DefaultHasher` for
//! hashing string values. Precision is controlled by `log2m` (the number of
//! register index bits); the default `log2m=8` gives 256 registers and ~6.5%
//! standard error (σ = 1.04/√256).

use std::hash::{DefaultHasher, Hash, Hasher};

use anyhow::{Result, bail, ensure};
use datafusion::arrow::array::{
    Array, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, StringArray,
    StringViewArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use datafusion::arrow::datatypes::DataType;

/// Default HLL precision: `log2m=8` gives 256 registers, ~6.5% error (σ = 1.04/√256).
pub const DEFAULT_LOG2M: u8 = 8;

/// A `HyperLogLog` sketch for approximate cardinality estimation.
///
/// Each register stores the maximum number of leading zeros (+1) observed
/// for its bucket. The sketch can be serialized/deserialized for storage
/// in Arrow `Binary` columns and merged across segments.
#[derive(Debug, Clone)]
pub struct HyperLogLog {
    registers: Vec<u8>,
    log2m: u8,
}

impl HyperLogLog {
    /// Create a new empty `HyperLogLog` with `2^log2m` registers.
    ///
    /// Common values: `log2m=8` (256 registers, ~6.5% error),
    /// `log2m=10` (1024 registers, ~3.25% error).
    pub fn new(log2m: u8) -> Self {
        let m = 1usize << log2m;
        Self {
            registers: vec![0; m],
            log2m,
        }
    }

    /// Insert a pre-hashed 64-bit value into the sketch.
    ///
    /// The low `log2m` bits select the register; the remaining high bits
    /// are used to count leading zeros.
    #[allow(clippy::cast_possible_truncation)]
    pub fn insert_hash(&mut self, hash: u64) {
        let m = self.registers.len();
        let idx = (hash as usize) & (m - 1);
        let remaining = hash >> self.log2m;
        // Count leading zeros of the remaining bits, then +1.
        // We only care about the effective (64 - log2m) bits, so we subtract
        // log2m from the raw leading_zeros to get the position within the
        // effective bit range.
        // Truncation is safe: log2m <= 30, so (64 - log2m) fits in u8.
        let effective_bits = 64 - u32::from(self.log2m);
        let rho = if remaining == 0 {
            effective_bits as u8 + 1
        } else {
            // leading_zeros counts from the MSB of the full 64-bit value.
            // Subtract log2m to get zeros within the effective bit range.
            let raw_zeros = remaining.leading_zeros() - u32::from(self.log2m);
            raw_zeros as u8 + 1
        };
        if rho > self.registers[idx] {
            self.registers[idx] = rho;
        }
    }

    /// Hash a string value using `DefaultHasher` and insert into the sketch.
    pub fn insert_value(&mut self, value: &str) {
        let hash = hash_value(value);
        self.insert_hash(hash);
    }

    /// Insert a value directly from an Arrow array at the given row index,
    /// hashing without allocating a String on the heap.
    ///
    /// For `Utf8`/`Utf8View` arrays, the string slice is hashed in place.
    /// For numeric types, the value is formatted to a stack buffer.
    /// Null values are skipped.
    ///
    /// This produces the same hash as calling
    /// `value_at_as_string(array, row)` followed by `insert_value(&s)`,
    /// but avoids the per-row heap allocation.
    pub fn insert_array_value(&mut self, array: &dyn Array, row: usize) {
        if array.is_null(row) {
            return;
        }
        let hash = match array.data_type() {
            DataType::Utf8 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("Utf8 array should downcast to StringArray");
                hash_value(arr.value(row))
            }
            DataType::Utf8View => {
                let arr = array
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .expect("Utf8View array should downcast to StringViewArray");
                hash_value(arr.value(row))
            }
            DataType::Int8 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Int8Array>()
                    .expect("Int8 array should downcast");
                hash_via_stack_buf(arr.value(row))
            }
            DataType::Int16 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Int16Array>()
                    .expect("Int16 array should downcast");
                hash_via_stack_buf(arr.value(row))
            }
            DataType::Int32 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("Int32 array should downcast");
                hash_via_stack_buf(arr.value(row))
            }
            DataType::Int64 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("Int64 array should downcast");
                hash_via_stack_buf(arr.value(row))
            }
            DataType::UInt8 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<UInt8Array>()
                    .expect("UInt8 array should downcast");
                hash_via_stack_buf(arr.value(row))
            }
            DataType::UInt16 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<UInt16Array>()
                    .expect("UInt16 array should downcast");
                hash_via_stack_buf(arr.value(row))
            }
            DataType::UInt32 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<UInt32Array>()
                    .expect("UInt32 array should downcast");
                hash_via_stack_buf(arr.value(row))
            }
            DataType::UInt64 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .expect("UInt64 array should downcast");
                hash_via_stack_buf(arr.value(row))
            }
            DataType::Float32 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .expect("Float32 array should downcast");
                hash_via_stack_buf(arr.value(row))
            }
            DataType::Float64 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .expect("Float64 array should downcast");
                hash_via_stack_buf(arr.value(row))
            }
            _ => {
                // Fallback: allocate a string for exotic types.
                let s = value_at_as_string(array, row);
                hash_value(&s)
            }
        };
        self.insert_hash(hash);
    }

    /// Merge another sketch into this one by taking the max of each register.
    ///
    /// Both sketches must have the same `log2m`.
    ///
    /// # Errors
    ///
    /// Returns an error if the two sketches have different `log2m` values.
    pub fn merge(&mut self, other: &Self) -> Result<()> {
        ensure!(
            self.log2m == other.log2m,
            "cannot merge HLL sketches with different log2m ({} vs {})",
            self.log2m,
            other.log2m
        );
        for (a, &b) in self.registers.iter_mut().zip(&other.registers) {
            if b > *a {
                *a = b;
            }
        }
        Ok(())
    }

    /// Merge a serialized sketch without allocating a temporary register vector.
    ///
    /// # Errors
    /// Rejects malformed sketches and sketches with different precision.
    pub(crate) fn merge_serialized(&mut self, bytes: &[u8]) -> Result<()> {
        ensure!(
            bytes.first() == Some(&self.log2m),
            "HLL sketch precision mismatch"
        );
        ensure!(
            bytes.len() == self.serialized_size(),
            "HLL sketch byte length mismatch"
        );
        for (register, &value) in self.registers.iter_mut().zip(&bytes[1..]) {
            *register = (*register).max(value);
        }
        Ok(())
    }

    /// Estimate the cardinality (distinct count) using the HLL algorithm
    /// with bias correction for small and large ranges.
    #[allow(
        clippy::cast_precision_loss,
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss
    )]
    pub fn count(&self) -> u64 {
        let m = self.registers.len() as f64;

        // Harmonic mean of 2^(-register[i]).
        let mut sum: f64 = 0.0;
        let mut zeros: usize = 0;
        for &reg in &self.registers {
            sum += 1.0_f64 / ((1u64 << u32::from(reg)) as f64);
            if reg == 0 {
                zeros += 1;
            }
        }

        // alpha_m constant for bias correction.
        let alpha_m = match self.registers.len() {
            16 => 0.673,
            32 => 0.697,
            64 => 0.709,
            _ => 0.7213 / (1.0 + 1.079 / m),
        };

        let raw_estimate = alpha_m * m * m / sum;

        // Small range correction: use linear counting if estimate is small
        // and there are empty registers.
        if raw_estimate <= 2.5 * m && zeros > 0 {
            // Linear counting.
            let v = zeros as f64;
            return (m * (m / v).ln()) as u64;
        }

        // Large range correction: for very large cardinalities.
        let two_pow_32 = (1u64 << 32) as f64;
        if raw_estimate > two_pow_32 / 30.0 {
            return (-two_pow_32 * (1.0 - raw_estimate / two_pow_32).ln()) as u64;
        }

        raw_estimate as u64
    }

    /// Serialize the sketch to a byte vector: `[log2m] ++ registers`.
    pub fn serialize(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(1 + self.registers.len());
        buf.push(self.log2m);
        buf.extend_from_slice(&self.registers);
        buf
    }

    /// Return the serialized byte size without allocating.
    ///
    /// Equivalent to `self.serialize().len()` but zero-allocation.
    pub const fn serialized_size(&self) -> usize {
        1 + self.registers.len()
    }

    /// Deserialize a sketch from bytes produced by [`Self::serialize`].
    pub fn deserialize(bytes: &[u8]) -> Result<Self> {
        if bytes.is_empty() {
            bail!("cannot deserialize HLL sketch from empty bytes");
        }
        let log2m = bytes[0];
        if log2m > 30 {
            bail!("invalid HLL log2m value: {log2m} (must be <= 30)");
        }
        let expected_len = 1 + (1usize << log2m);
        if bytes.len() != expected_len {
            bail!(
                "HLL sketch byte length mismatch: expected {expected_len}, got {}",
                bytes.len()
            );
        }
        let registers = bytes[1..].to_vec();
        Ok(Self { registers, log2m })
    }
}

/// Hash a string value using `std::hash::DefaultHasher`.
pub(crate) fn hash_value(value: &str) -> u64 {
    let mut hasher = DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}

/// Hash a displayable value by formatting to a stack buffer, producing the
/// same hash as `hash_value(&value.to_string())` without heap allocation.
///
/// The `Display` output is written to a 64-byte stack buffer, which is
/// sufficient for any primitive type's string representation.
#[allow(clippy::cast_possible_truncation)] // position <= 64 bytes, always fits in usize
fn hash_via_stack_buf<T: std::fmt::Display>(value: T) -> u64 {
    use std::io::Write;
    let mut buf = [0u8; 64];
    let mut cursor = std::io::Cursor::new(buf.as_mut());
    // Formatting a primitive to a 64-byte buffer is infallible.
    cursor
        .write_fmt(format_args!("{value}"))
        .expect("primitive formatting to 64-byte buffer is infallible");
    let len = cursor.position() as usize;
    hash_value(
        std::str::from_utf8(&buf[..len]).expect("primitive Display always produces valid UTF-8"),
    )
}

/// Convert an Arrow array value at a given row index to a string
/// representation for hashing into HLL sketches.
///
/// This is the single authoritative conversion used by both the UDAF
/// accumulator and the star-tree aggregation layer, ensuring consistent
/// hashing across all code paths.
pub fn value_at_as_string(array: &dyn Array, row: usize) -> String {
    match array.data_type() {
        DataType::Utf8 => {
            let arr = array
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("Utf8 array should downcast to StringArray");
            arr.value(row).to_owned()
        }
        DataType::Int64 => {
            let arr = array
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("Int64 array should downcast");
            arr.value(row).to_string()
        }
        DataType::Int32 => {
            let arr = array
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("Int32 array should downcast");
            arr.value(row).to_string()
        }
        DataType::Float64 => {
            let arr = array
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("Float64 array should downcast");
            arr.value(row).to_string()
        }
        DataType::Float32 => {
            let arr = array
                .as_any()
                .downcast_ref::<Float32Array>()
                .expect("Float32 array should downcast");
            arr.value(row).to_string()
        }
        DataType::UInt64 => {
            let arr = array
                .as_any()
                .downcast_ref::<UInt64Array>()
                .expect("UInt64 array should downcast");
            arr.value(row).to_string()
        }
        DataType::UInt32 => {
            let arr = array
                .as_any()
                .downcast_ref::<UInt32Array>()
                .expect("UInt32 array should downcast");
            arr.value(row).to_string()
        }
        DataType::Int16 => {
            let arr = array
                .as_any()
                .downcast_ref::<Int16Array>()
                .expect("Int16 array should downcast");
            arr.value(row).to_string()
        }
        DataType::Int8 => {
            let arr = array
                .as_any()
                .downcast_ref::<Int8Array>()
                .expect("Int8 array should downcast");
            arr.value(row).to_string()
        }
        DataType::UInt16 => {
            let arr = array
                .as_any()
                .downcast_ref::<UInt16Array>()
                .expect("UInt16 array should downcast");
            arr.value(row).to_string()
        }
        DataType::UInt8 => {
            let arr = array
                .as_any()
                .downcast_ref::<UInt8Array>()
                .expect("UInt8 array should downcast");
            arr.value(row).to_string()
        }
        DataType::Utf8View => {
            let arr = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringViewArray>()
                .expect("Utf8View array should downcast");
            arr.value(row).to_owned()
        }
        other => {
            // Deterministic fallback: include the data type so the output is
            // debuggable rather than silently hashing a meaningless index.
            let scalar = datafusion::arrow::array::make_array(array.slice(row, 1).to_data());
            format!("{scalar:?}:{other}")
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn serialized_merge_matches_decoded_merge_and_rejects_bad_input_without_mutation() {
        let mut left = super::HyperLogLog::new(super::DEFAULT_LOG2M);
        let mut right = super::HyperLogLog::new(super::DEFAULT_LOG2M);
        for value in 0..1000_u64 {
            left.insert_hash(value.wrapping_mul(0x9e37_79b9_7f4a_7c15));
            right.insert_hash(value.wrapping_mul(0xbf58_476d_1ce4_e5b9));
        }
        let mut expected = left.clone();
        expected.merge(&right).unwrap();
        left.merge_serialized(&right.serialize()).unwrap();
        assert_eq!(left.serialize(), expected.serialize());
        let before = left.serialize();
        assert!(left.merge_serialized(&[]).is_err());
        assert!(left.merge_serialized(&before[..before.len() - 1]).is_err());
        assert!(
            left.merge_serialized(&super::HyperLogLog::new(super::DEFAULT_LOG2M + 1).serialize())
                .is_err()
        );
        assert_eq!(left.serialize(), before);
    }
    use super::*;

    // ─── Basic construction ─────────────────────────────────────────────

    #[test]
    fn new_creates_empty_sketch_with_correct_register_count() {
        let hll = HyperLogLog::new(8);
        assert_eq!(
            hll.registers.len(),
            256,
            "log2m=8 should give 256 registers"
        );
        assert!(
            hll.registers.iter().all(|&r| r == 0),
            "all registers should be zero initially"
        );
    }

    #[test]
    fn new_with_different_precision() {
        let hll = HyperLogLog::new(4);
        assert_eq!(hll.registers.len(), 16, "log2m=4 should give 16 registers");

        let hll = HyperLogLog::new(10);
        assert_eq!(
            hll.registers.len(),
            1024,
            "log2m=10 should give 1024 registers"
        );
    }

    // ─── Accuracy tests ─────────────────────────────────────────────────

    #[test]
    fn accuracy_for_100_distinct_values() {
        let mut hll = HyperLogLog::new(8);
        for i in 0..100 {
            hll.insert_value(&format!("value_{i}"));
        }
        let estimate = hll.count();
        // With 256 registers (~2% error), allow 20% tolerance for small counts.
        let lower = 80;
        let upper = 120;
        assert!(
            (lower..=upper).contains(&estimate),
            "estimate {estimate} should be between {lower} and {upper} for 100 distinct values"
        );
    }

    #[test]
    fn accuracy_for_1000_distinct_values() {
        let mut hll = HyperLogLog::new(8);
        for i in 0..1000 {
            hll.insert_value(&format!("item_{i}"));
        }
        let estimate = hll.count();
        // Allow 15% error for 1000 values with 256 registers.
        let lower = 850;
        let upper = 1150;
        assert!(
            (lower..=upper).contains(&estimate),
            "estimate {estimate} should be between {lower} and {upper} for 1000 distinct values"
        );
    }

    #[test]
    fn empty_sketch_returns_zero() {
        let hll = HyperLogLog::new(8);
        assert_eq!(hll.count(), 0, "empty sketch should estimate 0");
    }

    #[test]
    fn single_value_returns_approximately_one() {
        let mut hll = HyperLogLog::new(8);
        hll.insert_value("only_one");
        let estimate = hll.count();
        assert!(
            estimate <= 3,
            "single value should estimate close to 1, got {estimate}"
        );
    }

    #[test]
    fn duplicate_inserts_do_not_change_estimate() {
        let mut hll = HyperLogLog::new(8);
        for _ in 0..100 {
            hll.insert_value("same_value");
        }
        let estimate = hll.count();
        assert!(
            estimate <= 3,
            "100 identical inserts should estimate ~1, got {estimate}"
        );
    }

    // ─── Serialize / Deserialize round-trip ──────────────────────────────

    #[test]
    fn serialize_deserialize_round_trip() {
        let mut hll = HyperLogLog::new(8);
        for i in 0..50 {
            hll.insert_value(&format!("key_{i}"));
        }

        let bytes = hll.serialize();
        assert_eq!(
            bytes.len(),
            1 + 256,
            "serialized bytes should be 1 (log2m) + 256 (registers)"
        );
        assert_eq!(bytes[0], 8, "first byte should be log2m=8");

        let restored = HyperLogLog::deserialize(&bytes).expect("should deserialize");
        assert_eq!(restored.log2m, hll.log2m);
        assert_eq!(restored.registers, hll.registers);
        assert_eq!(
            restored.count(),
            hll.count(),
            "count should match after round-trip"
        );
    }

    #[test]
    fn deserialize_rejects_empty_bytes() {
        let err = HyperLogLog::deserialize(&[]).expect_err("should reject empty bytes");
        assert!(
            err.to_string().contains("empty bytes"),
            "error should mention empty bytes, got: {err}"
        );
    }

    #[test]
    fn deserialize_rejects_invalid_log2m() {
        let err = HyperLogLog::deserialize(&[31]).expect_err("should reject log2m > 30");
        assert!(
            err.to_string().contains("invalid HLL log2m"),
            "error should mention invalid log2m, got: {err}"
        );
    }

    #[test]
    fn deserialize_rejects_wrong_length() {
        // log2m=4 needs 1 + 16 = 17 bytes, but we provide 10.
        let err = HyperLogLog::deserialize(&[4, 0, 0, 0, 0, 0, 0, 0, 0, 0])
            .expect_err("should reject wrong length");
        assert!(
            err.to_string().contains("byte length mismatch"),
            "error should mention length mismatch, got: {err}"
        );
    }

    // ─── Merge tests ────────────────────────────────────────────────────

    #[test]
    fn merge_combines_two_sketches() {
        let mut hll_a = HyperLogLog::new(8);
        let mut hll_b = HyperLogLog::new(8);

        // Insert disjoint values.
        for i in 0..100 {
            hll_a.insert_value(&format!("a_{i}"));
        }
        for i in 0..100 {
            hll_b.insert_value(&format!("b_{i}"));
        }

        let count_a = hll_a.count();
        let count_b = hll_b.count();

        hll_a.merge(&hll_b).expect("merge should succeed");
        let merged_count = hll_a.count();

        // Merged should be roughly count_a + count_b (disjoint sets).
        assert!(
            merged_count >= count_a,
            "merged count {merged_count} should be >= count_a {count_a}"
        );
        assert!(
            merged_count >= count_b,
            "merged count {merged_count} should be >= count_b {count_b}"
        );

        // Allow 20% tolerance for 200 distinct values.
        let lower = 160;
        let upper = 240;
        assert!(
            (lower..=upper).contains(&merged_count),
            "merged estimate {merged_count} should be between {lower} and {upper} for 200 distinct values"
        );
    }

    #[test]
    fn merge_with_overlapping_values() {
        let mut hll_a = HyperLogLog::new(8);
        let mut hll_b = HyperLogLog::new(8);

        // Insert overlapping values (0..100 and 50..150).
        for i in 0..100 {
            hll_a.insert_value(&format!("item_{i}"));
        }
        for i in 50..150 {
            hll_b.insert_value(&format!("item_{i}"));
        }

        hll_a.merge(&hll_b).expect("merge should succeed");
        let merged_count = hll_a.count();

        // True cardinality is 150 (0..150), allow 20% tolerance.
        let lower = 120;
        let upper = 180;
        assert!(
            (lower..=upper).contains(&merged_count),
            "merged estimate {merged_count} should be between {lower} and {upper} for 150 distinct values"
        );
    }

    #[test]
    fn merge_with_empty_sketch_preserves_original() {
        let mut hll = HyperLogLog::new(8);
        for i in 0..50 {
            hll.insert_value(&format!("val_{i}"));
        }
        let count_before = hll.count();

        let empty = HyperLogLog::new(8);
        hll.merge(&empty).expect("merge should succeed");

        assert_eq!(
            hll.count(),
            count_before,
            "merging empty sketch should not change count"
        );
    }

    // ─── insert_hash directly ───────────────────────────────────────────

    #[test]
    fn insert_hash_works() {
        let mut hll = HyperLogLog::new(8);
        hll.insert_hash(0xDEAD_BEEF_1234_5678);
        assert!(
            hll.registers.iter().any(|&r| r > 0),
            "at least one register should be non-zero after insert"
        );
    }

    // ─── Serialized sketch merge via deserialize ────────────────────────

    #[test]
    fn serialize_merge_deserialize_workflow() {
        let mut hll_a = HyperLogLog::new(8);
        let mut hll_b = HyperLogLog::new(8);

        for i in 0..50 {
            hll_a.insert_value(&format!("x_{i}"));
        }
        for i in 50..100 {
            hll_b.insert_value(&format!("x_{i}"));
        }

        let bytes_a = hll_a.serialize();
        let bytes_b = hll_b.serialize();

        let mut restored_a = HyperLogLog::deserialize(&bytes_a).expect("deserialize a");
        let restored_b = HyperLogLog::deserialize(&bytes_b).expect("deserialize b");

        restored_a.merge(&restored_b).expect("merge should succeed");
        let merged_count = restored_a.count();

        // True cardinality is 100.
        let lower = 80;
        let upper = 120;
        assert!(
            (lower..=upper).contains(&merged_count),
            "serialized-merge-deserialized count {merged_count} should be between {lower} and {upper}"
        );
    }

    // ─── insert_array_value ─────────────────────────────────────────────

    #[test]
    fn insert_array_value_utf8_matches_insert_value() {
        let values = ["alpha", "beta", "gamma", "alpha", "delta"];
        let array = StringArray::from(values.to_vec());

        let mut hll_via_string = HyperLogLog::new(8);
        let mut hll_via_array = HyperLogLog::new(8);

        for row in 0..array.len() {
            let s = value_at_as_string(&array, row);
            hll_via_string.insert_value(&s);
            hll_via_array.insert_array_value(&array, row);
        }

        assert_eq!(
            hll_via_string.registers, hll_via_array.registers,
            "insert_array_value for Utf8 must produce identical registers as insert_value"
        );
    }

    #[test]
    fn insert_array_value_int32_matches_insert_value() {
        let values: Vec<i32> = vec![10, 20, 30, 10, 42];
        let array = Int32Array::from(values.clone());

        let mut hll_via_string = HyperLogLog::new(8);
        let mut hll_via_array = HyperLogLog::new(8);

        for row in 0..array.len() {
            let s = value_at_as_string(&array, row);
            hll_via_string.insert_value(&s);
            hll_via_array.insert_array_value(&array, row);
        }

        assert_eq!(
            hll_via_string.registers, hll_via_array.registers,
            "insert_array_value for Int32 must produce identical registers as insert_value"
        );
    }

    #[test]
    fn insert_array_value_int64_matches_insert_value() {
        let values: Vec<i64> = vec![100, 200, 300, 100, 42];
        let array = Int64Array::from(values.clone());

        let mut hll_via_string = HyperLogLog::new(8);
        let mut hll_via_array = HyperLogLog::new(8);

        for row in 0..array.len() {
            let s = value_at_as_string(&array, row);
            hll_via_string.insert_value(&s);
            hll_via_array.insert_array_value(&array, row);
        }

        assert_eq!(
            hll_via_string.registers, hll_via_array.registers,
            "insert_array_value for Int64 must produce identical registers as insert_value"
        );
    }

    #[test]
    fn insert_array_value_skips_nulls() {
        let values: Vec<Option<i32>> = vec![Some(10), None, Some(20), None, Some(30)];
        let array = Int32Array::from(values);

        let mut hll = HyperLogLog::new(8);
        for row in 0..array.len() {
            hll.insert_array_value(&array, row);
        }

        // Only 3 non-null values should be hashed.
        assert!(hll.count() > 0, "non-null values should be inserted");

        // Compare with manually inserting only non-null values.
        let mut hll_manual = HyperLogLog::new(8);
        hll_manual.insert_value("10");
        hll_manual.insert_value("20");
        hll_manual.insert_value("30");

        assert_eq!(
            hll.registers, hll_manual.registers,
            "null rows must be skipped — registers should match manual insert of non-null values"
        );
    }

    #[test]
    fn insert_array_value_merge_compatible_with_insert_value() {
        // Sketches built via insert_array_value must merge with sketches
        // built via insert_value, producing the same result.
        let values_a = ["alice", "bob", "charlie"];
        let values_b = ["diana", "eve", "alice"]; // overlapping with a
        let array_a = StringArray::from(values_a.to_vec());
        let array_b = StringArray::from(values_b.to_vec());

        // Build via insert_value (star-tree path).
        let mut hll_string = HyperLogLog::new(8);
        for v in &values_a {
            hll_string.insert_value(v);
        }
        let mut hll_string_b = HyperLogLog::new(8);
        for v in &values_b {
            hll_string_b.insert_value(v);
        }
        hll_string
            .merge(&hll_string_b)
            .expect("merge should succeed");

        // Build via insert_array_value (scan path).
        let mut hll_array = HyperLogLog::new(8);
        for row in 0..array_a.len() {
            hll_array.insert_array_value(&array_a, row);
        }
        let mut hll_array_b = HyperLogLog::new(8);
        for row in 0..array_b.len() {
            hll_array_b.insert_array_value(&array_b, row);
        }
        hll_array.merge(&hll_array_b).expect("merge should succeed");

        assert_eq!(
            hll_string.registers, hll_array.registers,
            "merged sketches from insert_array_value and insert_value must be identical"
        );
    }
}
