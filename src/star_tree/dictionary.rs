use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Date32Array, Date64Array, Int8Array, Int16Array,
    Int32Array, Int64Array, StringArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Date64Type, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type,
    UInt16Type, UInt32Type, UInt64Type,
};
#[cfg(test)]
use datafusion::arrow::datatypes::{Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;

/// Sentinel value for the STAR (wildcard) node in the star-tree.
///
/// A dimension value of `STAR_VALUE` means "aggregated across all values of
/// this dimension." Using -1 keeps it out of the non-negative dictionary ID
/// space (0, 1, 2, …).
pub const STAR_VALUE: i32 = -1;

/// Bit that turns an unsigned 64-bit value into an order-preserving signed key.
const U64_ORDER_BIT: u64 = 1 << 63;

/// Whether `data_type` is an integer, date or boolean type, whose predicate
/// literals travel as canonical text and are parsed against the real type.
#[must_use]
pub const fn is_typed_dimension_type(data_type: &DataType) -> bool {
    int_range(data_type).is_some()
}

/// Whether `data_type` can be a star-tree dimension.
#[must_use]
pub const fn is_supported_dimension_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Utf8 | DataType::Utf8View) || int_range(data_type).is_some()
}

/// Inclusive logical range `(min, max)` of an integer-like dimension type,
/// or `None` when the type is not an integer-like dimension type.
///
/// `Boolean` is `0..=1`; `Date32` is days and `Date64` is milliseconds since
/// the epoch, both held as their raw integer value.
const fn int_range(data_type: &DataType) -> Option<(i128, i128)> {
    Some(match data_type {
        DataType::Int8 => (i8::MIN as i128, i8::MAX as i128),
        DataType::Int16 => (i16::MIN as i128, i16::MAX as i128),
        DataType::Int32 | DataType::Date32 => (i32::MIN as i128, i32::MAX as i128),
        DataType::Int64 | DataType::Date64 => (i64::MIN as i128, i64::MAX as i128),
        DataType::UInt8 => (0, u8::MAX as i128),
        DataType::UInt16 => (0, u16::MAX as i128),
        DataType::UInt32 => (0, u32::MAX as i128),
        DataType::UInt64 => (0, u64::MAX as i128),
        DataType::Boolean => (0, 1),
        _ => return None,
    })
}

/// Order-preserving `i64` key for a logical value, or `None` when the value
/// does not fit 64 bits. Only `UInt64` needs a transform.
fn key_from_logical(data_type: &DataType, value: i128) -> Option<i64> {
    if matches!(data_type, DataType::UInt64) {
        u64::try_from(value)
            .ok()
            .map(|v| (v ^ U64_ORDER_BIT).cast_signed())
    } else {
        i64::try_from(value).ok()
    }
}

/// Inverse of [`key_from_logical`].
fn logical_from_key(data_type: &DataType, key: i64) -> i128 {
    if matches!(data_type, DataType::UInt64) {
        i128::from(key.cast_unsigned() ^ U64_ORDER_BIT)
    } else {
        i128::from(key)
    }
}

/// Parse the text form of a literal of an integer-like dimension type into
/// its logical value. Boolean literals are `true` / `false`; every other type
/// uses decimal integer text.
fn parse_logical(data_type: &DataType, text: &str) -> Option<i128> {
    if matches!(data_type, DataType::Boolean) {
        return match text {
            "true" => Some(1),
            "false" => Some(0),
            _ => None,
        };
    }
    text.parse::<i128>().ok()
}

/// Whether `text` is a well-formed literal of a dimension of `data_type`:
/// decimal integer text for integer-like and date types, `true` / `false` for
/// booleans. Other types are not typed dictionaries, so any text is accepted.
/// Well-formed does not mean in range: an out-of-range literal is valid and
/// simply matches no value.
#[must_use]
pub fn is_valid_dimension_literal(data_type: &DataType, text: &str) -> bool {
    int_range(data_type).is_none() || parse_logical(data_type, text).is_some()
}

/// Every value and the NULL ID must be representable as a non-negative `i32`
/// dictionary ID (negative IDs are reserved for the star sentinel).
fn ensure_id_space(column_name: &str, distinct: usize) -> Result<()> {
    anyhow::ensure!(
        i32::try_from(distinct).is_ok_and(|n| n < i32::MAX),
        "dimension '{column_name}' has {distinct} distinct values, more than the \
         dictionary ID space holds"
    );
    Ok(())
}

/// Typed value storage of a [`DimensionDictionary`].
#[derive(Debug, Clone)]
enum DictValues {
    /// Distinct strings sorted lexicographically.
    Utf8 {
        sorted: Vec<String>,
        value_to_id: HashMap<String, i32>,
    },
    /// Distinct integer-like values sorted numerically, held as
    /// order-preserving `i64` keys (see [`key_from_logical`]).
    Int {
        data_type: DataType,
        sorted: Vec<i64>,
    },
}

/// Maps dimension values to sorted integer IDs and back.
///
/// Each dimension column in a star-tree gets its own dictionary. Values are
/// sorted in their natural order (lexicographic for strings, numeric for
/// integers, dates and booleans) so tree traversal can use binary search and
/// integer comparison on IDs, and range predicates resolve to a contiguous ID
/// range with correct semantics for the column's type.
///
/// ID assignment: sorted values get IDs 0, 1, 2, … in ascending order.
/// The special [`STAR_VALUE`] (-1) is reserved for the wildcard/star node
/// and is never stored in the dictionary itself.
#[derive(Debug, Clone)]
pub struct DimensionDictionary {
    /// The dimension column name this dictionary belongs to.
    column_name: String,
    values: DictValues,
    /// Whether the column has NULLs. NULL gets its own ID, one past the last
    /// value ([`Self::null_id`]), so it is a group of its own and can never
    /// be confused with a stored value.
    has_null: bool,
}

impl DimensionDictionary {
    /// Build a string dictionary from an iterator of values.
    ///
    /// Duplicates are deduplicated. Values are sorted and assigned sequential
    /// IDs starting from 0.
    ///
    /// # Errors
    ///
    /// Returns an error if the distinct values (plus the NULL ID) do not fit
    /// the `i32` ID space.
    pub fn from_values(
        column_name: &str,
        values: impl IntoIterator<Item = String>,
    ) -> Result<Self> {
        let mut unique: Vec<String> = values.into_iter().collect();
        unique.sort_unstable();
        unique.dedup();
        ensure_id_space(column_name, unique.len())?;

        let value_to_id = unique.iter().cloned().zip(0_i32..).collect();

        Ok(Self {
            column_name: column_name.to_owned(),
            values: DictValues::Utf8 {
                sorted: unique,
                value_to_id,
            },
            has_null: false,
        })
    }

    /// Build an integer-like dictionary from order-preserving keys.
    ///
    /// Keys are sorted and deduplicated. `data_type` must be one of the
    /// integer-like dimension types.
    ///
    /// # Errors
    ///
    /// Returns an error if `data_type` is not an integer-like dimension type
    /// or the distinct keys (plus the NULL ID) do not fit the `i32` ID space.
    pub fn from_keys(
        column_name: &str,
        data_type: DataType,
        keys: impl IntoIterator<Item = i64>,
    ) -> Result<Self> {
        if int_range(&data_type).is_none() {
            bail!("dimension '{column_name}': {data_type} is not an integer-like dimension type");
        }
        let mut sorted: Vec<i64> = keys.into_iter().collect();
        sorted.sort_unstable();
        sorted.dedup();
        ensure_id_space(column_name, sorted.len())?;
        Ok(Self {
            column_name: column_name.to_owned(),
            values: DictValues::Int { data_type, sorted },
            has_null: false,
        })
    }

    /// Record whether the column contains NULLs (see [`Self::null_id`]).
    #[must_use]
    pub const fn with_null(mut self, has_null: bool) -> Self {
        self.has_null = has_null;
        self
    }

    /// Whether the column contains NULLs.
    pub const fn has_null(&self) -> bool {
        self.has_null
    }

    /// The ID NULL is encoded as: one past the last value, so it sorts last.
    /// `None` when the column has no NULLs.
    pub fn null_id(&self) -> Option<i32> {
        // Constructors guarantee `len() < i32::MAX`.
        self.has_null
            .then(|| i32::try_from(self.len()).ok())
            .flatten()
    }

    /// Size of the ID space: every value plus the NULL ID if there is one.
    pub const fn cardinality(&self) -> usize {
        self.len() + self.has_null as usize
    }

    /// Return the column name this dictionary belongs to.
    pub fn column_name(&self) -> &str {
        &self.column_name
    }

    /// The Arrow type of the dimension column this dictionary encodes.
    /// String dictionaries report `Utf8` regardless of the source string type.
    pub fn data_type(&self) -> DataType {
        match &self.values {
            DictValues::Utf8 { .. } => DataType::Utf8,
            DictValues::Int { data_type, .. } => data_type.clone(),
        }
    }

    /// The sorted strings of a string dictionary, `None` for integer-like ones.
    pub fn utf8_values(&self) -> Option<&[String]> {
        match &self.values {
            DictValues::Utf8 { sorted, .. } => Some(sorted),
            DictValues::Int { .. } => None,
        }
    }

    /// The sorted order-preserving keys of an integer-like dictionary,
    /// `None` for string ones.
    pub fn int_keys(&self) -> Option<&[i64]> {
        match &self.values {
            DictValues::Int { sorted, .. } => Some(sorted),
            DictValues::Utf8 { .. } => None,
        }
    }

    /// Number of distinct values (not counting the star sentinel).
    pub const fn len(&self) -> usize {
        match &self.values {
            DictValues::Utf8 { sorted, .. } => sorted.len(),
            DictValues::Int { sorted, .. } => sorted.len(),
        }
    }

    /// Approximate resident size of the column name and values.
    pub fn estimated_byte_size(&self) -> usize {
        self.column_name.len()
            + match &self.values {
                DictValues::Utf8 { sorted, .. } => {
                    sorted.iter().map(String::len).sum::<usize>()
                        + sorted.len()
                            * (2 * std::mem::size_of::<String>() + std::mem::size_of::<i32>() + 8)
                }
                DictValues::Int { sorted, .. } => sorted.len() * std::mem::size_of::<i64>(),
            }
    }

    /// Whether this dictionary is empty (no values).
    pub const fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Look up the text form of a literal and return its integer ID.
    ///
    /// `Ok(None)` means the literal is well-formed but not in the dictionary
    /// (including an integer outside the type's range), so it equals no
    /// stored value. A literal that is not well-formed for an integer-like,
    /// date or boolean dictionary is an error, never silently "no match".
    /// The caller handles the [`STAR_VALUE`] sentinel separately.
    ///
    /// # Errors
    ///
    /// Returns an error if `text` is not a valid literal of the dictionary's type.
    pub fn lookup(&self, text: &str) -> Result<Option<i32>> {
        match &self.values {
            DictValues::Utf8 { value_to_id, .. } => Ok(value_to_id.get(text).copied()),
            DictValues::Int { data_type, sorted } => {
                let logical = parse_logical(data_type, text).with_context(|| {
                    format!(
                        "'{text}' is not a valid {data_type} value for dimension '{}'",
                        self.column_name
                    )
                })?;
                let in_range =
                    int_range(data_type).is_some_and(|(min, max)| logical >= min && logical <= max);
                let Some(key) = key_from_logical(data_type, logical).filter(|_| in_range) else {
                    return Ok(None);
                };
                Ok(sorted
                    .binary_search(&key)
                    .ok()
                    .and_then(|idx| i32::try_from(idx).ok()))
            }
        }
    }

    /// Resolve a range predicate to the contiguous range of dictionary IDs
    /// whose values satisfy it, using binary search on the sorted values.
    ///
    /// Bounds are the text form of literals of the dictionary's type.
    /// Comparison is numeric for integer-like types and lexicographic for
    /// strings. A bound outside the type's range is handled by comparison
    /// (a lower bound below the minimum keeps everything, one above the
    /// maximum keeps nothing).
    ///
    /// # Errors
    ///
    /// Returns an error if a bound is not a valid literal of an integer-like
    /// dictionary's type.
    pub fn resolve_range(
        &self,
        lower: Option<(&str, bool)>,
        upper: Option<(&str, bool)>,
    ) -> Result<Range<usize>> {
        match &self.values {
            DictValues::Utf8 { sorted, .. } => {
                let start = lower.map_or(0, |(bound, inclusive)| {
                    sorted.partition_point(|v| {
                        if inclusive {
                            v.as_str() < bound
                        } else {
                            v.as_str() <= bound
                        }
                    })
                });
                let end = upper.map_or(sorted.len(), |(bound, inclusive)| {
                    sorted.partition_point(|v| {
                        if inclusive {
                            v.as_str() <= bound
                        } else {
                            v.as_str() < bound
                        }
                    })
                });
                Ok(start..end.max(start))
            }
            DictValues::Int { data_type, sorted } => {
                let parse = |bound: &str| {
                    parse_logical(data_type, bound).with_context(|| {
                        format!(
                            "range bound '{bound}' is not a valid {data_type} value for \
                             dimension '{}'",
                            self.column_name
                        )
                    })
                };
                let start = match lower {
                    None => 0,
                    Some((bound, inclusive)) => {
                        let bound = parse(bound)?;
                        sorted.partition_point(|&k| {
                            let v = logical_from_key(data_type, k);
                            if inclusive { v < bound } else { v <= bound }
                        })
                    }
                };
                let end = match upper {
                    None => sorted.len(),
                    Some((bound, inclusive)) => {
                        let bound = parse(bound)?;
                        sorted.partition_point(|&k| {
                            let v = logical_from_key(data_type, k);
                            if inclusive { v <= bound } else { v < bound }
                        })
                    }
                };
                Ok(start..end.max(start))
            }
        }
    }

    /// Decode an ID of a string dictionary back to its string value.
    ///
    /// Returns `None` for [`STAR_VALUE`] (-1), any out-of-range ID, and for
    /// integer-like dictionaries (use [`Self::decode_array`] for those).
    #[cfg(test)]
    pub fn decode_text(&self, id: i32) -> Option<&str> {
        let idx = usize::try_from(id).ok()?;
        match &self.values {
            DictValues::Utf8 { sorted, .. } => sorted.get(idx).map(String::as_str),
            DictValues::Int { .. } => None,
        }
    }

    /// Decode dictionary IDs into an Arrow array of the dimension's real
    /// type (`Utf8` for strings; the matching integer, date or boolean array
    /// otherwise). The NULL ID decodes to NULL. No intermediate strings are
    /// built for integer-like types.
    ///
    /// # Errors
    ///
    /// Returns an error if an ID is the star sentinel or out of range.
    pub fn decode_array(&self, ids: impl ExactSizeIterator<Item = i32>) -> Result<ArrayRef> {
        let null_id = self.null_id();
        match &self.values {
            DictValues::Utf8 { sorted, .. } => {
                let mut out: Vec<Option<&str>> = Vec::with_capacity(ids.len());
                for id in ids {
                    out.push(if Some(id) == null_id {
                        None
                    } else {
                        Some(self.slot(sorted, id)?.as_str())
                    });
                }
                Ok(Arc::new(StringArray::from(out)))
            }
            DictValues::Int { data_type, sorted } => {
                let mut keys: Vec<Option<i64>> = Vec::with_capacity(ids.len());
                for id in ids {
                    keys.push(if Some(id) == null_id {
                        None
                    } else {
                        Some(*self.slot(sorted, id)?)
                    });
                }
                keys_to_array(data_type, &keys)
            }
        }
    }

    fn slot<'a, T>(&self, sorted: &'a [T], id: i32) -> Result<&'a T> {
        usize::try_from(id)
            .ok()
            .and_then(|idx| sorted.get(idx))
            .with_context(|| {
                format!(
                    "failed to decode value {id} for dimension '{}'",
                    self.column_name
                )
            })
    }
}

/// Build the Arrow array of `data_type` from order-preserving keys
/// (`None` is NULL).
fn keys_to_array(data_type: &DataType, keys: &[Option<i64>]) -> Result<ArrayRef> {
    macro_rules! build {
        ($array:ty, $native:ty) => {{
            let values = keys
                .iter()
                .map(|k| k.map(<$native>::try_from).transpose())
                .collect::<Result<Vec<Option<$native>>, _>>()
                .with_context(|| format!("dictionary key out of range for {data_type}"))?;
            Arc::new(<$array>::from(values)) as ArrayRef
        }};
    }
    Ok(match data_type {
        DataType::Int8 => build!(Int8Array, i8),
        DataType::Int16 => build!(Int16Array, i16),
        DataType::Int32 => build!(Int32Array, i32),
        DataType::Int64 => build!(Int64Array, i64),
        DataType::UInt8 => build!(UInt8Array, u8),
        DataType::UInt16 => build!(UInt16Array, u16),
        DataType::UInt32 => build!(UInt32Array, u32),
        DataType::UInt64 => {
            let values = keys
                .iter()
                .map(|k| {
                    k.map(|k| u64::try_from(logical_from_key(&DataType::UInt64, k)))
                        .transpose()
                })
                .collect::<Result<Vec<Option<u64>>, _>>()
                .context("dictionary key out of range for UInt64")?;
            Arc::new(UInt64Array::from(values))
        }
        DataType::Date32 => build!(Date32Array, i32),
        DataType::Date64 => build!(Date64Array, i64),
        DataType::Boolean => Arc::new(BooleanArray::from_iter(
            keys.iter().map(|k| k.map(|k| k != 0)),
        )),
        other => bail!("{other} is not an integer-like dimension type"),
    })
}

/// Result of encoding dimension columns across one or more `RecordBatch`es.
///
/// Contains the dictionary for each dimension column and the re-encoded
/// batches where dimension columns have been replaced by `Int32` columns of
/// dictionary IDs.
#[cfg(test)]
#[derive(Debug)]
pub struct EncodedDimensions {
    /// One dictionary per dimension column, in the same order as the
    /// `dimension_columns` argument to [`encode_dimensions`].
    pub dictionaries: Vec<DimensionDictionary>,

    /// The input `RecordBatch`es with dimension columns replaced by `Int32`
    /// encoded columns. Non-dimension columns are passed through unchanged.
    pub batches: Vec<RecordBatch>,
}

/// Visit each row of a dimension column as an order-preserving key.
///
/// `None` is a NULL. String columns are not handled here.
fn for_each_int_key(array: &dyn Array, mut visit: impl FnMut(Option<i64>)) -> Result<()> {
    macro_rules! visit_primitive {
        ($type:ty, $key:expr) => {{
            let typed = array.as_primitive::<$type>();
            for value in typed.iter() {
                visit(value.map($key));
            }
        }};
    }
    match array.data_type() {
        DataType::Int8 => visit_primitive!(Int8Type, i64::from),
        DataType::Int16 => visit_primitive!(Int16Type, i64::from),
        DataType::Int32 => visit_primitive!(Int32Type, i64::from),
        DataType::Int64 => visit_primitive!(Int64Type, |v| v),
        DataType::UInt8 => visit_primitive!(UInt8Type, i64::from),
        DataType::UInt16 => visit_primitive!(UInt16Type, i64::from),
        DataType::UInt32 => visit_primitive!(UInt32Type, i64::from),
        DataType::UInt64 => {
            visit_primitive!(UInt64Type, |v: u64| (v ^ U64_ORDER_BIT).cast_signed());
        }
        DataType::Date32 => visit_primitive!(Date32Type, i64::from),
        DataType::Date64 => visit_primitive!(Date64Type, |v| v),
        DataType::Boolean => {
            for value in array.as_boolean() {
                visit(value.map(i64::from));
            }
        }
        other => bail!("{other} is not an integer-like dimension type"),
    }
    Ok(())
}

/// What kind of dictionary a dimension column needs, decided from the first
/// batch and checked against the rest.
fn dimension_kind(batches: &[RecordBatch], column_name: &str) -> Result<DataType> {
    let mut found: Option<DataType> = None;
    for (batch_idx, batch) in batches.iter().enumerate() {
        let col_idx = batch.schema().index_of(column_name).with_context(|| {
            format!("dimension column '{column_name}' not found in batch {batch_idx}")
        })?;
        let data_type = batch.column(col_idx).data_type().clone();
        if !is_supported_dimension_type(&data_type) {
            bail!(
                "dimension column '{column_name}' in batch {batch_idx} has unsupported type \
                 {data_type} (expected Utf8, Utf8View, Int8 to Int64, UInt8 to UInt64, Date32, \
                 Date64 or Boolean)"
            );
        }
        let normalized = if matches!(data_type, DataType::Utf8View) {
            DataType::Utf8
        } else {
            data_type
        };
        match &found {
            None => found = Some(normalized),
            Some(first) if *first != normalized => bail!(
                "dimension column '{column_name}' has type {normalized} in batch {batch_idx} \
                 but {first} in an earlier batch"
            ),
            Some(_) => {}
        }
    }
    found.with_context(|| format!("dimension column '{column_name}': no batches"))
}

/// Build the dictionary for one dimension column across all batches.
fn build_dictionary(batches: &[RecordBatch], column_name: &str) -> Result<DimensionDictionary> {
    let data_type = dimension_kind(batches, column_name)?;
    let has_null = batches.iter().any(|batch| {
        batch
            .schema()
            .index_of(column_name)
            .is_ok_and(|idx| batch.column(idx).null_count() > 0)
    });
    if data_type == DataType::Utf8 {
        let values = collect_unique_strings(batches, column_name)?;
        return Ok(DimensionDictionary::from_values(column_name, values)?.with_null(has_null));
    }

    // A running set of distinct keys: memory is bounded by the distinct values
    // seen, and the work is linear in the rows; `from_keys` sorts once.
    let mut keys: std::collections::HashSet<i64> = std::collections::HashSet::new();
    for batch in batches {
        let idx = batch.schema().index_of(column_name)?;
        for_each_int_key(batch.column(idx).as_ref(), |key| {
            if let Some(key) = key {
                keys.insert(key);
            }
        })?;
    }
    Ok(DimensionDictionary::from_keys(column_name, data_type, keys)?.with_null(has_null))
}

/// Collect the distinct string values of the given column across all batches.
/// A value already seen is not copied again, so memory is bounded by the
/// distinct values, not by the number of rows.
fn collect_unique_strings(
    batches: &[RecordBatch],
    column_name: &str,
) -> Result<std::collections::BTreeSet<String>> {
    let mut values = std::collections::BTreeSet::new();
    let mut add = |value: &str| {
        if !values.contains(value) {
            values.insert(value.to_owned());
        }
    };

    for batch in batches {
        let col_idx = batch.schema().index_of(column_name)?;
        let array = batch.column(col_idx);
        match array.data_type() {
            DataType::Utf8 => array.as_string::<i32>().iter().flatten().for_each(&mut add),
            DataType::Utf8View => array.as_string_view().iter().flatten().for_each(&mut add),
            other => {
                bail!("dimension column '{column_name}': expected a string column, got {other}")
            }
        }
    }

    Ok(values)
}

/// Encode a single dimension column in a `RecordBatch` into an `Int32Array`
/// of dictionary IDs using the provided dictionary. Null values remain null.
fn encode_column(
    batch: &RecordBatch,
    column_name: &str,
    dict: &DimensionDictionary,
) -> Result<Int32Array> {
    let col_idx = batch
        .schema()
        .index_of(column_name)
        .with_context(|| format!("dimension column '{column_name}' not found in batch"))?;

    let array = batch.column(col_idx);
    let len = array.len();
    let mut builder = datafusion::arrow::array::Int32Builder::with_capacity(len);
    // NULL rows get the dictionary's NULL ID (a dictionary built from these
    // batches has one whenever a column has NULLs).
    let null_id = dict.null_id();

    match &dict.values {
        DictValues::Utf8 { value_to_id, .. } => {
            let mut push = |value: Option<&str>| -> Result<()> {
                match value {
                    None => builder.append_value(null_id.with_context(|| {
                        format!("column '{column_name}' has a NULL but no NULL ID")
                    })?),
                    Some(val) => {
                        let id = value_to_id.get(val).with_context(|| {
                            format!(
                                "value '{val}' not found in dictionary for column '{column_name}'"
                            )
                        })?;
                        builder.append_value(*id);
                    }
                }
                Ok(())
            };
            match array.data_type() {
                DataType::Utf8 => {
                    for value in array.as_string::<i32>() {
                        push(value)?;
                    }
                }
                DataType::Utf8View => {
                    for value in array.as_string_view() {
                        push(value)?;
                    }
                }
                other => bail!(
                    "dimension column '{column_name}' has type {other} but its dictionary is a \
                     string dictionary"
                ),
            }
        }
        DictValues::Int { sorted, .. } => {
            let mut error = None;
            for_each_int_key(array.as_ref(), |key| match key {
                None => match null_id {
                    Some(id) => builder.append_value(id),
                    None => {
                        error.get_or_insert_with(|| {
                            anyhow::anyhow!("column '{column_name}' has a NULL but no NULL ID")
                        });
                    }
                },
                Some(key) => {
                    if let Some(id) = sorted
                        .binary_search(&key)
                        .ok()
                        .and_then(|id| i32::try_from(id).ok())
                    {
                        builder.append_value(id);
                    } else {
                        error.get_or_insert_with(|| {
                            anyhow::anyhow!(
                                "value not found in dictionary for column '{column_name}'"
                            )
                        });
                        builder.append_null();
                    }
                }
            })?;
            if let Some(error) = error {
                return Err(error);
            }
        }
    }

    Ok(builder.finish())
}

/// Build the dimension dictionaries of `batches` and every row's dictionary
/// IDs, row by row: `ids[row * dimension_columns.len() + dimension]`.
///
/// `charge` is told the size of the IDs before they are allocated.
///
/// # Errors
///
/// As [`build_dictionary`], and if either list is empty.
pub(super) fn encode_dimension_ids(
    batches: &[RecordBatch],
    dimension_columns: &[String],
    charge: impl FnOnce(&[DimensionDictionary], usize) -> Result<()>,
) -> Result<(Vec<DimensionDictionary>, Vec<i32>)> {
    if dimension_columns.is_empty() {
        bail!("dimension_columns must not be empty");
    }
    if batches.is_empty() {
        bail!("batches must not be empty");
    }
    let dictionaries: Vec<DimensionDictionary> = dimension_columns
        .iter()
        .map(|column| build_dictionary(batches, column))
        .collect::<Result<_>>()?;

    let width = dictionaries.len();
    let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    let len = rows
        .checked_mul(width)
        .context("too many rows for a star-tree build")?;
    charge(&dictionaries, len * std::mem::size_of::<i32>())?;

    let mut ids = vec![0; len];
    for (dimension, (column, dictionary)) in dimension_columns.iter().zip(&dictionaries).enumerate()
    {
        let mut row = 0;
        for batch in batches {
            for &id in encode_column(batch, column, dictionary)?.values() {
                ids[row * width + dimension] = id;
                row += 1;
            }
        }
    }
    Ok((dictionaries, ids))
}

/// Dictionary-encode dimension columns across multiple `RecordBatch`es.
///
/// For each dimension column listed in `dimension_columns`:
/// 1. Collects all unique values across all input batches
/// 2. Builds a [`DimensionDictionary`] with sorted integer IDs
/// 3. Replaces the original column with an `Int32` column of encoded IDs
///
/// Non-dimension columns (metrics, timestamps, etc.) are passed through
/// unchanged.
///
/// # Errors
///
/// Returns an error if:
/// - `dimension_columns` is empty
/// - A dimension column does not exist in a batch
/// - A dimension column is not a supported dimension type (`Utf8`,
///   `Utf8View`, integer, `Date32`, `Date64` or `Boolean`)
#[cfg(test)]
pub fn encode_dimensions(
    batches: &[RecordBatch],
    dimension_columns: &[String],
) -> Result<EncodedDimensions> {
    if dimension_columns.is_empty() {
        bail!("dimension_columns must not be empty");
    }
    if batches.is_empty() {
        bail!("batches must not be empty");
    }

    // Phase 1: Build dictionaries by collecting unique values across all batches.
    let dictionaries: Vec<DimensionDictionary> = dimension_columns
        .iter()
        .map(|col| build_dictionary(batches, col))
        .collect::<Result<Vec<_>>>()?;

    // Build a lookup from column name → dictionary for efficient access.
    let dict_by_name: HashMap<&str, &DimensionDictionary> =
        dictionaries.iter().map(|d| (d.column_name(), d)).collect();

    // Phase 2: Re-encode each batch, replacing dimension columns with Int32.
    let encoded_batches: Vec<RecordBatch> = batches
        .iter()
        .map(|batch| encode_batch(batch, &dict_by_name))
        .collect::<Result<Vec<_>>>()?;

    Ok(EncodedDimensions {
        dictionaries,
        batches: encoded_batches,
    })
}

#[cfg(test)]
/// Encode a single `RecordBatch`, replacing dimension columns with their
/// dictionary-encoded `Int32` counterparts.
fn encode_batch(
    batch: &RecordBatch,
    dict_by_name: &HashMap<&str, &DimensionDictionary>,
) -> Result<RecordBatch> {
    let schema = batch.schema();
    let mut new_fields: Vec<Field> = Vec::with_capacity(schema.fields().len());
    let mut new_columns: Vec<Arc<dyn Array>> = Vec::with_capacity(schema.fields().len());

    for (idx, field) in schema.fields().iter().enumerate() {
        if let Some(dict) = dict_by_name.get(field.name().as_str()) {
            // Replace this dimension column with Int32 encoded values.
            let encoded = encode_column(batch, field.name(), dict)?;
            new_fields.push(Field::new(
                field.name(),
                DataType::Int32,
                field.is_nullable(),
            ));
            new_columns.push(Arc::new(encoded));
        } else {
            // Pass through non-dimension columns unchanged.
            new_fields.push(field.as_ref().clone());
            new_columns.push(Arc::clone(batch.column(idx)));
        }
    }

    let new_schema = Arc::new(Schema::new(new_fields));
    RecordBatch::try_new(new_schema, new_columns).context("failed to build encoded RecordBatch")
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{AsArray, Float64Array, Int64Array};
    use datafusion::arrow::datatypes::{DataType, Field, Int32Type, Schema};

    use super::*;

    // ─── DimensionDictionary unit tests ───────────────────────────────

    #[test]
    fn dictionary_assigns_sorted_ids() {
        let dict = DimensionDictionary::from_values(
            "country",
            vec!["US".to_owned(), "DE".to_owned(), "JP".to_owned()],
        )
        .unwrap();

        // Sorted order: DE=0, JP=1, US=2
        assert_eq!(
            dict.lookup("DE").unwrap(),
            Some(0),
            "DE should be first alphabetically"
        );
        assert_eq!(dict.lookup("JP").unwrap(), Some(1), "JP should be second");
        assert_eq!(dict.lookup("US").unwrap(), Some(2), "US should be third");
    }

    #[test]
    fn dictionary_deduplicates_values() {
        let dict = DimensionDictionary::from_values(
            "city",
            vec![
                "NYC".to_owned(),
                "SF".to_owned(),
                "NYC".to_owned(),
                "LA".to_owned(),
                "SF".to_owned(),
            ],
        )
        .unwrap();

        assert_eq!(dict.len(), 3, "should have 3 unique values");
        assert_eq!(
            dict.utf8_values().unwrap(),
            &["LA", "NYC", "SF"],
            "values should be sorted and deduplicated"
        );
    }

    #[test]
    fn dictionary_encode_returns_none_for_unknown_value() {
        let dict =
            DimensionDictionary::from_values("country", vec!["US".to_owned(), "DE".to_owned()])
                .unwrap();

        assert_eq!(
            dict.lookup("FR").unwrap(),
            None,
            "unknown value should return None"
        );
    }

    #[test]
    fn dictionary_decode_round_trip() {
        let values = vec!["alpha".to_owned(), "gamma".to_owned(), "beta".to_owned()];
        let dict = DimensionDictionary::from_values("dim", values).unwrap();

        // Sorted: alpha=0, beta=1, gamma=2
        for id in 0..dict.len() {
            #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
            let id_i32 = id as i32;
            let decoded = dict.decode_text(id_i32).expect("valid ID should decode");
            let re_encoded = dict
                .lookup(decoded)
                .unwrap()
                .expect("decoded value should re-encode");
            assert_eq!(
                re_encoded, id_i32,
                "round-trip encode→decode→encode should be identity"
            );
        }
    }

    #[test]
    fn dictionary_decode_star_value_returns_none() {
        let dict = DimensionDictionary::from_values("country", vec!["US".to_owned()]).unwrap();

        assert_eq!(
            dict.decode_text(STAR_VALUE),
            None,
            "STAR_VALUE (-1) should not decode to any string"
        );
    }

    #[test]
    fn dictionary_decode_out_of_range_returns_none() {
        let dict =
            DimensionDictionary::from_values("country", vec!["US".to_owned(), "DE".to_owned()])
                .unwrap();

        assert_eq!(
            dict.decode_text(99),
            None,
            "out-of-range ID should return None"
        );
        assert_eq!(
            dict.decode_text(-2),
            None,
            "negative ID other than -1 should return None"
        );
    }

    #[test]
    fn dictionary_column_name() {
        let dict = DimensionDictionary::from_values("city", vec!["NYC".to_owned()]).unwrap();
        assert_eq!(dict.column_name(), "city");
    }

    #[test]
    fn dictionary_empty() {
        let dict = DimensionDictionary::from_values("empty_dim", vec![]).unwrap();
        assert!(dict.is_empty(), "dictionary with no values should be empty");
        assert_eq!(dict.len(), 0);
    }

    #[test]
    fn star_value_is_negative_one() {
        assert_eq!(STAR_VALUE, -1, "STAR_VALUE sentinel must be -1");
    }

    // ─── encode_dimensions integration tests ──────────────────────────

    /// Helper: create a test schema with dimension and metric columns.
    fn test_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, true),
            Field::new("city", DataType::Utf8, true),
            Field::new("revenue", DataType::Float64, false),
            Field::new("impressions", DataType::Int64, false),
        ]))
    }

    /// Helper: create a test RecordBatch.
    fn test_batch(
        countries: &[&str],
        cities: &[&str],
        revenues: &[f64],
        impressions: &[i64],
    ) -> RecordBatch {
        let schema = test_schema();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(countries.to_vec())),
                Arc::new(StringArray::from(cities.to_vec())),
                Arc::new(Float64Array::from(revenues.to_vec())),
                Arc::new(Int64Array::from(impressions.to_vec())),
            ],
        )
        .expect("test batch should be valid")
    }

    #[test]
    fn encode_dimensions_replaces_string_columns_with_int32() {
        let batch = test_batch(
            &["US", "DE", "JP"],
            &["NYC", "Berlin", "Tokyo"],
            &[100.0, 200.0, 300.0],
            &[10, 20, 30],
        );

        let result = encode_dimensions(&[batch], &["country".to_owned(), "city".to_owned()])
            .expect("encoding should succeed");

        assert_eq!(result.batches.len(), 1, "should produce one output batch");

        let encoded_batch = &result.batches[0];

        // Dimension columns should now be Int32.
        assert_eq!(
            encoded_batch.schema().field(0).data_type(),
            &DataType::Int32,
            "country column should be Int32"
        );
        assert_eq!(
            encoded_batch.schema().field(1).data_type(),
            &DataType::Int32,
            "city column should be Int32"
        );

        // Metric columns should be unchanged.
        assert_eq!(
            encoded_batch.schema().field(2).data_type(),
            &DataType::Float64,
            "revenue column should still be Float64"
        );
        assert_eq!(
            encoded_batch.schema().field(3).data_type(),
            &DataType::Int64,
            "impressions column should still be Int64"
        );
    }

    #[test]
    fn encode_dimensions_produces_correct_ids() {
        let batch = test_batch(
            &["US", "DE", "JP", "DE"],
            &["NYC", "Berlin", "Tokyo", "Munich"],
            &[100.0, 200.0, 300.0, 400.0],
            &[10, 20, 30, 40],
        );

        let result = encode_dimensions(&[batch], &["country".to_owned(), "city".to_owned()])
            .expect("encoding should succeed");

        // Country dictionary: DE=0, JP=1, US=2
        let country_dict = &result.dictionaries[0];
        assert_eq!(country_dict.utf8_values().unwrap(), &["DE", "JP", "US"]);

        // City dictionary: Berlin=0, Munich=1, NYC=2, Tokyo=3
        let city_dict = &result.dictionaries[1];
        assert_eq!(
            city_dict.utf8_values().unwrap(),
            &["Berlin", "Munich", "NYC", "Tokyo"]
        );

        let encoded_batch = &result.batches[0];

        // Check country column values: US=2, DE=0, JP=1, DE=0
        let country_col = encoded_batch.column(0).as_primitive::<Int32Type>();
        assert_eq!(country_col.value(0), 2, "US should encode to 2");
        assert_eq!(country_col.value(1), 0, "DE should encode to 0");
        assert_eq!(country_col.value(2), 1, "JP should encode to 1");
        assert_eq!(
            country_col.value(3),
            0,
            "DE should encode to 0 (second occurrence)"
        );

        // Check city column values: NYC=2, Berlin=0, Tokyo=3, Munich=1
        let city_col = encoded_batch.column(1).as_primitive::<Int32Type>();
        assert_eq!(city_col.value(0), 2, "NYC should encode to 2");
        assert_eq!(city_col.value(1), 0, "Berlin should encode to 0");
        assert_eq!(city_col.value(2), 3, "Tokyo should encode to 3");
        assert_eq!(city_col.value(3), 1, "Munich should encode to 1");
    }

    #[test]
    fn encode_dimensions_handles_multiple_batches() {
        let batch1 = test_batch(
            &["US", "DE"],
            &["NYC", "Berlin"],
            &[100.0, 200.0],
            &[10, 20],
        );
        let batch2 = test_batch(
            &["JP", "DE"],
            &["Tokyo", "Munich"],
            &[300.0, 400.0],
            &[30, 40],
        );

        let result = encode_dimensions(
            &[batch1, batch2],
            &["country".to_owned(), "city".to_owned()],
        )
        .expect("encoding should succeed");

        assert_eq!(result.batches.len(), 2, "should produce two output batches");

        // Dictionary should contain values from BOTH batches.
        let country_dict = &result.dictionaries[0];
        assert_eq!(
            country_dict.utf8_values().unwrap(),
            &["DE", "JP", "US"],
            "country dict should merge values from both batches"
        );

        let city_dict = &result.dictionaries[1];
        assert_eq!(
            city_dict.utf8_values().unwrap(),
            &["Berlin", "Munich", "NYC", "Tokyo"],
            "city dict should merge values from both batches"
        );

        // Verify cross-batch encoding consistency:
        // batch1 "DE" and batch2 "DE" should get the same ID.
        let batch1_country = result.batches[0].column(0).as_primitive::<Int32Type>();
        let batch2_country = result.batches[1].column(0).as_primitive::<Int32Type>();
        assert_eq!(
            batch1_country.value(1), // DE in batch1
            batch2_country.value(1), // DE in batch2
            "same value across batches must get the same ID"
        );
    }

    #[test]
    fn encode_dimensions_preserves_metric_values() {
        let batch = test_batch(
            &["US", "DE"],
            &["NYC", "Berlin"],
            &[100.5, 200.75],
            &[10, 20],
        );

        let result = encode_dimensions(&[batch], &["country".to_owned(), "city".to_owned()])
            .expect("encoding should succeed");

        let encoded_batch = &result.batches[0];

        // Revenue (Float64) should be unchanged.
        let revenue = encoded_batch
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("revenue should still be Float64Array");
        assert!((revenue.value(0) - 100.5).abs() < f64::EPSILON);
        assert!((revenue.value(1) - 200.75).abs() < f64::EPSILON);

        // Impressions (Int64) should be unchanged.
        let impressions = encoded_batch
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("impressions should still be Int64Array");
        assert_eq!(impressions.value(0), 10);
        assert_eq!(impressions.value(1), 20);
    }

    #[test]
    fn encode_dimensions_preserves_column_names() {
        let batch = test_batch(&["US"], &["NYC"], &[100.0], &[10]);

        let result =
            encode_dimensions(&[batch], &["country".to_owned()]).expect("encoding should succeed");

        let schema = result.batches[0].schema();
        assert_eq!(
            schema.field(0).name(),
            "country",
            "column name should be preserved"
        );
        assert_eq!(
            schema.field(1).name(),
            "city",
            "non-encoded column name should be preserved"
        );
        assert_eq!(schema.field(2).name(), "revenue");
        assert_eq!(schema.field(3).name(), "impressions");
    }

    #[test]
    fn encode_dimensions_handles_nullable_values() {
        let schema = test_schema();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![Some("US"), None, Some("DE")])),
                Arc::new(StringArray::from(vec![Some("NYC"), Some("Berlin"), None])),
                Arc::new(Float64Array::from(vec![100.0, 200.0, 300.0])),
                Arc::new(Int64Array::from(vec![10, 20, 30])),
            ],
        )
        .expect("test batch should be valid");

        let result = encode_dimensions(&[batch], &["country".to_owned(), "city".to_owned()])
            .expect("encoding should succeed");

        let encoded_batch = &result.batches[0];

        // NULL gets its own ID, one past the last value, and is never null in
        // the encoded column (a null slot would read back as ID 0, the first
        // value). The column is sorted US/DE => DE=0, US=1, NULL=2.
        let country = &result.dictionaries[0];
        assert!(country.has_null());
        assert_eq!(country.null_id(), Some(2));
        assert_eq!(country.cardinality(), 3);
        let country_col = encoded_batch.column(0).as_primitive::<Int32Type>();
        assert_eq!(country_col.null_count(), 0);
        assert_eq!(country_col.values().to_vec(), vec![1, 2, 0]);

        let city = &result.dictionaries[1];
        assert_eq!(city.null_id(), Some(2));
        let city_col = encoded_batch.column(1).as_primitive::<Int32Type>();
        assert_eq!(city_col.values().to_vec(), vec![1, 0, 2]);

        // Decoding the NULL ID gives NULL, not a value.
        let decoded = country
            .decode_array(country_col.values().iter().copied())
            .unwrap();
        assert_eq!(
            decoded.as_string::<i32>().iter().collect::<Vec<_>>(),
            vec![Some("US"), None, Some("DE")]
        );
        // A column without NULLs has no NULL ID.
        let no_nulls = DimensionDictionary::from_values("c", vec!["x".to_owned()]).unwrap();
        assert_eq!(no_nulls.null_id(), None);
        assert_eq!(no_nulls.cardinality(), 1);
        // A NULL never matches a literal or a range.
        assert_eq!(country.lookup("").unwrap(), None);
        assert!(!country.resolve_range(None, None).unwrap().contains(&2));
    }

    #[test]
    fn encode_dimensions_rejects_empty_dimension_list() {
        let batch = test_batch(&["US"], &["NYC"], &[100.0], &[10]);

        let err = encode_dimensions(&[batch], &[]).expect_err("should reject empty dimension list");
        assert!(
            err.to_string()
                .contains("dimension_columns must not be empty"),
            "error should mention empty dimensions, got: {err}"
        );
    }

    #[test]
    fn encode_dimensions_rejects_empty_batches() {
        let err = encode_dimensions(&[], &["country".to_owned()])
            .expect_err("should reject empty batches");
        assert!(
            err.to_string().contains("batches must not be empty"),
            "error should mention empty batches, got: {err}"
        );
    }

    #[test]
    fn encode_dimensions_rejects_missing_column() {
        let batch = test_batch(&["US"], &["NYC"], &[100.0], &[10]);

        let err = encode_dimensions(&[batch], &["nonexistent".to_owned()])
            .expect_err("should reject missing column");
        assert!(
            err.to_string().contains("nonexistent"),
            "error should mention the missing column name, got: {err}"
        );
    }

    #[test]
    fn encode_dimensions_full_round_trip() {
        let batch = test_batch(
            &["US", "DE", "JP", "US"],
            &["NYC", "Berlin", "Tokyo", "LA"],
            &[100.0, 200.0, 300.0, 400.0],
            &[10, 20, 30, 40],
        );

        let dims = vec!["country".to_owned(), "city".to_owned()];
        let result = encode_dimensions(&[batch], &dims).expect("encoding should succeed");

        // For every encoded value, decode it and verify it matches the original.
        let original_countries = vec!["US", "DE", "JP", "US"];
        let original_cities = vec!["NYC", "Berlin", "Tokyo", "LA"];

        let country_dict = &result.dictionaries[0];
        let city_dict = &result.dictionaries[1];
        let encoded_batch = &result.batches[0];

        let country_col = encoded_batch.column(0).as_primitive::<Int32Type>();
        let city_col = encoded_batch.column(1).as_primitive::<Int32Type>();

        for (i, expected_country) in original_countries.iter().enumerate() {
            let encoded_id = country_col.value(i);
            let decoded = country_dict.decode_text(encoded_id).expect("should decode");
            assert_eq!(
                decoded, *expected_country,
                "country round-trip failed at row {i}"
            );
        }

        for (i, expected_city) in original_cities.iter().enumerate() {
            let encoded_id = city_col.value(i);
            let decoded = city_dict.decode_text(encoded_id).expect("should decode");
            assert_eq!(decoded, *expected_city, "city round-trip failed at row {i}");
        }
    }

    #[test]
    fn encode_dimensions_only_encodes_specified_columns() {
        let batch = test_batch(
            &["US", "DE"],
            &["NYC", "Berlin"],
            &[100.0, 200.0],
            &[10, 20],
        );

        // Only encode "country", leave "city" as Utf8.
        let result =
            encode_dimensions(&[batch], &["country".to_owned()]).expect("encoding should succeed");

        let schema = result.batches[0].schema();
        assert_eq!(
            schema.field(0).data_type(),
            &DataType::Int32,
            "country should be encoded to Int32"
        );
        assert_eq!(
            schema.field(1).data_type(),
            &DataType::Utf8,
            "city should remain Utf8 since it was not in dimension_columns"
        );

        assert_eq!(
            result.dictionaries.len(),
            1,
            "should only have one dictionary for 'country'"
        );
        assert_eq!(result.dictionaries[0].column_name(), "country");
    }

    // ─── Typed (integer, date, boolean) dictionaries ─────────────────────

    use datafusion::arrow::array::{
        BooleanArray, Date32Array, Date64Array, Int8Array, Int16Array, Int32Array, UInt8Array,
        UInt16Array, UInt32Array, UInt64Array,
    };

    /// Encode a one-column batch and return its dictionary and ID column.
    fn encode_one(array: ArrayRef) -> (DimensionDictionary, Int32Array) {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "dim",
            array.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![array]).unwrap();
        let encoded = encode_dimensions(&[batch], &["dim".to_owned()]).unwrap();
        let ids = encoded.batches[0]
            .column(0)
            .as_primitive::<Int32Type>()
            .clone();
        (encoded.dictionaries.into_iter().next().unwrap(), ids)
    }

    fn ids_of(dict: &DimensionDictionary, values: &[&str]) -> Vec<Option<i32>> {
        values.iter().map(|v| dict.lookup(v).unwrap()).collect()
    }

    #[test]
    fn int8_dictionary_orders_negatives_and_extremes_numerically() {
        let array: ArrayRef = Arc::new(Int8Array::from(vec![
            Some(5),
            Some(-1),
            Some(i8::MAX),
            Some(i8::MIN),
            None,
            Some(0),
            Some(5),
        ]));
        let (dict, ids) = encode_one(array);
        assert_eq!(dict.data_type(), DataType::Int8);
        assert_eq!(dict.len(), 5);
        // -128, -1, 0, 5, 127
        assert_eq!(
            ids_of(&dict, &["-128", "-1", "0", "5", "127"]),
            vec![Some(0), Some(1), Some(2), Some(3), Some(4)]
        );
        // NULL gets the ID after the last value; other rows get the ordinal.
        assert_eq!(dict.null_id(), Some(5));
        assert_eq!(
            ids.iter().collect::<Vec<_>>(),
            vec![
                Some(3),
                Some(1),
                Some(4),
                Some(0),
                Some(5),
                Some(2),
                Some(3)
            ]
        );
        // Out-of-range and malformed literals match nothing.
        assert_eq!(dict.lookup("128").unwrap(), None);
        assert_eq!(dict.lookup("-129").unwrap(), None);
        // Malformed literals are errors, never "no match".
        for malformed in ["5.0", "abc", ""] {
            assert!(dict.lookup(malformed).is_err(), "{malformed}");
        }
    }

    #[test]
    fn int16_int32_int64_extremes_round_trip() {
        let (d16, _) = encode_one(Arc::new(Int16Array::from(vec![i16::MAX, i16::MIN, 0])));
        assert_eq!(
            ids_of(&d16, &["-32768", "0", "32767"]),
            vec![Some(0), Some(1), Some(2)]
        );
        let (d32, _) = encode_one(Arc::new(Int32Array::from(vec![i32::MAX, i32::MIN, -7])));
        assert_eq!(
            ids_of(&d32, &["-2147483648", "-7", "2147483647"]),
            vec![Some(0), Some(1), Some(2)]
        );
        let (d64, _) = encode_one(Arc::new(Int64Array::from(vec![i64::MAX, i64::MIN, -1, 1])));
        assert_eq!(
            ids_of(
                &d64,
                &["-9223372036854775808", "-1", "1", "9223372036854775807"]
            ),
            vec![Some(0), Some(1), Some(2), Some(3)]
        );
        assert_eq!(d64.lookup("9223372036854775808").unwrap(), None);
        let decoded = d64.decode_array(0..4).unwrap();
        assert_eq!(
            decoded.as_primitive::<Int64Type>().values().to_vec(),
            vec![i64::MIN, -1, 1, i64::MAX]
        );
    }

    #[test]
    fn unsigned_dictionaries_keep_numeric_order_including_u64_extremes() {
        let (d8, _) = encode_one(Arc::new(UInt8Array::from(vec![200u8, 0, 255, 7])));
        assert_eq!(
            ids_of(&d8, &["0", "7", "200", "255"]),
            vec![Some(0), Some(1), Some(2), Some(3)]
        );
        assert_eq!(d8.lookup("256").unwrap(), None);
        assert_eq!(d8.lookup("-1").unwrap(), None);

        let (d16, _) = encode_one(Arc::new(UInt16Array::from(vec![u16::MAX, 1])));
        assert_eq!(ids_of(&d16, &["1", "65535"]), vec![Some(0), Some(1)]);
        let (d32, _) = encode_one(Arc::new(UInt32Array::from(vec![u32::MAX, 0])));
        assert_eq!(ids_of(&d32, &["0", "4294967295"]), vec![Some(0), Some(1)]);

        // UInt64 above i64::MAX must sort after smaller values.
        let (d64, ids) = encode_one(Arc::new(UInt64Array::from(vec![
            u64::MAX,
            0,
            1 << 63,
            (1 << 63) - 1,
        ])));
        assert_eq!(
            ids_of(
                &d64,
                &[
                    "0",
                    "9223372036854775807",
                    "9223372036854775808",
                    "18446744073709551615"
                ]
            ),
            vec![Some(0), Some(1), Some(2), Some(3)]
        );
        assert_eq!(ids.values().to_vec(), vec![3, 0, 2, 1]);
        let decoded = d64.decode_array(0..4).unwrap();
        assert_eq!(
            decoded.as_primitive::<UInt64Type>().values().to_vec(),
            vec![0, (1 << 63) - 1, 1 << 63, u64::MAX]
        );
        assert_eq!(d64.lookup("18446744073709551616").unwrap(), None);
    }

    #[test]
    fn date_and_boolean_dictionaries() {
        let (d32, _) = encode_one(Arc::new(Date32Array::from(vec![19_000, -5, i32::MAX])));
        assert_eq!(d32.data_type(), DataType::Date32);
        assert_eq!(
            ids_of(&d32, &["-5", "19000", "2147483647"]),
            vec![Some(0), Some(1), Some(2)]
        );
        let (d64, _) = encode_one(Arc::new(Date64Array::from(vec![i64::MIN, 0, i64::MAX])));
        assert_eq!(d64.data_type(), DataType::Date64);
        assert_eq!(d64.len(), 3);

        let (db, ids) = encode_one(Arc::new(BooleanArray::from(vec![
            Some(true),
            None,
            Some(false),
            Some(true),
        ])));
        assert_eq!(db.data_type(), DataType::Boolean);
        assert_eq!(ids_of(&db, &["false", "true"]), vec![Some(0), Some(1)]);
        assert!(
            db.lookup("1").is_err(),
            "only true/false are boolean literals"
        );
        assert_eq!(
            ids.iter().collect::<Vec<_>>(),
            vec![Some(1), Some(2), Some(0), Some(1)]
        );
        assert_eq!(db.null_id(), Some(2));
        let decoded = db.decode_array(0..2).unwrap();
        assert_eq!(
            decoded.as_boolean().iter().collect::<Vec<_>>(),
            vec![Some(false), Some(true)]
        );
    }

    #[test]
    fn decode_array_keeps_the_real_arrow_type() {
        for array in [
            Arc::new(Int8Array::from(vec![-3, 4])) as ArrayRef,
            Arc::new(Int16Array::from(vec![-3, 4])),
            Arc::new(Int32Array::from(vec![-3, 4])),
            Arc::new(Int64Array::from(vec![-3, 4])),
            Arc::new(UInt8Array::from(vec![3, 4])),
            Arc::new(UInt16Array::from(vec![3, 4])),
            Arc::new(UInt32Array::from(vec![3, 4])),
            Arc::new(UInt64Array::from(vec![3, 4])),
            Arc::new(Date32Array::from(vec![3, 4])),
            Arc::new(Date64Array::from(vec![3, 4])),
            Arc::new(BooleanArray::from(vec![false, true])),
        ] {
            let (dict, _) = encode_one(Arc::clone(&array));
            let decoded = dict.decode_array(vec![1, 0, 1].into_iter()).unwrap();
            assert_eq!(decoded.data_type(), array.data_type());
            // ID 1 is the larger value, ID 0 the smaller.
            let original = datafusion::arrow::compute::concat(&[
                &array.slice(1, 1),
                &array.slice(0, 1),
                &array.slice(1, 1),
            ])
            .unwrap();
            let sorted_original = datafusion::arrow::compute::sort(&array, None).unwrap();
            let expected = datafusion::arrow::compute::concat(&[
                &sorted_original.slice(1, 1),
                &sorted_original.slice(0, 1),
                &sorted_original.slice(1, 1),
            ])
            .unwrap();
            assert_eq!(decoded.as_ref(), expected.as_ref());
            drop(original);
        }
    }

    #[test]
    fn decode_array_rejects_star_and_out_of_range_ids() {
        let (dict, _) = encode_one(Arc::new(Int32Array::from(vec![1, 2])));
        assert!(dict.decode_array(vec![STAR_VALUE].into_iter()).is_err());
        assert!(dict.decode_array(vec![2].into_iter()).is_err());
        let strings = DimensionDictionary::from_values("s", vec!["a".to_owned()]).unwrap();
        assert!(strings.decode_array(vec![STAR_VALUE].into_iter()).is_err());
    }

    #[test]
    fn resolve_range_is_numeric_not_lexicographic() {
        // Lexicographically "10" < "9"; numerically 9 < 10.
        let (dict, _) = encode_one(Arc::new(Int32Array::from(vec![
            -100, -9, 0, 9, 10, 100, 1000,
        ])));
        // x > 9 AND x <= 100  => 10, 100
        assert_eq!(
            dict.resolve_range(Some(("9", false)), Some(("100", true)))
                .unwrap(),
            4..6
        );
        // x >= -9 AND x < 10  => -9, 0, 9
        assert_eq!(
            dict.resolve_range(Some(("-9", true)), Some(("10", false)))
                .unwrap(),
            1..4
        );
        // Unbounded sides.
        assert_eq!(dict.resolve_range(None, Some(("0", false))).unwrap(), 0..2);
        assert_eq!(
            dict.resolve_range(Some(("1000", false)), None).unwrap(),
            7..7
        );
        // Contradictory bounds give an empty range.
        assert!(
            dict.resolve_range(Some(("100", true)), Some(("0", true)))
                .unwrap()
                .is_empty()
        );
        // Bounds outside the type's range clamp naturally.
        assert_eq!(
            dict.resolve_range(Some(("-99999999999", true)), Some(("99999999999", true)))
                .unwrap(),
            0..7
        );
        assert!(
            dict.resolve_range(Some(("2147483648", true)), None)
                .unwrap()
                .is_empty()
        );
        // A bound that is not an integer literal is an error, never a silent no-op.
        assert!(dict.resolve_range(Some(("1.5", true)), None).is_err());
        assert!(dict.resolve_range(Some(("abc", true)), None).is_err());
    }

    #[test]
    fn resolve_range_utf8_is_lexicographic() {
        let dict = DimensionDictionary::from_values(
            "d",
            ["10", "9", "2024-01-01", "b"].map(str::to_owned),
        )
        .unwrap();
        // Sorted: "10", "2024-01-01", "9", "b"
        assert_eq!(
            dict.resolve_range(Some(("2", true)), Some(("9", true)))
                .unwrap(),
            1..3
        );
        assert_eq!(dict.resolve_range(None, None).unwrap(), 0..4);
    }

    #[test]
    fn resolve_range_unsigned_64_spans_the_sign_boundary() {
        let (dict, _) = encode_one(Arc::new(UInt64Array::from(vec![
            0,
            (1 << 63) - 1,
            1 << 63,
            u64::MAX,
        ])));
        assert_eq!(
            dict.resolve_range(Some(("9223372036854775807", false)), None)
                .unwrap(),
            2..4
        );
        assert_eq!(
            dict.resolve_range(None, Some(("9223372036854775808", false)))
                .unwrap(),
            0..2
        );
    }

    #[test]
    fn typed_dictionary_survives_encode_for_all_null_and_empty_columns() {
        let (dict, ids) = encode_one(Arc::new(Int64Array::from(vec![None, None])));
        assert!(dict.is_empty());
        // An all-NULL column is just the NULL ID.
        assert_eq!(dict.null_id(), Some(0));
        assert_eq!(ids.values().to_vec(), vec![0, 0]);
        assert_eq!(ids.null_count(), 0);
        assert!(
            dict.decode_array(ids.values().iter().copied())
                .unwrap()
                .is_null(0)
        );
        assert_eq!(dict.lookup("0").unwrap(), None);
        assert!(
            dict.resolve_range(Some(("0", true)), None)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn encode_dimensions_rejects_unsupported_and_mixed_types() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "dim",
            DataType::Float64,
            false,
        )]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Float64Array::from(vec![1.0]))]).unwrap();
        let error = encode_dimensions(&[batch], &["dim".to_owned()]).unwrap_err();
        assert!(error.to_string().contains("unsupported type"), "{error}");

        let a = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("dim", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1]))],
        )
        .unwrap();
        let b = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("dim", DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from(vec![1]))],
        )
        .unwrap();
        assert!(encode_dimensions(&[a, b], &["dim".to_owned()]).is_err());
    }

    #[test]
    fn many_batches_build_one_sorted_dictionary() {
        // Many small batches with overlapping and fresh values, plus NULLs.
        let batches: Vec<RecordBatch> = (0..300_i64)
            .map(|b| {
                let values: Vec<Option<i64>> = (0..50_i64)
                    .map(|i| {
                        if i == 49 {
                            None
                        } else {
                            Some(((b * 37 + i * 11) % 1000) - 500)
                        }
                    })
                    .collect();
                RecordBatch::try_new(
                    Arc::new(Schema::new(vec![Field::new("dim", DataType::Int64, true)])),
                    vec![Arc::new(Int64Array::from(values))],
                )
                .unwrap()
            })
            .collect();
        let expected: std::collections::BTreeSet<i64> = batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_primitive::<Int64Type>()
                    .iter()
                    .flatten()
                    .collect::<Vec<_>>()
            })
            .collect();
        let encoded = encode_dimensions(&batches, &["dim".to_owned()]).unwrap();
        let dict = &encoded.dictionaries[0];
        assert_eq!(dict.len(), expected.len());
        assert!(dict.has_null());
        let decoded = dict
            .decode_array(0..i32::try_from(dict.len()).unwrap())
            .unwrap();
        assert_eq!(
            decoded.as_primitive::<Int64Type>().values().to_vec(),
            expected.into_iter().collect::<Vec<_>>(),
            "ascending, deduplicated"
        );
        // Every row of every batch encodes to its value's ID (or the NULL ID).
        for (batch, encoded) in batches.iter().zip(&encoded.batches) {
            let ids = encoded.column(0).as_primitive::<Int32Type>();
            for (value, id) in batch.column(0).as_primitive::<Int64Type>().iter().zip(ids) {
                match value {
                    Some(v) => assert_eq!(dict.lookup(&v.to_string()).unwrap(), id),
                    None => assert_eq!(dict.null_id(), id),
                }
            }
        }
    }

    #[test]
    fn valid_literal_check_matches_the_parser() {
        assert!(is_valid_dimension_literal(&DataType::Int32, "-5"));
        assert!(is_valid_dimension_literal(&DataType::Int8, "300"));
        assert!(!is_valid_dimension_literal(&DataType::Int32, "5.5"));
        assert!(!is_valid_dimension_literal(&DataType::Int32, "x"));
        assert!(is_valid_dimension_literal(&DataType::Boolean, "true"));
        assert!(!is_valid_dimension_literal(&DataType::Boolean, "1"));
        assert!(is_valid_dimension_literal(&DataType::Utf8, "anything"));
    }
}
