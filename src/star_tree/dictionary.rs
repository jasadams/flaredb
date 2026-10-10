use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use datafusion::arrow::array::{Array, AsArray, Int32Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;

/// Sentinel value for the STAR (wildcard) node in the star-tree.
///
/// A dimension value of `STAR_VALUE` means "aggregated across all values of
/// this dimension." Using -1 keeps it out of the non-negative dictionary ID
/// space (0, 1, 2, …).
pub const STAR_VALUE: i32 = -1;

/// Maps string dimension values to sorted integer IDs and back.
///
/// Each dimension column in a star-tree gets its own dictionary. Values are
/// sorted alphabetically so tree traversal can use binary search and integer
/// comparison instead of string comparison.
///
/// ID assignment: sorted values get IDs 0, 1, 2, … in alphabetical order.
/// The special [`STAR_VALUE`] (-1) is reserved for the wildcard/star node
/// and is never stored in the dictionary itself.
#[derive(Debug, Clone)]
pub struct DimensionDictionary {
    /// The dimension column name this dictionary belongs to.
    column_name: String,

    /// Distinct values sorted alphabetically. Index position == integer ID.
    sorted_values: Vec<String>,

    /// Reverse lookup: value → integer ID.
    value_to_id: HashMap<String, i32>,
}

impl DimensionDictionary {
    /// Build a dictionary from an iterator of string values.
    ///
    /// Duplicates are deduplicated. Values are sorted alphabetically and
    /// assigned sequential IDs starting from 0.
    pub fn from_values(column_name: &str, values: impl IntoIterator<Item = String>) -> Self {
        let mut unique: Vec<String> = values.into_iter().collect();
        unique.sort_unstable();
        unique.dedup();

        let value_to_id = unique
            .iter()
            .enumerate()
            .map(|(id, val)| {
                // IDs are guaranteed non-negative and sequential, so the cast
                // from usize to i32 is safe for any realistic cardinality.
                #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
                let id_i32 = id as i32;
                (val.clone(), id_i32)
            })
            .collect();

        Self {
            column_name: column_name.to_owned(),
            sorted_values: unique,
            value_to_id,
        }
    }

    /// Return the column name this dictionary belongs to.
    pub fn column_name(&self) -> &str {
        &self.column_name
    }

    /// Return the sorted list of values in this dictionary.
    pub fn values(&self) -> &[String] {
        &self.sorted_values
    }

    pub(super) fn allocation_bytes(&self) -> Result<usize> {
        let buckets = self
            .value_to_id
            .capacity()
            .checked_add(1)
            .and_then(usize::checked_next_power_of_two)
            .context("dictionary capacity overflow")?;
        let mut bytes = buckets
            .checked_mul(std::mem::size_of::<(String, i32)>() + 1)
            .and_then(|bytes| bytes.checked_add(16))
            .context("dictionary byte size overflow")?;
        bytes = bytes
            .checked_add(self.sorted_values.capacity() * std::mem::size_of::<String>())
            .and_then(|bytes| bytes.checked_add(self.column_name.capacity()))
            .context("dictionary byte size overflow")?;
        for value in self.sorted_values.iter().chain(self.value_to_id.keys()) {
            bytes = bytes
                .checked_add(value.capacity())
                .context("dictionary byte size overflow")?;
        }
        Ok(bytes)
    }

    /// Number of distinct values (not counting the star sentinel).
    pub const fn len(&self) -> usize {
        self.sorted_values.len()
    }

    /// Whether this dictionary is empty (no values).
    pub const fn is_empty(&self) -> bool {
        self.sorted_values.is_empty()
    }

    /// Encode a string value to its integer ID.
    ///
    /// Returns `None` if the value is not in the dictionary. The caller is
    /// responsible for handling the [`STAR_VALUE`] sentinel separately.
    pub fn encode(&self, value: &str) -> Option<i32> {
        self.value_to_id.get(value).copied()
    }

    /// Decode an integer ID back to the original string value.
    ///
    /// Returns `None` for [`STAR_VALUE`] (-1) and any out-of-range ID.
    pub fn decode(&self, id: i32) -> Option<&str> {
        if id < 0 {
            return None;
        }
        #[allow(clippy::cast_sign_loss)]
        let idx = id as usize;
        self.sorted_values.get(idx).map(String::as_str)
    }
}

/// Result of encoding dimension columns across one or more `RecordBatch`es.
///
/// Contains the dictionary for each dimension column and the re-encoded
/// batches where string dimension columns have been replaced by `Int32`
/// columns of dictionary IDs.
#[derive(Debug)]
pub struct EncodedDimensions {
    /// One dictionary per dimension column, in the same order as the
    /// `dimension_columns` argument to [`encode_dimensions`].
    pub dictionaries: Vec<DimensionDictionary>,

    /// The input `RecordBatch`es with dimension columns replaced by `Int32`
    /// encoded columns. Non-dimension columns are passed through unchanged.
    pub batches: Vec<RecordBatch>,
}

/// Collect unique string values from the given column across all batches.
fn collect_unique_values(batches: &[RecordBatch], column_name: &str) -> Result<Vec<String>> {
    let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    let mut values: Vec<String> = Vec::with_capacity(total_rows);

    for (batch_idx, batch) in batches.iter().enumerate() {
        let col_idx = batch.schema().index_of(column_name).with_context(|| {
            format!("dimension column '{column_name}' not found in batch {batch_idx}")
        })?;

        let array = batch.column(col_idx);
        match array.data_type() {
            DataType::Utf8 => {
                let string_array = array
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .context("downcast to StringArray failed")?;
                for i in 0..string_array.len() {
                    if !string_array.is_null(i) {
                        values.push(string_array.value(i).to_owned());
                    }
                }
            }
            DataType::Utf8View => {
                let view_array = array.as_string_view();
                for i in 0..view_array.len() {
                    if !view_array.is_null(i) {
                        values.push(view_array.value(i).to_owned());
                    }
                }
            }
            other => {
                bail!(
                    "dimension column '{column_name}' in batch {batch_idx} has unsupported type \
                     {other} (expected Utf8 or Utf8View)"
                );
            }
        }
    }

    Ok(values)
}

/// Encode a single string column in a `RecordBatch` into an `Int32Array`
/// using the provided dictionary. Null values remain null.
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

    match array.data_type() {
        DataType::Utf8 => {
            let string_array = array
                .as_any()
                .downcast_ref::<StringArray>()
                .context("downcast to StringArray failed")?;
            for opt_val in string_array {
                match opt_val {
                    None => builder.append_null(),
                    Some(val) => {
                        let id = dict.encode(val).with_context(|| {
                            format!(
                                "value '{val}' not found in dictionary for column '{column_name}'"
                            )
                        })?;
                        builder.append_value(id);
                    }
                }
            }
        }
        DataType::Utf8View => {
            let view_array = array.as_string_view();
            for i in 0..len {
                if view_array.is_null(i) {
                    builder.append_null();
                } else {
                    let val = view_array.value(i);
                    let id = dict.encode(val).with_context(|| {
                        format!("value '{val}' not found in dictionary for column '{column_name}'")
                    })?;
                    builder.append_value(id);
                }
            }
        }
        other => {
            bail!(
                "dimension column '{column_name}' has unsupported type {other} \
                 (expected Utf8 or Utf8View)"
            );
        }
    }

    Ok(builder.finish())
}

/// Dictionary-encode dimension columns across multiple `RecordBatch`es.
///
/// For each dimension column listed in `dimension_columns`:
/// 1. Collects all unique string values across all input batches
/// 2. Builds a [`DimensionDictionary`] with sorted integer IDs
/// 3. Replaces the original `Utf8` column with an `Int32` column of encoded IDs
///
/// Non-dimension columns (metrics, timestamps, etc.) are passed through
/// unchanged.
///
/// # Errors
///
/// Returns an error if:
/// - `dimension_columns` is empty
/// - A dimension column does not exist in a batch
/// - A dimension column is not a `StringArray` (`Utf8`)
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
        .map(|col| {
            let unique = collect_unique_values(batches, col)?;
            Ok(DimensionDictionary::from_values(col, unique))
        })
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
        );

        // Sorted order: DE=0, JP=1, US=2
        assert_eq!(
            dict.encode("DE"),
            Some(0),
            "DE should be first alphabetically"
        );
        assert_eq!(dict.encode("JP"), Some(1), "JP should be second");
        assert_eq!(dict.encode("US"), Some(2), "US should be third");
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
        );

        assert_eq!(dict.len(), 3, "should have 3 unique values");
        assert_eq!(
            dict.values(),
            &["LA", "NYC", "SF"],
            "values should be sorted and deduplicated"
        );
    }

    #[test]
    fn dictionary_encode_returns_none_for_unknown_value() {
        let dict =
            DimensionDictionary::from_values("country", vec!["US".to_owned(), "DE".to_owned()]);

        assert_eq!(dict.encode("FR"), None, "unknown value should return None");
    }

    #[test]
    fn dictionary_decode_round_trip() {
        let values = vec!["alpha".to_owned(), "gamma".to_owned(), "beta".to_owned()];
        let dict = DimensionDictionary::from_values("dim", values);

        // Sorted: alpha=0, beta=1, gamma=2
        for id in 0..dict.len() {
            #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
            let id_i32 = id as i32;
            let decoded = dict.decode(id_i32).expect("valid ID should decode");
            let re_encoded = dict
                .encode(decoded)
                .expect("decoded value should re-encode");
            assert_eq!(
                re_encoded, id_i32,
                "round-trip encode→decode→encode should be identity"
            );
        }
    }

    #[test]
    fn dictionary_decode_star_value_returns_none() {
        let dict = DimensionDictionary::from_values("country", vec!["US".to_owned()]);

        assert_eq!(
            dict.decode(STAR_VALUE),
            None,
            "STAR_VALUE (-1) should not decode to any string"
        );
    }

    #[test]
    fn dictionary_decode_out_of_range_returns_none() {
        let dict =
            DimensionDictionary::from_values("country", vec!["US".to_owned(), "DE".to_owned()]);

        assert_eq!(dict.decode(99), None, "out-of-range ID should return None");
        assert_eq!(
            dict.decode(-2),
            None,
            "negative ID other than -1 should return None"
        );
    }

    #[test]
    fn dictionary_column_name() {
        let dict = DimensionDictionary::from_values("city", vec!["NYC".to_owned()]);
        assert_eq!(dict.column_name(), "city");
    }

    #[test]
    fn dictionary_empty() {
        let dict = DimensionDictionary::from_values("empty_dim", vec![]);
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
        assert_eq!(country_dict.values(), &["DE", "JP", "US"]);

        // City dictionary: Berlin=0, Munich=1, NYC=2, Tokyo=3
        let city_dict = &result.dictionaries[1];
        assert_eq!(city_dict.values(), &["Berlin", "Munich", "NYC", "Tokyo"]);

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
            country_dict.values(),
            &["DE", "JP", "US"],
            "country dict should merge values from both batches"
        );

        let city_dict = &result.dictionaries[1];
        assert_eq!(
            city_dict.values(),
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

        // Null values should remain null in the encoded output.
        let country_col = encoded_batch.column(0);
        assert!(!country_col.is_null(0), "US should not be null");
        assert!(country_col.is_null(1), "null country should stay null");
        assert!(!country_col.is_null(2), "DE should not be null");

        let city_col = encoded_batch.column(1);
        assert!(!city_col.is_null(0), "NYC should not be null");
        assert!(!city_col.is_null(1), "Berlin should not be null");
        assert!(city_col.is_null(2), "null city should stay null");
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
            let decoded = country_dict.decode(encoded_id).expect("should decode");
            assert_eq!(
                decoded, *expected_country,
                "country round-trip failed at row {i}"
            );
        }

        for (i, expected_city) in original_cities.iter().enumerate() {
            let encoded_id = city_col.value(i);
            let decoded = city_dict.decode(encoded_id).expect("should decode");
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
}
