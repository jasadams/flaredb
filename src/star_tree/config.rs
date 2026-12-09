use anyhow::{Result, bail};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Supported aggregation functions for star-tree pre-computation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AggregationFunction {
    Sum,
    Count,
    Min,
    Max,
    DistinctCountHll,
}

/// A metric column paired with the aggregation functions to pre-compute.
///
/// The column name `"*"` is a special wildcard that means "count all rows"
/// (i.e. `COUNT(*)`). It is only valid with `AggregationFunction::Count`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetricAggregation {
    pub column: String,
    pub functions: Vec<AggregationFunction>,
}

/// Configuration for a star-tree pre-aggregation index on a table.
///
/// Specifies which dimensions to split on (in order), which metrics to
/// pre-aggregate, and the maximum number of raw records in a leaf node
/// before further splitting stops.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StarTreeConfig {
    /// Ordered list of dimension columns to split on. The split proceeds
    /// left-to-right: the first dimension is split first, then the second
    /// within each partition, and so on.
    pub dimensions_split_order: Vec<String>,

    /// Metrics and their aggregation functions to pre-compute at each
    /// star-tree node.
    pub metric_aggregations: Vec<MetricAggregation>,

    /// Maximum number of raw records in a leaf node. When a node has more
    /// records than this threshold, it is split further along the next
    /// dimension. Defaults to 10,000.
    #[serde(default = "default_max_leaf_records")]
    pub max_leaf_records: usize,
}

const fn default_max_leaf_records() -> usize {
    10_000
}

// Decimal128/Decimal256 intentionally excluded — phase 1 outputs Float64/Int64 only.
const fn is_numeric_type(dt: &DataType) -> bool {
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
    )
}

impl StarTreeConfig {
    /// Compute a deterministic SHA-256 hash of this config for change detection.
    ///
    /// Serializes the config to canonical JSON via `serde_json::to_string`
    /// (which produces deterministic output for the same struct layout),
    /// then returns the hex-encoded SHA-256 digest.
    pub fn config_hash(&self) -> String {
        // serde_json::to_string is deterministic for a given struct with fixed
        // field order — the JSON keys follow Rust struct declaration order.
        let json = serde_json::to_string(self).expect("StarTreeConfig serialization is infallible");
        // Include the on-disk format version in the hash so that a format
        // version bump (e.g., v3 → v4) automatically triggers index rebuild
        // even if the config itself hasn't changed.
        let mut hasher = Sha256::new();
        hasher.update(json.as_bytes());
        hasher.update(b":format_version:");
        hasher.update(super::format::VERSION.to_le_bytes());
        if self.metric_aggregations.iter().any(|metric| {
            metric.column != "*" && metric.functions.contains(&AggregationFunction::Count)
        }) {
            hasher.update(b":count_column_semantics:non_null_v1");
        }
        let digest = hasher.finalize();
        // Format each byte as two lowercase hex chars.
        digest.iter().fold(String::with_capacity(64), |mut acc, b| {
            use std::fmt::Write;
            write!(acc, "{b:02x}").expect("writing to String is infallible");
            acc
        })
    }

    /// Validate this config against the given table schema.
    ///
    /// Checks:
    /// 1. `dimensions_split_order` is not empty.
    /// 2. `metric_aggregations` is not empty.
    /// 3. Each metric aggregation has at least one function.
    /// 4. Every dimension column exists in the schema and has a supported
    ///    type (string, integer, date or boolean).
    /// 5. Every metric column (except `"*"`) exists in the schema and has a
    ///    numeric data type.
    /// 6. The wildcard column `"*"` is only used with `Count`.
    /// 7. `max_leaf_records` is greater than zero.
    pub fn validate(&self, schema: &SchemaRef) -> Result<()> {
        let mut errors: Vec<String> = Vec::new();

        if self.dimensions_split_order.is_empty() {
            errors.push("dimensions_split_order must not be empty".to_owned());
        }

        if self.metric_aggregations.is_empty() {
            errors.push("metric_aggregations must not be empty".to_owned());
        }

        if self.max_leaf_records == 0 {
            errors.push("max_leaf_records must be greater than zero".to_owned());
        }

        // Validate no duplicate dimensions.
        {
            let mut seen = std::collections::HashSet::new();
            for dim in &self.dimensions_split_order {
                if !seen.insert(dim.as_str()) {
                    errors.push(format!(
                        "dimension '{dim}' appears more than once in dimensions_split_order"
                    ));
                }
            }
        }

        // Validate dimensions exist in schema and are not List types.
        for dim in &self.dimensions_split_order {
            match schema.field_with_name(dim) {
                Ok(field) => {
                    if matches!(field.data_type(), DataType::List(_)) {
                        errors.push(format!(
                            "dimension column '{dim}' cannot be a List type \
                             — List columns are not supported as star-tree dimensions"
                        ));
                    } else if !super::dictionary::is_supported_dimension_type(field.data_type()) {
                        errors.push(format!(
                            "dimension column '{dim}' has type {}, which is not supported as a \
                             star-tree dimension (supported: Utf8, Utf8View, Int8 to Int64, \
                             UInt8 to UInt64, Date32, Date64, Boolean)",
                            field.data_type()
                        ));
                    }
                }
                Err(_) => {
                    errors.push(format!(
                        "dimension column '{dim}' does not exist in table schema"
                    ));
                }
            }
        }

        // Validate metric aggregations.
        for metric in &self.metric_aggregations {
            if metric.functions.is_empty() {
                errors.push(format!(
                    "metric '{}' must have at least one aggregation function",
                    metric.column
                ));
            }

            if metric.column == "*" {
                // Wildcard column: only COUNT is allowed.
                for func in &metric.functions {
                    if *func != AggregationFunction::Count {
                        errors.push(format!(
                            "wildcard column '*' only supports COUNT, got {func:?}"
                        ));
                    }
                }
            } else {
                // Named column: must exist in schema. Numeric type is required
                // unless all functions on this column are type-agnostic
                // (Count, DistinctCountHll).
                match schema.field_with_name(&metric.column) {
                    Ok(field) => {
                        let needs_numeric = metric.functions.iter().any(|f| {
                            !matches!(
                                f,
                                AggregationFunction::Count | AggregationFunction::DistinctCountHll
                            )
                        });
                        if needs_numeric && !is_numeric_type(field.data_type()) {
                            errors.push(format!(
                                "metric column '{}' has non-numeric type {} \
                                 (must be Int8-64, UInt8-64, Float32, or Float64)",
                                metric.column,
                                field.data_type()
                            ));
                        }
                    }
                    Err(_) => {
                        errors.push(format!(
                            "metric column '{}' does not exist in table schema",
                            metric.column
                        ));
                    }
                }
            }
        }

        if errors.is_empty() {
            Ok(())
        } else {
            bail!("invalid star-tree config:\n  - {}", errors.join("\n  - "));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{Field, Schema};

    use super::*;

    /// Helper: create a schema with typical OLAP columns.
    fn olap_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, true),
            Field::new("city", DataType::Utf8, true),
            Field::new("device", DataType::Utf8, true),
            Field::new("revenue", DataType::Float64, false),
            Field::new("impressions", DataType::Int64, false),
            Field::new("event_time", DataType::Date64, false),
        ]))
    }

    /// Helper: build a valid `StarTreeConfig`.
    fn valid_config() -> StarTreeConfig {
        StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "revenue".to_owned(),
                    functions: vec![AggregationFunction::Sum, AggregationFunction::Count],
                },
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
            ],
            max_leaf_records: 10_000,
        }
    }

    // -- Serde round-trip tests --

    #[test]
    fn aggregation_function_serde_round_trip() {
        let functions = [
            AggregationFunction::Sum,
            AggregationFunction::Count,
            AggregationFunction::Min,
            AggregationFunction::Max,
            AggregationFunction::DistinctCountHll,
        ];

        for func in functions {
            let json = serde_json::to_string(&func).expect("should serialize");
            let restored: AggregationFunction =
                serde_json::from_str(&json).expect("should deserialize");
            assert_eq!(func, restored, "AggregationFunction should round-trip");
        }
    }

    #[test]
    fn aggregation_function_serializes_as_screaming_snake_case() {
        assert_eq!(
            serde_json::to_string(&AggregationFunction::Sum).unwrap(),
            r#""SUM""#
        );
        assert_eq!(
            serde_json::to_string(&AggregationFunction::Count).unwrap(),
            r#""COUNT""#
        );
        assert_eq!(
            serde_json::to_string(&AggregationFunction::Min).unwrap(),
            r#""MIN""#
        );
        assert_eq!(
            serde_json::to_string(&AggregationFunction::Max).unwrap(),
            r#""MAX""#
        );
        assert_eq!(
            serde_json::to_string(&AggregationFunction::DistinctCountHll).unwrap(),
            r#""DISTINCT_COUNT_HLL""#
        );
    }

    #[test]
    fn metric_aggregation_serde_round_trip() {
        let metric = MetricAggregation {
            column: "revenue".to_owned(),
            functions: vec![AggregationFunction::Sum, AggregationFunction::Max],
        };

        let json = serde_json::to_string(&metric).expect("should serialize");
        let restored: MetricAggregation = serde_json::from_str(&json).expect("should deserialize");
        assert_eq!(metric, restored, "MetricAggregation should round-trip");
    }

    #[test]
    fn star_tree_config_serde_round_trip() {
        let config = valid_config();
        let json = serde_json::to_string_pretty(&config).expect("should serialize");
        let restored: StarTreeConfig = serde_json::from_str(&json).expect("should deserialize");
        assert_eq!(config, restored, "StarTreeConfig should round-trip");
    }

    #[test]
    fn star_tree_config_max_leaf_records_defaults_when_absent() {
        let json = r#"{
            "dimensions_split_order": ["country"],
            "metric_aggregations": [
                {"column": "revenue", "functions": ["SUM"]}
            ]
        }"#;

        let config: StarTreeConfig =
            serde_json::from_str(json).expect("should deserialize with default");
        assert_eq!(
            config.max_leaf_records, 10_000,
            "max_leaf_records should default to 10000"
        );
    }

    #[test]
    fn star_tree_config_json_format_matches_spec() {
        let config = valid_config();
        let json = serde_json::to_string_pretty(&config).expect("should serialize");
        let value: serde_json::Value =
            serde_json::from_str(&json).expect("should parse as JSON value");

        // Verify the JSON structure matches the spec in the design doc.
        let dims = value["dimensions_split_order"]
            .as_array()
            .expect("dimensions should be array");
        assert_eq!(dims[0], "country");
        assert_eq!(dims[1], "city");

        let metrics = value["metric_aggregations"]
            .as_array()
            .expect("metrics should be array");
        assert_eq!(metrics[0]["column"], "revenue");
        assert_eq!(metrics[1]["column"], "*");
        assert_eq!(metrics[1]["functions"][0], "COUNT");

        assert_eq!(value["max_leaf_records"], 10_000);
    }

    // -- Validation: valid configs --

    #[test]
    fn validate_accepts_valid_config() {
        let config = valid_config();
        let schema = olap_schema();
        config
            .validate(&schema)
            .expect("valid config should pass validation");
    }

    #[test]
    fn validate_accepts_all_numeric_types() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("dim", DataType::Utf8, true),
            Field::new("m_i8", DataType::Int8, false),
            Field::new("m_i16", DataType::Int16, false),
            Field::new("m_i32", DataType::Int32, false),
            Field::new("m_i64", DataType::Int64, false),
            Field::new("m_u8", DataType::UInt8, false),
            Field::new("m_u16", DataType::UInt16, false),
            Field::new("m_u32", DataType::UInt32, false),
            Field::new("m_u64", DataType::UInt64, false),
            Field::new("m_f32", DataType::Float32, false),
            Field::new("m_f64", DataType::Float64, false),
        ]));

        let config = StarTreeConfig {
            dimensions_split_order: vec!["dim".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "m_i8".to_owned(),
                    functions: vec![AggregationFunction::Sum],
                },
                MetricAggregation {
                    column: "m_i16".to_owned(),
                    functions: vec![AggregationFunction::Sum],
                },
                MetricAggregation {
                    column: "m_i32".to_owned(),
                    functions: vec![AggregationFunction::Sum],
                },
                MetricAggregation {
                    column: "m_i64".to_owned(),
                    functions: vec![AggregationFunction::Sum],
                },
                MetricAggregation {
                    column: "m_u8".to_owned(),
                    functions: vec![AggregationFunction::Min],
                },
                MetricAggregation {
                    column: "m_u16".to_owned(),
                    functions: vec![AggregationFunction::Min],
                },
                MetricAggregation {
                    column: "m_u32".to_owned(),
                    functions: vec![AggregationFunction::Max],
                },
                MetricAggregation {
                    column: "m_u64".to_owned(),
                    functions: vec![AggregationFunction::Max],
                },
                MetricAggregation {
                    column: "m_f32".to_owned(),
                    functions: vec![AggregationFunction::Sum],
                },
                MetricAggregation {
                    column: "m_f64".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
            ],
            max_leaf_records: 5000,
        };

        config
            .validate(&schema)
            .expect("all numeric types should be accepted");
    }

    // -- Validation: invalid configs --

    #[test]
    fn validate_rejects_empty_dimensions() {
        let config = StarTreeConfig {
            dimensions_split_order: vec![],
            metric_aggregations: vec![MetricAggregation {
                column: "revenue".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let err = config
            .validate(&olap_schema())
            .expect_err("should reject empty dimensions");
        assert!(
            err.to_string()
                .contains("dimensions_split_order must not be empty"),
            "error should mention empty dimensions, got: {err}"
        );
    }

    #[test]
    fn validate_rejects_empty_metric_aggregations() {
        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![],
            max_leaf_records: 10_000,
        };

        let err = config
            .validate(&olap_schema())
            .expect_err("should reject empty metrics");
        assert!(
            err.to_string()
                .contains("metric_aggregations must not be empty"),
            "error should mention empty metrics, got: {err}"
        );
    }

    #[test]
    fn validate_rejects_zero_max_leaf_records() {
        let mut config = valid_config();
        config.max_leaf_records = 0;

        let err = config
            .validate(&olap_schema())
            .expect_err("should reject zero max_leaf_records");
        assert!(
            err.to_string()
                .contains("max_leaf_records must be greater than zero"),
            "error should mention zero max_leaf_records, got: {err}"
        );
    }

    #[test]
    fn validate_rejects_duplicate_dimensions() {
        let config = StarTreeConfig {
            dimensions_split_order: vec![
                "country".to_owned(),
                "city".to_owned(),
                "country".to_owned(),
            ],
            metric_aggregations: vec![MetricAggregation {
                column: "revenue".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let err = config
            .validate(&olap_schema())
            .expect_err("should reject duplicate dimensions");
        assert!(
            err.to_string()
                .contains("dimension 'country' appears more than once"),
            "error should mention duplicate dimension, got: {err}"
        );
    }

    #[test]
    fn validate_accepts_typed_dimensions_and_rejects_unsupported_ones() {
        let mut fields = vec![Field::new("v", DataType::Int64, true)];
        for (name, dt) in [
            ("i8", DataType::Int8),
            ("u64", DataType::UInt64),
            ("d32", DataType::Date32),
            ("d64", DataType::Date64),
            ("b", DataType::Boolean),
            ("s", DataType::Utf8),
        ] {
            fields.push(Field::new(name, dt, true));
        }
        fields.push(Field::new("f", DataType::Float64, true));
        fields.push(Field::new("bin", DataType::BinaryView, true));
        let schema = Arc::new(Schema::new(fields));
        let config = |dims: &[&str]| StarTreeConfig {
            dimensions_split_order: dims.iter().map(|d| (*d).to_owned()).collect(),
            metric_aggregations: vec![MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            }],
            max_leaf_records: 10,
        };
        config(&["i8", "u64", "d32", "d64", "b", "s"])
            .validate(&schema)
            .expect("typed dimensions are valid");
        for bad in ["f", "bin"] {
            let err = config(&[bad])
                .validate(&schema)
                .expect_err("unsupported type");
            assert!(
                err.to_string()
                    .contains("not supported as a star-tree dimension"),
                "{err}"
            );
        }
    }

    #[test]
    fn validate_rejects_list_type_as_dimension() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, true),
            Field::new(
                "tags",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                true,
            ),
            Field::new("revenue", DataType::Float64, false),
        ]));

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "tags".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "revenue".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let err = config
            .validate(&schema)
            .expect_err("should reject List type as dimension");
        let err_msg = err.to_string();
        assert!(
            err_msg.contains("dimension column 'tags' cannot be a List type"),
            "error should mention List type restriction, got: {err_msg}"
        );
    }

    #[test]
    fn validate_accepts_list_column_as_metric_with_count() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, true),
            Field::new(
                "tags",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                true,
            ),
            Field::new("revenue", DataType::Float64, false),
        ]));

        // List columns should be fine as metric columns for type-agnostic
        // functions (COUNT, DistinctCountHll), but not for SUM/MIN/MAX.
        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "revenue".to_owned(),
                    functions: vec![AggregationFunction::Sum],
                },
                MetricAggregation {
                    column: "tags".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
            ],
            max_leaf_records: 10_000,
        };

        config
            .validate(&schema)
            .expect("should accept List column with COUNT");
    }

    #[test]
    fn validate_rejects_nonexistent_dimension() {
        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "nonexistent_dim".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "revenue".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let err = config
            .validate(&olap_schema())
            .expect_err("should reject nonexistent dimension");
        assert!(
            err.to_string()
                .contains("dimension column 'nonexistent_dim' does not exist"),
            "error should mention missing dimension, got: {err}"
        );
    }

    #[test]
    fn validate_rejects_nonexistent_metric_column() {
        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "nonexistent_metric".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let err = config
            .validate(&olap_schema())
            .expect_err("should reject nonexistent metric column");
        assert!(
            err.to_string()
                .contains("metric column 'nonexistent_metric' does not exist"),
            "error should mention missing metric, got: {err}"
        );
    }

    #[test]
    fn validate_rejects_non_numeric_metric_column() {
        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "city".to_owned(), // Utf8 — not numeric
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let err = config
            .validate(&olap_schema())
            .expect_err("should reject non-numeric metric column");
        assert!(
            err.to_string()
                .contains("metric column 'city' has non-numeric type"),
            "error should mention non-numeric type, got: {err}"
        );
    }

    #[test]
    fn validate_rejects_date_type_as_metric() {
        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "event_time".to_owned(), // Date64 — not numeric
                functions: vec![AggregationFunction::Min],
            }],
            max_leaf_records: 10_000,
        };

        let err = config
            .validate(&olap_schema())
            .expect_err("should reject date type as metric");
        assert!(
            err.to_string()
                .contains("metric column 'event_time' has non-numeric type"),
            "error should mention non-numeric type, got: {err}"
        );
    }

    #[test]
    fn validate_rejects_wildcard_with_non_count_function() {
        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let err = config
            .validate(&olap_schema())
            .expect_err("should reject wildcard with SUM");
        assert!(
            err.to_string()
                .contains("wildcard column '*' only supports COUNT"),
            "error should mention wildcard restriction, got: {err}"
        );
    }

    #[test]
    fn validate_rejects_metric_with_empty_functions() {
        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "revenue".to_owned(),
                functions: vec![],
            }],
            max_leaf_records: 10_000,
        };

        let err = config
            .validate(&olap_schema())
            .expect_err("should reject empty functions list");
        assert!(
            err.to_string()
                .contains("must have at least one aggregation function"),
            "error should mention empty functions, got: {err}"
        );
    }

    #[test]
    fn validate_collects_multiple_errors() {
        let config = StarTreeConfig {
            dimensions_split_order: vec!["missing_dim".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "missing_metric".to_owned(),
                    functions: vec![AggregationFunction::Sum],
                },
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Max],
                },
            ],
            max_leaf_records: 0,
        };

        let err = config
            .validate(&olap_schema())
            .expect_err("should reject config with multiple errors");
        let err_msg = err.to_string();

        assert!(
            err_msg.contains("max_leaf_records must be greater than zero"),
            "should include max_leaf_records error, got: {err_msg}"
        );
        assert!(
            err_msg.contains("dimension column 'missing_dim' does not exist"),
            "should include missing dimension error, got: {err_msg}"
        );
        assert!(
            err_msg.contains("metric column 'missing_metric' does not exist"),
            "should include missing metric error, got: {err_msg}"
        );
        assert!(
            err_msg.contains("wildcard column '*' only supports COUNT"),
            "should include wildcard error, got: {err_msg}"
        );
    }

    // -- Config hash tests --

    #[test]
    fn config_hash_same_config_produces_same_hash() {
        let config = valid_config();
        let hash1 = config.config_hash();
        let hash2 = config.config_hash();
        assert_eq!(
            hash1, hash2,
            "same config instance should produce the same hash"
        );
    }

    #[test]
    fn config_hash_equal_configs_produce_same_hash() {
        let config_a = valid_config();
        let config_b = valid_config();
        assert_eq!(
            config_a.config_hash(),
            config_b.config_hash(),
            "structurally equal configs should produce the same hash"
        );
    }

    #[test]
    fn config_hash_different_dimensions_produce_different_hash() {
        let config_a = valid_config();
        let mut config_b = valid_config();
        config_b.dimensions_split_order.push("device".to_owned());

        assert_ne!(
            config_a.config_hash(),
            config_b.config_hash(),
            "configs with different dimensions should produce different hashes"
        );
    }

    #[test]
    fn config_hash_different_metrics_produce_different_hash() {
        let config_a = valid_config();
        let mut config_b = valid_config();
        config_b.metric_aggregations[0]
            .functions
            .push(AggregationFunction::Max);

        assert_ne!(
            config_a.config_hash(),
            config_b.config_hash(),
            "configs with different metric functions should produce different hashes"
        );
    }

    #[test]
    fn config_hash_different_max_leaf_records_produce_different_hash() {
        let config_a = valid_config();
        let mut config_b = valid_config();
        config_b.max_leaf_records = 5_000;

        assert_ne!(
            config_a.config_hash(),
            config_b.config_hash(),
            "configs with different max_leaf_records should produce different hashes"
        );
    }

    #[test]
    fn config_hash_is_valid_hex_and_correct_length() {
        let hash = valid_config().config_hash();
        assert_eq!(hash.len(), 64, "SHA-256 hex digest should be 64 characters");
        assert!(
            hash.chars().all(|c| c.is_ascii_hexdigit()),
            "hash should only contain hex characters, got: {hash}"
        );
    }

    #[test]
    fn config_hash_deterministic_across_deserialization() {
        let config = valid_config();
        let hash_before = config.config_hash();

        // Round-trip through JSON serialization/deserialization.
        let json = serde_json::to_string(&config).expect("should serialize");
        let restored: StarTreeConfig = serde_json::from_str(&json).expect("should deserialize");
        let hash_after = restored.config_hash();

        assert_eq!(
            hash_before, hash_after,
            "hash should be identical after JSON round-trip"
        );
    }
}
