pub mod identity;
pub mod manager;
pub mod store;

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

use anyhow::{Result, bail};
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use serde::{Deserialize, Serialize};

/// Upsert mode for a table.
///
/// FULL mode replaces the entire row when a new record arrives with the same
/// primary key. PARTIAL mode (future) would merge individual columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum UpsertMode {
    Full,
}

/// Configuration for upsert (primary-key deduplication) on a table.
///
/// When present on a table, incoming records with the same primary key replace
/// previous records rather than appending. The merge happens at ingestion time
/// (merge-on-write), keeping the query path clean.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpsertConfig {
    pub mode: UpsertMode,

    /// Columns that form the composite primary key. At least one column is
    /// required. All columns must exist in the table schema.
    pub primary_key_columns: Vec<String>,

    /// Optional column used to determine which record is "newer" when two
    /// records share the same primary key. The record with the higher
    /// comparison value wins. If `None`, last-writer-wins (arrival order).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comparison_column: Option<String>,

    /// Optional compatibility limit on resident hot-cache entries. Evicting
    /// a cached copy never deletes the authoritative disk identity or location.
    /// The hot cache is also independently bounded by its configured byte quota.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_entries: Option<usize>,
}

const fn is_ordered_type(dt: &DataType) -> bool {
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
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
    )
}

impl UpsertConfig {
    /// Validate this config against the table's Arrow schema.
    ///
    /// Checks that:
    /// - At least one primary key column is specified
    /// - All primary key columns exist in the schema
    /// - The comparison column (if set) exists and has an ordered type
    pub fn validate(&self, schema: &SchemaRef) -> Result<()> {
        if self.primary_key_columns.is_empty() {
            bail!("upsert config must specify at least one primary key column");
        }

        if matches!(self.max_entries, Some(0)) {
            bail!("max_entries must be greater than 0 if set");
        }

        for pk_col in &self.primary_key_columns {
            let field = schema.field_with_name(pk_col).map_err(|_| {
                anyhow::anyhow!("primary key column '{pk_col}' does not exist in the table schema")
            })?;
            if !identity::is_supported_key_type(field.data_type()) {
                bail!(
                    "primary key column '{pk_col}' has unsupported type {}",
                    field.data_type()
                );
            }
        }

        if let Some(ref cmp_col) = self.comparison_column {
            let field = schema.field_with_name(cmp_col).map_err(|_| {
                anyhow::anyhow!("comparison column '{cmp_col}' does not exist in the table schema")
            })?;

            if !is_ordered_type(field.data_type()) {
                bail!(
                    "comparison column '{cmp_col}' has non-ordered type {} \
                     (must be numeric, date, or timestamp)",
                    field.data_type()
                );
            }
        }

        Ok(())
    }
}

/// Registry mapping table names to their PK index managers.
///
/// Shared between the ingestion pipeline (writes) and the query optimizer
/// (reads). Each table has at most one `PartitionUpsertManager` registered
/// (single-partition for now; multi-partition would use a `Vec`).
///
/// The outer `RwLock` protects the map itself (add/remove tables).
/// The inner `Mutex` protects each per-table manager (concurrent read-only
/// lookups still need a lock because `PartitionUpsertManager` is mutable
/// during ingestion).
pub type PkIndexRegistry =
    Arc<RwLock<HashMap<String, Arc<Mutex<manager::PartitionUpsertManager>>>>>;

/// Create an empty PK index registry.
pub fn new_pk_index_registry() -> PkIndexRegistry {
    Arc::new(RwLock::new(HashMap::new()))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{Field, Schema, TimeUnit};

    use super::*;

    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("tenant_id", DataType::Utf8, false),
            Field::new("canonical_id", DataType::Utf8, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("age", DataType::Int32, true),
            Field::new(
                "updated_at",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
        ]))
    }

    fn full_config() -> UpsertConfig {
        UpsertConfig {
            mode: UpsertMode::Full,
            primary_key_columns: vec!["tenant_id".to_owned(), "canonical_id".to_owned()],
            comparison_column: Some("updated_at".to_owned()),
            max_entries: None,
        }
    }

    #[test]
    fn valid_config_passes() {
        let schema = test_schema();
        full_config().validate(&schema).expect("should pass");
    }

    #[test]
    fn valid_config_without_comparison_column() {
        let schema = test_schema();
        let config = UpsertConfig {
            mode: UpsertMode::Full,
            primary_key_columns: vec!["tenant_id".to_owned()],
            comparison_column: None,
            max_entries: None,
        };
        config.validate(&schema).expect("should pass");
    }

    #[test]
    fn empty_primary_key_columns_rejected() {
        let schema = test_schema();
        let config = UpsertConfig {
            mode: UpsertMode::Full,
            primary_key_columns: vec![],
            comparison_column: None,
            max_entries: None,
        };
        let err = config.validate(&schema).unwrap_err().to_string();
        assert!(
            err.contains("at least one primary key column"),
            "got: {err}"
        );
    }

    #[test]
    fn nonexistent_pk_column_rejected() {
        let schema = test_schema();
        let config = UpsertConfig {
            mode: UpsertMode::Full,
            primary_key_columns: vec!["nonexistent".to_owned()],
            comparison_column: None,
            max_entries: None,
        };
        let err = config.validate(&schema).unwrap_err().to_string();
        assert!(err.contains("'nonexistent' does not exist"), "got: {err}");
    }

    #[test]
    fn nonexistent_comparison_column_rejected() {
        let schema = test_schema();
        let config = UpsertConfig {
            mode: UpsertMode::Full,
            primary_key_columns: vec!["tenant_id".to_owned()],
            comparison_column: Some("no_such_col".to_owned()),
            max_entries: None,
        };
        let err = config.validate(&schema).unwrap_err().to_string();
        assert!(err.contains("'no_such_col' does not exist"), "got: {err}");
    }

    #[test]
    fn non_ordered_comparison_column_rejected() {
        let schema = test_schema();
        let config = UpsertConfig {
            mode: UpsertMode::Full,
            primary_key_columns: vec!["tenant_id".to_owned()],
            comparison_column: Some("name".to_owned()),
            max_entries: None,
        };
        let err = config.validate(&schema).unwrap_err().to_string();
        assert!(err.contains("non-ordered type"), "got: {err}");
    }

    #[test]
    fn numeric_comparison_column_accepted() {
        let schema = test_schema();
        let config = UpsertConfig {
            mode: UpsertMode::Full,
            primary_key_columns: vec!["tenant_id".to_owned()],
            comparison_column: Some("age".to_owned()),
            max_entries: None,
        };
        config.validate(&schema).expect("Int32 should be accepted");
    }

    #[test]
    fn serde_round_trip_full_config() {
        let config = full_config();
        let json = serde_json::to_string(&config).expect("should serialize");
        let restored: UpsertConfig = serde_json::from_str(&json).expect("should deserialize");
        assert_eq!(config, restored);
    }

    #[test]
    fn serde_round_trip_no_comparison_column() {
        let config = UpsertConfig {
            mode: UpsertMode::Full,
            primary_key_columns: vec!["id".to_owned()],
            comparison_column: None,
            max_entries: None,
        };
        let json = serde_json::to_string(&config).expect("should serialize");
        let restored: UpsertConfig = serde_json::from_str(&json).expect("should deserialize");
        assert_eq!(config, restored);

        // comparison_column should be absent from JSON.
        let value: serde_json::Value = serde_json::from_str(&json).expect("should parse");
        assert!(
            !value.as_object().unwrap().contains_key("comparison_column"),
            "comparison_column should be omitted when None"
        );
    }

    #[test]
    fn serde_mode_is_screaming_snake_case() {
        let config = full_config();
        let json = serde_json::to_string(&config).expect("should serialize");
        assert!(json.contains("\"FULL\""), "mode should serialize as FULL");
    }

    #[test]
    fn serde_max_entries_round_trip() {
        let config = UpsertConfig {
            mode: UpsertMode::Full,
            primary_key_columns: vec!["id".to_owned()],
            comparison_column: None,
            max_entries: Some(500_000),
        };
        let json = serde_json::to_string(&config).expect("should serialize");
        let restored: UpsertConfig = serde_json::from_str(&json).expect("should deserialize");
        assert_eq!(config, restored);
        assert_eq!(restored.max_entries, Some(500_000));

        // max_entries should appear in the JSON.
        let value: serde_json::Value = serde_json::from_str(&json).expect("should parse");
        assert!(
            value.as_object().unwrap().contains_key("max_entries"),
            "max_entries should be present when Some"
        );
    }

    #[test]
    fn serde_max_entries_omitted_when_none() {
        let config = UpsertConfig {
            mode: UpsertMode::Full,
            primary_key_columns: vec!["id".to_owned()],
            comparison_column: None,
            max_entries: None,
        };
        let json = serde_json::to_string(&config).expect("should serialize");
        let value: serde_json::Value = serde_json::from_str(&json).expect("should parse");
        assert!(
            !value.as_object().unwrap().contains_key("max_entries"),
            "max_entries should be omitted when None"
        );
    }

    #[test]
    fn serde_max_entries_defaults_when_absent() {
        // Simulate legacy JSON without max_entries field.
        let json = r#"{"mode":"FULL","primary_key_columns":["id"]}"#;
        let config: UpsertConfig = serde_json::from_str(json).expect("should deserialize");
        assert_eq!(
            config.max_entries, None,
            "max_entries should default to None when absent from JSON"
        );
    }

    #[test]
    fn zero_max_entries_rejected() {
        let schema = test_schema();
        let config = UpsertConfig {
            mode: UpsertMode::Full,
            primary_key_columns: vec!["tenant_id".to_owned()],
            comparison_column: None,
            max_entries: Some(0),
        };
        let err = config.validate(&schema).unwrap_err().to_string();
        assert!(
            err.contains("max_entries must be greater than 0"),
            "got: {err}"
        );
    }
}
