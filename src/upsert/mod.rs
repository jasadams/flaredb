pub mod key_store;
pub mod manager;

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

use anyhow::{Result, bail};
use datafusion::arrow::datatypes::SchemaRef;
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

    /// Reserved for choosing the "newer" record by a column value. Not supported
    /// yet: [`UpsertConfig::validate`] refuses a config that sets it, because a
    /// repeated primary key is always resolved by arrival order (last writer
    /// wins).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comparison_column: Option<String>,

    /// Optional cap on the number of entries in the PK index. When the index
    /// exceeds this limit after a flush, entries for the oldest segments are
    /// evicted (LRU-style by segment creation order). When `None`, no cap is
    /// applied (backward compatible — index grows without bound).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_entries: Option<usize>,
}

impl UpsertConfig {
    /// Validate this config against the table's Arrow schema.
    ///
    /// Checks that:
    /// - At least one primary key column is specified
    /// - All primary key columns exist in the schema
    /// - No comparison column is set: the engine resolves a repeated key by
    ///   arrival order only, so a configuration that asks for anything else is
    ///   refused rather than accepted and ignored
    pub fn validate(&self, schema: &SchemaRef) -> Result<()> {
        if self.primary_key_columns.is_empty() {
            bail!("upsert config must specify at least one primary key column");
        }

        if matches!(self.max_entries, Some(0)) {
            bail!("max_entries must be greater than 0 if set");
        }

        for pk_col in &self.primary_key_columns {
            if schema.field_with_name(pk_col).is_err() {
                bail!("primary key column '{pk_col}' does not exist in the table schema");
            }
        }

        if self.comparison_column.is_some() {
            bail!("comparison_column is not supported yet: the record that arrives last wins");
        }

        Ok(())
    }
}

/// Registry mapping table names to their PK index managers, and the key store
/// they live in.
///
/// Shared between the ingestion pipeline (writes) and the query optimizer
/// (reads). Each table has at most one `PartitionUpsertManager` registered
/// (single-partition for now; multi-partition would use a `Vec`).
///
/// The outer `RwLock` protects the map itself (add/remove tables).
/// The inner `Mutex` protects each per-table manager.
#[derive(Debug)]
pub struct PkIndex {
    managers: RwLock<HashMap<String, Arc<Mutex<manager::PartitionUpsertManager>>>>,
    store: Arc<key_store::UpsertKeyStore>,
}

/// The shared handle every writer and reader holds.
pub type PkIndexRegistry = Arc<PkIndex>;

impl PkIndex {
    /// The key store the registered managers live in.
    #[must_use]
    pub const fn store(&self) -> &Arc<key_store::UpsertKeyStore> {
        &self.store
    }

    /// Put a table's registration back as `captured` found it: the manager that
    /// was registered, or nothing. A manager registered since (a refused start's
    /// fresh one) is retired.
    ///
    /// # Errors
    /// A lock is poisoned or a keyspace cannot be deleted.
    pub fn restore(
        &self,
        table_name: &str,
        captured: Option<Arc<Mutex<manager::PartitionUpsertManager>>>,
    ) -> Result<()> {
        match captured {
            None => self.release_table(table_name),
            Some(previous) => {
                let current = self.get(table_name)?;
                if current.as_ref().is_some_and(|c| Arc::ptr_eq(c, &previous)) {
                    return Ok(());
                }
                self.managers
                    .write()
                    .map_err(|e| anyhow::anyhow!("pk registry lock: {e}"))?
                    .insert(table_name.to_owned(), previous);
                if let Some(current) = current {
                    current
                        .lock()
                        .map_err(|e| anyhow::anyhow!("upsert manager poisoned: {e}"))?
                        .retire()?;
                }
                Ok(())
            }
        }
    }

    /// The table's manager, if one is registered.
    ///
    /// # Errors
    /// The registry lock is poisoned.
    pub fn get(
        &self,
        table_name: &str,
    ) -> Result<Option<Arc<Mutex<manager::PartitionUpsertManager>>>> {
        Ok(self
            .managers
            .read()
            .map_err(|e| anyhow::anyhow!("pk registry lock: {e}"))?
            .get(table_name)
            .cloned())
    }

    /// Register a table's manager, retiring (deleting the keyspace of) any
    /// manager it replaces.
    ///
    /// # Errors
    /// The registry lock is poisoned or the replaced manager's keyspace cannot
    /// be deleted.
    pub fn insert(&self, table_name: &str, manager: manager::PartitionUpsertManager) -> Result<()> {
        let replaced = self
            .managers
            .write()
            .map_err(|e| anyhow::anyhow!("pk registry lock: {e}"))?
            .insert(table_name.to_owned(), Arc::new(Mutex::new(manager)));
        if let Some(replaced) = replaced {
            replaced
                .lock()
                .map_err(|e| anyhow::anyhow!("upsert manager poisoned: {e}"))?
                .retire()?;
        }
        Ok(())
    }

    /// Remove a table's manager and delete its keyspace, returning its
    /// memtable memory to the pool. Nothing is registered under the name
    /// afterwards.
    ///
    /// # Errors
    /// A lock is poisoned or the keyspace cannot be deleted.
    pub fn release_table(&self, table_name: &str) -> Result<()> {
        let removed = self
            .managers
            .write()
            .map_err(|e| anyhow::anyhow!("pk registry lock: {e}"))?
            .remove(table_name);
        if let Some(manager) = removed {
            manager
                .lock()
                .map_err(|e| anyhow::anyhow!("upsert manager poisoned: {e}"))?
                .retire()?;
        }
        Ok(())
    }

    /// The table's one shared manager, registered when the table was created or
    /// recovered.
    ///
    /// # Errors
    /// The registry lock is poisoned, or no key index was reserved for the table.
    pub fn shared_manager(
        &self,
        table_name: &str,
    ) -> Result<Arc<Mutex<manager::PartitionUpsertManager>>> {
        self.get(table_name)?.ok_or_else(|| {
            anyhow::anyhow!(
                "upsert table '{table_name}' has no key index: it is reserved when the table is \
                 created or recovered"
            )
        })
    }

    /// Reserve a new upsert table's key index: its keyspace and its memtable
    /// memory. Done when the table is created (and, for a recovered table, at
    /// startup), so a pool that cannot cover it refuses the table up front. A
    /// table that already has one keeps it.
    ///
    /// # Errors
    /// The registry lock is poisoned, or the pool refuses the table's memtable
    /// memory (the message names the numbers).
    pub fn reserve_table(
        &self,
        table_name: &str,
        upsert: &UpsertConfig,
    ) -> Result<Arc<Mutex<manager::PartitionUpsertManager>>> {
        use std::collections::hash_map::Entry;
        let mut managers = self
            .managers
            .write()
            .map_err(|e| anyhow::anyhow!("pk registry lock: {e}"))?;
        match managers.entry(table_name.to_owned()) {
            Entry::Occupied(existing) => Ok(Arc::clone(existing.get())),
            Entry::Vacant(slot) => {
                let created = Arc::new(Mutex::new(manager::PartitionUpsertManager::new(
                    &self.store,
                    upsert.primary_key_columns.clone(),
                )?));
                slot.insert(Arc::clone(&created));
                Ok(created)
            }
        }
    }
}

/// Create an empty PK index registry over `store`.
pub fn new_pk_index_registry(store: &Arc<key_store::UpsertKeyStore>) -> PkIndexRegistry {
    Arc::new(PkIndex {
        managers: RwLock::new(HashMap::new()),
        store: Arc::clone(store),
    })
}

/// A registry over a temporary 64 MiB store with an unlimited pool, for tests
/// and tools that have no data directory. The store's directory is removed when
/// the last handle drops.
///
/// # Errors
/// The temporary store cannot be created.
pub fn new_temporary_pk_index_registry() -> Result<PkIndexRegistry> {
    Ok(new_pk_index_registry(
        &key_store::UpsertKeyStore::open_temporary(key_store::MIN_BUDGET_BYTES)?,
    ))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};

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
            comparison_column: None,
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
    fn comparison_column_is_refused_not_ignored() {
        let schema = test_schema();
        for column in ["updated_at", "age", "name", "no_such_col"] {
            let config = UpsertConfig {
                mode: UpsertMode::Full,
                primary_key_columns: vec!["tenant_id".to_owned()],
                comparison_column: Some(column.to_owned()),
                max_entries: None,
            };
            let err = config.validate(&schema).unwrap_err().to_string();
            assert!(
                err.contains("comparison_column is not supported yet"),
                "got: {err}"
            );
        }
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
