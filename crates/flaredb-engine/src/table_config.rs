use serde::Deserialize;

use crate::catalog::{BloomFilterColumnConfig, FieldDef};
use crate::ingestion::transform::TransformConfig;
use crate::merge::MergeConfig;
use crate::star_tree::StarTreeConfig;
use crate::upsert::UpsertConfig;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TableConfig {
    pub table_name: String,
    pub schema: Vec<FieldDef>,
    #[serde(default)]
    pub ingestion_config: Option<IngestionSource>,
    #[serde(default)]
    pub transform_configs: Option<Vec<TransformConfig>>,
    #[serde(default)]
    pub index_config: Option<IndexConfig>,
    #[serde(default)]
    pub upsert_config: Option<UpsertConfig>,
    #[serde(default)]
    pub merge_config: Option<MergeConfig>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IngestionSource {
    pub topic: String,
    /// Independent consumer membership for this source; absent preserves legacy naming.
    #[serde(default, deserialize_with = "deserialize_group_id")]
    pub group_id: Option<String>,
    #[serde(default = "default_brokers")]
    pub brokers: String,
    #[serde(default)]
    pub max_rows_per_segment: Option<usize>,
    #[serde(default)]
    pub max_segment_duration_secs: Option<u64>,
    /// Maximum segment size in bytes before triggering a flush.
    /// Absent means the documented 128 MiB default.
    #[serde(default)]
    pub max_segment_bytes: Option<u64>,
    /// Per-partition Kafka read-ahead in bytes. Absent follows the node's
    /// `--kafka-read-ahead`; a value is stored as a table setting.
    #[serde(default)]
    pub kafka_read_ahead_bytes: Option<u64>,
}

fn deserialize_group_id<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let group = String::deserialize(deserializer)?;
    if group.trim().is_empty() {
        return Err(serde::de::Error::custom(
            "ingestion groupId must not be empty or whitespace",
        ));
    }
    Ok(Some(group))
}

fn default_brokers() -> String {
    "localhost:9092".to_owned()
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IndexConfig {
    #[serde(default)]
    pub inverted_index_columns: Option<Vec<String>>,
    #[serde(default)]
    pub bloom_filter_columns: Option<Vec<String>>,
    #[serde(default)]
    pub range_index_columns: Option<Vec<String>>,
    #[serde(default)]
    pub star_tree_config: Option<StarTreeConfig>,
    #[serde(default)]
    pub sorted_column: Option<String>,
}

impl IndexConfig {
    pub fn bloom_filter_column_configs(&self) -> Option<Vec<BloomFilterColumnConfig>> {
        self.bloom_filter_columns.as_ref().map(|cols| {
            cols.iter()
                .map(|col| BloomFilterColumnConfig {
                    column: col.clone(),
                    fpp: 0.01,
                    ndv: None,
                })
                .collect()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_group_id_is_optional_explicit_and_nonempty() {
        let omitted: IngestionSource =
            serde_json::from_value(serde_json::json!({"topic":"events"})).unwrap();
        assert_eq!(omitted.group_id, None);
        let explicit: IngestionSource = serde_json::from_value(
            serde_json::json!({"topic":"events","groupId":"isolated-events"}),
        )
        .unwrap();
        assert_eq!(explicit.group_id.as_deref(), Some("isolated-events"));
        for group in [
            serde_json::json!(""),
            serde_json::json!("  "),
            serde_json::Value::Null,
            serde_json::json!(42),
        ] {
            assert!(
                serde_json::from_value::<IngestionSource>(
                    serde_json::json!({"topic":"events","groupId":group})
                )
                .is_err()
            );
        }
    }

    #[test]
    fn source_read_ahead_is_an_optional_byte_setting() {
        let omitted: IngestionSource =
            serde_json::from_value(serde_json::json!({"topic":"events"})).unwrap();
        assert_eq!(omitted.kafka_read_ahead_bytes, None);
        let explicit: IngestionSource = serde_json::from_value(
            serde_json::json!({"topic":"events","kafkaReadAheadBytes":8388608}),
        )
        .unwrap();
        assert_eq!(explicit.kafka_read_ahead_bytes, Some(8_388_608));
    }
}
