use serde::Deserialize;

use crate::catalog::{BloomFilterColumnConfig, FieldDef};
use crate::ingestion::transform::TransformConfig;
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
    pub retention_config: Option<RetentionConfig>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IngestionSource {
    pub topic: String,
    #[serde(default = "default_brokers")]
    pub brokers: String,
    #[serde(default)]
    pub max_rows_per_segment: Option<usize>,
    #[serde(default)]
    pub max_segment_duration_secs: Option<u64>,
    /// Maximum segment size in bytes before triggering a flush.
    /// `None` means byte-size–based flushing is disabled for this table.
    #[serde(default)]
    pub max_segment_bytes: Option<u64>,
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

#[derive(Debug, Deserialize)]
pub struct RetentionConfig {
    pub period: String,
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
