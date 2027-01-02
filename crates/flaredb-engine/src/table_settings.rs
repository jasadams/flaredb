//! A table's configuration and its one encoding as Iceberg table properties.
//!
//! The configuration of a table (its indexes, transforms, ingestion source and
//! upsert rules) lives only in the properties of the table's Iceberg table.
//! [`TableSettings`] is that configuration in memory, and this module is the one
//! place that encodes it to properties and decodes it back. Each setting is one
//! property holding JSON; an absent property means the setting is not configured.

use std::collections::HashMap;

use anyhow::{Context, Result, bail};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::catalog::BloomFilterColumnConfig;
use crate::ingestion::config::{IngestionConfig, MessageFormat};
use crate::ingestion::transform::TransformConfig;
use crate::merge::MergeConfig;
use crate::star_tree::StarTreeConfig;
use crate::upsert::UpsertConfig;

/// Iceberg **table** property carrying the star-tree config.
pub const PROP_STAR_TREE_CONFIG: &str = "flaredb.config.star_tree";
/// Iceberg **table** property carrying the upsert config. A reader tells upsert
/// from append-only by it.
pub const PROP_UPSERT_CONFIG: &str = "flaredb.config.upsert";
/// Iceberg **table** property carrying the inverted-index columns.
pub const PROP_INVERTED_COLUMNS: &str = "flaredb.config.inverted_columns";
/// Iceberg **table** property carrying the per-column bloom filter configs.
pub const PROP_BLOOM_COLUMNS: &str = "flaredb.config.bloom_columns";
/// Iceberg **table** property carrying the range-index columns.
pub const PROP_RANGE_COLUMNS: &str = "flaredb.config.range_columns";
/// Iceberg **table** property carrying the column segments are sorted by.
pub const PROP_SORTED_COLUMN: &str = "flaredb.config.sorted_column";
/// Iceberg **table** property carrying the columns written without a dictionary.
pub const PROP_NO_DICTIONARY_COLUMNS: &str = "flaredb.config.no_dictionary_columns";
/// Iceberg **table** property carrying the transforms that derive columns.
pub const PROP_TRANSFORMS: &str = "flaredb.config.transforms";
/// Iceberg **table** property carrying the ingestion source (brokers, topic,
/// group id, limits, format).
pub const PROP_INGESTION: &str = "flaredb.config.ingestion";

/// Iceberg **table** property carrying the size merged files stop at.
pub const PROP_MERGE_CONFIG: &str = "flaredb.config.merge";

/// Every table setting. `None` is "not configured".
#[derive(Debug, Clone, Default)]
pub struct TableSettings {
    pub star_tree: Option<StarTreeConfig>,
    pub upsert: Option<UpsertConfig>,
    pub inverted_columns: Option<Vec<String>>,
    pub bloom_columns: Option<Vec<BloomFilterColumnConfig>>,
    pub range_columns: Option<Vec<String>>,
    pub sorted_column: Option<String>,
    pub no_dictionary_columns: Option<Vec<String>>,
    pub transforms: Option<Vec<TransformConfig>>,
    pub ingestion: Option<IngestionConfig>,
    /// Absent means the default limits.
    pub merge: Option<MergeConfig>,
}

/// The JSON form of a table's ingestion source in its property. Sizes and
/// durations are stored exactly (bytes, milliseconds).
#[derive(Debug, Clone, Serialize, serde::Deserialize, PartialEq, Eq)]
struct IngestionConfigDef {
    kafka_brokers: String,
    topic: String,
    group_id: String,
    max_rows_per_segment: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_segment_duration_ms: Option<u64>,
    #[serde(default = "default_max_segment_bytes")]
    max_segment_bytes: u64,
    /// The table's per-partition Kafka read-ahead override; absent follows the
    /// node's `--kafka-read-ahead`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    kafka_read_ahead_bytes: Option<u64>,
    /// Set by `.stop`: the settings stay, and startup does not start the table.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    stopped: bool,
    format: String,
}

const fn default_max_segment_bytes() -> u64 {
    crate::ingestion::config::DEFAULT_MAX_SEGMENT_BYTES
}

impl IngestionConfigDef {
    fn from_config(config: &IngestionConfig) -> Result<Self> {
        let format = match config.format {
            MessageFormat::Json => "json".to_owned(),
        };
        Ok(Self {
            kafka_brokers: config.kafka_brokers.clone(),
            topic: config.topic.clone(),
            group_id: config.group_id.clone(),
            max_rows_per_segment: config.max_rows_per_segment,
            max_segment_duration_ms: config
                .max_segment_duration
                .map(|d| u64::try_from(d.as_millis()))
                .transpose()
                .context("segment duration is too long")?,
            max_segment_bytes: config.max_segment_bytes,
            kafka_read_ahead_bytes: config.kafka_read_ahead_bytes,
            stopped: config.stopped,
            format,
        })
    }

    /// `table_name` is the table the property belongs to, not stored in it.
    fn to_config(&self, table_name: &str) -> Result<IngestionConfig> {
        let format = match self.format.as_str() {
            "json" => MessageFormat::Json,
            other => bail!("unsupported ingestion format: '{other}'"),
        };
        let mut config = IngestionConfig::new(
            self.kafka_brokers.clone(),
            self.topic.clone(),
            table_name.to_owned(),
            self.group_id.clone(),
        );
        config.max_rows_per_segment = self.max_rows_per_segment;
        config.max_segment_duration = self
            .max_segment_duration_ms
            .map(std::time::Duration::from_millis);
        config.max_segment_bytes = self.max_segment_bytes;
        config.kafka_read_ahead_bytes = self.kafka_read_ahead_bytes;
        config.stopped = self.stopped;
        config.format = format;
        config
            .validate()
            .with_context(|| format!("invalid ingestion config for table '{table_name}'"))?;
        Ok(config)
    }
}

fn encode<T: Serialize>(
    name: &'static str,
    value: Option<&T>,
) -> Result<(&'static str, Option<String>)> {
    let json = value
        .map(|value| serde_json::to_string(value).with_context(|| format!("encode {name}")))
        .transpose()?;
    Ok((name, json))
}

fn decode<T: DeserializeOwned>(
    table: &str,
    properties: &HashMap<String, String>,
    key: &str,
) -> Result<Option<T>> {
    properties
        .get(key)
        .map(|json| {
            serde_json::from_str(json)
                .with_context(|| format!("decode property {key} of table '{table}'"))
        })
        .transpose()
}

impl TableSettings {
    /// Every setting's property: its JSON when configured, `None` when not.
    ///
    /// # Errors
    /// A value cannot be encoded.
    pub fn encode(&self) -> Result<Vec<(&'static str, Option<String>)>> {
        Ok(vec![
            encode(PROP_STAR_TREE_CONFIG, self.star_tree.as_ref())?,
            encode(PROP_UPSERT_CONFIG, self.upsert.as_ref())?,
            encode(PROP_INVERTED_COLUMNS, self.inverted_columns.as_ref())?,
            encode(PROP_BLOOM_COLUMNS, self.bloom_columns.as_ref())?,
            encode(PROP_RANGE_COLUMNS, self.range_columns.as_ref())?,
            encode(PROP_SORTED_COLUMN, self.sorted_column.as_ref())?,
            encode(
                PROP_NO_DICTIONARY_COLUMNS,
                self.no_dictionary_columns.as_ref(),
            )?,
            encode(PROP_TRANSFORMS, self.transforms.as_ref())?,
            encode(
                PROP_INGESTION,
                self.ingestion
                    .as_ref()
                    .map(IngestionConfigDef::from_config)
                    .transpose()?
                    .as_ref(),
            )?,
            encode(PROP_MERGE_CONFIG, self.merge.as_ref())?,
        ])
    }

    /// The properties of the configured settings only, as a table is created with.
    ///
    /// # Errors
    /// A value cannot be encoded.
    pub fn to_properties(&self) -> Result<HashMap<String, String>> {
        Ok(self
            .encode()?
            .into_iter()
            .filter_map(|(name, json)| json.map(|json| (name.to_owned(), json)))
            .collect())
    }

    /// The settings a table's properties describe.
    ///
    /// # Errors
    /// A property is not valid for its setting.
    pub fn from_properties(table: &str, properties: &HashMap<String, String>) -> Result<Self> {
        Ok(Self {
            star_tree: decode(table, properties, PROP_STAR_TREE_CONFIG)?,
            upsert: decode(table, properties, PROP_UPSERT_CONFIG)?,
            inverted_columns: decode(table, properties, PROP_INVERTED_COLUMNS)?,
            bloom_columns: decode(table, properties, PROP_BLOOM_COLUMNS)?,
            range_columns: decode(table, properties, PROP_RANGE_COLUMNS)?,
            sorted_column: decode(table, properties, PROP_SORTED_COLUMN)?,
            no_dictionary_columns: decode(table, properties, PROP_NO_DICTIONARY_COLUMNS)?,
            transforms: decode(table, properties, PROP_TRANSFORMS)?,
            ingestion: decode::<IngestionConfigDef>(table, properties, PROP_INGESTION)?
                .map(|def| def.to_config(table))
                .transpose()?,
            merge: decode(table, properties, PROP_MERGE_CONFIG)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn full() -> TableSettings {
        let mut ingestion = IngestionConfig::new(
            "broker:9092".to_owned(),
            "events".to_owned(),
            "t".to_owned(),
            "group".to_owned(),
        );
        ingestion.max_rows_per_segment = 1234;
        ingestion.max_segment_duration = Some(std::time::Duration::from_millis(15_500));
        ingestion.max_segment_bytes = 1_500_000;
        ingestion.kafka_read_ahead_bytes = Some(8 * 1024 * 1024);
        TableSettings {
            star_tree: Some(
                serde_json::from_value(serde_json::json!({
                    "dimensions_split_order": ["city"],
                    "metric_aggregations": [{"column": "*", "functions": ["COUNT"]}]
                }))
                .unwrap(),
            ),
            upsert: None,
            inverted_columns: Some(vec!["city".to_owned()]),
            bloom_columns: Some(vec![BloomFilterColumnConfig {
                column: "city".to_owned(),
                fpp: 0.05,
                ndv: Some(10),
            }]),
            range_columns: Some(vec!["pop".to_owned()]),
            sorted_column: Some("pop".to_owned()),
            no_dictionary_columns: Some(vec!["city".to_owned()]),
            transforms: None,
            ingestion: Some(ingestion),
            merge: Some(MergeConfig {
                max_file_rows: std::num::NonZeroU64::new(1_000),
                max_file_bytes: std::num::NonZeroU64::new(2_000),
            }),
        }
    }

    fn decoded_merge(properties: &HashMap<String, String>) -> Option<MergeConfig> {
        TableSettings::from_properties("t", properties)
            .unwrap()
            .merge
    }

    #[test]
    fn absent_properties_mean_not_configured() {
        let settings = TableSettings::from_properties("t", &HashMap::new()).unwrap();
        assert!(settings.to_properties().unwrap().is_empty());
        assert!(settings.encode().unwrap().iter().all(|(_, v)| v.is_none()));
    }

    #[test]
    fn every_setting_round_trips_through_its_property() {
        let settings = full();
        let properties = settings.to_properties().unwrap();
        assert_eq!(properties.len(), 8, "one property per configured setting");
        assert_eq!(decoded_merge(&properties), settings.merge);
        let decoded = TableSettings::from_properties("t", &properties).unwrap();
        assert_eq!(decoded.to_properties().unwrap(), properties);
        assert_eq!(decoded.inverted_columns, settings.inverted_columns);
        assert_eq!(decoded.bloom_columns, settings.bloom_columns);
        assert_eq!(decoded.range_columns, settings.range_columns);
        assert_eq!(decoded.sorted_column, settings.sorted_column);
        assert_eq!(
            decoded.no_dictionary_columns,
            settings.no_dictionary_columns
        );
        let ingestion = decoded.ingestion.unwrap();
        assert_eq!(ingestion.table_name, "t");
        assert_eq!(ingestion.group_id, "group");
        assert_eq!(ingestion.max_rows_per_segment, 1234);
        assert_eq!(
            ingestion.max_segment_duration,
            Some(std::time::Duration::from_millis(15_500))
        );
        assert_eq!(ingestion.max_segment_bytes, 1_500_000);
        assert_eq!(ingestion.kafka_read_ahead_bytes, Some(8 * 1024 * 1024));
    }

    #[test]
    fn a_stopped_table_keeps_every_setting_and_the_marker_through_its_property() {
        let mut settings = full();
        settings.ingestion.as_mut().unwrap().stopped = true;
        let properties = settings.to_properties().unwrap();
        let decoded = TableSettings::from_properties("t", &properties).unwrap();
        let ingestion = decoded.ingestion.unwrap();
        assert!(ingestion.stopped);
        assert_eq!(ingestion.kafka_brokers, "broker:9092");
        assert_eq!(ingestion.group_id, "group");
        assert_eq!(ingestion.max_segment_bytes, 1_500_000);
        assert_eq!(ingestion.kafka_read_ahead_bytes, Some(8 * 1024 * 1024));
        // A running table's property carries no marker.
        let running = full().to_properties().unwrap();
        assert!(!running[PROP_INGESTION].contains("stopped"));
    }

    #[test]
    fn an_invalid_property_names_the_property_and_table() {
        let properties = HashMap::from([(PROP_INVERTED_COLUMNS.to_owned(), "not json".to_owned())]);
        let error = TableSettings::from_properties("t", &properties).unwrap_err();
        let message = format!("{error:#}");
        assert!(message.contains(PROP_INVERTED_COLUMNS) && message.contains("'t'"));
    }
}
