use std::collections::{HashMap, HashSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::ingestion::config::{IngestionConfig, MessageFormat};
use crate::ingestion::transform::{TransformConfig, compute_full_schema};
use crate::star_tree::StarTreeConfig;
use crate::upsert::UpsertConfig;

// ---------------------------------------------------------------------------
// Bloom filter configuration
// ---------------------------------------------------------------------------

/// Per-column bloom filter configuration for Parquet-native SBBF indexes.
///
/// `DataFusion` reads bloom filters by default (`bloom_filter_on_read: true`).
/// This config controls the WRITE side: which columns get bloom filters and
/// with what parameters.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BloomFilterColumnConfig {
    /// Column name to build a bloom filter on.
    pub column: String,
    /// False positive probability (default 0.01 = 1%).
    #[serde(default = "default_fpp", skip_serializing_if = "is_default_fpp")]
    pub fpp: f64,
    /// Expected number of distinct values (optional sizing hint).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ndv: Option<u64>,
}

const fn default_fpp() -> f64 {
    0.01
}

/// Serde's `skip_serializing_if` requires `fn(&T) -> bool`, so the reference
/// parameter cannot be avoided here.
#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_default_fpp(fpp: &f64) -> bool {
    (*fpp - 0.01).abs() < f64::EPSILON
}

// ---------------------------------------------------------------------------
// Config hash helpers
// ---------------------------------------------------------------------------

/// Compute a deterministic SHA-256 hash of an inverted index column list.
///
/// Sorts the column names to produce a stable hash regardless of the order
/// the user specified them. Returns the full 64-char hex digest.
pub fn compute_inverted_index_hash(columns: &[String]) -> String {
    let mut sorted: Vec<&str> = columns.iter().map(String::as_str).collect();
    sorted.sort_unstable();
    let canonical = sorted.join(",");
    sha256_hex(canonical.as_bytes())
}

/// Compute a deterministic SHA-256 hash of bloom filter column configs.
///
/// Sorts configs by column name, then serializes each to a stable string
/// representation. Returns the full 64-char hex digest.
pub fn compute_bloom_filter_hash(configs: &[BloomFilterColumnConfig]) -> String {
    let mut sorted: Vec<&BloomFilterColumnConfig> = configs.iter().collect();
    sorted.sort_by(|a, b| a.column.cmp(&b.column));

    // Build a canonical string: "col=fpp=ndv;col=fpp=ndv;..."
    let canonical = sorted
        .iter()
        .map(|c| {
            c.ndv.map_or_else(
                || format!("{}={:.10}", c.column, c.fpp),
                |ndv| format!("{}={:.10}={ndv}", c.column, c.fpp),
            )
        })
        .collect::<Vec<_>>()
        .join(";");

    sha256_hex(canonical.as_bytes())
}

/// Compute a deterministic SHA-256 hash of a range index column list.
///
/// Sorts the column names to produce a stable hash regardless of the order
/// the user specified them. Returns the full 64-char hex digest.
pub fn compute_range_index_hash(columns: &[String]) -> String {
    let mut sorted: Vec<&str> = columns.iter().map(String::as_str).collect();
    sorted.sort_unstable();
    let canonical = sorted.join(",");
    sha256_hex(canonical.as_bytes())
}

/// Hex-encode a SHA-256 digest of the given bytes.
fn sha256_hex(data: &[u8]) -> String {
    let digest = Sha256::digest(data);
    digest.iter().fold(String::with_capacity(64), |mut acc, b| {
        use std::fmt::Write;
        write!(acc, "{b:02x}").expect("writing to String is infallible");
        acc
    })
}

// ---------------------------------------------------------------------------
// Serde-friendly intermediate types for ingestion config
// ---------------------------------------------------------------------------

/// Serializable representation of an ingestion config for catalog persistence.
///
/// Stores only the fields needed to reconstruct an [`IngestionConfig`] on
/// restart. The `format` field is stored as a string (e.g. `"json"`) rather
/// than using the in-memory [`MessageFormat`] enum directly.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct IngestionConfigDef {
    kafka_brokers: String,
    topic: String,
    group_id: String,
    max_rows_per_segment: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_segment_duration_secs: Option<u64>,
    /// Maximum segment size in megabytes. Converted to/from bytes in the
    /// runtime [`IngestionConfig`]. Uses `#[serde(default)]` for backward
    /// compatibility with catalog files created before this field existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_segment_bytes_mb: Option<u64>,
    format: String,
}

impl IngestionConfigDef {
    /// Convert from an in-memory [`IngestionConfig`] to the serializable form.
    fn from_config(config: &IngestionConfig) -> Self {
        let format = match config.format {
            MessageFormat::Json => "json".to_owned(),
        };
        Self {
            kafka_brokers: config.kafka_brokers.clone(),
            topic: config.topic.clone(),
            group_id: config.group_id.clone(),
            max_rows_per_segment: config.max_rows_per_segment,
            max_segment_duration_secs: config.max_segment_duration.map(|d| d.as_secs()),
            max_segment_bytes_mb: config.max_segment_bytes.map(|b| b / (1024 * 1024)),
            format,
        }
    }

    /// Convert back to an in-memory [`IngestionConfig`].
    ///
    /// `table_name` is passed separately because it is the map key in the
    /// catalog, not stored redundantly inside this struct.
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
            .max_segment_duration_secs
            .map(std::time::Duration::from_secs);
        config.max_segment_bytes = self.max_segment_bytes_mb.map(|mb| mb * 1024 * 1024);
        config.format = format;
        config
            .validate()
            .with_context(|| format!("invalid ingestion config for table '{table_name}'"))?;
        Ok(config)
    }
}

// ---------------------------------------------------------------------------
// Serde-friendly intermediate types for Arrow schema
// ---------------------------------------------------------------------------

/// Serializable representation of a single Arrow field.
///
/// Arrow's `Field` / `DataType` don't implement serde traits, so we use this
/// intermediate struct for JSON persistence. `data_type` is stored as a custom
/// string representation that handles both simple types (via `DataType::Display`)
/// and compound types like `List(name:inner_type:nullable)`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FieldDef {
    pub name: String,
    #[serde(alias = "type")]
    pub data_type: String,
    pub nullable: bool,
}

/// Convert an Arrow `DataType` to a string representation that round-trips.
///
/// Simple types use Arrow's `Display` (e.g. `"Int64"`, `"Utf8"`).
/// `List` types use a custom format: `List(field_name:inner_type:nullable)`
/// since Arrow's `Display` for List produces a debug-like format that cannot
/// be parsed back via `FromStr`.
fn data_type_to_string(dt: &DataType) -> String {
    match dt {
        DataType::List(field) => format!(
            "List({}:{}:{})",
            field.name(),
            data_type_to_string(field.data_type()),
            field.is_nullable()
        ),
        _ => dt.to_string(),
    }
}

/// Parse a data type string back into an Arrow `DataType`.
///
/// Handles the custom `List(name:inner_type:nullable)` format as well as
/// standard Arrow type names via `DataType::FromStr`.
pub fn data_type_from_string(s: &str) -> Result<DataType> {
    if let Some(inner) = s
        .strip_prefix("List(")
        .and_then(|rest| rest.strip_suffix(')'))
    {
        let parts: Vec<&str> = inner.splitn(3, ':').collect();
        if parts.len() == 3 {
            let name = parts[0];
            let inner_dt = data_type_from_string(parts[1])?;
            let nullable = parts[2]
                .parse::<bool>()
                .map_err(|e| anyhow::anyhow!("failed to parse nullable flag '{s}': {e}"))?;
            return Ok(DataType::List(Arc::new(Field::new(
                name, inner_dt, nullable,
            ))));
        }
        bail!("malformed List type string: '{s}' — expected List(name:type:nullable)");
    }
    s.parse()
        .map_err(|e| anyhow::anyhow!("failed to parse data type '{s}': {e}"))
}

impl FieldDef {
    fn from_arrow_field(field: &Field) -> Self {
        Self {
            name: field.name().clone(),
            data_type: data_type_to_string(field.data_type()),
            nullable: field.is_nullable(),
        }
    }

    pub fn to_arrow_field(&self) -> Result<Field> {
        let dt = data_type_from_string(&self.data_type)?;
        Ok(Field::new(&self.name, dt, self.nullable))
    }
}

/// Serializable representation of an Arrow schema (ordered list of fields).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct SchemaDef {
    fields: Vec<FieldDef>,
}

impl SchemaDef {
    fn from_arrow_schema(schema: &Schema) -> Self {
        Self {
            fields: schema
                .fields()
                .iter()
                .map(|f| FieldDef::from_arrow_field(f))
                .collect(),
        }
    }

    fn to_arrow_schema(&self) -> Result<SchemaRef> {
        let fields: Vec<Field> = self
            .fields
            .iter()
            .map(FieldDef::to_arrow_field)
            .collect::<Result<_>>()?;
        Ok(Arc::new(Schema::new(fields)))
    }
}

// ---------------------------------------------------------------------------
// Serde-friendly table metadata (what gets persisted in catalog.json)
// ---------------------------------------------------------------------------

/// Serializable representation of table metadata for JSON persistence.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct TableMetadataDef {
    schema: SchemaDef,
    segments: Vec<SegmentMetadata>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    committed_validity: HashMap<String, CommittedValidityReference>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    committed_offsets: HashMap<i32, i64>,
    #[serde(default = "local_authority_default")]
    local_validity_authority: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    native_validity_migration: Option<NativeValidityMigration>,
    /// Optional star-tree index config. Uses `#[serde(default)]` so that
    /// existing catalog files without this field deserialize as `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    star_tree_config: Option<StarTreeConfig>,
    /// Optional ingestion config, persisted so that ingestion can auto-resume
    /// on startup. Uses `#[serde(default)]` for backward compatibility with
    /// catalog files created before this field existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ingestion_config: Option<IngestionConfigDef>,
    /// Optional ingestion transform configs that derive new columns from
    /// existing columns during ingestion. Uses `#[serde(default)]` for
    /// backward compatibility with catalog files created before this field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    transform_configs: Option<Vec<TransformConfig>>,
    /// Optional data retention period in seconds. Segments older than this
    /// are automatically deleted by the background retention task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retention_period_secs: Option<u64>,
    /// Optional list of columns on which to build inverted (bitmap) indexes
    /// for fast equality filtering during Parquet scans.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    inverted_index_columns: Option<Vec<String>>,
    /// Optional per-column bloom filter configs for Parquet-native SBBF indexes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    bloom_filter_columns: Option<Vec<BloomFilterColumnConfig>>,
    /// Optional upsert config for primary-key deduplication.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    upsert_config: Option<UpsertConfig>,
    /// Optional column name to sort by when flushing to Parquet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sorted_column: Option<String>,
    /// Optional list of columns that should NOT use dictionary encoding.
    /// These columns get delta-based encodings instead, which is better for
    /// high-cardinality strings (e.g., UUIDs, URLs) and already-sorted
    /// integer columns where dictionary overhead exceeds the benefit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    no_dictionary_columns: Option<Vec<String>>,
    /// Optional list of columns on which to build range (bit-sliced) indexes
    /// for fast range filtering during Parquet scans.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    range_index_columns: Option<Vec<String>>,
}

// ---------------------------------------------------------------------------
// Public types
// ---------------------------------------------------------------------------

/// Metadata for a single immutable segment within a table.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SegmentMetadata {
    /// Segment identifier. Deterministic IDs use the format
    /// `{table_name}__p{partition}__o{latest_offset}` (from the ingestion
    /// pipeline). Legacy segments may still carry ULID-based IDs.
    pub id: String,
    /// Number of rows in this segment's Parquet file.
    pub row_count: usize,
    /// Size of the Parquet file in bytes.
    pub size_bytes: u64,
    /// When this segment was created.
    pub created_at: DateTime<Utc>,
    /// Hash of the star-tree index config used to build this segment's index.
    /// Used to detect when the config has changed and re-indexing is needed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_config_hash: Option<String>,
    /// Size of the star-tree index file for this segment, in bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_size_bytes: Option<u64>,
    /// When the star-tree index was last built for this segment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub indexed_at: Option<DateTime<Utc>>,
    /// Number of rows invalidated by upsert operations. Used by the
    /// background compaction task to decide which segments need rewriting.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invalid_row_count: Option<usize>,
    /// Hash of the inverted index column config used to build this segment's
    /// inverted index. Used to detect config changes that require a rebuild.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inverted_index_hash: Option<String>,
    /// Hash of the bloom filter column config used to write this segment's
    /// Parquet with bloom filters. Used to detect config changes that require
    /// a Parquet rewrite.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bloom_filter_hash: Option<String>,
    /// Hash of the range index column config used to build this segment's
    /// range index. Used to detect config changes that require a rebuild.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub range_index_hash: Option<String>,
    /// Object-store URL for the Parquet file (e.g. `s3://bucket/tables/…`).
    ///
    /// `None` means the file lives at the canonical local path
    /// `{data_dir}/tables/{table}/{segment_id}/data.parquet` (backward
    /// compatible with all existing segments).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parquet_location: Option<String>,
}

/// A startup migration checkpoint, distinct from mutable/compatibility masks.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NativeValidityMigration {
    pub protocol: u32,
    pub selected_segments: u64,
}

/// Metadata for a table: its Arrow schema plus the list of segments.
#[derive(Debug, Clone)]
pub struct TableMetadata {
    schema: SchemaRef,
    segments: Vec<SegmentMetadata>,
    segment_positions: HashMap<String, usize>,
    committed_validity: HashMap<String, CommittedValidityReference>,
    committed_offsets: HashMap<i32, i64>,
    local_validity_authority: bool,
    native_validity_migration: Option<NativeValidityMigration>,
    // After reference map: cloned catalogs keep the same lifetime charge.
    migration_memory: Option<Arc<crate::local_validity::StartupValidityMemory>>,
    pub star_tree_config: Option<StarTreeConfig>,
    ingestion_config: Option<IngestionConfig>,
    transform_configs: Option<Vec<TransformConfig>>,
    retention_period: Option<chrono::Duration>,
    inverted_index_columns: Option<Vec<String>>,
    bloom_filter_columns: Option<Vec<BloomFilterColumnConfig>>,
    upsert_config: Option<UpsertConfig>,
    sorted_column: Option<String>,
    no_dictionary_columns: Option<Vec<String>>,
    range_index_columns: Option<Vec<String>>,
}

impl TableMetadata {
    pub const fn native_validity_migration(&self) -> Option<&NativeValidityMigration> {
        self.native_validity_migration.as_ref()
    }

    pub const fn local_validity_authority(&self) -> bool {
        self.local_validity_authority
    }
    pub const fn committed_validity(&self) -> &HashMap<String, CommittedValidityReference> {
        &self.committed_validity
    }
    pub const fn committed_offsets(&self) -> &HashMap<i32, i64> {
        &self.committed_offsets
    }
    fn reindex_segments(&mut self) {
        self.segment_positions = self
            .segments
            .iter()
            .enumerate()
            .map(|(position, segment)| (segment.id.clone(), position))
            .collect();
    }

    /// Direct lookup of one immutable segment; independent of table history.
    pub fn segment(&self, id: &str) -> Option<&SegmentMetadata> {
        self.segment_positions
            .get(id)
            .and_then(|position| self.segments.get(*position))
    }

    fn segment_mut(&mut self, id: &str) -> Option<&mut SegmentMetadata> {
        let position = *self.segment_positions.get(id)?;
        self.segments.get_mut(position)
    }

    /// The full runtime schema for this table, including any derived columns
    /// from transform configs.
    pub const fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// The base schema (without derived transform columns).
    ///
    /// This is the schema that matches the raw ingestion data — use it for
    /// deserializing messages from Kafka. The full schema (with derived
    /// columns) is available via [`schema()`].
    pub fn base_schema(&self) -> SchemaRef {
        self.transform_configs.as_ref().map_or_else(
            || Arc::clone(&self.schema),
            |configs| {
                let derived_names: HashSet<&str> = configs
                    .iter()
                    .map(|tc| tc.derived_column.as_str())
                    .collect();
                let base_fields: Vec<Arc<Field>> = self
                    .schema
                    .fields()
                    .iter()
                    .filter(|f| !derived_names.contains(f.name().as_str()))
                    .cloned()
                    .collect();
                Arc::new(Schema::new(base_fields))
            },
        )
    }

    /// The segments belonging to this table.
    pub fn segments(&self) -> &[SegmentMetadata] {
        &self.segments
    }

    /// The star-tree index configuration, if any.
    pub const fn star_tree_config(&self) -> Option<&StarTreeConfig> {
        self.star_tree_config.as_ref()
    }

    /// The saved ingestion config, if any.
    pub const fn ingestion_config(&self) -> Option<&IngestionConfig> {
        self.ingestion_config.as_ref()
    }

    /// The transform configs, if any.
    pub fn transform_configs(&self) -> Option<&[TransformConfig]> {
        self.transform_configs.as_deref()
    }

    /// The data retention period, if any.
    pub const fn retention_period(&self) -> Option<&chrono::Duration> {
        self.retention_period.as_ref()
    }

    /// The columns configured for inverted (bitmap) indexes, if any.
    pub fn inverted_index_columns(&self) -> Option<&[String]> {
        self.inverted_index_columns.as_deref()
    }

    /// The columns configured for range (bit-sliced) indexes, if any.
    pub fn range_index_columns(&self) -> Option<&[String]> {
        self.range_index_columns.as_deref()
    }

    /// The per-column bloom filter configs, if any.
    pub fn bloom_filter_columns(&self) -> Option<&[BloomFilterColumnConfig]> {
        self.bloom_filter_columns.as_deref()
    }

    /// The bloom filter column names as a plain `Vec<String>`.
    pub fn bloom_filter_column_names(&self) -> Vec<String> {
        self.bloom_filter_columns
            .as_deref()
            .map_or_else(Vec::new, |configs| {
                configs.iter().map(|c| c.column.clone()).collect()
            })
    }

    /// The upsert (primary-key deduplication) config, if any.
    pub const fn upsert_config(&self) -> Option<&UpsertConfig> {
        self.upsert_config.as_ref()
    }

    /// The column to sort by when flushing to Parquet, if any.
    pub fn sorted_column(&self) -> Option<&str> {
        self.sorted_column.as_deref()
    }

    /// Columns that should not use dictionary encoding, if any.
    pub fn no_dictionary_columns(&self) -> Option<&[String]> {
        self.no_dictionary_columns.as_deref()
    }
}

const fn local_authority_default() -> bool {
    true
}

/// On-disk catalog format: version marker plus tables map.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct CatalogFile {
    version: u32,
    #[serde(default)]
    checkpoint_generation: String,
    #[serde(default)]
    descriptor_sequence: u64,
    tables: HashMap<String, TableMetadataDef>,
}

#[derive(Debug, Serialize, Deserialize)]
struct SegmentDescriptor {
    checkpoint_generation: String,
    #[serde(default)]
    sequence: u64,
    #[serde(default)]
    data_identity: Option<String>,
    #[serde(default)]
    changed_validity: HashMap<String, CommittedValidityReference>,
    #[serde(default)]
    offset: Option<(i32, i64)>,
    #[serde(default)]
    local_validity_authority: Option<bool>,
    segment: SegmentMetadata,
}

/// Immutable local validity version, bound to exact data-file row positions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommittedValidityReference {
    pub data_identity: String,
    pub bitmap_relative_path: String,
    pub generation: u64,
    #[serde(default)]
    pub shared: Option<CommittedSharedValidityReference>,
}

/// Durable immutable shared version required by a local/M2 descriptor.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommittedSharedValidityReference {
    pub store_identity: String,
    pub bitmap_key: String,
    pub data_identity: String,
    pub generation: u64,
}

#[derive(Debug)]
struct PendingDescriptor {
    table: String,
    descriptor: SegmentDescriptor,
}

/// Compute the base schema for a table by stripping any derived columns
/// produced by the table's current transform configs.
///
/// If the table has no transforms, the schema is returned as-is.
fn base_schema_for(table: &TableMetadata) -> Schema {
    table.transform_configs.as_ref().map_or_else(
        || table.schema.as_ref().clone(),
        |configs| {
            let derived_names: HashSet<&str> = configs
                .iter()
                .map(|tc| tc.derived_column.as_str())
                .collect();
            let base_fields: Vec<Arc<Field>> = table
                .schema
                .fields()
                .iter()
                .filter(|f| !derived_names.contains(f.name().as_str()))
                .cloned()
                .collect();
            Schema::new(base_fields)
        },
    )
}

#[derive(Serialize)]
struct TableCheckpoint<'a> {
    schema: SchemaDef,
    segments: &'a [SegmentMetadata],
    #[serde(skip_serializing_if = "CheckpointReferences::is_empty")]
    committed_validity: CheckpointReferences<'a>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    committed_offsets: &'a HashMap<i32, i64>,
    #[serde(default = "local_authority_default")]
    local_validity_authority: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    native_validity_migration: &'a Option<NativeValidityMigration>,
    /// Optional star-tree index config. Uses `#[serde(default)]` so that
    /// existing catalog files without this field deserialize as `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    star_tree_config: &'a Option<StarTreeConfig>,
    /// Optional ingestion config, persisted so that ingestion can auto-resume
    /// on startup. Uses `#[serde(default)]` for backward compatibility with
    /// catalog files created before this field existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ingestion_config: Option<IngestionConfigDef>,
    /// Optional ingestion transform configs that derive new columns from
    /// existing columns during ingestion. Uses `#[serde(default)]` for
    /// backward compatibility with catalog files created before this field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    transform_configs: &'a Option<Vec<TransformConfig>>,
    /// Optional data retention period in seconds. Segments older than this
    /// are automatically deleted by the background retention task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retention_period_secs: Option<u64>,
    /// Optional list of columns on which to build inverted (bitmap) indexes
    /// for fast equality filtering during Parquet scans.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    inverted_index_columns: &'a Option<Vec<String>>,
    /// Optional per-column bloom filter configs for Parquet-native SBBF indexes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    bloom_filter_columns: &'a Option<Vec<BloomFilterColumnConfig>>,
    /// Optional upsert config for primary-key deduplication.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    upsert_config: &'a Option<UpsertConfig>,
    /// Optional column name to sort by when flushing to Parquet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sorted_column: &'a Option<String>,
    /// Optional list of columns that should NOT use dictionary encoding.
    /// These columns get delta-based encodings instead, which is better for
    /// high-cardinality strings (e.g., UUIDs, URLs) and already-sorted
    /// integer columns where dictionary overhead exceeds the benefit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    no_dictionary_columns: &'a Option<Vec<String>>,
    /// Optional list of columns on which to build range (bit-sliced) indexes
    /// for fast range filtering during Parquet scans.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    range_index_columns: &'a Option<Vec<String>>,
}

struct CheckpointReferences<'a> {
    root: &'a Path,
    table: &'a str,
    metadata: &'a TableMetadata,
    selected: usize,
}
impl<'a> CheckpointReferences<'a> {
    fn new(root: &'a Path, table: &'a str, metadata: &'a TableMetadata) -> Result<Self> {
        let mut selected = 0;
        for (id, reference) in &metadata.committed_validity {
            if crate::local_validity::checkpoint_reference_matches(
                root, table, metadata, id, reference,
            )? {
                selected += 1;
            }
        }
        Ok(Self {
            root,
            table,
            metadata,
            selected,
        })
    }
    const fn is_empty(&self) -> bool {
        self.selected == 0
    }
}
impl Serialize for CheckpointReferences<'_> {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::{Error as _, SerializeMap as _};
        let mut map = serializer.serialize_map(Some(self.selected))?;
        for (id, reference) in &self.metadata.committed_validity {
            if crate::local_validity::checkpoint_reference_matches(
                self.root,
                self.table,
                self.metadata,
                id,
                reference,
            )
            .map_err(S::Error::custom)?
            {
                map.serialize_entry(id, reference)?;
            }
        }
        map.end()
    }
}

struct CheckpointTables<'a>(&'a Catalog);
impl Serialize for CheckpointTables<'_> {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::{Error as _, SerializeMap as _};
        let mut tables = serializer.serialize_map(Some(self.0.tables.len()))?;
        for (name, metadata) in &self.0.tables {
            let checkpoint = TableCheckpoint::new(self.0.data_dir(), name, metadata)
                .map_err(S::Error::custom)?;
            tables.serialize_entry(name, &checkpoint)?;
        }
        tables.end()
    }
}

#[derive(Serialize)]
struct CatalogCheckpoint<'a> {
    version: u32,
    checkpoint_generation: &'a str,
    descriptor_sequence: u64,
    tables: CheckpointTables<'a>,
}

impl<'a> TableCheckpoint<'a> {
    fn new(root: &'a Path, name: &'a str, meta: &'a TableMetadata) -> Result<Self> {
        let schema_to_save = base_schema_for(meta);
        let retention_period_secs = meta
            .retention_period
            .map(|duration| {
                u64::try_from(duration.num_seconds()).with_context(|| {
                    format!(
                        "retention_period for table '{name}' has negative seconds ({})",
                        duration.num_seconds()
                    )
                })
            })
            .transpose()?;
        Ok(Self {
            schema: SchemaDef::from_arrow_schema(&schema_to_save),
            segments: &meta.segments,
            committed_validity: CheckpointReferences::new(root, name, meta)?,
            committed_offsets: &meta.committed_offsets,
            local_validity_authority: meta.local_validity_authority,
            native_validity_migration: &meta.native_validity_migration,
            star_tree_config: &meta.star_tree_config,
            ingestion_config: meta
                .ingestion_config
                .as_ref()
                .map(IngestionConfigDef::from_config),
            transform_configs: &meta.transform_configs,
            retention_period_secs,
            inverted_index_columns: &meta.inverted_index_columns,
            bloom_filter_columns: &meta.bloom_filter_columns,
            upsert_config: &meta.upsert_config,
            sorted_column: &meta.sorted_column,
            no_dictionary_columns: &meta.no_dictionary_columns,
            range_index_columns: &meta.range_index_columns,
        })
    }
}

/// In-memory catalog that tracks all tables and their segments.
///
/// Persisted as `catalog.json` in the data directory. All mutations must be
/// followed by a `save()` call to persist changes.
#[derive(Debug)]
pub struct Catalog {
    tables: HashMap<String, TableMetadata>,
    data_dir: PathBuf,
    checkpoint_generation: Mutex<CheckpointGeneration>,
    descriptor_sequence: u64,
    pending_descriptor: Option<PendingDescriptor>,
    compaction_repair_required: bool,
    #[cfg(test)]
    fail_checkpoint_syncs: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    fail_descriptor_syncs: std::sync::atomic::AtomicUsize,
}

#[derive(Default)]
struct DescriptorPublication {
    data_identity: Option<String>,
    changed_validity: HashMap<String, CommittedValidityReference>,
    offset: Option<(i32, i64)>,
    authority: Option<bool>,
}

#[derive(Debug, Default)]
struct CheckpointGeneration {
    generation: String,
    pending_durability: bool,
}

#[derive(Debug)]
struct CheckpointRenamed;

impl std::fmt::Display for CheckpointRenamed {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("catalog checkpoint renamed but directory durability failed")
    }
}

impl std::error::Error for CheckpointRenamed {}

fn persisted_retention_period(secs: Option<u64>, name: &str) -> Result<Option<chrono::Duration>> {
    secs.map(|secs| {
        let seconds = i64::try_from(secs).with_context(|| {
            format!("retention_period_secs {secs} overflows i64 for table '{name}'")
        })?;
        chrono::Duration::try_seconds(seconds).with_context(|| {
            format!("retention_period_secs {secs} overflows chrono::Duration for table '{name}'")
        })
    })
    .transpose()
}

impl Catalog {
    #[cfg(test)]
    pub(crate) fn fail_next_descriptor_sync(&self) {
        self.fail_descriptor_syncs
            .store(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// Load the catalog from `{data_dir}/catalog.json`.
    ///
    /// If the file does not exist, returns an empty catalog.
    /// If the file exists but is malformed, returns an error.
    pub fn load(data_dir: &Path) -> Result<Self> {
        let catalog_path = data_dir.join("catalog.json");

        if !catalog_path.exists() {
            return Ok(Self {
                tables: HashMap::new(),
                data_dir: data_dir.to_path_buf(),
                checkpoint_generation: Mutex::new(CheckpointGeneration::default()),
                descriptor_sequence: 0,
                pending_descriptor: None,
                compaction_repair_required: false,
                #[cfg(test)]
                fail_checkpoint_syncs: std::sync::atomic::AtomicUsize::new(0),
                #[cfg(test)]
                fail_descriptor_syncs: std::sync::atomic::AtomicUsize::new(0),
            });
        }

        let file = std::fs::File::open(&catalog_path)
            .with_context(|| format!("failed to open catalog file: {}", catalog_path.display()))?;
        let catalog_file: CatalogFile = serde_json::from_reader(std::io::BufReader::new(file))
            .with_context(|| format!("failed to parse catalog file: {}", catalog_path.display()))?;

        let mut tables = HashMap::with_capacity(catalog_file.tables.len());
        for (name, def) in catalog_file.tables {
            let schema = def
                .schema
                .to_arrow_schema()
                .with_context(|| format!("failed to deserialize schema for table '{name}'"))?;
            let ingestion_config = def
                .ingestion_config
                .as_ref()
                .map(|ic| ic.to_config(&name))
                .transpose()
                .with_context(|| {
                    format!("failed to deserialize ingestion config for table '{name}'")
                })?;
            // If the table has transform configs, compute the full runtime
            // schema (base + derived columns).  The on-disk schema always
            // stores only the base schema.
            let runtime_schema = if let Some(ref configs) = def.transform_configs {
                Arc::new(compute_full_schema(&schema, configs))
            } else {
                schema
            };

            let retention_period = persisted_retention_period(def.retention_period_secs, &name)?;

            tables.insert(
                name,
                TableMetadata {
                    schema: runtime_schema,
                    segments: def.segments,
                    segment_positions: HashMap::new(),
                    committed_validity: def.committed_validity,
                    committed_offsets: def.committed_offsets,
                    local_validity_authority: def.local_validity_authority,
                    native_validity_migration: def.native_validity_migration,
                    migration_memory: None,
                    star_tree_config: def.star_tree_config,
                    ingestion_config,
                    transform_configs: def.transform_configs,
                    retention_period,
                    inverted_index_columns: def.inverted_index_columns,
                    bloom_filter_columns: def.bloom_filter_columns,
                    upsert_config: def.upsert_config,
                    sorted_column: def.sorted_column,
                    no_dictionary_columns: def.no_dictionary_columns,
                    range_index_columns: def.range_index_columns,
                },
            );
        }

        let (descriptor_sequence, corrections) = Self::recover_storage(
            data_dir,
            &mut tables,
            &catalog_file.checkpoint_generation,
            catalog_file.descriptor_sequence,
        )?;

        let catalog = Self {
            tables,
            data_dir: data_dir.to_path_buf(),
            checkpoint_generation: Mutex::new(CheckpointGeneration {
                generation: catalog_file.checkpoint_generation,
                pending_durability: false,
            }),
            descriptor_sequence,
            pending_descriptor: None,
            compaction_repair_required: false,
            #[cfg(test)]
            fail_checkpoint_syncs: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            fail_descriptor_syncs: std::sync::atomic::AtomicUsize::new(0),
        };

        if corrections > 0
            && let Err(e) = catalog.save()
        {
            tracing::warn!("failed to save catalog after bitmap reconciliation: {e}");
        }

        Ok(catalog)
    }

    /// Recover normal-seal descriptors belonging to the last atomic checkpoint.
    /// Checkpoints fence removals: stale descriptors from earlier generations
    /// never resurrect segments or tables after retention/drop.
    fn recover_storage(
        data_dir: &Path,
        tables: &mut HashMap<String, TableMetadata>,
        checkpoint_generation: &str,
        checkpoint_sequence: u64,
    ) -> Result<(u64, u32)> {
        let tables_dir = data_dir.join("tables");
        Self::cleanup_tmp_files(&tables_dir);
        // Recover incomplete compactions BEFORE validating segments, so that
        // segments in `.old`/`.compacting` state are restored to their normal
        // directory names and won't be incorrectly quarantined.
        crate::compaction::recover_incomplete_compactions_with_authority(
            data_dir,
            &|table, segment| {
                Ok(tables
                    .get(table)
                    .and_then(|metadata| metadata.committed_validity().get(segment))
                    .map(|reference| reference.data_identity.as_str()))
            },
        );
        let descriptor_sequence =
            Self::load_segment_descriptors(&tables_dir, checkpoint_generation, tables)?
                .max(checkpoint_sequence);
        for table in tables.values_mut() {
            table.reindex_segments();
        }
        crate::local_validity::restore_committed(data_dir, tables)?;
        Self::validate_segments(&tables_dir, tables);
        for table in tables.values_mut() {
            table.reindex_segments();
        }
        let corrections = Self::reconcile_invalid_row_counts(data_dir, tables);

        Ok((descriptor_sequence, corrections))
    }

    fn load_segment_descriptors(
        tables_dir: &Path,
        generation: &str,
        tables: &mut HashMap<String, TableMetadata>,
    ) -> Result<u64> {
        let mut sequence = 0;
        for (name, table) in tables.iter_mut() {
            let directory = tables_dir.join(name);
            if !directory.exists() {
                continue;
            }
            let mut descriptors = Vec::new();
            for entry in std::fs::read_dir(&directory)? {
                let entry = entry?;
                let path = entry.path().join("catalog-segment.json");
                if !path.exists() {
                    continue;
                }
                let descriptor: SegmentDescriptor = serde_json::from_slice(&std::fs::read(&path)?)
                    .with_context(|| format!("invalid segment descriptor {}", path.display()))?;
                if descriptor.checkpoint_generation != generation {
                    continue;
                }
                anyhow::ensure!(
                    entry.file_name().to_str() == Some(descriptor.segment.id.as_str()),
                    "segment descriptor directory identity mismatch: {}",
                    path.display()
                );
                if let Some(identity) = &descriptor.data_identity {
                    anyhow::ensure!(
                        *identity
                            == crate::local_validity::data_identity(
                                tables_dir
                                    .parent()
                                    .context("tables directory root missing")?,
                                name,
                                &descriptor.segment
                            )?,
                        "committed segment data identity changed: {}",
                        path.display()
                    );
                }
                // A visible renamed descriptor after an ambiguous directory sync
                // must finish its durability barrier before recovered offsets run.
                std::fs::File::open(entry.path())?.sync_all()?;
                std::fs::File::open(&directory)?.sync_all()?;
                descriptors.push(descriptor);
            }
            descriptors.sort_by_key(|descriptor| descriptor.sequence);
            let mut known: HashSet<String> = table
                .segments
                .iter()
                .map(|segment| segment.id.clone())
                .collect();
            for descriptor in descriptors {
                sequence = sequence.max(descriptor.sequence);
                if known.insert(descriptor.segment.id.clone()) {
                    table.segments.push(descriptor.segment);
                }
                if let Some(local) = descriptor.local_validity_authority {
                    table.local_validity_authority = local;
                    if !local {
                        table.committed_validity.clear();
                        table.committed_offsets.clear();
                    }
                }
                table.committed_validity.extend(descriptor.changed_validity);
                if let Some((partition, offset)) = descriptor.offset {
                    table
                        .committed_offsets
                        .entry(partition)
                        .and_modify(|value| *value = (*value).max(offset))
                        .or_insert(offset);
                }
            }
        }
        Ok(sequence)
    }

    /// Legacy adapter append, retained for existing metadata-only callers.
    pub fn persist_sealed_segment(&mut self, table: &str, segment: SegmentMetadata) -> Result<()> {
        self.persist_descriptor(table, segment, DescriptorPublication::default())
    }

    /// Explicit Iceberg adapter hint. Snapshot authority supersedes local refs
    /// and offsets; generic metadata-only appends do not change authority.
    pub(crate) fn persist_snapshot_adapter_segment(
        &mut self,
        table: &str,
        segment: SegmentMetadata,
    ) -> Result<()> {
        self.persist_descriptor(
            table,
            segment,
            DescriptorPublication {
                authority: Some(false),
                ..DescriptorPublication::default()
            },
        )
    }

    /// One durable descriptor atomically binds replacement data, changed
    /// immutable validity versions and the owning partition's resume offset.
    pub(crate) fn persist_sealed_segment_with_validity(
        &mut self,
        table: &str,
        segment: SegmentMetadata,
        changed: HashMap<String, CommittedValidityReference>,
        partition: i32,
        offset: i64,
    ) -> Result<()> {
        self.preflight_local_seal(table, &segment.id, partition, offset)?;
        if segment.parquet_location.is_none() {
            std::fs::File::open(
                self.data_dir
                    .join("tables")
                    .join(table)
                    .join(&segment.id)
                    .join("data.parquet"),
            )?
            .sync_all()?;
        }
        let identity = crate::local_validity::data_identity(&self.data_dir, table, &segment)?;
        self.persist_descriptor(
            table,
            segment,
            DescriptorPublication {
                data_identity: Some(identity),
                changed_validity: changed,
                offset: Some((partition, offset)),
                authority: Some(true),
            },
        )
    }

    /// Exceptional retry repair. Select only the original seal's changed IDs,
    /// but restore their latest committed references so another completed seal
    /// cannot be rolled back by this compatibility retry. Checkpoint cleanup
    /// may remove the descriptor; that rare recovery uses checkpoint authority.
    pub(crate) fn restore_seal_compatibility(&self, table: &str, segment: &str) -> Result<()> {
        let metadata = self.tables.get(table).context("retry table missing")?;
        let path = self
            .data_dir
            .join("tables")
            .join(table)
            .join(segment)
            .join("catalog-segment.json");
        let descriptor = match std::fs::File::open(path) {
            Ok(file) => Some(serde_json::from_reader::<_, SegmentDescriptor>(file)?),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(error.into()),
        };
        if let Some(descriptor) = descriptor {
            for id in descriptor.changed_validity.keys() {
                if let Some(reference) = metadata.committed_validity().get(id) {
                    crate::local_validity::restore_reference(
                        &self.data_dir,
                        table,
                        metadata,
                        id,
                        reference,
                    )?;
                }
            }
        } else {
            for (id, reference) in metadata.committed_validity() {
                crate::local_validity::restore_reference(
                    &self.data_dir,
                    table,
                    metadata,
                    id,
                    reference,
                )?;
            }
        }
        Ok(())
    }

    /// An ambiguous renamed descriptor fences other publication until the same
    /// captured source retries. Resolving its fsync alone is insufficient: its
    /// validity baseline must be acknowledged under this catalog publication
    /// barrier before another partition captures against that baseline.
    pub(crate) fn preflight_local_seal(
        &self,
        table: &str,
        segment: &str,
        partition: i32,
        offset: i64,
    ) -> Result<()> {
        self.ensure_storage_ready()?;
        if let Some(pending) = &self.pending_descriptor {
            anyhow::ensure!(
                pending.table == table
                    && pending.descriptor.segment.id == segment
                    && pending.descriptor.offset == Some((partition, offset)),
                "retry original pending local seal before publishing another captured source"
            );
        }
        Ok(())
    }

    pub(crate) fn resolve_local_retry(
        &mut self,
        table: &str,
        segment: &str,
        partition: i32,
        offset: i64,
    ) -> Result<bool> {
        self.preflight_local_seal(table, segment, partition, offset)?;
        let pending = self.pending_descriptor.is_some();
        if pending {
            self.finish_pending_descriptor()?;
        }
        Ok(pending)
    }

    fn persist_descriptor(
        &mut self,
        table: &str,
        segment: SegmentMetadata,
        publication: DescriptorPublication,
    ) -> Result<()> {
        self.ensure_storage_ready()?;
        let DescriptorPublication {
            data_identity,
            changed_validity,
            offset,
            authority,
        } = publication;
        anyhow::ensure!(
            self.pending_descriptor.is_none(),
            "resolve original pending local seal and acknowledge its baseline before another descriptor append"
        );
        anyhow::ensure!(self.tables.contains_key(table), "table '{table}' not found");
        let generation = {
            let mut checkpoint = self
                .checkpoint_generation
                .lock()
                .map_err(|e| anyhow::anyhow!("catalog generation lock poisoned: {e}"))?;
            if checkpoint.pending_durability {
                self.sync_checkpoint_directory()?;
                checkpoint.pending_durability = false;
            }
            checkpoint.generation.clone()
        };
        let sequence = self
            .descriptor_sequence
            .checked_add(1)
            .context("catalog descriptor sequence overflow")?;
        let directory = self.data_dir.join("tables").join(table).join(&segment.id);
        std::fs::create_dir_all(&directory)?;
        let descriptor = SegmentDescriptor {
            checkpoint_generation: generation,
            sequence,
            data_identity,
            changed_validity,
            offset,
            local_validity_authority: authority,
            segment,
        };
        let temporary = directory.join("catalog-segment.json.tmp");
        let mut file = std::fs::File::create(&temporary)?;
        serde_json::to_writer(&mut file, &descriptor)?;
        file.flush()?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&temporary, directory.join("catalog-segment.json"))?;
        self.descriptor_sequence = sequence;
        self.pending_descriptor = Some(PendingDescriptor {
            table: table.to_owned(),
            descriptor,
        });
        self.finish_pending_descriptor()
    }

    fn finish_pending_descriptor(&mut self) -> Result<()> {
        let Some(pending) = self.pending_descriptor.as_ref() else {
            return Ok(());
        };
        #[cfg(test)]
        if self
            .fail_descriptor_syncs
            .fetch_update(
                std::sync::atomic::Ordering::Relaxed,
                std::sync::atomic::Ordering::Relaxed,
                |remaining| remaining.checked_sub(1),
            )
            .is_ok()
        {
            anyhow::bail!("injected descriptor directory sync failure");
        }
        let directory = self
            .data_dir
            .join("tables")
            .join(&pending.table)
            .join(&pending.descriptor.segment.id);
        std::fs::File::open(&directory)?.sync_all()?;
        std::fs::File::open(
            directory
                .parent()
                .context("segment directory parent missing")?,
        )?
        .sync_all()?;
        let pending = self
            .pending_descriptor
            .take()
            .context("pending descriptor disappeared")?;
        self.add_segment(&pending.table, pending.descriptor.segment)?;
        let table = self
            .tables
            .get_mut(&pending.table)
            .context("pending descriptor table disappeared")?;
        if let Some(local) = pending.descriptor.local_validity_authority {
            table.local_validity_authority = local;
            if !local {
                table.committed_validity.clear();
                table.committed_offsets.clear();
            }
        }
        table
            .committed_validity
            .extend(pending.descriptor.changed_validity);
        if let Some((partition, offset)) = pending.descriptor.offset {
            table
                .committed_offsets
                .entry(partition)
                .and_modify(|value| *value = (*value).max(offset))
                .or_insert(offset);
        }
        metrics::counter!("flaredb_seal_metadata_entries_visited_total").increment(1);
        Ok(())
    }

    /// Clean up leftover `.tmp` files from incomplete flushes after a crash.
    ///
    /// Walks `{tables_dir}/{table}/{segment}/` looking for `*.tmp` files and
    /// removes them. Non-`.tmp` files are left untouched.
    fn cleanup_tmp_files(tables_dir: &Path) {
        if tables_dir.is_dir()
            && let Ok(table_entries) = std::fs::read_dir(tables_dir)
        {
            for table_entry in table_entries.flatten() {
                if !table_entry.file_type().is_ok_and(|ft| ft.is_dir()) {
                    continue;
                }
                let Ok(seg_entries) = std::fs::read_dir(table_entry.path()) else {
                    continue;
                };
                for seg_entry in seg_entries.flatten() {
                    if !seg_entry.file_type().is_ok_and(|ft| ft.is_dir()) {
                        continue;
                    }
                    let Ok(file_entries) = std::fs::read_dir(seg_entry.path()) else {
                        continue;
                    };
                    for file_entry in file_entries.flatten() {
                        let path = file_entry.path();
                        if path.extension().is_some_and(|ext| ext == "tmp") {
                            eprintln!("Cleaning up incomplete flush artifact: {}", path.display());
                            if let Err(e) = std::fs::remove_file(&path) {
                                eprintln!("Warning: failed to remove {}: {e}", path.display());
                            }
                        }
                    }
                }
            }
        }
    }

    /// Validate that every segment in the catalog has a readable Parquet file
    /// on disk. Segments whose data files are missing or corrupt are removed
    /// from the in-memory catalog and logged as warnings.
    ///
    /// This method only modifies the in-memory `tables` map — it does NOT
    /// persist changes to disk.
    fn validate_segments(tables_dir: &Path, tables: &mut HashMap<String, TableMetadata>) {
        let mut total_segments: usize = 0;
        let mut quarantined: usize = 0;

        for (table_name, table_meta) in tables.iter_mut() {
            let initial_count = table_meta.segments.len();
            total_segments += initial_count;

            table_meta.segments.retain(|segment| {
                // Remote segments (S3/object-store) cannot be validated
                // locally. Trust the catalog entry: if the segment was
                // persisted with a `parquet_location`, it was successfully
                // uploaded before the catalog write. We rely on `size_bytes`
                // being correct (set from the Parquet file before upload).
                if segment.parquet_location.is_some() {
                    tracing::debug!(
                        segment = %segment.id,
                        table = %table_name,
                        "skipping local validation for remote segment"
                    );
                    return true;
                }

                let parquet_path = tables_dir
                    .join(table_name)
                    .join(&segment.id)
                    .join("data.parquet");

                // Check 1: file must exist.
                if !parquet_path.exists() {
                    tracing::warn!(
                        "Quarantining segment '{}' in table '{}': \
                         data file missing at {}",
                        segment.id,
                        table_name,
                        parquet_path.display()
                    );
                    return false;
                }

                // Check 2: file must be a readable Parquet file (valid footer).
                match std::fs::File::open(&parquet_path) {
                    Ok(file) => {
                        match datafusion::parquet::file::reader::SerializedFileReader::new(file) {
                            Ok(_) => true,
                            Err(e) => {
                                tracing::warn!(
                                    "Quarantining segment '{}' in table '{}': \
                                     corrupt parquet file at {}: {e}",
                                    segment.id,
                                    table_name,
                                    parquet_path.display()
                                );
                                false
                            }
                        }
                    }
                    Err(e) => {
                        tracing::warn!(
                            "Quarantining segment '{}' in table '{}': \
                             failed to open data file at {}: {e}",
                            segment.id,
                            table_name,
                            parquet_path.display()
                        );
                        false
                    }
                }
            });

            quarantined += initial_count - table_meta.segments.len();
        }

        let table_count = tables.len();
        tracing::info!(
            "Validated {total_segments} segments across {table_count} tables, \
             quarantined {quarantined}"
        );
    }

    /// Reconcile `invalid_row_count` for all segments by checking their
    /// on-disk validity bitmaps.
    ///
    /// After a crash between a bitmap write and a catalog update, the catalog's
    /// `invalid_row_count` may be stale. This method reads the actual bitmap
    /// files and corrects any mismatches. Returns the number of corrections
    /// made so the caller can decide whether to persist the updated catalog.
    fn reconcile_invalid_row_counts(
        data_dir: &Path,
        tables: &mut HashMap<String, TableMetadata>,
    ) -> u32 {
        let tables_dir = data_dir.join("tables");
        let mut corrections = 0u32;

        for (table_name, table_meta) in tables.iter_mut() {
            for segment in &mut table_meta.segments {
                let bitmap_path = tables_dir
                    .join(table_name)
                    .join(&segment.id)
                    .join("valid_docs.bitmap");

                if !bitmap_path.exists() {
                    // No bitmap = append-only table or bitmap cleaned up by
                    // compaction. Warn if the catalog claims invalid rows.
                    if segment.invalid_row_count.is_some_and(|c| c > 0) {
                        tracing::warn!(
                            table = %table_name,
                            segment_id = %segment.id,
                            "segment has invalid_row_count but no bitmap file on disk"
                        );
                    }
                    continue;
                }

                // Legacy upsert masks may describe uncommitted replacements.
                // Startup projected PK migration, not the sidecar, selects rows.
                if table_meta.upsert_config.is_some()
                    && !table_meta.committed_validity.contains_key(&segment.id)
                {
                    continue;
                }
                let valid_rows = match crate::local_validity::serialized_cardinality(
                    &bitmap_path,
                    segment.row_count,
                ) {
                    Ok(rows) => rows,
                    Err(error) => {
                        tracing::warn!(table = %table_name, segment_id = %segment.id,
                            "failed to inspect bitmap cardinality: {error}");
                        continue;
                    }
                };
                let invalid_count = segment.row_count.saturating_sub(valid_rows);
                let catalog_count = segment.invalid_row_count.unwrap_or(0);

                if invalid_count != catalog_count {
                    tracing::info!(
                        table = %table_name,
                        segment_id = %segment.id,
                        catalog_count,
                        actual_count = invalid_count,
                        "corrected stale invalid_row_count"
                    );
                    segment.invalid_row_count = if invalid_count > 0 {
                        Some(invalid_count)
                    } else {
                        None
                    };
                    corrections += 1;
                }
            }
        }

        if corrections > 0 {
            tracing::info!(
                corrections,
                "reconciled invalid_row_count from on-disk bitmaps"
            );
        }

        corrections
    }

    /// Publish a complete startup-native authority generation without advancing
    /// offsets. Recovery remains fenced until this checkpoint and provider install.
    pub fn publish_native_validity_migration(
        &mut self,
        table: &str,
        startup: crate::local_validity::StartupValidity,
    ) -> Result<()> {
        anyhow::ensure!(
            self.pending_descriptor.is_none(),
            "resolve pending seal before native validity migration"
        );
        {
            let mut checkpoint = self
                .checkpoint_generation
                .lock()
                .map_err(|e| anyhow::anyhow!("migration checkpoint lock poisoned: {e}"))?;
            if checkpoint.pending_durability {
                self.sync_checkpoint_directory()?;
                checkpoint.pending_durability = false;
            }
        }
        let metadata = self.tables.get(table).context("migration table missing")?;
        anyhow::ensure!(
            metadata.local_validity_authority,
            "native migration cannot replace Iceberg snapshot authority"
        );
        anyhow::ensure!(
            startup.references.len() == metadata.segments.len(),
            "migration does not cover the selected physical generation"
        );
        for segment in &metadata.segments {
            let reference = startup
                .references
                .get(&segment.id)
                .context("migration selected segment missing")?;
            anyhow::ensure!(
                crate::local_validity::data_identity(&self.data_dir, table, segment)?
                    == reference.data_identity,
                "migration selected physical identity changed"
            );
        }
        let metadata = self
            .tables
            .get_mut(table)
            .context("migration table disappeared")?;
        let marker = Some(NativeValidityMigration {
            protocol: 1,
            selected_segments: u64::try_from(startup.references.len())?,
        });
        // Move ownership instead of deep-cloning retained history for rollback.
        let previous_marker = std::mem::replace(&mut metadata.native_validity_migration, marker);
        let previous_refs = std::mem::replace(&mut metadata.committed_validity, startup.references);
        let previous_memory = metadata.migration_memory.replace(startup.memory);
        let publication = self.save();
        if publication
            .as_ref()
            .is_err_and(|error| !Self::checkpoint_visible_after_failure(error))
        {
            let metadata = self
                .tables
                .get_mut(table)
                .context("migration table disappeared during rollback")?;
            metadata.native_validity_migration = previous_marker;
            metadata.committed_validity = previous_refs;
            // Drop the rejected reference payloads before their allocation owner.
            metadata.migration_memory = previous_memory;
        } else {
            // Retired payloads must be freed before their admission owner.
            drop(previous_refs);
            drop(previous_memory);
        }
        // A renamed checkpoint may already be visible. Keep its refs and fence
        // through ambiguous directory durability, never restore older authority.
        publication
    }

    /// Save the catalog to `{data_dir}/catalog.json` atomically.
    ///
    /// Writes to a temporary file in the same directory, then renames it into
    /// place. This ensures readers always see a complete file.
    pub fn save(&self) -> Result<()> {
        self.ensure_storage_ready()?;
        anyhow::ensure!(
            self.pending_descriptor.is_none(),
            "retry pending descriptor durability before checkpoint"
        );
        let catalog_path = self.data_dir.join("catalog.json");
        let temp_path = self.data_dir.join("catalog.json.tmp");

        // Borrow immutable history and stream it to the temporary file. Only
        // one table's small schema/config representation is materialized at once.
        let generation = uuid::Uuid::new_v4().to_string();
        let catalog_file = CatalogCheckpoint {
            version: 1,
            checkpoint_generation: &generation,
            descriptor_sequence: self.descriptor_sequence,
            tables: CheckpointTables(self),
        };
        let mut file = std::fs::File::create(&temp_path)?;
        {
            let mut writer = std::io::BufWriter::new(&mut file);
            serde_json::to_writer_pretty(&mut writer, &catalog_file)
                .context("failed to serialize catalog")?;
            writer.flush()?;
        }
        file.sync_all()?;
        drop(file);

        let mut checkpoint = self
            .checkpoint_generation
            .lock()
            .map_err(|e| anyhow::anyhow!("catalog generation lock poisoned: {e}"))?;
        std::fs::rename(&temp_path, &catalog_path).with_context(|| {
            format!(
                "failed to rename temp catalog file {} -> {}",
                temp_path.display(),
                catalog_path.display()
            )
        })?;

        // Rename may already be visible even if directory fsync fails. Fence
        // every subsequent descriptor append behind this durability barrier.
        checkpoint.generation = generation;
        checkpoint.pending_durability = true;
        self.sync_checkpoint_directory()
            .context(CheckpointRenamed)?;
        checkpoint.pending_durability = false;
        drop(checkpoint);
        // The new checkpoint contains every retained descriptor. Once its
        // directory entry is durable, older-generation descriptors cannot replay.
        for (name, table) in &self.tables {
            for segment in &table.segments {
                let path = self
                    .data_dir
                    .join("tables")
                    .join(name)
                    .join(&segment.id)
                    .join("catalog-segment.json");
                match std::fs::remove_file(&path) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => {
                        tracing::warn!(path = %path.display(), error = %e, "failed to clean checkpointed segment descriptor");
                    }
                }
            }
        }
        Ok(())
    }

    pub(crate) fn checkpoint_visible_after_failure(error: &anyhow::Error) -> bool {
        error.downcast_ref::<CheckpointRenamed>().is_some()
    }

    fn ensure_storage_ready(&self) -> Result<()> {
        anyhow::ensure!(
            !self.compaction_repair_required,
            "compaction rollback durability unresolved; recover storage before catalog publication"
        );
        Ok(())
    }

    pub(crate) const fn fence_compaction_repair(&mut self) {
        self.compaction_repair_required = true;
    }

    pub(crate) const fn finish_compaction_repair(&mut self) {
        self.compaction_repair_required = false;
    }

    pub(crate) fn checkpoint_durability_pending(&self) -> Result<bool> {
        if self.compaction_repair_required || self.pending_descriptor.is_some() {
            return Ok(true);
        }
        Ok(self
            .checkpoint_generation
            .lock()
            .map_err(|e| anyhow::anyhow!("catalog generation lock poisoned: {e}"))?
            .pending_durability)
    }

    #[cfg(test)]
    pub(crate) fn fail_next_checkpoint_syncs(&self, failures: usize) {
        self.fail_checkpoint_syncs
            .store(failures, std::sync::atomic::Ordering::Relaxed);
    }

    fn sync_checkpoint_directory(&self) -> Result<()> {
        #[cfg(test)]
        if self
            .fail_checkpoint_syncs
            .fetch_update(
                std::sync::atomic::Ordering::Relaxed,
                std::sync::atomic::Ordering::Relaxed,
                |remaining| remaining.checked_sub(1),
            )
            .is_ok()
        {
            anyhow::bail!("injected checkpoint directory sync failure");
        }
        std::fs::File::open(&self.data_dir)?.sync_all()?;
        Ok(())
    }

    /// Create a new table with the given name and schema.
    ///
    /// Returns an error if a table with the same name already exists.
    pub fn create_table(&mut self, name: &str, schema: SchemaRef) -> Result<()> {
        self.create_table_with_config(name, schema, None, None)
    }

    /// Create a new table with the given name, schema, and optional star-tree
    /// index and/or upsert configuration.
    ///
    /// Validates configs against the schema before creating the table.
    /// Star-tree and upsert configs are mutually exclusive — returns an error
    /// if both are provided.
    /// Returns an error if a table with the same name already exists or if
    /// any config is invalid.
    pub fn create_table_with_config(
        &mut self,
        name: &str,
        schema: SchemaRef,
        star_tree_config: Option<StarTreeConfig>,
        upsert_config: Option<UpsertConfig>,
    ) -> Result<()> {
        if self.tables.contains_key(name) {
            bail!("table '{name}' already exists");
        }

        if star_tree_config.is_some() && upsert_config.is_some() {
            bail!(
                "table '{name}' cannot have both star-tree index and upsert config — \
                 star-tree pre-aggregation is incompatible with row-level upserts"
            );
        }

        if let Some(ref config) = star_tree_config {
            config
                .validate(&schema)
                .with_context(|| format!("invalid star-tree config for table '{name}'"))?;
        }

        if let Some(ref config) = upsert_config {
            config
                .validate(&schema)
                .with_context(|| format!("invalid upsert config for table '{name}'"))?;
        }

        self.tables.insert(
            name.to_owned(),
            TableMetadata {
                schema,
                segments: Vec::new(),
                segment_positions: HashMap::new(),
                committed_validity: HashMap::new(),
                committed_offsets: HashMap::new(),
                local_validity_authority: true,
                native_validity_migration: None,
                migration_memory: None,
                star_tree_config,
                ingestion_config: None,
                transform_configs: None,
                retention_period: None,
                inverted_index_columns: None,
                bloom_filter_columns: None,
                upsert_config,
                sorted_column: None,
                no_dictionary_columns: None,
                range_index_columns: None,
            },
        );

        Ok(())
    }

    /// Replace local adapter hints from one authoritative storage snapshot.
    /// Coordination selects the snapshot; this method only updates metadata.
    pub fn replace_adapter_segments(
        &mut self,
        table: &str,
        segments: Vec<SegmentMetadata>,
    ) -> Result<()> {
        let table = self
            .tables
            .get_mut(table)
            .context("adapter table missing")?;
        table.segments = segments;
        table.reindex_segments();
        table.committed_validity.clear();
        table.committed_offsets.clear();
        table.local_validity_authority = false;
        Ok(())
    }

    /// Add a segment to an existing table.
    ///
    /// This operation is idempotent: if a segment with the same ID already
    /// exists in the table's segment list, the call is a no-op (logged at
    /// `info` level). This handles the crash-after-catalog-write case where
    /// a replayed flush tries to re-add the same segment.
    ///
    /// Returns an error if the table does not exist.
    pub fn add_segment(&mut self, table_name: &str, segment: SegmentMetadata) -> Result<()> {
        let table = self
            .tables
            .get_mut(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;

        if table.segment_positions.contains_key(&segment.id) {
            tracing::info!(
                table = table_name,
                segment_id = segment.id,
                "segment already exists in catalog, skipping duplicate add"
            );
            return Ok(());
        }

        table
            .segment_positions
            .insert(segment.id.clone(), table.segments.len());
        table.segments.push(segment);
        Ok(())
    }

    /// Remove a table from the catalog.
    ///
    /// Returns an error if the table does not exist.
    /// Does NOT delete segment files on disk — the caller is responsible for that.
    pub fn drop_table(&mut self, name: &str) -> Result<()> {
        if self.tables.remove(name).is_none() {
            bail!("table '{name}' not found");
        }
        Ok(())
    }

    /// List the names of all tables in the catalog.
    pub fn list_tables(&self) -> Vec<&str> {
        self.tables.keys().map(String::as_str).collect()
    }

    /// Get a reference to the metadata for a specific table, if it exists.
    /// Returns none while interrupted compaction rollback requires storage recovery.
    pub fn get_table(&self, name: &str) -> Option<&TableMetadata> {
        if self.compaction_repair_required {
            return None;
        }
        self.tables.get(name)
    }

    /// Validate that `new_schema` is compatible with the canonical schema of an
    /// existing table.
    ///
    /// Returns `Ok(())` if the table does not exist (new table — nothing to
    /// validate against) or if the schemas match exactly. Returns an error
    /// describing every mismatch when they differ.
    pub fn validate_schema(&self, table_name: &str, new_schema: &Schema) -> Result<()> {
        let Some(table) = self.tables.get(table_name) else {
            return Ok(()); // New table — no existing schema to compare.
        };

        let existing = &table.schema;
        let existing_fields = existing.fields();
        let new_fields = new_schema.fields();

        let mut mismatches: Vec<String> = Vec::new();

        // Check field count first.
        if existing_fields.len() != new_fields.len() {
            mismatches.push(format!(
                "field count mismatch: table has {} fields, source has {} fields",
                existing_fields.len(),
                new_fields.len()
            ));
        }

        // Compare fields that exist in the existing schema.
        for (i, existing_field) in existing_fields.iter().enumerate() {
            // Find matching field in new schema by name.
            let Ok(new_field) = new_schema.field_with_name(existing_field.name()) else {
                mismatches.push(format!(
                    "missing field '{}' (position {i}): expected in source but not found",
                    existing_field.name()
                ));
                continue;
            };

            if existing_field.data_type() != new_field.data_type() {
                mismatches.push(format!(
                    "type mismatch for field '{}': expected {}, got {}",
                    existing_field.name(),
                    existing_field.data_type(),
                    new_field.data_type()
                ));
            }

            if existing_field.is_nullable() != new_field.is_nullable() {
                mismatches.push(format!(
                    "nullability mismatch for field '{}': expected nullable={}, got nullable={}",
                    existing_field.name(),
                    existing_field.is_nullable(),
                    new_field.is_nullable()
                ));
            }
        }

        // Check for extra fields in the new schema that don't exist in the table.
        for new_field in new_fields {
            if existing.field_with_name(new_field.name()).is_err() {
                mismatches.push(format!(
                    "unexpected field '{}': not present in table schema",
                    new_field.name()
                ));
            }
        }

        if mismatches.is_empty() {
            Ok(())
        } else {
            bail!(
                "schema mismatch for table '{table_name}':\n  - {}",
                mismatches.join("\n  - ")
            );
        }
    }

    /// Set or update the star-tree index configuration for an existing table.
    ///
    /// Validates the config against the table's schema before applying.
    /// Returns an error if the table does not exist, the config is invalid,
    /// or the table has an upsert config (star-tree and upsert are mutually
    /// exclusive).
    pub fn set_star_tree_config(&mut self, table_name: &str, config: StarTreeConfig) -> Result<()> {
        let table = self
            .tables
            .get(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;

        if table.upsert_config.is_some() {
            bail!(
                "table '{table_name}' has an upsert config — \
                 star-tree and upsert configs are mutually exclusive"
            );
        }

        config
            .validate(table.schema())
            .with_context(|| format!("invalid star-tree config for table '{table_name}'"))?;

        // Re-borrow mutably after validation (validation only needed shared ref).
        let table = self
            .tables
            .get_mut(table_name)
            .context("table disappeared during set_star_tree_config")?;
        table.star_tree_config = Some(config);
        Ok(())
    }

    /// Save the ingestion config for a table so it can auto-resume on restart.
    ///
    /// Returns an error if the table does not exist.
    pub fn set_ingestion_config(
        &mut self,
        table_name: &str,
        config: IngestionConfig,
    ) -> Result<()> {
        let table = self
            .tables
            .get_mut(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;
        table.ingestion_config = Some(config);
        Ok(())
    }

    /// Clear the ingestion config for a table (e.g. when ingestion is stopped).
    ///
    /// Returns an error if the table does not exist.
    pub fn clear_ingestion_config(&mut self, table_name: &str) -> Result<()> {
        let table = self
            .tables
            .get_mut(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;
        table.ingestion_config = None;
        Ok(())
    }

    /// Set the transform configs for a table.
    ///
    /// Validates the configs against the table's base schema (without any
    /// previously derived columns) before applying.  After validation, updates
    /// the runtime schema to include the derived columns so that
    /// `validate_schema`, star-tree config validation, and SQL queries all see
    /// the full schema.
    ///
    /// Returns an error if the table does not exist or validation fails.
    pub fn set_transform_configs(
        &mut self,
        table_name: &str,
        configs: Vec<TransformConfig>,
    ) -> Result<()> {
        let table = self
            .tables
            .get(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;

        // Compute the base schema (strip any derived columns from a previous
        // set_transform_configs call) so that validation runs against the true
        // base schema.
        let base_schema = base_schema_for(table);

        crate::ingestion::transform::validate_transforms(&configs, &base_schema)
            .with_context(|| format!("invalid transform configs for table '{table_name}'"))?;

        let full_schema = compute_full_schema(&base_schema, &configs);

        let table = self
            .tables
            .get_mut(table_name)
            .expect("table must exist — checked above in the same &mut self call");
        table.schema = Arc::new(full_schema);
        table.transform_configs = Some(configs);
        Ok(())
    }

    /// Clear the transform configs for a table.
    ///
    /// Reverts the runtime schema back to the base schema (without any derived
    /// columns).  Returns an error if the table does not exist.
    pub fn clear_transform_configs(&mut self, table_name: &str) -> Result<()> {
        let table = self
            .tables
            .get_mut(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;

        if let Some(ref configs) = table.transform_configs {
            let derived_names: HashSet<&str> = configs
                .iter()
                .map(|tc| tc.derived_column.as_str())
                .collect();
            let base_fields: Vec<Arc<Field>> = table
                .schema
                .fields()
                .iter()
                .filter(|f| !derived_names.contains(f.name().as_str()))
                .cloned()
                .collect();
            table.schema = Arc::new(Schema::new(base_fields));
        }

        table.transform_configs = None;
        Ok(())
    }

    /// Update the index metadata for a specific segment after building its
    /// star-tree index.
    ///
    /// Sets the `index_config_hash`, `index_size_bytes`, and `indexed_at`
    /// fields on the segment. Returns an error if the table or segment does
    /// not exist.
    pub fn update_segment_index(
        &mut self,
        table_name: &str,
        segment_id: &str,
        config_hash: &str,
        size_bytes: u64,
        indexed_at: DateTime<Utc>,
    ) -> Result<()> {
        let table = self
            .tables
            .get_mut(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;

        let segment = table
            .segment_mut(segment_id)
            .with_context(|| format!("segment '{segment_id}' not found in table '{table_name}'"))?;

        segment.index_config_hash = Some(config_hash.to_owned());
        segment.index_size_bytes = Some(size_bytes);
        segment.indexed_at = Some(indexed_at);
        Ok(())
    }

    /// Update the invalid row count for a specific segment after upsert
    /// operations invalidate rows.
    ///
    /// Returns an error if the table or segment does not exist.
    pub fn update_segment_invalid_rows(
        &mut self,
        table_name: &str,
        segment_id: &str,
        invalid_count: usize,
    ) -> Result<()> {
        let table = self
            .tables
            .get_mut(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;

        let segment = table
            .segment_mut(segment_id)
            .with_context(|| format!("segment '{segment_id}' not found in table '{table_name}'"))?;

        segment.invalid_row_count = Some(invalid_count);
        Ok(())
    }

    /// Clear the index metadata for a specific segment (e.g. when the index is
    /// deleted or needs to be rebuilt).
    ///
    /// Resets `index_config_hash`, `index_size_bytes`, and `indexed_at` to
    /// `None`. Returns an error if the table or segment does not exist.
    pub fn clear_segment_index(&mut self, table_name: &str, segment_id: &str) -> Result<()> {
        let table = self
            .tables
            .get_mut(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;

        let segment = table
            .segment_mut(segment_id)
            .with_context(|| format!("segment '{segment_id}' not found in table '{table_name}'"))?;

        segment.index_config_hash = None;
        segment.index_size_bytes = None;
        segment.indexed_at = None;
        Ok(())
    }

    /// Update the inverted index hash for a specific segment after building
    /// its inverted index in the background.
    ///
    /// Returns an error if the table or segment does not exist.
    pub fn update_segment_inverted_index(
        &mut self,
        table_name: &str,
        segment_id: &str,
        hash: &str,
    ) -> Result<()> {
        let table = self
            .tables
            .get_mut(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;

        let segment = table
            .segment_mut(segment_id)
            .with_context(|| format!("segment '{segment_id}' not found in table '{table_name}'"))?;

        segment.inverted_index_hash = Some(hash.to_owned());
        Ok(())
    }

    /// Update the bloom filter hash for a specific segment after rewriting
    /// its Parquet with bloom filter properties in the background.
    ///
    /// Returns an error if the table or segment does not exist.
    pub fn update_segment_bloom_filter(
        &mut self,
        table_name: &str,
        segment_id: &str,
        hash: &str,
    ) -> Result<()> {
        let table = self
            .tables
            .get_mut(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;

        let segment = table
            .segment_mut(segment_id)
            .with_context(|| format!("segment '{segment_id}' not found in table '{table_name}'"))?;

        segment.bloom_filter_hash = Some(hash.to_owned());
        Ok(())
    }

    /// Update the range index hash for a specific segment after building
    /// its range index in the background.
    ///
    /// Returns an error if the table or segment does not exist.
    pub fn update_segment_range_index(
        &mut self,
        table_name: &str,
        segment_id: &str,
        hash: &str,
    ) -> Result<()> {
        let table = self
            .tables
            .get_mut(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;

        let segment = table
            .segment_mut(segment_id)
            .with_context(|| format!("segment '{segment_id}' not found in table '{table_name}'"))?;

        segment.range_index_hash = Some(hash.to_owned());
        Ok(())
    }

    /// Clear the star-tree index configuration for a table (e.g. when running
    /// `.index drop`).
    ///
    /// Returns an error if the table does not exist.
    pub fn clear_star_tree_config(&mut self, table_name: &str) -> Result<()> {
        let table = self
            .tables
            .get_mut(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;
        table.star_tree_config = None;
        Ok(())
    }

    /// Install a rewrite's exact visibility authority without advancing offsets.
    /// The caller checkpoints segment metadata and this reference together.
    pub(crate) fn replace_committed_validity(
        &mut self,
        table_name: &str,
        segment_id: &str,
        reference: CommittedValidityReference,
    ) -> Result<()> {
        let metadata = self
            .tables
            .get_mut(table_name)
            .context("validity table missing")?;
        let segment = metadata
            .segment(segment_id)
            .context("validity segment missing")?;
        anyhow::ensure!(
            crate::local_validity::data_identity(&self.data_dir, table_name, segment)?
                == reference.data_identity,
            "rewrite validity identity differs from selected data"
        );
        metadata
            .committed_validity
            .insert(segment_id.to_owned(), reference);
        Ok(())
    }

    /// Remove a segment by ID from a table's segment list.
    ///
    /// Does NOT delete segment files on disk — the caller is responsible for
    /// that. Returns an error if the table or segment does not exist.
    pub fn remove_segment(&mut self, table_name: &str, segment_id: &str) -> Result<()> {
        let table = self
            .tables
            .get_mut(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;
        let pos = table
            .segments
            .iter()
            .position(|s| s.id == segment_id)
            .with_context(|| format!("segment '{segment_id}' not found in table '{table_name}'"))?;
        table.segments.remove(pos);
        table.committed_validity.remove(segment_id);
        table.reindex_segments();
        Ok(())
    }

    /// Set the data retention period for a table.
    ///
    /// Segments older than `period` will be automatically deleted by the
    /// background retention task. Returns an error if the table does not exist.
    pub fn set_retention_period(
        &mut self,
        table_name: &str,
        period: chrono::Duration,
    ) -> Result<()> {
        let table = self
            .tables
            .get_mut(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;
        table.retention_period = Some(period);
        Ok(())
    }

    /// Clear the data retention period for a table.
    ///
    /// Returns an error if the table does not exist.
    pub fn clear_retention_period(&mut self, table_name: &str) -> Result<()> {
        let table = self
            .tables
            .get_mut(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;
        table.retention_period = None;
        Ok(())
    }

    /// Set the columns on which to build inverted (bitmap) indexes.
    ///
    /// Validates that all specified columns exist in the table schema.
    /// Returns an error if the table does not exist or any column is missing.
    pub fn set_inverted_index_columns(
        &mut self,
        table_name: &str,
        columns: Vec<String>,
    ) -> Result<()> {
        let table = self
            .tables
            .get(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;

        // Validate that every specified column exists in the table schema.
        let schema = table.schema();
        for col in &columns {
            if schema.field_with_name(col).is_err() {
                bail!("column '{col}' not found in table '{table_name}' schema");
            }
        }

        let table = self
            .tables
            .get_mut(table_name)
            .context("table disappeared during set_inverted_index_columns")?;
        table.inverted_index_columns = Some(columns);
        Ok(())
    }

    /// Clear the inverted index column configuration for a table.
    ///
    /// Returns an error if the table does not exist.
    pub fn clear_inverted_index_columns(&mut self, table_name: &str) -> Result<()> {
        let table = self
            .tables
            .get_mut(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;
        table.inverted_index_columns = None;
        Ok(())
    }

    /// Set the columns on which to build range (bit-sliced) indexes.
    ///
    /// Validates that all specified columns exist in the table schema.
    /// Returns an error if the table does not exist or any column is missing.
    pub fn set_range_index_columns(
        &mut self,
        table_name: &str,
        columns: Vec<String>,
    ) -> Result<()> {
        let table = self
            .tables
            .get(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;

        let schema = table.schema();
        for col in &columns {
            if schema.field_with_name(col).is_err() {
                bail!("column '{col}' not found in table '{table_name}' schema");
            }
        }

        let table = self
            .tables
            .get_mut(table_name)
            .context("table disappeared during set_range_index_columns")?;
        table.range_index_columns = Some(columns);
        Ok(())
    }

    /// Set the per-column bloom filter configs for a table.
    ///
    /// Validates that all specified columns exist in the table schema.
    /// Returns an error if the table does not exist or any column is missing.
    pub fn set_bloom_filter_columns(
        &mut self,
        table_name: &str,
        configs: Vec<BloomFilterColumnConfig>,
    ) -> Result<()> {
        let table = self
            .tables
            .get(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;

        // Validate that every specified column exists in the table schema.
        let schema = table.schema();
        for cfg in &configs {
            if schema.field_with_name(&cfg.column).is_err() {
                bail!(
                    "column '{}' not found in table '{table_name}' schema",
                    cfg.column
                );
            }
        }

        let table = self
            .tables
            .get_mut(table_name)
            .context("table disappeared during set_bloom_filter_columns")?;
        table.bloom_filter_columns = Some(configs);
        Ok(())
    }

    /// Clear the bloom filter column configuration for a table.
    ///
    /// Returns an error if the table does not exist.
    pub fn clear_bloom_filter_columns(&mut self, table_name: &str) -> Result<()> {
        let table = self
            .tables
            .get_mut(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;
        table.bloom_filter_columns = None;
        Ok(())
    }

    /// Set the upsert config for a table.
    ///
    /// Validates the config against the table's schema and checks mutual
    /// exclusion with star-tree config. Returns an error if the table does
    /// not exist, validation fails, or the table has a star-tree config.
    pub fn set_upsert_config(&mut self, table_name: &str, config: UpsertConfig) -> Result<()> {
        let table = self
            .tables
            .get(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;

        if table.star_tree_config.is_some() {
            bail!(
                "table '{table_name}' has a star-tree index — \
                 star-tree and upsert configs are mutually exclusive"
            );
        }

        config
            .validate(table.schema())
            .with_context(|| format!("invalid upsert config for table '{table_name}'"))?;

        let table = self
            .tables
            .get_mut(table_name)
            .context("table disappeared during set_upsert_config")?;
        table.upsert_config = Some(config);
        Ok(())
    }

    /// Clear the upsert config for a table.
    ///
    /// Returns an error if the table does not exist.
    pub fn clear_upsert_config(&mut self, table_name: &str) -> Result<()> {
        let table = self
            .tables
            .get_mut(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;
        table.upsert_config = None;
        Ok(())
    }

    pub fn set_sorted_column(&mut self, table_name: &str, column: String) -> Result<()> {
        let table = self
            .tables
            .get_mut(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;
        anyhow::ensure!(
            table.schema.column_with_name(&column).is_some(),
            "column '{column}' not found in table '{table_name}'"
        );
        table.sorted_column = Some(column);
        Ok(())
    }

    /// The data directory this catalog is associated with.
    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::star_tree::config::{AggregationFunction, MetricAggregation};
    use chrono::TimeZone;
    use tempfile::TempDir;

    /// Helper: create a simple Arrow schema for testing.
    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("amount", DataType::Float64, false),
        ]))
    }

    /// Helper: create a `SegmentMetadata` for testing.
    fn test_segment(id: &str) -> SegmentMetadata {
        SegmentMetadata {
            id: id.to_owned(),
            row_count: 1000,
            size_bytes: 50_000,
            created_at: Utc.with_ymd_and_hms(2026, 5, 28, 10, 30, 0).unwrap(),
            index_config_hash: None,
            index_size_bytes: None,
            indexed_at: None,
            invalid_row_count: None,
            inverted_index_hash: None,
            bloom_filter_hash: None,
            range_index_hash: None,
            parquet_location: None,
        }
    }

    // -- FieldDef / SchemaDef round-trip tests --

    #[test]
    fn streamed_checkpoint_discards_non_authoritative_missing_local_references() {
        let directory = TempDir::new().unwrap();
        let mut catalog = Catalog::load(directory.path()).unwrap();
        catalog.create_table("events", test_schema()).unwrap();
        catalog
            .add_segment("events", test_segment("missing-local"))
            .unwrap();
        let table = catalog.tables.get_mut("events").unwrap();
        table.local_validity_authority = false;
        table.committed_validity.insert(
            "missing-local".to_owned(),
            CommittedValidityReference {
                data_identity: "local:stale-generation".to_owned(),
                bitmap_relative_path: "tables/events/missing-local/validity-stale.bitmap"
                    .to_owned(),
                generation: 1,
                shared: None,
            },
        );
        catalog.save().unwrap();
        let path = directory.path().join("catalog.json");
        let previous = std::fs::read(&path).unwrap();
        let checkpoint: serde_json::Value = serde_json::from_slice(&previous).unwrap();
        assert_eq!(
            checkpoint["tables"]["events"]["local_validity_authority"],
            false
        );
        assert!(
            checkpoint["tables"]["events"]
                .get("committed_validity")
                .is_none()
        );
        // Required local authority must still fail closed. A partial streamed
        // temporary file cannot replace the previously durable checkpoint.
        catalog
            .tables
            .get_mut("events")
            .unwrap()
            .local_validity_authority = true;
        assert!(catalog.save().is_err());
        assert_eq!(std::fs::read(&path).unwrap(), previous);
    }

    #[test]
    fn field_def_round_trips_simple_types() {
        let types = vec![
            DataType::Boolean,
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::UInt8,
            DataType::UInt16,
            DataType::UInt32,
            DataType::UInt64,
            DataType::Float32,
            DataType::Float64,
            DataType::Utf8,
            DataType::LargeUtf8,
            DataType::Binary,
            DataType::LargeBinary,
            DataType::Date32,
            DataType::Date64,
        ];

        for dt in types {
            let field = Field::new("test_field", dt.clone(), true);
            let def = FieldDef::from_arrow_field(&field);
            let restored = def.to_arrow_field().expect("should round-trip");
            assert_eq!(
                restored.data_type(),
                &dt,
                "data type should round-trip for {dt}"
            );
            assert_eq!(restored.name(), "test_field");
            assert!(restored.is_nullable());
        }
    }

    #[test]
    fn field_def_round_trip_list_utf8() {
        let inner = Arc::new(Field::new("item", DataType::Utf8, true));
        let field = Field::new("tags", DataType::List(inner), true);
        let def = FieldDef::from_arrow_field(&field);

        assert_eq!(
            def.data_type, "List(item:Utf8:true)",
            "List type should serialize to custom format"
        );

        let restored = def.to_arrow_field().expect("should round-trip");
        assert_eq!(
            restored.data_type(),
            field.data_type(),
            "List(Utf8) data type should round-trip"
        );
        assert_eq!(restored.name(), "tags");
        assert!(restored.is_nullable());
    }

    #[test]
    fn field_def_round_trip_list_int64() {
        let inner = Arc::new(Field::new("item", DataType::Int64, false));
        let field = Field::new("scores", DataType::List(inner), false);
        let def = FieldDef::from_arrow_field(&field);
        let restored = def.to_arrow_field().expect("should round-trip");
        assert_eq!(
            restored.data_type(),
            field.data_type(),
            "List(Int64) data type should round-trip"
        );
        assert_eq!(restored.name(), "scores");
        assert!(!restored.is_nullable());
    }

    #[test]
    fn field_def_round_trip_list_float64() {
        let inner = Arc::new(Field::new("val", DataType::Float64, true));
        let field = Field::new("measurements", DataType::List(inner), true);
        let def = FieldDef::from_arrow_field(&field);
        let restored = def.to_arrow_field().expect("should round-trip");
        assert_eq!(
            restored.data_type(),
            field.data_type(),
            "List(Float64) data type should round-trip"
        );
    }

    #[test]
    fn schema_def_round_trip_with_list_columns() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new(
                "tags",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                true,
            ),
            Field::new("amount", DataType::Float64, false),
        ]));

        let def = SchemaDef::from_arrow_schema(&schema);
        let restored = def.to_arrow_schema().expect("should round-trip");
        assert_eq!(
            schema, restored,
            "schema with List columns should round-trip through SchemaDef"
        );
    }

    #[test]
    fn catalog_round_trip_with_list_column() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "tags",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                true,
            ),
        ]));

        let mut catalog = Catalog::load(data_dir).expect("should load empty catalog");
        catalog
            .create_table("events", schema.clone())
            .expect("should create table");
        catalog.save().expect("should save catalog");

        // Reload and verify the List column survives.
        let loaded = Catalog::load(data_dir).expect("should load catalog");
        let table = loaded.get_table("events").expect("table should exist");
        assert_eq!(
            table.schema(),
            &schema,
            "schema with List column should survive catalog round-trip"
        );

        let tags_field = table
            .schema()
            .field_with_name("tags")
            .expect("tags field should exist");
        assert!(
            matches!(tags_field.data_type(), DataType::List(_)),
            "tags field should be List type after round-trip"
        );
    }

    #[test]
    fn schema_def_round_trip() {
        let schema = test_schema();
        let def = SchemaDef::from_arrow_schema(&schema);
        let restored = def.to_arrow_schema().expect("should round-trip");
        assert_eq!(
            schema, restored,
            "schema should round-trip through SchemaDef"
        );
    }

    // -- Catalog JSON serialization round-trip --

    #[test]
    fn catalog_save_and_load_round_trip() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        // Create a catalog with one table and one segment
        let mut catalog = Catalog::load(data_dir).expect("should load empty catalog");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");
        catalog
            .add_segment("events", test_segment("01ABC"))
            .expect("should add segment");
        catalog.save().expect("should save catalog");

        // Create a valid parquet file so segment passes startup validation.
        let parquet_path = data_dir
            .join("tables")
            .join("events")
            .join("01ABC")
            .join("data.parquet");
        write_valid_parquet(&parquet_path);

        // Reload and verify
        let loaded = Catalog::load(data_dir).expect("should load catalog");
        let table = loaded.get_table("events").expect("table should exist");
        assert_eq!(table.schema(), &test_schema());
        assert_eq!(table.segments().len(), 1);
        assert_eq!(table.segments()[0].id, "01ABC");
        assert_eq!(table.segments()[0].row_count, 1000);
        assert_eq!(table.segments()[0].size_bytes, 50_000);
    }

    #[test]
    fn catalog_load_missing_file_returns_empty() {
        let tmp = TempDir::new().expect("should create temp dir");
        let catalog = Catalog::load(tmp.path()).expect("should load empty catalog");
        assert!(catalog.list_tables().is_empty());
    }

    // -- create_table tests --

    #[test]
    fn create_table_success() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("orders", test_schema())
            .expect("should create table");

        let table = catalog.get_table("orders").expect("table should exist");
        assert_eq!(table.schema(), &test_schema());
        assert!(table.segments().is_empty());
    }

    #[test]
    fn create_table_duplicate_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("orders", test_schema())
            .expect("should create table");

        let result = catalog.create_table("orders", test_schema());
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("already exists"),
            "error should mention 'already exists'"
        );
    }

    // -- add_segment tests --

    #[test]
    fn add_segment_success() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        catalog
            .add_segment("events", test_segment("seg1"))
            .expect("should add first segment");
        catalog
            .add_segment("events", test_segment("seg2"))
            .expect("should add second segment");

        let table = catalog.get_table("events").expect("table should exist");
        assert_eq!(table.segments().len(), 2);
        assert_eq!(table.segments()[0].id, "seg1");
        assert_eq!(table.segments()[1].id, "seg2");
    }

    #[test]
    fn add_segment_missing_table_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let result = catalog.add_segment("nonexistent", test_segment("seg1"));
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("not found"),
            "error should mention 'not found'"
        );
    }

    // -- drop_table tests --

    #[test]
    fn drop_table_success() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        catalog.drop_table("events").expect("should drop table");
        assert!(catalog.get_table("events").is_none());
        assert!(catalog.list_tables().is_empty());
    }

    #[test]
    fn drop_table_missing_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let result = catalog.drop_table("nonexistent");
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("not found"),
            "error should mention 'not found'"
        );
    }

    // -- list_tables tests --

    #[test]
    fn list_tables_empty() {
        let tmp = TempDir::new().expect("should create temp dir");
        let catalog = Catalog::load(tmp.path()).expect("should load");
        assert!(catalog.list_tables().is_empty());
    }

    #[test]
    fn list_tables_multiple() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("alpha", test_schema())
            .expect("should create");
        catalog
            .create_table("beta", test_schema())
            .expect("should create");
        catalog
            .create_table("gamma", test_schema())
            .expect("should create");

        let mut names = catalog.list_tables();
        names.sort();
        assert_eq!(names, vec!["alpha", "beta", "gamma"]);
    }

    // -- Atomic save tests --

    #[test]
    fn atomic_save_no_temp_file_remains() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table("test", test_schema())
            .expect("should create table");
        catalog.save().expect("should save");

        // The temp file should not exist after save completes
        let temp_path = data_dir.join("catalog.json.tmp");
        assert!(
            !temp_path.exists(),
            "temp file should be cleaned up after atomic save"
        );

        // The catalog file should exist
        let catalog_path = data_dir.join("catalog.json");
        assert!(
            catalog_path.exists(),
            "catalog.json should exist after save"
        );
    }

    #[test]
    fn save_overwrites_previous_catalog() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        // Save with one table
        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table("first", test_schema())
            .expect("should create");
        catalog.save().expect("should save");

        // Save with a different table
        let mut catalog = Catalog::load(data_dir).expect("should reload");
        catalog
            .create_table("second", test_schema())
            .expect("should create");
        catalog.save().expect("should save");

        // Verify both tables are present
        let loaded = Catalog::load(data_dir).expect("should load final");
        let mut names = loaded.list_tables();
        names.sort();
        assert_eq!(names, vec!["first", "second"]);
    }

    // -- data_dir accessor test --

    #[test]
    fn data_dir_accessor() {
        let tmp = TempDir::new().expect("should create temp dir");
        let catalog = Catalog::load(tmp.path()).expect("should load");
        assert_eq!(catalog.data_dir(), tmp.path());
    }

    // -- validate_schema tests --

    #[test]
    fn validate_schema_new_table_always_passes() {
        let tmp = TempDir::new().expect("should create temp dir");
        let catalog = Catalog::load(tmp.path()).expect("should load");

        let schema = Schema::new(vec![
            Field::new("x", DataType::Int32, false),
            Field::new("y", DataType::Utf8, true),
        ]);
        let result = catalog.validate_schema("nonexistent", &schema);
        assert!(
            result.is_ok(),
            "validate_schema should pass for a table that does not exist"
        );
    }

    #[test]
    fn validate_schema_matching_schemas_pass() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        // Use the same schema — should pass.
        let result = catalog.validate_schema("events", &test_schema());
        assert!(
            result.is_ok(),
            "validate_schema should pass when schemas match exactly"
        );
    }

    #[test]
    fn validate_schema_different_field_names_fails() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        // Different field names: "id" → "user_id", "name" → "label"
        let different_names = Schema::new(vec![
            Field::new("user_id", DataType::Int64, false),
            Field::new("label", DataType::Utf8, true),
            Field::new("amount", DataType::Float64, false),
        ]);

        let result = catalog.validate_schema("events", &different_names);
        assert!(result.is_err(), "should reject different field names");

        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("missing field 'id'"),
            "error should mention missing field 'id', got: {err_msg}"
        );
        assert!(
            err_msg.contains("missing field 'name'"),
            "error should mention missing field 'name', got: {err_msg}"
        );
        assert!(
            err_msg.contains("unexpected field 'user_id'"),
            "error should mention unexpected field 'user_id', got: {err_msg}"
        );
        assert!(
            err_msg.contains("unexpected field 'label'"),
            "error should mention unexpected field 'label', got: {err_msg}"
        );
    }

    #[test]
    fn validate_schema_different_data_types_fails() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        // Same field names but wrong types: Int64 → Float64, Float64 → Int32
        let wrong_types = Schema::new(vec![
            Field::new("id", DataType::Float64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("amount", DataType::Int32, false),
        ]);

        let result = catalog.validate_schema("events", &wrong_types);
        assert!(result.is_err(), "should reject different data types");

        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("type mismatch for field 'id': expected Int64, got Float64"),
            "error should describe id type mismatch, got: {err_msg}"
        );
        assert!(
            err_msg.contains("type mismatch for field 'amount': expected Float64, got Int32"),
            "error should describe amount type mismatch, got: {err_msg}"
        );
    }

    #[test]
    fn validate_schema_different_field_count_fails() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        // Fewer fields than the table schema (3 vs 2).
        let fewer_fields = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]);

        let result = catalog.validate_schema("events", &fewer_fields);
        assert!(result.is_err(), "should reject different field count");

        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("field count mismatch: table has 3 fields, source has 2 fields"),
            "error should describe field count mismatch, got: {err_msg}"
        );
    }

    #[test]
    fn validate_schema_nullability_mismatch_fails() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        // Same names and types but different nullability on "name".
        let wrong_null = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false), // was true
            Field::new("amount", DataType::Float64, false),
        ]);

        let result = catalog.validate_schema("events", &wrong_null);
        assert!(result.is_err(), "should reject nullability mismatch");

        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("nullability mismatch for field 'name'"),
            "error should describe nullability mismatch, got: {err_msg}"
        );
    }

    #[test]
    fn validate_schema_extra_fields_fails() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        // Same fields plus an extra one.
        let extra = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("amount", DataType::Float64, false),
            Field::new("extra_col", DataType::Boolean, false),
        ]);

        let result = catalog.validate_schema("events", &extra);
        assert!(result.is_err(), "should reject extra fields");

        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("field count mismatch"),
            "error should describe field count mismatch, got: {err_msg}"
        );
        assert!(
            err_msg.contains("unexpected field 'extra_col'"),
            "error should mention unexpected extra_col, got: {err_msg}"
        );
    }

    // -- Segment metadata serialization --

    #[test]
    fn segment_metadata_serde_round_trip() {
        let segment = test_segment("01J5K9XYZABC");
        let json = serde_json::to_string(&segment).expect("should serialize");
        let restored: SegmentMetadata = serde_json::from_str(&json).expect("should deserialize");
        assert_eq!(segment, restored);
    }

    // -- Catalog JSON format verification --

    #[test]
    fn catalog_json_contains_expected_structure() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create");
        catalog
            .add_segment("events", test_segment("01ABC"))
            .expect("should add segment");
        catalog.save().expect("should save");

        let contents =
            std::fs::read_to_string(data_dir.join("catalog.json")).expect("should read file");
        let value: serde_json::Value = serde_json::from_str(&contents).expect("should parse JSON");

        // Verify top-level structure
        assert_eq!(value["version"], 1);
        assert!(value["tables"]["events"].is_object());

        // Verify schema fields
        let fields = &value["tables"]["events"]["schema"]["fields"];
        assert!(fields.is_array());
        assert_eq!(fields.as_array().expect("should be array").len(), 3);

        // Verify first field
        assert_eq!(fields[0]["name"], "id");
        assert_eq!(fields[0]["data_type"], "Int64");
        assert_eq!(fields[0]["nullable"], false);

        // Verify segments
        let segments = &value["tables"]["events"]["segments"];
        assert!(segments.is_array());
        assert_eq!(segments.as_array().expect("should be array").len(), 1);
        assert_eq!(segments[0]["id"], "01ABC");
        assert_eq!(segments[0]["row_count"], 1000);
        assert_eq!(segments[0]["size_bytes"], 50_000);
    }

    // -- Star-tree config in catalog tests --

    /// Helper: create a schema suitable for star-tree config tests.
    fn olap_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, true),
            Field::new("city", DataType::Utf8, true),
            Field::new("revenue", DataType::Float64, false),
            Field::new("impressions", DataType::Int64, false),
        ]))
    }

    /// Helper: create a valid `StarTreeConfig` for the olap_schema.
    fn test_star_tree_config() -> StarTreeConfig {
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

    #[test]
    fn catalog_round_trip_with_star_tree_config() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load empty catalog");
        let config = test_star_tree_config();
        catalog
            .create_table_with_config("analytics", olap_schema(), Some(config.clone()), None)
            .expect("should create table with star-tree config");
        catalog.save().expect("should save catalog");

        // Reload and verify
        let loaded = Catalog::load(data_dir).expect("should load catalog");
        let table = loaded.get_table("analytics").expect("table should exist");
        assert_eq!(
            table.star_tree_config.as_ref(),
            Some(&config),
            "star-tree config should survive catalog round-trip"
        );
    }

    #[test]
    fn catalog_round_trip_without_star_tree_config() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load empty catalog");
        catalog
            .create_table("events", test_schema())
            .expect("should create table without star-tree config");
        catalog.save().expect("should save catalog");

        // Reload and verify star_tree_config is None
        let loaded = Catalog::load(data_dir).expect("should load catalog");
        let table = loaded.get_table("events").expect("table should exist");
        assert!(
            table.star_tree_config.is_none(),
            "star-tree config should be None for table created without config"
        );
    }

    #[test]
    fn catalog_backward_compat_loads_old_format_without_star_tree_field() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        // Write a catalog JSON that does NOT include the star_tree_config field,
        // simulating a catalog file created before star-tree support was added.
        let old_format_json = r#"{
            "version": 1,
            "tables": {
                "legacy_table": {
                    "schema": {
                        "fields": [
                            {"name": "id", "data_type": "Int64", "nullable": false},
                            {"name": "value", "data_type": "Float64", "nullable": true}
                        ]
                    },
                    "segments": []
                }
            }
        }"#;

        std::fs::write(data_dir.join("catalog.json"), old_format_json)
            .expect("should write old format catalog");

        let loaded = Catalog::load(data_dir).expect("should load old format catalog");
        let table = loaded
            .get_table("legacy_table")
            .expect("legacy table should exist");
        assert!(
            table.star_tree_config.is_none(),
            "star-tree config should be None for old catalog without the field"
        );
        assert_eq!(table.schema().fields().len(), 2);
    }

    #[test]
    fn catalog_json_omits_star_tree_config_when_none() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table("plain", test_schema())
            .expect("should create table");
        catalog.save().expect("should save");

        let contents =
            std::fs::read_to_string(data_dir.join("catalog.json")).expect("should read file");
        let value: serde_json::Value = serde_json::from_str(&contents).expect("should parse JSON");

        // The star_tree_config field should not be present in the JSON
        // (skip_serializing_if = "Option::is_none").
        assert!(
            !value["tables"]["plain"]
                .as_object()
                .expect("table should be an object")
                .contains_key("star_tree_config"),
            "star_tree_config key should be absent from JSON when None"
        );
    }

    #[test]
    fn catalog_json_includes_star_tree_config_when_present() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table_with_config(
                "analytics",
                olap_schema(),
                Some(test_star_tree_config()),
                None,
            )
            .expect("should create table");
        catalog.save().expect("should save");

        let contents =
            std::fs::read_to_string(data_dir.join("catalog.json")).expect("should read file");
        let value: serde_json::Value = serde_json::from_str(&contents).expect("should parse JSON");

        let stc = &value["tables"]["analytics"]["star_tree_config"];
        assert!(
            stc.is_object(),
            "star_tree_config should be present in JSON when set"
        );

        let dims = stc["dimensions_split_order"]
            .as_array()
            .expect("dimensions should be array");
        assert_eq!(dims[0], "country");
        assert_eq!(dims[1], "city");

        let metrics = stc["metric_aggregations"]
            .as_array()
            .expect("metrics should be array");
        assert_eq!(metrics[0]["column"], "revenue");
        assert_eq!(metrics[0]["functions"][0], "SUM");
        assert_eq!(metrics[0]["functions"][1], "COUNT");
        assert_eq!(metrics[1]["column"], "*");
        assert_eq!(metrics[1]["functions"][0], "COUNT");

        assert_eq!(stc["max_leaf_records"], 10_000);
    }

    #[test]
    fn create_table_with_config_rejects_invalid_star_tree_config() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let invalid_config = StarTreeConfig {
            dimensions_split_order: vec!["nonexistent_dim".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "revenue".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let result = catalog.create_table_with_config(
            "analytics",
            olap_schema(),
            Some(invalid_config),
            None,
        );
        assert!(result.is_err(), "should reject invalid star-tree config");

        let err = result.unwrap_err();
        let err_msg = format!("{err:#}");
        assert!(
            err_msg.contains("nonexistent_dim"),
            "error should mention the invalid dimension, got: {err_msg}"
        );

        // Table should NOT have been created.
        assert!(
            catalog.get_table("analytics").is_none(),
            "table should not exist after failed creation"
        );
    }

    #[test]
    fn create_table_with_config_rejects_non_numeric_metric() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let bad_metric_config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "city".to_owned(), // Utf8, not numeric
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let result = catalog.create_table_with_config(
            "analytics",
            olap_schema(),
            Some(bad_metric_config),
            None,
        );
        assert!(result.is_err(), "should reject non-numeric metric column");

        let err = result.unwrap_err();
        let err_msg = format!("{err:#}");
        assert!(
            err_msg.contains("non-numeric type"),
            "error should mention non-numeric type, got: {err_msg}"
        );
    }

    // -- set_star_tree_config tests --

    #[test]
    fn set_star_tree_config_on_existing_table() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table("analytics", olap_schema())
            .expect("should create table");

        // Initially None.
        assert!(
            catalog
                .get_table("analytics")
                .unwrap()
                .star_tree_config()
                .is_none(),
            "star-tree config should be None initially"
        );

        // Set config.
        let config = test_star_tree_config();
        catalog
            .set_star_tree_config("analytics", config.clone())
            .expect("should set star-tree config");

        assert_eq!(
            catalog.get_table("analytics").unwrap().star_tree_config(),
            Some(&config),
            "star-tree config should be set"
        );

        // Round-trip through save/load.
        catalog.save().expect("should save");
        let loaded = Catalog::load(data_dir).expect("should load");
        assert_eq!(
            loaded.get_table("analytics").unwrap().star_tree_config(),
            Some(&config),
            "star-tree config should survive round-trip"
        );
    }

    #[test]
    fn set_star_tree_config_missing_table_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let config = test_star_tree_config();
        let result = catalog.set_star_tree_config("nonexistent", config);
        assert!(result.is_err(), "should fail for missing table");
        assert!(
            result.unwrap_err().to_string().contains("not found"),
            "error should mention 'not found'"
        );
    }

    #[test]
    fn set_star_tree_config_rejects_invalid_config() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("analytics", olap_schema())
            .expect("should create table");

        let bad_config = StarTreeConfig {
            dimensions_split_order: vec!["nonexistent_dim".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "revenue".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let result = catalog.set_star_tree_config("analytics", bad_config);
        assert!(result.is_err(), "should reject invalid star-tree config");

        // Config should remain None.
        assert!(
            catalog
                .get_table("analytics")
                .unwrap()
                .star_tree_config()
                .is_none(),
            "star-tree config should not be set after failed validation"
        );
    }

    // -- Ingestion config persistence tests --

    /// Helper: create an `IngestionConfig` for testing.
    fn test_ingestion_config(table_name: &str) -> IngestionConfig {
        IngestionConfig::new(
            "localhost:9092".to_owned(),
            "events-topic".to_owned(),
            table_name.to_owned(),
            format!("rust-olap-{table_name}"),
        )
    }

    #[test]
    fn set_and_get_ingestion_config() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        // Initially None.
        assert!(
            catalog
                .get_table("events")
                .expect("table should exist")
                .ingestion_config()
                .is_none(),
            "ingestion_config should be None initially"
        );

        // Set config.
        let config = test_ingestion_config("events");
        catalog
            .set_ingestion_config("events", config.clone())
            .expect("should set ingestion config");

        let stored = catalog
            .get_table("events")
            .expect("table should exist")
            .ingestion_config()
            .expect("ingestion config should be set");
        assert_eq!(stored.kafka_brokers, "localhost:9092");
        assert_eq!(stored.topic, "events-topic");
        assert_eq!(stored.table_name, "events");
        assert_eq!(stored.group_id, "rust-olap-events");
    }

    #[test]
    fn clear_ingestion_config() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        catalog
            .set_ingestion_config("events", test_ingestion_config("events"))
            .expect("should set");
        assert!(
            catalog
                .get_table("events")
                .unwrap()
                .ingestion_config()
                .is_some(),
            "should be set"
        );

        catalog
            .clear_ingestion_config("events")
            .expect("should clear");
        assert!(
            catalog
                .get_table("events")
                .unwrap()
                .ingestion_config()
                .is_none(),
            "should be None after clear"
        );
    }

    #[test]
    fn set_ingestion_config_missing_table_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let result = catalog.set_ingestion_config("nonexistent", test_ingestion_config("x"));
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("not found"),
            "error should mention 'not found'"
        );
    }

    #[test]
    fn clear_ingestion_config_missing_table_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let result = catalog.clear_ingestion_config("nonexistent");
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("not found"),
            "error should mention 'not found'"
        );
    }

    #[test]
    fn ingestion_config_round_trip_through_catalog() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        let mut config = test_ingestion_config("events");
        config.max_rows_per_segment = 50_000;
        config.max_segment_duration = Some(std::time::Duration::from_secs(120));
        catalog
            .set_ingestion_config("events", config)
            .expect("should set");
        catalog.save().expect("should save");

        // Reload and verify.
        let loaded = Catalog::load(data_dir).expect("should load");
        let stored = loaded
            .get_table("events")
            .expect("table should exist")
            .ingestion_config()
            .expect("ingestion config should survive round-trip");
        assert_eq!(stored.kafka_brokers, "localhost:9092");
        assert_eq!(stored.topic, "events-topic");
        assert_eq!(stored.table_name, "events");
        assert_eq!(stored.group_id, "rust-olap-events");
        assert_eq!(stored.max_rows_per_segment, 50_000);
        assert_eq!(
            stored.max_segment_duration,
            Some(std::time::Duration::from_secs(120))
        );
    }

    #[test]
    fn ingestion_config_none_omitted_from_json() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table("plain", test_schema())
            .expect("should create");
        catalog.save().expect("should save");

        let contents =
            std::fs::read_to_string(data_dir.join("catalog.json")).expect("should read file");
        let value: serde_json::Value = serde_json::from_str(&contents).expect("should parse JSON");
        assert!(
            !value["tables"]["plain"]
                .as_object()
                .expect("table should be an object")
                .contains_key("ingestion_config"),
            "ingestion_config key should be absent from JSON when None"
        );
    }

    #[test]
    fn ingestion_config_present_in_json_when_set() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create");
        catalog
            .set_ingestion_config("events", test_ingestion_config("events"))
            .expect("should set");
        catalog.save().expect("should save");

        let contents =
            std::fs::read_to_string(data_dir.join("catalog.json")).expect("should read file");
        let value: serde_json::Value = serde_json::from_str(&contents).expect("should parse JSON");

        let ic = &value["tables"]["events"]["ingestion_config"];
        assert!(
            ic.is_object(),
            "ingestion_config should be present in JSON when set"
        );
        assert_eq!(ic["kafka_brokers"], "localhost:9092");
        assert_eq!(ic["topic"], "events-topic");
        assert_eq!(ic["group_id"], "rust-olap-events");
        assert_eq!(ic["format"], "json");
    }

    #[test]
    fn catalog_backward_compat_loads_old_format_without_ingestion_config() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        // Simulate an old-format catalog without `ingestion_config`.
        let old_json = r#"{
            "version": 1,
            "tables": {
                "legacy": {
                    "schema": {
                        "fields": [
                            {"name": "id", "data_type": "Int64", "nullable": false}
                        ]
                    },
                    "segments": []
                }
            }
        }"#;
        std::fs::write(data_dir.join("catalog.json"), old_json)
            .expect("should write old format catalog");

        let loaded = Catalog::load(data_dir).expect("should load old format");
        let table = loaded.get_table("legacy").expect("table should exist");
        assert!(
            table.ingestion_config().is_none(),
            "ingestion_config should be None for old catalog format"
        );
    }

    #[test]
    fn ingestion_config_def_round_trip_serde() {
        let def = IngestionConfigDef {
            kafka_brokers: "broker:9092".to_owned(),
            topic: "clicks".to_owned(),
            group_id: "my-group".to_owned(),
            max_rows_per_segment: 25_000,
            max_segment_duration_secs: Some(300),
            max_segment_bytes_mb: Some(256),
            format: "json".to_owned(),
        };

        let json = serde_json::to_string(&def).expect("should serialize");
        let restored: IngestionConfigDef = serde_json::from_str(&json).expect("should deserialize");
        assert_eq!(def, restored);
    }

    // -- Segment index metadata tests --

    #[test]
    fn segment_metadata_with_index_fields_round_trip() {
        let indexed_at = Utc.with_ymd_and_hms(2026, 5, 29, 12, 0, 0).unwrap();
        let segment = SegmentMetadata {
            id: "seg-indexed".to_owned(),
            row_count: 5000,
            size_bytes: 100_000,
            created_at: Utc.with_ymd_and_hms(2026, 5, 28, 10, 30, 0).unwrap(),
            index_config_hash: Some("abc123def456".to_owned()),
            index_size_bytes: Some(8_192),
            indexed_at: Some(indexed_at),
            invalid_row_count: None,
            inverted_index_hash: None,
            bloom_filter_hash: None,
            range_index_hash: None,
            parquet_location: None,
        };

        let json = serde_json::to_string(&segment).expect("should serialize");
        let restored: SegmentMetadata = serde_json::from_str(&json).expect("should deserialize");
        assert_eq!(
            segment, restored,
            "segment with index fields should round-trip"
        );
    }

    #[test]
    fn segment_metadata_without_index_fields_deserializes_as_none() {
        // Simulate a segment JSON from before index tracking was added.
        let old_json = r#"{
            "id": "seg-old",
            "row_count": 1000,
            "size_bytes": 50000,
            "created_at": "2026-05-28T10:30:00Z"
        }"#;

        let segment: SegmentMetadata =
            serde_json::from_str(old_json).expect("should deserialize old format");
        assert_eq!(segment.id, "seg-old");
        assert_eq!(segment.row_count, 1000);
        assert!(
            segment.index_config_hash.is_none(),
            "index_config_hash should default to None"
        );
        assert!(
            segment.index_size_bytes.is_none(),
            "index_size_bytes should default to None"
        );
        assert!(
            segment.indexed_at.is_none(),
            "indexed_at should default to None"
        );
    }

    #[test]
    fn segment_metadata_none_index_fields_omitted_from_json() {
        let segment = test_segment("seg-plain");
        let json = serde_json::to_string(&segment).expect("should serialize");
        let value: serde_json::Value = serde_json::from_str(&json).expect("should parse JSON");
        let obj = value.as_object().expect("should be an object");

        assert!(
            !obj.contains_key("index_config_hash"),
            "index_config_hash should be absent when None"
        );
        assert!(
            !obj.contains_key("index_size_bytes"),
            "index_size_bytes should be absent when None"
        );
        assert!(
            !obj.contains_key("indexed_at"),
            "indexed_at should be absent when None"
        );
    }

    #[test]
    fn catalog_backward_compat_loads_old_segments_without_index_fields() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        // Simulate an old catalog where segments lack index tracking fields.
        let old_json = r#"{
            "version": 1,
            "tables": {
                "events": {
                    "schema": {
                        "fields": [
                            {"name": "id", "data_type": "Int64", "nullable": false}
                        ]
                    },
                    "segments": [
                        {
                            "id": "seg-legacy",
                            "row_count": 2000,
                            "size_bytes": 80000,
                            "created_at": "2026-05-28T10:30:00Z"
                        }
                    ]
                }
            }
        }"#;
        std::fs::write(data_dir.join("catalog.json"), old_json)
            .expect("should write old format catalog");

        // Create a valid parquet file so segment passes startup validation.
        let parquet_path = data_dir
            .join("tables")
            .join("events")
            .join("seg-legacy")
            .join("data.parquet");
        write_valid_parquet(&parquet_path);

        let loaded = Catalog::load(data_dir).expect("should load old format catalog");
        let table = loaded.get_table("events").expect("table should exist");
        assert_eq!(table.segments().len(), 1);

        let seg = &table.segments()[0];
        assert_eq!(seg.id, "seg-legacy");
        assert!(
            seg.index_config_hash.is_none(),
            "index_config_hash should be None for old segment"
        );
        assert!(
            seg.index_size_bytes.is_none(),
            "index_size_bytes should be None for old segment"
        );
        assert!(
            seg.indexed_at.is_none(),
            "indexed_at should be None for old segment"
        );
    }

    #[test]
    fn catalog_round_trip_with_index_fields() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let indexed_at = Utc.with_ymd_and_hms(2026, 5, 29, 14, 0, 0).unwrap();
        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");
        catalog
            .add_segment("events", test_segment("seg1"))
            .expect("should add segment");
        catalog
            .update_segment_index("events", "seg1", "hash42", 4096, indexed_at)
            .expect("should update segment index");
        catalog.save().expect("should save");

        // Create a valid parquet file so segment passes startup validation.
        let parquet_path = data_dir
            .join("tables")
            .join("events")
            .join("seg1")
            .join("data.parquet");
        write_valid_parquet(&parquet_path);

        // Reload and verify index fields survived.
        let loaded = Catalog::load(data_dir).expect("should load catalog");
        let seg = &loaded
            .get_table("events")
            .expect("table should exist")
            .segments()[0];
        assert_eq!(seg.index_config_hash.as_deref(), Some("hash42"));
        assert_eq!(seg.index_size_bytes, Some(4096));
        assert_eq!(seg.indexed_at, Some(indexed_at));
    }

    // -- update_segment_index tests --

    #[test]
    fn update_segment_index_success() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");
        catalog
            .add_segment("events", test_segment("seg1"))
            .expect("should add segment");

        let ts = Utc.with_ymd_and_hms(2026, 5, 29, 15, 0, 0).unwrap();
        catalog
            .update_segment_index("events", "seg1", "cfg_hash", 16_384, ts)
            .expect("should update segment index");

        let seg = &catalog.get_table("events").unwrap().segments()[0];
        assert_eq!(seg.index_config_hash.as_deref(), Some("cfg_hash"));
        assert_eq!(seg.index_size_bytes, Some(16_384));
        assert_eq!(seg.indexed_at, Some(ts));
    }

    #[test]
    fn update_segment_index_missing_table_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let ts = Utc::now();
        let result = catalog.update_segment_index("nonexistent", "seg1", "h", 0, ts);
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("not found"),
            "error should mention 'not found'"
        );
    }

    #[test]
    fn update_segment_index_missing_segment_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        let ts = Utc::now();
        let result = catalog.update_segment_index("events", "nonexistent", "h", 0, ts);
        assert!(result.is_err());

        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("segment 'nonexistent' not found"),
            "error should mention missing segment, got: {err_msg}"
        );
    }

    #[test]
    fn update_segment_index_overwrites_previous_values() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");
        catalog
            .add_segment("events", test_segment("seg1"))
            .expect("should add segment");

        let ts1 = Utc.with_ymd_and_hms(2026, 5, 29, 10, 0, 0).unwrap();
        catalog
            .update_segment_index("events", "seg1", "hash_v1", 1000, ts1)
            .expect("should set first index");

        let ts2 = Utc.with_ymd_and_hms(2026, 5, 29, 12, 0, 0).unwrap();
        catalog
            .update_segment_index("events", "seg1", "hash_v2", 2000, ts2)
            .expect("should overwrite with second index");

        let seg = &catalog.get_table("events").unwrap().segments()[0];
        assert_eq!(seg.index_config_hash.as_deref(), Some("hash_v2"));
        assert_eq!(seg.index_size_bytes, Some(2000));
        assert_eq!(seg.indexed_at, Some(ts2));
    }

    // -- clear_segment_index tests --

    #[test]
    fn clear_segment_index_success() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");
        catalog
            .add_segment("events", test_segment("seg1"))
            .expect("should add segment");

        let ts = Utc.with_ymd_and_hms(2026, 5, 29, 15, 0, 0).unwrap();
        catalog
            .update_segment_index("events", "seg1", "hash", 4096, ts)
            .expect("should set index");

        // Verify it's set.
        let seg = &catalog.get_table("events").unwrap().segments()[0];
        assert!(
            seg.index_config_hash.is_some(),
            "should be set before clear"
        );

        // Clear it.
        catalog
            .clear_segment_index("events", "seg1")
            .expect("should clear segment index");

        let seg = &catalog.get_table("events").unwrap().segments()[0];
        assert!(
            seg.index_config_hash.is_none(),
            "index_config_hash should be None after clear"
        );
        assert!(
            seg.index_size_bytes.is_none(),
            "index_size_bytes should be None after clear"
        );
        assert!(
            seg.indexed_at.is_none(),
            "indexed_at should be None after clear"
        );
    }

    #[test]
    fn clear_segment_index_missing_table_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let result = catalog.clear_segment_index("nonexistent", "seg1");
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("not found"),
            "error should mention 'not found'"
        );
    }

    #[test]
    fn clear_segment_index_missing_segment_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        let result = catalog.clear_segment_index("events", "nonexistent");
        assert!(result.is_err());

        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("segment 'nonexistent' not found"),
            "error should mention missing segment, got: {err_msg}"
        );
    }

    #[test]
    fn clear_segment_index_is_idempotent() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");
        catalog
            .add_segment("events", test_segment("seg1"))
            .expect("should add segment");

        // Clear on a segment that was never indexed — should succeed.
        catalog
            .clear_segment_index("events", "seg1")
            .expect("should clear even when already None");

        let seg = &catalog.get_table("events").unwrap().segments()[0];
        assert!(seg.index_config_hash.is_none());
        assert!(seg.index_size_bytes.is_none());
        assert!(seg.indexed_at.is_none());
    }

    // -- clear_star_tree_config tests --

    #[test]
    fn clear_star_tree_config_success() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table_with_config(
                "analytics",
                olap_schema(),
                Some(test_star_tree_config()),
                None,
            )
            .expect("should create table with config");

        assert!(
            catalog
                .get_table("analytics")
                .unwrap()
                .star_tree_config()
                .is_some(),
            "config should be set initially"
        );

        catalog
            .clear_star_tree_config("analytics")
            .expect("should clear star-tree config");

        assert!(
            catalog
                .get_table("analytics")
                .unwrap()
                .star_tree_config()
                .is_none(),
            "star-tree config should be None after clear"
        );
    }

    #[test]
    fn clear_star_tree_config_missing_table_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let result = catalog.clear_star_tree_config("nonexistent");
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("not found"),
            "error should mention 'not found'"
        );
    }

    #[test]
    fn clear_star_tree_config_is_idempotent() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("plain", test_schema())
            .expect("should create table without config");

        // Clear on a table that never had a config — should succeed.
        catalog
            .clear_star_tree_config("plain")
            .expect("should clear even when already None");

        assert!(
            catalog
                .get_table("plain")
                .unwrap()
                .star_tree_config()
                .is_none(),
            "star-tree config should remain None"
        );
    }

    #[test]
    fn clear_star_tree_config_round_trip() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table_with_config(
                "analytics",
                olap_schema(),
                Some(test_star_tree_config()),
                None,
            )
            .expect("should create table with config");
        catalog
            .clear_star_tree_config("analytics")
            .expect("should clear config");
        catalog.save().expect("should save");

        // Reload and verify the config is still None.
        let loaded = Catalog::load(data_dir).expect("should load catalog");
        assert!(
            loaded
                .get_table("analytics")
                .unwrap()
                .star_tree_config()
                .is_none(),
            "star-tree config should be None after round-trip"
        );

        // Verify it's omitted from the JSON.
        let contents =
            std::fs::read_to_string(data_dir.join("catalog.json")).expect("should read file");
        let value: serde_json::Value = serde_json::from_str(&contents).expect("should parse JSON");
        assert!(
            !value["tables"]["analytics"]
                .as_object()
                .expect("table should be an object")
                .contains_key("star_tree_config"),
            "star_tree_config should be absent from JSON after clear"
        );
    }

    // -- Transform config tests --

    /// Helper: create a schema with a timestamp column for transform tests.
    fn ts_schema() -> SchemaRef {
        use datafusion::arrow::datatypes::TimeUnit;
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "event_time",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("value", DataType::Float64, false),
        ]))
    }

    /// Helper: create transform configs for testing.
    fn test_transform_configs() -> Vec<TransformConfig> {
        use crate::ingestion::transform::TransformFunction;
        vec![
            TransformConfig::legacy(
                "event_time",
                "event_date",
                TransformFunction::DateFromTimestamp,
            ),
            TransformConfig::legacy(
                "event_time",
                "event_hour",
                TransformFunction::HourFromTimestamp,
            ),
        ]
    }

    #[test]
    fn set_and_get_transform_configs() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", ts_schema())
            .expect("should create table");

        // Initially None.
        assert!(
            catalog
                .get_table("events")
                .unwrap()
                .transform_configs()
                .is_none(),
            "transform_configs should be None initially"
        );

        // Set configs.
        let configs = test_transform_configs();
        catalog
            .set_transform_configs("events", configs.clone())
            .expect("should set transform configs");

        let stored = catalog
            .get_table("events")
            .unwrap()
            .transform_configs()
            .expect("transform_configs should be set");
        assert_eq!(stored.len(), 2);
        assert_eq!(stored[0].derived_column, "event_date");
        assert_eq!(stored[1].derived_column, "event_hour");
    }

    #[test]
    fn clear_transform_configs() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", ts_schema())
            .expect("should create table");

        catalog
            .set_transform_configs("events", test_transform_configs())
            .expect("should set");
        assert!(
            catalog
                .get_table("events")
                .unwrap()
                .transform_configs()
                .is_some(),
            "should be set"
        );

        catalog
            .clear_transform_configs("events")
            .expect("should clear");
        assert!(
            catalog
                .get_table("events")
                .unwrap()
                .transform_configs()
                .is_none(),
            "should be None after clear"
        );
    }

    #[test]
    fn transform_configs_round_trip_through_catalog() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table("events", ts_schema())
            .expect("should create table");

        catalog
            .set_transform_configs("events", test_transform_configs())
            .expect("should set");
        catalog.save().expect("should save");

        // Reload and verify.
        let loaded = Catalog::load(data_dir).expect("should load");
        let stored = loaded
            .get_table("events")
            .expect("table should exist")
            .transform_configs()
            .expect("transform_configs should survive round-trip");
        assert_eq!(stored.len(), 2);
        assert_eq!(stored[0].derived_column, "event_date");
        assert_eq!(stored[1].derived_column, "event_hour");
    }

    #[test]
    fn transform_configs_none_omitted_from_json() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table("plain", test_schema())
            .expect("should create");
        catalog.save().expect("should save");

        let contents =
            std::fs::read_to_string(data_dir.join("catalog.json")).expect("should read file");
        let value: serde_json::Value = serde_json::from_str(&contents).expect("should parse JSON");
        assert!(
            !value["tables"]["plain"]
                .as_object()
                .expect("table should be an object")
                .contains_key("transform_configs"),
            "transform_configs key should be absent from JSON when None"
        );
    }

    #[test]
    fn transform_configs_present_in_json_when_set() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table("events", ts_schema())
            .expect("should create");
        catalog
            .set_transform_configs("events", test_transform_configs())
            .expect("should set");
        catalog.save().expect("should save");

        let contents =
            std::fs::read_to_string(data_dir.join("catalog.json")).expect("should read file");
        let value: serde_json::Value = serde_json::from_str(&contents).expect("should parse JSON");

        let tc = &value["tables"]["events"]["transform_configs"];
        assert!(
            tc.is_array(),
            "transform_configs should be present in JSON when set"
        );
        let arr = tc.as_array().expect("should be array");
        assert_eq!(arr.len(), 2);
        assert_eq!(arr[0]["derived_column"], "event_date");
        assert_eq!(arr[0]["function"], "DATE_FROM_TIMESTAMP");
        assert_eq!(arr[1]["derived_column"], "event_hour");
        assert_eq!(arr[1]["function"], "HOUR_FROM_TIMESTAMP");
    }

    #[test]
    fn catalog_backward_compat_loads_old_format_without_transform_configs() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        // Simulate an old-format catalog without `transform_configs`.
        let old_json = r#"{
            "version": 1,
            "tables": {
                "legacy": {
                    "schema": {
                        "fields": [
                            {"name": "id", "data_type": "Int64", "nullable": false}
                        ]
                    },
                    "segments": []
                }
            }
        }"#;
        std::fs::write(data_dir.join("catalog.json"), old_json)
            .expect("should write old format catalog");

        let loaded = Catalog::load(data_dir).expect("should load old format");
        let table = loaded.get_table("legacy").expect("table should exist");
        assert!(
            table.transform_configs().is_none(),
            "transform_configs should be None for old catalog format"
        );
    }

    #[test]
    fn set_transform_configs_missing_table_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let result = catalog.set_transform_configs("nonexistent", test_transform_configs());
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("not found"),
            "error should mention 'not found'"
        );
    }

    #[test]
    fn set_transform_configs_rejects_invalid_source_column() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", ts_schema())
            .expect("should create table");

        let bad_configs = vec![TransformConfig::legacy(
            "nonexistent",
            "out",
            crate::ingestion::transform::TransformFunction::DateFromTimestamp,
        )];

        let result = catalog.set_transform_configs("events", bad_configs);
        assert!(result.is_err(), "should reject non-existent source column");

        // Config should NOT be set.
        assert!(
            catalog
                .get_table("events")
                .unwrap()
                .transform_configs()
                .is_none(),
            "transform_configs should not be set after failed validation"
        );
    }

    // -- Derived column schema projection tests (FLA-4 fix) --

    #[test]
    fn set_transform_configs_updates_runtime_schema_with_derived_columns() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", ts_schema())
            .expect("should create table");

        // Before transforms: 3 fields (id, event_time, value).
        assert_eq!(
            catalog.get_table("events").unwrap().schema().fields().len(),
            3,
            "should have 3 base fields before transforms"
        );

        catalog
            .set_transform_configs("events", test_transform_configs())
            .expect("should set transform configs");

        // After transforms: 5 fields (base 3 + event_date + event_hour).
        let schema = catalog.get_table("events").unwrap().schema().clone();
        assert_eq!(
            schema.fields().len(),
            5,
            "should have 5 fields after setting transforms"
        );
        assert!(
            schema.field_with_name("event_date").is_ok(),
            "schema should include derived column 'event_date'"
        );
        assert!(
            schema.field_with_name("event_hour").is_ok(),
            "schema should include derived column 'event_hour'"
        );
        assert_eq!(
            *schema.field_with_name("event_date").unwrap().data_type(),
            DataType::Utf8,
            "derived column 'event_date' should be Utf8"
        );
    }

    #[test]
    fn clear_transform_configs_reverts_schema_to_base() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", ts_schema())
            .expect("should create table");

        let original_schema = catalog.get_table("events").unwrap().schema().clone();

        catalog
            .set_transform_configs("events", test_transform_configs())
            .expect("should set transforms");
        assert_eq!(
            catalog.get_table("events").unwrap().schema().fields().len(),
            5,
            "should have 5 fields with transforms"
        );

        catalog
            .clear_transform_configs("events")
            .expect("should clear transforms");

        let reverted_schema = catalog.get_table("events").unwrap().schema().clone();
        assert_eq!(
            reverted_schema, original_schema,
            "schema should revert to original base schema after clearing transforms"
        );
        assert_eq!(
            reverted_schema.fields().len(),
            3,
            "should have 3 base fields after clearing transforms"
        );
    }

    #[test]
    fn validate_schema_passes_with_derived_columns() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", ts_schema())
            .expect("should create table");
        catalog
            .set_transform_configs("events", test_transform_configs())
            .expect("should set transforms");

        // Build a segment schema that includes the derived columns (as would be
        // produced by apply_transforms during ingestion).
        let full_schema = catalog.get_table("events").unwrap().schema();
        let result = catalog.validate_schema("events", full_schema);
        assert!(
            result.is_ok(),
            "validate_schema should pass when segment has derived columns matching the table schema"
        );
    }

    #[test]
    fn star_tree_config_accepts_derived_columns_as_dimensions() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        // Create a table with a timestamp + metric columns.
        let schema = Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, true),
            Field::new(
                "event_time",
                DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Millisecond, None),
                false,
            ),
            Field::new("revenue", DataType::Float64, false),
        ]));
        catalog
            .create_table("analytics", schema)
            .expect("should create table");

        // Set transforms to derive event_date from event_time.
        let transforms = vec![TransformConfig::legacy(
            "event_time",
            "event_date",
            crate::ingestion::transform::TransformFunction::DateFromTimestamp,
        )];
        catalog
            .set_transform_configs("analytics", transforms)
            .expect("should set transforms");

        // Now set star-tree config using derived column 'event_date' as a dimension.
        let star_tree = StarTreeConfig {
            dimensions_split_order: vec![
                "country".to_owned(),
                "event_date".to_owned(), // derived column
            ],
            metric_aggregations: vec![MetricAggregation {
                column: "revenue".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let result = catalog.set_star_tree_config("analytics", star_tree);
        assert!(
            result.is_ok(),
            "star-tree config should accept derived columns as dimensions, got: {:?}",
            result.err()
        );
    }

    #[test]
    fn catalog_round_trip_preserves_derived_schema_at_runtime() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table("events", ts_schema())
            .expect("should create table");
        catalog
            .set_transform_configs("events", test_transform_configs())
            .expect("should set transforms");

        // Runtime schema should include derived columns.
        assert_eq!(
            catalog.get_table("events").unwrap().schema().fields().len(),
            5,
            "runtime schema should include derived columns before save"
        );

        catalog.save().expect("should save");

        // On-disk schema should only have base fields.
        let contents =
            std::fs::read_to_string(data_dir.join("catalog.json")).expect("should read file");
        let value: serde_json::Value = serde_json::from_str(&contents).expect("should parse JSON");
        let disk_fields = value["tables"]["events"]["schema"]["fields"]
            .as_array()
            .expect("should be array");
        assert_eq!(
            disk_fields.len(),
            3,
            "on-disk schema should have only base fields (3), not derived"
        );

        // Reload and verify runtime schema includes derived columns again.
        let loaded = Catalog::load(data_dir).expect("should load catalog");
        let table = loaded.get_table("events").expect("table should exist");
        assert_eq!(
            table.schema().fields().len(),
            5,
            "runtime schema should include derived columns after reload"
        );
        assert!(
            table.schema().field_with_name("event_date").is_ok(),
            "reloaded schema should include derived column 'event_date'"
        );
        assert!(
            table.schema().field_with_name("event_hour").is_ok(),
            "reloaded schema should include derived column 'event_hour'"
        );
    }

    // -- remove_segment tests --

    #[test]
    fn remove_segment_success() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");
        catalog
            .add_segment("events", test_segment("seg1"))
            .expect("should add seg1");
        catalog
            .add_segment("events", test_segment("seg2"))
            .expect("should add seg2");

        assert_eq!(
            catalog.get_table("events").unwrap().segments().len(),
            2,
            "should have 2 segments before removal"
        );

        catalog
            .remove_segment("events", "seg1")
            .expect("should remove seg1");

        let segments = catalog.get_table("events").unwrap().segments();
        assert_eq!(segments.len(), 1, "should have 1 segment after removal");
        assert_eq!(segments[0].id, "seg2", "remaining segment should be seg2");
    }

    #[test]
    fn remove_segment_nonexistent_segment_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");
        catalog
            .add_segment("events", test_segment("seg1"))
            .expect("should add segment");

        let result = catalog.remove_segment("events", "nonexistent");
        assert!(result.is_err(), "should fail for nonexistent segment");
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("segment 'nonexistent' not found"),
            "error should mention missing segment"
        );
    }

    #[test]
    fn remove_segment_nonexistent_table_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let result = catalog.remove_segment("nonexistent", "seg1");
        assert!(result.is_err(), "should fail for nonexistent table");
        assert!(
            result.unwrap_err().to_string().contains("not found"),
            "error should mention 'not found'"
        );
    }

    // -- retention_period tests --

    #[test]
    fn set_and_get_retention_period() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        // Initially None.
        assert!(
            catalog
                .get_table("events")
                .unwrap()
                .retention_period()
                .is_none(),
            "retention_period should be None initially"
        );

        // Set retention period.
        let period = chrono::Duration::try_days(90).expect("valid duration");
        catalog
            .set_retention_period("events", period)
            .expect("should set retention period");

        let stored = catalog
            .get_table("events")
            .unwrap()
            .retention_period()
            .expect("retention_period should be set");
        assert_eq!(
            stored.num_seconds(),
            90 * 24 * 3600,
            "retention period should be 90 days in seconds"
        );
    }

    #[test]
    fn clear_retention_period() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        let period = chrono::Duration::try_hours(24).expect("valid duration");
        catalog
            .set_retention_period("events", period)
            .expect("should set");
        assert!(
            catalog
                .get_table("events")
                .unwrap()
                .retention_period()
                .is_some(),
            "should be set"
        );

        catalog
            .clear_retention_period("events")
            .expect("should clear");
        assert!(
            catalog
                .get_table("events")
                .unwrap()
                .retention_period()
                .is_none(),
            "should be None after clear"
        );
    }

    #[test]
    fn set_retention_period_missing_table_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let period = chrono::Duration::try_days(7).expect("valid duration");
        let result = catalog.set_retention_period("nonexistent", period);
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("not found"),
            "error should mention 'not found'"
        );
    }

    #[test]
    fn clear_retention_period_missing_table_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let result = catalog.clear_retention_period("nonexistent");
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("not found"),
            "error should mention 'not found'"
        );
    }

    #[test]
    fn retention_period_round_trip_through_catalog() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        let period = chrono::Duration::try_days(30).expect("valid duration");
        catalog
            .set_retention_period("events", period)
            .expect("should set");
        catalog.save().expect("should save");

        // Reload and verify.
        let loaded = Catalog::load(data_dir).expect("should load");
        let stored = loaded
            .get_table("events")
            .expect("table should exist")
            .retention_period()
            .expect("retention_period should survive round-trip");
        assert_eq!(
            stored.num_seconds(),
            30 * 24 * 3600,
            "retention period should be 30 days after round-trip"
        );
    }

    #[test]
    fn retention_period_none_omitted_from_json() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table("plain", test_schema())
            .expect("should create");
        catalog.save().expect("should save");

        let contents =
            std::fs::read_to_string(data_dir.join("catalog.json")).expect("should read file");
        let value: serde_json::Value = serde_json::from_str(&contents).expect("should parse JSON");
        assert!(
            !value["tables"]["plain"]
                .as_object()
                .expect("table should be an object")
                .contains_key("retention_period_secs"),
            "retention_period_secs key should be absent from JSON when None"
        );
    }

    #[test]
    fn retention_period_present_in_json_when_set() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create");
        let period = chrono::Duration::try_hours(48).expect("valid duration");
        catalog
            .set_retention_period("events", period)
            .expect("should set");
        catalog.save().expect("should save");

        let contents =
            std::fs::read_to_string(data_dir.join("catalog.json")).expect("should read file");
        let value: serde_json::Value = serde_json::from_str(&contents).expect("should parse JSON");

        let rps = &value["tables"]["events"]["retention_period_secs"];
        assert_eq!(
            rps.as_u64(),
            Some(48 * 3600),
            "retention_period_secs should be 48 hours in seconds"
        );
    }

    #[test]
    fn catalog_backward_compat_loads_old_format_without_retention_period() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        // Simulate an old-format catalog without `retention_period_secs`.
        let old_json = r#"{
            "version": 1,
            "tables": {
                "legacy": {
                    "schema": {
                        "fields": [
                            {"name": "id", "data_type": "Int64", "nullable": false}
                        ]
                    },
                    "segments": []
                }
            }
        }"#;
        std::fs::write(data_dir.join("catalog.json"), old_json)
            .expect("should write old format catalog");

        let loaded = Catalog::load(data_dir).expect("should load old format");
        let table = loaded.get_table("legacy").expect("table should exist");
        assert!(
            table.retention_period().is_none(),
            "retention_period should be None for old catalog format"
        );
    }

    // -- Inverted index columns tests --

    #[test]
    fn set_and_get_inverted_index_columns() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        // Initially None.
        assert!(
            catalog
                .get_table("events")
                .unwrap()
                .inverted_index_columns()
                .is_none(),
            "inverted_index_columns should be None initially"
        );

        // Set columns.
        catalog
            .set_inverted_index_columns("events", vec!["name".to_owned()])
            .expect("should set inverted index columns");

        let stored = catalog
            .get_table("events")
            .unwrap()
            .inverted_index_columns()
            .expect("inverted_index_columns should be set");
        assert_eq!(stored, &["name"]);
    }

    #[test]
    fn clear_inverted_index_columns() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        catalog
            .set_inverted_index_columns("events", vec!["name".to_owned()])
            .expect("should set");
        assert!(
            catalog
                .get_table("events")
                .unwrap()
                .inverted_index_columns()
                .is_some(),
            "should be set"
        );

        catalog
            .clear_inverted_index_columns("events")
            .expect("should clear");
        assert!(
            catalog
                .get_table("events")
                .unwrap()
                .inverted_index_columns()
                .is_none(),
            "should be None after clear"
        );
    }

    #[test]
    fn set_inverted_index_columns_validates_column_exists() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        let result = catalog.set_inverted_index_columns("events", vec!["nonexistent".to_owned()]);
        assert!(result.is_err(), "should reject nonexistent column");
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("column 'nonexistent' not found"),
            "error should mention missing column, got: {err}"
        );

        // Columns should remain None.
        assert!(
            catalog
                .get_table("events")
                .unwrap()
                .inverted_index_columns()
                .is_none(),
            "inverted_index_columns should not be set after failed validation"
        );
    }

    #[test]
    fn set_inverted_index_columns_missing_table_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let result = catalog.set_inverted_index_columns("nonexistent", vec!["col".to_owned()]);
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("not found"),
            "error should mention 'not found'"
        );
    }

    #[test]
    fn clear_inverted_index_columns_missing_table_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let result = catalog.clear_inverted_index_columns("nonexistent");
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("not found"),
            "error should mention 'not found'"
        );
    }

    #[test]
    fn inverted_index_columns_round_trip_through_catalog() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        catalog
            .set_inverted_index_columns("events", vec!["name".to_owned(), "id".to_owned()])
            .expect("should set");
        catalog.save().expect("should save");

        // Reload and verify.
        let loaded = Catalog::load(data_dir).expect("should load");
        let stored = loaded
            .get_table("events")
            .expect("table should exist")
            .inverted_index_columns()
            .expect("inverted_index_columns should survive round-trip");
        assert_eq!(stored, &["name", "id"]);
    }

    #[test]
    fn inverted_index_columns_none_omitted_from_json() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table("plain", test_schema())
            .expect("should create");
        catalog.save().expect("should save");

        let contents =
            std::fs::read_to_string(data_dir.join("catalog.json")).expect("should read file");
        let value: serde_json::Value = serde_json::from_str(&contents).expect("should parse JSON");
        assert!(
            !value["tables"]["plain"]
                .as_object()
                .expect("table should be an object")
                .contains_key("inverted_index_columns"),
            "inverted_index_columns key should be absent from JSON when None"
        );
    }

    #[test]
    fn inverted_index_columns_present_in_json_when_set() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create");
        catalog
            .set_inverted_index_columns("events", vec!["name".to_owned()])
            .expect("should set");
        catalog.save().expect("should save");

        let contents =
            std::fs::read_to_string(data_dir.join("catalog.json")).expect("should read file");
        let value: serde_json::Value = serde_json::from_str(&contents).expect("should parse JSON");

        let iic = &value["tables"]["events"]["inverted_index_columns"];
        assert!(
            iic.is_array(),
            "inverted_index_columns should be present in JSON when set"
        );
        let arr = iic.as_array().expect("should be array");
        assert_eq!(arr.len(), 1);
        assert_eq!(arr[0], "name");
    }

    #[test]
    fn catalog_backward_compat_loads_old_format_without_inverted_index_columns() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        // Simulate an old-format catalog without `inverted_index_columns`.
        let old_json = r#"{
            "version": 1,
            "tables": {
                "legacy": {
                    "schema": {
                        "fields": [
                            {"name": "id", "data_type": "Int64", "nullable": false}
                        ]
                    },
                    "segments": []
                }
            }
        }"#;
        std::fs::write(data_dir.join("catalog.json"), old_json)
            .expect("should write old format catalog");

        let loaded = Catalog::load(data_dir).expect("should load old format");
        let table = loaded.get_table("legacy").expect("table should exist");
        assert!(
            table.inverted_index_columns().is_none(),
            "inverted_index_columns should be None for old catalog format"
        );
    }

    #[test]
    fn set_transform_configs_replaces_previous_derived_columns() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", ts_schema())
            .expect("should create table");

        // Set initial transforms.
        catalog
            .set_transform_configs("events", test_transform_configs())
            .expect("should set initial transforms");
        assert_eq!(
            catalog.get_table("events").unwrap().schema().fields().len(),
            5,
            "should have 5 fields with initial transforms"
        );

        // Replace with a different single transform.
        let new_configs = vec![TransformConfig::legacy(
            "event_time",
            "event_day",
            crate::ingestion::transform::TransformFunction::DateFromTimestamp,
        )];
        catalog
            .set_transform_configs("events", new_configs)
            .expect("should replace transforms");

        let schema = catalog.get_table("events").unwrap().schema().clone();
        assert_eq!(
            schema.fields().len(),
            4,
            "should have 4 fields with replaced transform (3 base + 1 derived)"
        );
        assert!(
            schema.field_with_name("event_day").is_ok(),
            "schema should include new derived column 'event_day'"
        );
        assert!(
            schema.field_with_name("event_date").is_err(),
            "schema should NOT include old derived column 'event_date'"
        );
        assert!(
            schema.field_with_name("event_hour").is_err(),
            "schema should NOT include old derived column 'event_hour'"
        );
    }

    // -- Bloom filter config tests --

    /// Helper: create test bloom filter configs.
    fn test_bloom_configs() -> Vec<BloomFilterColumnConfig> {
        vec![
            BloomFilterColumnConfig {
                column: "name".to_owned(),
                fpp: 0.01,
                ndv: None,
            },
            BloomFilterColumnConfig {
                column: "id".to_owned(),
                fpp: 0.05,
                ndv: Some(100_000),
            },
        ]
    }

    #[test]
    fn set_and_get_bloom_filter_columns() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        // Initially None.
        assert!(
            catalog
                .get_table("events")
                .unwrap()
                .bloom_filter_columns()
                .is_none(),
            "bloom_filter_columns should be None initially"
        );

        // Set configs.
        catalog
            .set_bloom_filter_columns("events", test_bloom_configs())
            .expect("should set bloom filter columns");

        let stored = catalog
            .get_table("events")
            .unwrap()
            .bloom_filter_columns()
            .expect("bloom_filter_columns should be set");
        assert_eq!(stored.len(), 2);
        assert_eq!(stored[0].column, "name");
        assert!((stored[0].fpp - 0.01).abs() < f64::EPSILON);
        assert!(stored[0].ndv.is_none());
        assert_eq!(stored[1].column, "id");
        assert!((stored[1].fpp - 0.05).abs() < f64::EPSILON);
        assert_eq!(stored[1].ndv, Some(100_000));
    }

    #[test]
    fn clear_bloom_filter_columns() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        catalog
            .set_bloom_filter_columns("events", test_bloom_configs())
            .expect("should set");
        assert!(
            catalog
                .get_table("events")
                .unwrap()
                .bloom_filter_columns()
                .is_some(),
            "should be set"
        );

        catalog
            .clear_bloom_filter_columns("events")
            .expect("should clear");
        assert!(
            catalog
                .get_table("events")
                .unwrap()
                .bloom_filter_columns()
                .is_none(),
            "should be None after clear"
        );
    }

    #[test]
    fn set_bloom_filter_columns_validates_column_exists() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        let bad_configs = vec![BloomFilterColumnConfig {
            column: "nonexistent".to_owned(),
            fpp: 0.01,
            ndv: None,
        }];

        let result = catalog.set_bloom_filter_columns("events", bad_configs);
        assert!(result.is_err(), "should reject nonexistent column");
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("column 'nonexistent' not found"),
            "error should mention missing column, got: {err}"
        );

        // Configs should remain None.
        assert!(
            catalog
                .get_table("events")
                .unwrap()
                .bloom_filter_columns()
                .is_none(),
            "bloom_filter_columns should not be set after failed validation"
        );
    }

    #[test]
    fn set_bloom_filter_columns_missing_table_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let result = catalog.set_bloom_filter_columns(
            "nonexistent",
            vec![BloomFilterColumnConfig {
                column: "col".to_owned(),
                fpp: 0.01,
                ndv: None,
            }],
        );
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("not found"),
            "error should mention 'not found'"
        );
    }

    #[test]
    fn clear_bloom_filter_columns_missing_table_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let result = catalog.clear_bloom_filter_columns("nonexistent");
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("not found"),
            "error should mention 'not found'"
        );
    }

    #[test]
    fn bloom_filter_columns_round_trip_through_catalog() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        catalog
            .set_bloom_filter_columns("events", test_bloom_configs())
            .expect("should set");
        catalog.save().expect("should save");

        // Reload and verify.
        let loaded = Catalog::load(data_dir).expect("should load");
        let stored = loaded
            .get_table("events")
            .expect("table should exist")
            .bloom_filter_columns()
            .expect("bloom_filter_columns should survive round-trip");
        assert_eq!(stored.len(), 2);
        assert_eq!(stored[0].column, "name");
        assert!((stored[0].fpp - 0.01).abs() < f64::EPSILON);
        assert!(stored[0].ndv.is_none());
        assert_eq!(stored[1].column, "id");
        assert!((stored[1].fpp - 0.05).abs() < f64::EPSILON);
        assert_eq!(stored[1].ndv, Some(100_000));
    }

    #[test]
    fn bloom_filter_json_serialization_with_fpp_and_ndv() {
        let configs = test_bloom_configs();
        let json = serde_json::to_string_pretty(&configs).expect("should serialize");
        let restored: Vec<BloomFilterColumnConfig> =
            serde_json::from_str(&json).expect("should deserialize");
        assert_eq!(
            configs, restored,
            "bloom filter configs should round-trip through JSON"
        );
    }

    #[test]
    fn bloom_filter_json_omits_default_fpp() {
        let config = BloomFilterColumnConfig {
            column: "name".to_owned(),
            fpp: 0.01, // default
            ndv: None,
        };
        let json = serde_json::to_string(&config).expect("should serialize");
        let value: serde_json::Value = serde_json::from_str(&json).expect("should parse JSON");
        let obj = value.as_object().expect("should be an object");

        assert!(
            !obj.contains_key("fpp"),
            "fpp should be omitted from JSON when at default (0.01)"
        );
        assert!(
            !obj.contains_key("ndv"),
            "ndv should be omitted from JSON when None"
        );
    }

    #[test]
    fn bloom_filter_json_includes_non_default_fpp() {
        let config = BloomFilterColumnConfig {
            column: "name".to_owned(),
            fpp: 0.05,
            ndv: Some(50_000),
        };
        let json = serde_json::to_string(&config).expect("should serialize");
        let value: serde_json::Value = serde_json::from_str(&json).expect("should parse JSON");
        let obj = value.as_object().expect("should be an object");

        assert!(
            obj.contains_key("fpp"),
            "fpp should be present when non-default"
        );
        assert_eq!(value["fpp"], 0.05);
        assert_eq!(value["ndv"], 50_000);
    }

    #[test]
    fn bloom_filter_columns_none_omitted_from_catalog_json() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table("plain", test_schema())
            .expect("should create");
        catalog.save().expect("should save");

        let contents =
            std::fs::read_to_string(data_dir.join("catalog.json")).expect("should read file");
        let value: serde_json::Value = serde_json::from_str(&contents).expect("should parse JSON");
        assert!(
            !value["tables"]["plain"]
                .as_object()
                .expect("table should be an object")
                .contains_key("bloom_filter_columns"),
            "bloom_filter_columns key should be absent from JSON when None"
        );
    }

    #[test]
    fn bloom_filter_columns_present_in_catalog_json_when_set() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create");
        catalog
            .set_bloom_filter_columns("events", test_bloom_configs())
            .expect("should set");
        catalog.save().expect("should save");

        let contents =
            std::fs::read_to_string(data_dir.join("catalog.json")).expect("should read file");
        let value: serde_json::Value = serde_json::from_str(&contents).expect("should parse JSON");

        let bfc = &value["tables"]["events"]["bloom_filter_columns"];
        assert!(
            bfc.is_array(),
            "bloom_filter_columns should be present in JSON when set"
        );
        let arr = bfc.as_array().expect("should be array");
        assert_eq!(arr.len(), 2);
        assert_eq!(arr[0]["column"], "name");
        // Default FPP should be omitted.
        assert!(
            !arr[0].as_object().unwrap().contains_key("fpp"),
            "default fpp should be omitted from JSON"
        );
        assert_eq!(arr[1]["column"], "id");
        assert_eq!(arr[1]["fpp"], 0.05);
        assert_eq!(arr[1]["ndv"], 100_000);
    }

    #[test]
    fn catalog_backward_compat_loads_old_format_without_bloom_filter_columns() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        // Simulate an old-format catalog without `bloom_filter_columns`.
        let old_json = r#"{
            "version": 1,
            "tables": {
                "legacy": {
                    "schema": {
                        "fields": [
                            {"name": "id", "data_type": "Int64", "nullable": false}
                        ]
                    },
                    "segments": []
                }
            }
        }"#;
        std::fs::write(data_dir.join("catalog.json"), old_json)
            .expect("should write old format catalog");

        let loaded = Catalog::load(data_dir).expect("should load old format");
        let table = loaded.get_table("legacy").expect("table should exist");
        assert!(
            table.bloom_filter_columns().is_none(),
            "bloom_filter_columns should be None for old catalog format"
        );
    }

    // -- Upsert config tests --

    fn test_upsert_config() -> UpsertConfig {
        UpsertConfig {
            mode: crate::upsert::UpsertMode::Full,
            primary_key_columns: vec!["id".to_owned()],
            comparison_column: None,
            max_entries: None,
        }
    }

    fn upsert_schema() -> SchemaRef {
        use datafusion::arrow::datatypes::TimeUnit;
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("value", DataType::Float64, false),
            Field::new(
                "updated_at",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            ),
        ]))
    }

    #[test]
    fn create_table_with_upsert_config() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let config = test_upsert_config();
        catalog
            .create_table_with_config("profiles", upsert_schema(), None, Some(config.clone()))
            .expect("should create upsert table");

        let table = catalog.get_table("profiles").expect("table should exist");
        assert_eq!(table.upsert_config(), Some(&config));
        assert!(table.star_tree_config().is_none());
    }

    #[test]
    fn create_table_rejects_star_tree_and_upsert_together() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let result = catalog.create_table_with_config(
            "bad",
            olap_schema(),
            Some(test_star_tree_config()),
            Some(test_upsert_config()),
        );
        assert!(result.is_err(), "should reject star-tree + upsert");

        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("cannot have both star-tree index and upsert config"),
            "error should mention incompatibility, got: {err}"
        );
    }

    #[test]
    fn set_upsert_config_on_existing_table() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("profiles", upsert_schema())
            .expect("should create table");

        assert!(
            catalog
                .get_table("profiles")
                .unwrap()
                .upsert_config()
                .is_none(),
            "upsert config should be None initially"
        );

        let config = test_upsert_config();
        catalog
            .set_upsert_config("profiles", config.clone())
            .expect("should set upsert config");

        assert_eq!(
            catalog.get_table("profiles").unwrap().upsert_config(),
            Some(&config),
        );
    }

    #[test]
    fn set_upsert_config_rejects_when_star_tree_exists() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table_with_config(
                "analytics",
                olap_schema(),
                Some(test_star_tree_config()),
                None,
            )
            .expect("should create table with star-tree");

        let result = catalog.set_upsert_config("analytics", test_upsert_config());
        assert!(
            result.is_err(),
            "should reject upsert when star-tree exists"
        );
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("mutually exclusive"),
            "error should mention mutual exclusion"
        );
    }

    #[test]
    fn set_star_tree_rejects_when_upsert_exists() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table_with_config(
                "profiles",
                upsert_schema(),
                None,
                Some(test_upsert_config()),
            )
            .expect("should create upsert table");

        let result = catalog.set_star_tree_config("profiles", test_star_tree_config());
        assert!(
            result.is_err(),
            "should reject star-tree when upsert exists"
        );
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("mutually exclusive"),
            "error should mention mutual exclusion"
        );
    }

    #[test]
    fn clear_upsert_config() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table_with_config(
                "profiles",
                upsert_schema(),
                None,
                Some(test_upsert_config()),
            )
            .expect("should create");

        catalog
            .clear_upsert_config("profiles")
            .expect("should clear");
        assert!(
            catalog
                .get_table("profiles")
                .unwrap()
                .upsert_config()
                .is_none(),
            "upsert config should be None after clear"
        );
    }

    #[test]
    fn upsert_config_catalog_round_trip() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let config = UpsertConfig {
            mode: crate::upsert::UpsertMode::Full,
            primary_key_columns: vec!["id".to_owned(), "name".to_owned()],
            comparison_column: Some("updated_at".to_owned()),
            max_entries: None,
        };

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table_with_config("profiles", upsert_schema(), None, Some(config.clone()))
            .expect("should create");
        catalog.save().expect("should save");

        let loaded = Catalog::load(data_dir).expect("should load");
        let table = loaded.get_table("profiles").expect("table should exist");
        assert_eq!(
            table.upsert_config(),
            Some(&config),
            "upsert config should survive catalog round-trip"
        );
    }

    #[test]
    fn upsert_config_none_omitted_from_json() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table("plain", test_schema())
            .expect("should create");
        catalog.save().expect("should save");

        let contents = std::fs::read_to_string(data_dir.join("catalog.json")).expect("should read");
        let value: serde_json::Value = serde_json::from_str(&contents).expect("should parse");
        assert!(
            !value["tables"]["plain"]
                .as_object()
                .expect("table should be object")
                .contains_key("upsert_config"),
            "upsert_config should be absent from JSON when None"
        );
    }

    #[test]
    fn catalog_backward_compat_loads_old_format_without_upsert_config() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let old_json = r#"{
            "version": 1,
            "tables": {
                "legacy": {
                    "schema": {
                        "fields": [
                            {"name": "id", "data_type": "Int64", "nullable": false}
                        ]
                    },
                    "segments": []
                }
            }
        }"#;
        std::fs::write(data_dir.join("catalog.json"), old_json)
            .expect("should write old format catalog");

        let loaded = Catalog::load(data_dir).expect("should load old format");
        let table = loaded.get_table("legacy").expect("table should exist");
        assert!(
            table.upsert_config().is_none(),
            "upsert_config should be None for old catalog format"
        );
    }

    // -- Segment validation on startup tests --

    use crate::test_utils::write_valid_parquet;

    /// Helper: set up a catalog.json with a table that has the given segment IDs.
    fn write_catalog_with_segments(data_dir: &Path, table_name: &str, segment_ids: &[&str]) {
        let mut catalog = Catalog::load(data_dir).expect("should load empty catalog");
        catalog
            .create_table(table_name, test_schema())
            .expect("should create table");
        for &seg_id in segment_ids {
            catalog
                .add_segment(table_name, test_segment(seg_id))
                .expect("should add segment");
        }
        catalog.save().expect("should save catalog");
    }

    #[test]
    fn validate_removes_segment_with_missing_parquet_file() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        // Create a catalog referencing segment "seg-missing" but do NOT create
        // the parquet file on disk.
        write_catalog_with_segments(data_dir, "events", &["seg-missing"]);

        // Load the catalog — validation should quarantine the missing segment.
        let catalog = Catalog::load(data_dir).expect("should load catalog");
        let table = catalog.get_table("events").expect("table should exist");
        assert!(
            table.segments().is_empty(),
            "segment with missing parquet file should be quarantined"
        );
    }

    #[test]
    fn validate_removes_segment_with_corrupt_parquet_file() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        // Create a catalog referencing segment "seg-corrupt".
        write_catalog_with_segments(data_dir, "events", &["seg-corrupt"]);

        // Write invalid data to the parquet file path.
        let parquet_path = data_dir
            .join("tables")
            .join("events")
            .join("seg-corrupt")
            .join("data.parquet");
        std::fs::create_dir_all(parquet_path.parent().expect("should have parent"))
            .expect("should create segment dir");
        std::fs::write(&parquet_path, b"this is not a valid parquet file")
            .expect("should write corrupt file");

        // Load the catalog — validation should quarantine the corrupt segment.
        let catalog = Catalog::load(data_dir).expect("should load catalog");
        let table = catalog.get_table("events").expect("table should exist");
        assert!(
            table.segments().is_empty(),
            "segment with corrupt parquet file should be quarantined"
        );
    }

    #[test]
    fn validate_keeps_valid_segment() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        // Create a catalog referencing segment "seg-valid".
        write_catalog_with_segments(data_dir, "events", &["seg-valid"]);

        // Write a valid Parquet file at the expected path.
        let parquet_path = data_dir
            .join("tables")
            .join("events")
            .join("seg-valid")
            .join("data.parquet");
        write_valid_parquet(&parquet_path);

        // Load the catalog — validation should keep the valid segment.
        let catalog = Catalog::load(data_dir).expect("should load catalog");
        let table = catalog.get_table("events").expect("table should exist");
        assert_eq!(
            table.segments().len(),
            1,
            "valid segment should be retained"
        );
        assert_eq!(
            table.segments()[0].id,
            "seg-valid",
            "retained segment should be seg-valid"
        );
    }

    #[test]
    fn validate_quarantines_bad_segments_keeps_good_ones() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        // Create a catalog with three segments: one valid, one missing, one corrupt.
        write_catalog_with_segments(
            data_dir,
            "events",
            &["seg-good", "seg-missing", "seg-corrupt"],
        );

        // Create valid parquet for seg-good.
        let good_path = data_dir
            .join("tables")
            .join("events")
            .join("seg-good")
            .join("data.parquet");
        write_valid_parquet(&good_path);

        // Create corrupt parquet for seg-corrupt.
        let corrupt_path = data_dir
            .join("tables")
            .join("events")
            .join("seg-corrupt")
            .join("data.parquet");
        std::fs::create_dir_all(corrupt_path.parent().expect("should have parent"))
            .expect("should create dir");
        std::fs::write(&corrupt_path, b"not-parquet").expect("should write corrupt file");

        // seg-missing has no file at all.

        // Load the catalog — only seg-good should survive.
        let catalog = Catalog::load(data_dir).expect("should load catalog");
        let table = catalog.get_table("events").expect("table should exist");
        assert_eq!(
            table.segments().len(),
            1,
            "only the valid segment should survive validation"
        );
        assert_eq!(
            table.segments()[0].id,
            "seg-good",
            "surviving segment should be seg-good"
        );
    }

    #[test]
    fn load_cleans_up_orphaned_tmp_files() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        // Create a catalog with one table and one segment.
        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");
        catalog.save().expect("should save");

        // Plant orphaned .tmp files in a segment directory.
        let seg_dir = data_dir
            .join("tables")
            .join("events")
            .join("fake_segment_01");
        std::fs::create_dir_all(&seg_dir).expect("should create segment dir");

        let tmp_parquet = seg_dir.join("data.parquet.tmp");
        let tmp_index = seg_dir.join("startree.idx.tmp");
        let tmp_cube = seg_dir.join("cube.parquet.tmp");
        let real_file = seg_dir.join("data.parquet");

        std::fs::write(&tmp_parquet, b"incomplete").expect("should write tmp parquet");
        std::fs::write(&tmp_index, b"incomplete").expect("should write tmp index");
        std::fs::write(&tmp_cube, b"incomplete").expect("should write tmp cube");
        std::fs::write(&real_file, b"real data").expect("should write real file");

        assert!(tmp_parquet.exists());
        assert!(tmp_index.exists());
        assert!(tmp_cube.exists());

        // Reload catalog — should clean up .tmp files.
        let _catalog = Catalog::load(data_dir).expect("should load");

        assert!(
            !tmp_parquet.exists(),
            "data.parquet.tmp should be cleaned up"
        );
        assert!(!tmp_index.exists(), "startree.idx.tmp should be cleaned up");
        assert!(!tmp_cube.exists(), "cube.parquet.tmp should be cleaned up");
        assert!(real_file.exists(), "non-.tmp files should not be removed");
    }

    // -- Bitmap reconciliation tests --

    /// Helper: write a `RoaringBitmap` to the given path using the same format
    /// that `ParquetSegment::load_bitmap` reads.
    fn write_bitmap(path: &Path, bitmap: &roaring::RoaringBitmap) {
        std::fs::create_dir_all(path.parent().expect("bitmap path should have parent"))
            .expect("should create parent dir");
        let file = std::fs::File::create(path).expect("should create bitmap file");
        let mut writer = std::io::BufWriter::new(file);
        bitmap
            .serialize_into(&mut writer)
            .expect("should serialize bitmap");
    }

    #[test]
    fn reconcile_corrects_stale_invalid_row_count() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        // Write a catalog with one segment: row_count=1000, invalid_row_count=0.
        let catalog_json = r#"{
            "version": 1,
            "tables": {
                "events": {
                    "schema": {
                        "fields": [
                            {"name": "id", "data_type": "Int64", "nullable": false},
                            {"name": "name", "data_type": "Utf8", "nullable": true},
                            {"name": "amount", "data_type": "Float64", "nullable": false}
                        ]
                    },
                    "segments": [
                        {
                            "id": "seg-upsert",
                            "row_count": 1000,
                            "size_bytes": 50000,
                            "created_at": "2026-05-28T10:30:00Z",
                            "invalid_row_count": 0
                        }
                    ]
                }
            }
        }"#;
        std::fs::write(data_dir.join("catalog.json"), catalog_json).expect("should write catalog");

        // Create a valid parquet file so segment passes validation.
        let seg_dir = data_dir.join("tables").join("events").join("seg-upsert");
        write_valid_parquet(&seg_dir.join("data.parquet"));

        // Write a bitmap where only 990 out of 1000 rows are valid
        // (10 rows were invalidated by upserts).
        let mut bitmap = roaring::RoaringBitmap::new();
        for i in 0..990u32 {
            bitmap.insert(i);
        }
        write_bitmap(&seg_dir.join("valid_docs.bitmap"), &bitmap);

        // Load the catalog — reconciliation should correct the count.
        let catalog = Catalog::load(data_dir).expect("should load catalog");
        let table = catalog.get_table("events").expect("table should exist");
        assert_eq!(
            table.segments().len(),
            1,
            "segment should survive validation"
        );
        assert_eq!(
            table.segments()[0].invalid_row_count,
            Some(10),
            "invalid_row_count should be corrected from 0 to 10"
        );

        // Verify the correction was persisted to disk.
        let reloaded = Catalog::load(data_dir).expect("should reload catalog");
        let table = reloaded.get_table("events").expect("table should exist");
        assert_eq!(
            table.segments()[0].invalid_row_count,
            Some(10),
            "corrected invalid_row_count should be persisted"
        );
    }

    #[test]
    fn reconcile_handles_missing_bitmap_gracefully() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        // Write a catalog with one segment that claims 5 invalid rows but has
        // no bitmap file on disk (e.g. append-only table or bitmap cleaned up).
        let catalog_json = r#"{
            "version": 1,
            "tables": {
                "events": {
                    "schema": {
                        "fields": [
                            {"name": "id", "data_type": "Int64", "nullable": false},
                            {"name": "name", "data_type": "Utf8", "nullable": true},
                            {"name": "amount", "data_type": "Float64", "nullable": false}
                        ]
                    },
                    "segments": [
                        {
                            "id": "seg-no-bitmap",
                            "row_count": 1000,
                            "size_bytes": 50000,
                            "created_at": "2026-05-28T10:30:00Z",
                            "invalid_row_count": 5
                        }
                    ]
                }
            }
        }"#;
        std::fs::write(data_dir.join("catalog.json"), catalog_json).expect("should write catalog");

        // Create a valid parquet file so segment passes validation.
        let seg_dir = data_dir.join("tables").join("events").join("seg-no-bitmap");
        write_valid_parquet(&seg_dir.join("data.parquet"));

        // Do NOT create a bitmap file — the segment has no bitmap on disk.

        // Load the catalog — should not crash and should keep the segment.
        let catalog = Catalog::load(data_dir).expect("should load catalog");
        let table = catalog.get_table("events").expect("table should exist");
        assert_eq!(
            table.segments().len(),
            1,
            "segment should survive even without bitmap file"
        );
        // The invalid_row_count should remain unchanged since there's no bitmap
        // to reconcile against.
        assert_eq!(
            table.segments()[0].invalid_row_count,
            Some(5),
            "invalid_row_count should remain unchanged when no bitmap exists"
        );
    }

    #[test]
    fn reconcile_sets_none_when_all_rows_valid() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        // Write a catalog with one segment: row_count=1000, invalid_row_count=5.
        let catalog_json = r#"{
            "version": 1,
            "tables": {
                "events": {
                    "schema": {
                        "fields": [
                            {"name": "id", "data_type": "Int64", "nullable": false},
                            {"name": "name", "data_type": "Utf8", "nullable": true},
                            {"name": "amount", "data_type": "Float64", "nullable": false}
                        ]
                    },
                    "segments": [
                        {
                            "id": "seg-all-valid",
                            "row_count": 1000,
                            "size_bytes": 50000,
                            "created_at": "2026-05-28T10:30:00Z",
                            "invalid_row_count": 5
                        }
                    ]
                }
            }
        }"#;
        std::fs::write(data_dir.join("catalog.json"), catalog_json).expect("should write catalog");

        // Create a valid parquet file.
        let seg_dir = data_dir.join("tables").join("events").join("seg-all-valid");
        write_valid_parquet(&seg_dir.join("data.parquet"));

        // Write a bitmap where all 1000 rows are valid.
        let mut bitmap = roaring::RoaringBitmap::new();
        for i in 0..1000u32 {
            bitmap.insert(i);
        }
        write_bitmap(&seg_dir.join("valid_docs.bitmap"), &bitmap);

        // Load the catalog — reconciliation should correct 5 to None (0).
        let catalog = Catalog::load(data_dir).expect("should load catalog");
        let table = catalog.get_table("events").expect("table should exist");
        assert_eq!(
            table.segments()[0].invalid_row_count,
            None,
            "invalid_row_count should be None when all rows are valid"
        );
    }

    #[test]
    fn reconcile_no_change_when_count_already_correct() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        // Write a catalog where the invalid_row_count already matches the bitmap.
        let catalog_json = r#"{
            "version": 1,
            "tables": {
                "events": {
                    "schema": {
                        "fields": [
                            {"name": "id", "data_type": "Int64", "nullable": false},
                            {"name": "name", "data_type": "Utf8", "nullable": true},
                            {"name": "amount", "data_type": "Float64", "nullable": false}
                        ]
                    },
                    "segments": [
                        {
                            "id": "seg-correct",
                            "row_count": 1000,
                            "size_bytes": 50000,
                            "created_at": "2026-05-28T10:30:00Z",
                            "invalid_row_count": 10
                        }
                    ]
                }
            }
        }"#;
        std::fs::write(data_dir.join("catalog.json"), catalog_json).expect("should write catalog");

        // Create a valid parquet file.
        let seg_dir = data_dir.join("tables").join("events").join("seg-correct");
        write_valid_parquet(&seg_dir.join("data.parquet"));

        // Write a bitmap with 990 valid rows (10 invalid) — matches the catalog.
        let mut bitmap = roaring::RoaringBitmap::new();
        for i in 0..990u32 {
            bitmap.insert(i);
        }
        write_bitmap(&seg_dir.join("valid_docs.bitmap"), &bitmap);

        // Get the catalog.json modification time before reload.
        let catalog_path = data_dir.join("catalog.json");
        let mtime_before = std::fs::metadata(&catalog_path)
            .expect("catalog.json should exist")
            .modified()
            .expect("should get mtime");

        // Load the catalog — no corrections needed, catalog should not be re-saved.
        let catalog = Catalog::load(data_dir).expect("should load catalog");
        let table = catalog.get_table("events").expect("table should exist");
        assert_eq!(
            table.segments()[0].invalid_row_count,
            Some(10),
            "invalid_row_count should remain 10 when already correct"
        );

        // Verify the catalog was NOT re-saved (mtime should be unchanged).
        let mtime_after = std::fs::metadata(&catalog_path)
            .expect("catalog.json should exist")
            .modified()
            .expect("should get mtime");
        assert_eq!(
            mtime_before, mtime_after,
            "catalog.json should not be re-saved when no corrections were needed"
        );
    }
    #[test]
    fn incremental_descriptor_recovers_without_rewriting_checkpoint() {
        let temporary = TempDir::new().unwrap();
        let mut catalog = Catalog::load(temporary.path()).unwrap();
        catalog.create_table("events", test_schema()).unwrap();
        catalog.save().unwrap();
        let checkpoint = std::fs::read(temporary.path().join("catalog.json")).unwrap();
        let mut segment = test_segment("new-segment");
        segment.parquet_location = Some("s3://test/new-segment".to_owned());
        catalog.persist_sealed_segment("events", segment).unwrap();
        assert_eq!(
            checkpoint,
            std::fs::read(temporary.path().join("catalog.json")).unwrap()
        );
        let recovered = Catalog::load(temporary.path()).unwrap();
        assert!(
            recovered
                .get_table("events")
                .unwrap()
                .segment("new-segment")
                .is_some()
        );
    }

    #[test]
    fn ambiguous_descriptor_requires_original_prefix_before_offset_progress() {
        let temporary = TempDir::new().unwrap();
        let mut catalog = Catalog::load(temporary.path()).unwrap();
        catalog.create_table("events", test_schema()).unwrap();
        catalog.save().unwrap();
        let mut segment = test_segment("original");
        segment.parquet_location = Some("s3://test/original".to_owned());
        catalog
            .fail_descriptor_syncs
            .store(1, std::sync::atomic::Ordering::Relaxed);
        assert!(
            catalog
                .persist_sealed_segment_with_validity("events", segment, HashMap::new(), 1, 10,)
                .is_err()
        );
        assert!(
            temporary
                .path()
                .join("tables/events/original/catalog-segment.json")
                .exists()
        );
        assert!(
            catalog
                .get_table("events")
                .unwrap()
                .committed_offsets()
                .is_empty()
        );
        assert!(
            catalog
                .preflight_local_seal("events", "other", 2, 20)
                .is_err()
        );
        assert!(
            catalog
                .preflight_local_seal("events", "original", 1, 11)
                .is_err()
        );
        assert!(catalog.save().is_err());
        assert!(
            catalog
                .resolve_local_retry("events", "original", 1, 10)
                .unwrap()
        );
        assert_eq!(
            catalog
                .get_table("events")
                .unwrap()
                .committed_offsets()
                .get(&1),
            Some(&10)
        );
        let mut next = test_segment("next");
        next.parquet_location = Some("s3://test/next".to_owned());
        catalog
            .persist_sealed_segment_with_validity("events", next, HashMap::new(), 2, 20)
            .unwrap();
        let recovered = Catalog::load(temporary.path()).unwrap();
        let table = recovered.get_table("events").unwrap();
        assert!(table.segment("original").is_some());
        assert!(table.segment("next").is_some());
        assert_eq!(table.committed_offsets().get(&1), Some(&10));
        assert_eq!(table.committed_offsets().get(&2), Some(&20));
    }

    #[test]
    fn failed_checkpoint_directory_sync_fences_next_descriptor_until_durable() {
        let temporary = TempDir::new().unwrap();
        let mut catalog = Catalog::load(temporary.path()).unwrap();
        catalog.create_table("events", test_schema()).unwrap();
        catalog.save().unwrap();
        let prior = std::fs::read(temporary.path().join("catalog.json")).unwrap();
        catalog
            .fail_checkpoint_syncs
            .store(2, std::sync::atomic::Ordering::Relaxed);
        assert!(catalog.save().is_err());
        assert_ne!(
            prior,
            std::fs::read(temporary.path().join("catalog.json")).unwrap()
        );
        let mut segment = test_segment("after-ambiguous-checkpoint");
        segment.parquet_location = Some("s3://test/after-ambiguous-checkpoint".to_owned());
        assert!(
            catalog
                .persist_sealed_segment("events", segment.clone())
                .is_err()
        );
        assert!(
            !temporary
                .path()
                .join("tables/events/after-ambiguous-checkpoint/catalog-segment.json")
                .exists()
        );
        assert!(
            catalog
                .get_table("events")
                .unwrap()
                .segment(&segment.id)
                .is_none()
        );
        catalog.persist_sealed_segment("events", segment).unwrap();
        let recovered = Catalog::load(temporary.path()).unwrap();
        assert!(
            recovered
                .get_table("events")
                .unwrap()
                .segment("after-ambiguous-checkpoint")
                .is_some()
        );
    }

    #[test]
    fn checkpoint_generation_fences_removed_descriptor_after_crash() {
        let temporary = TempDir::new().unwrap();
        let mut catalog = Catalog::load(temporary.path()).unwrap();
        catalog.create_table("events", test_schema()).unwrap();
        catalog.save().unwrap();
        let mut segment = test_segment("removed");
        segment.parquet_location = Some("s3://test/removed".to_owned());
        catalog.persist_sealed_segment("events", segment).unwrap();
        // Checkpoint removal leaves the removed directory/descriptor behind.
        catalog.remove_segment("events", "removed").unwrap();
        catalog.save().unwrap();
        assert!(
            temporary
                .path()
                .join("tables/events/removed/catalog-segment.json")
                .exists()
        );
        let recovered = Catalog::load(temporary.path()).unwrap();
        assert!(
            recovered
                .get_table("events")
                .unwrap()
                .segment("removed")
                .is_none()
        );
    }

    #[test]
    fn checkpoint_contains_retained_descriptors_before_cleanup() {
        let temporary = TempDir::new().unwrap();
        let mut catalog = Catalog::load(temporary.path()).unwrap();
        catalog.create_table("events", test_schema()).unwrap();
        catalog.save().unwrap();
        let mut segment = test_segment("retained");
        segment.parquet_location = Some("s3://test/retained".to_owned());
        catalog.persist_sealed_segment("events", segment).unwrap();
        catalog.save().unwrap();
        assert!(
            !temporary
                .path()
                .join("tables/events/retained/catalog-segment.json")
                .exists()
        );
        assert!(
            Catalog::load(temporary.path())
                .unwrap()
                .get_table("events")
                .unwrap()
                .segment("retained")
                .is_some()
        );
    }
}
