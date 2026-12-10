use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::ingestion::config::{IngestionConfig, MessageFormat};
use crate::ingestion::transform::{TransformConfig, compute_full_schema};
use crate::star_tree::StarTreeConfig;
use crate::table_settings::TableSettings;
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
pub(crate) struct IngestionConfigDef {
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
    pub(crate) fn from_config(config: &IngestionConfig) -> Self {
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
    pub(crate) fn to_config(&self, table_name: &str) -> Result<IngestionConfig> {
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
    #[serde(default = "new_table_uuid")]
    table_uuid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reader_policy: Option<crate::read_lifetime::ReaderPolicy>,
    schema: SchemaDef,
    segments: Vec<SegmentMetadata>,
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

impl SegmentMetadata {
    pub(crate) fn local_parquet_path(&self, segment_dir: &Path) -> Option<PathBuf> {
        match self.parquet_location.as_deref() {
            Some(location) if location.starts_with("s3://") => None,
            Some(location) => Some(PathBuf::from(location)),
            None => Some(segment_dir.join("data.parquet")),
        }
    }
}

/// Metadata for a table: its Arrow schema plus the list of segments.
#[derive(Debug, Clone)]
pub struct TableMetadata {
    // Runtime publication identity; intentionally absent from TableMetadataDef.
    publication_revision: u64,
    table_uuid: String,
    reader_policy: Option<crate::read_lifetime::ReaderPolicy>,
    schema: SchemaRef,
    segments: Vec<SegmentMetadata>,
    pub star_tree_config: Option<StarTreeConfig>,
    ingestion_config: Option<IngestionConfig>,
    transform_configs: Option<Vec<TransformConfig>>,
    inverted_index_columns: Option<Vec<String>>,
    bloom_filter_columns: Option<Vec<BloomFilterColumnConfig>>,
    upsert_config: Option<UpsertConfig>,
    sorted_column: Option<String>,
    no_dictionary_columns: Option<Vec<String>>,
    range_index_columns: Option<Vec<String>>,
}

impl TableMetadata {
    #[cfg(test)]
    pub(crate) const fn publication_revision(&self) -> u64 {
        self.publication_revision
    }
    pub fn table_uuid(&self) -> &str {
        &self.table_uuid
    }
    pub const fn reader_policy(&self) -> Option<&crate::read_lifetime::ReaderPolicy> {
        self.reader_policy.as_ref()
    }
    /// The full runtime schema for this table, including any derived columns
    /// from transform configs.
    pub const fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// This table's settings, as they are published to its Iceberg properties.
    pub fn settings(&self) -> TableSettings {
        TableSettings {
            star_tree: self.star_tree_config.clone(),
            upsert: self.upsert_config.clone(),
            inverted_columns: self.inverted_index_columns.clone(),
            bloom_columns: self.bloom_filter_columns.clone(),
            range_columns: self.range_index_columns.clone(),
            sorted_column: self.sorted_column.clone(),
            no_dictionary_columns: self.no_dictionary_columns.clone(),
            transforms: self.transform_configs.clone(),
            ingestion: self.ingestion_config.clone(),
        }
    }

    fn set_settings(&mut self, settings: TableSettings) {
        self.star_tree_config = settings.star_tree;
        self.upsert_config = settings.upsert;
        self.inverted_index_columns = settings.inverted_columns;
        self.bloom_filter_columns = settings.bloom_columns;
        self.range_index_columns = settings.range_columns;
        self.sorted_column = settings.sorted_column;
        self.no_dictionary_columns = settings.no_dictionary_columns;
        self.transform_configs = settings.transforms;
        self.ingestion_config = settings.ingestion;
    }

    /// The base schema (without derived transform columns).
    ///
    /// This is the schema that matches the raw ingestion data — use it for
    /// deserializing messages from Kafka. The full schema (with derived
    /// columns) is available via [`schema()`].
    pub fn base_schema(&self) -> SchemaRef {
        if self.transform_configs.is_none() {
            return Arc::clone(&self.schema);
        }
        Arc::new(base_schema_for(self))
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

/// On-disk catalog format: version marker plus tables map.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct CatalogFile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reader_policy: Option<crate::read_lifetime::ReaderPolicy>,
    version: u32,
    tables: HashMap<String, TableMetadataDef>,
}

/// `schema` without the columns `transforms` derive.
fn base_schema_without(schema: &Schema, transforms: Option<&[TransformConfig]>) -> Schema {
    let derived: HashSet<&str> = transforms
        .unwrap_or_default()
        .iter()
        .map(|tc| tc.derived_column.as_str())
        .collect();
    Schema::new(
        schema
            .fields()
            .iter()
            .filter(|field| !derived.contains(field.name().as_str()))
            .cloned()
            .collect::<Vec<_>>(),
    )
}

/// Validate `settings` for a table with `base_schema` and return its runtime
/// schema: the base schema plus the columns the transforms derive.
///
/// # Errors
/// A setting is invalid for the schema.
pub fn runtime_schema(
    name: &str,
    base_schema: &Schema,
    settings: &TableSettings,
) -> Result<SchemaRef> {
    if settings.star_tree.is_some() && settings.upsert.is_some() {
        bail!(
            "table '{name}' cannot have both star-tree index and upsert config — \
             star-tree and upsert configs are mutually exclusive: star-tree \
             pre-aggregation is incompatible with row-level upserts"
        );
    }
    let schema = match settings.transforms.as_deref() {
        Some(transforms) => {
            crate::ingestion::transform::validate_transforms(transforms, base_schema)
                .with_context(|| format!("invalid transform configs for table '{name}'"))?;
            Arc::new(compute_full_schema(base_schema, transforms))
        }
        None => Arc::new(base_schema.clone()),
    };
    let columns_exist = |label: &str, columns: &[String]| -> Result<()> {
        for column in columns {
            anyhow::ensure!(
                schema.field_with_name(column).is_ok(),
                "{label} column '{column}' not found in table '{name}' schema"
            );
        }
        Ok(())
    };
    if let Some(config) = &settings.star_tree {
        config
            .validate(&schema)
            .with_context(|| format!("invalid star-tree config for table '{name}'"))?;
    }
    if let Some(config) = &settings.upsert {
        config
            .validate(&schema)
            .with_context(|| format!("invalid upsert config for table '{name}'"))?;
    }
    if let Some(columns) = &settings.inverted_columns {
        columns_exist("inverted index", columns)?;
    }
    if let Some(columns) = &settings.range_columns {
        columns_exist("range index", columns)?;
        for column in columns {
            // The range index is a bit-sliced index over Int64 values; a seal
            // that cannot build it would fail after its Iceberg commit.
            let field = schema.field_with_name(column)?;
            anyhow::ensure!(
                field.data_type() == &DataType::Int64,
                "range index column '{column}' of table '{name}' must be Int64, not {}",
                field.data_type()
            );
        }
    }
    if let Some(configs) = &settings.bloom_columns {
        let columns: Vec<String> = configs.iter().map(|c| c.column.clone()).collect();
        columns_exist("bloom filter", &columns)?;
    }
    if let Some(column) = &settings.sorted_column {
        columns_exist("sorted", std::slice::from_ref(column))?;
    }
    if let Some(columns) = &settings.no_dictionary_columns {
        columns_exist("no-dictionary", columns)?;
    }
    if let Some(ingestion) = &settings.ingestion {
        anyhow::ensure!(
            ingestion.table_name == name,
            "ingestion config of table '{name}' names table '{}'",
            ingestion.table_name
        );
        ingestion
            .validate()
            .with_context(|| format!("invalid ingestion config for table '{name}'"))?;
    }
    Ok(schema)
}

/// Compute the base schema for a table by stripping any derived columns
/// produced by the table's current transform configs.
///
/// If the table has no transforms, the schema is returned as-is.
fn base_schema_for(table: &TableMetadata) -> Schema {
    base_schema_without(&table.schema, table.transform_configs.as_deref())
}

/// Publication may have reached disk; callers must retain physical generations.
#[derive(Debug)]
pub struct CatalogPublicationUncertain(String);
impl std::fmt::Display for CatalogPublicationUncertain {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "catalog publication quarantined: {}; inspect catalog.publication-intent before reconciliation",
            self.0
        )
    }
}
impl std::error::Error for CatalogPublicationUncertain {}

/// In-memory catalog that tracks all tables and their segments.
///
/// Persisted as `catalog.json` in the data directory. All mutations must be
/// followed by a `save()` call to persist changes.
#[derive(Debug)]
pub struct Catalog {
    // Independent scalar in read-view Catalogs; readers compare their table stamp only.
    publication_allocator: u64,
    publication_uncertain: std::sync::atomic::AtomicBool,
    reader_policy: Option<crate::read_lifetime::ReaderPolicy>,
    tables: HashMap<String, TableMetadata>,
    data_dir: PathBuf,
}

pub(crate) fn new_table_uuid() -> String {
    uuid::Uuid::new_v4().to_string()
}

impl Catalog {
    pub(crate) fn empty(data_dir: &Path) -> Self {
        Self {
            publication_allocator: 0,
            publication_uncertain: std::sync::atomic::AtomicBool::new(false),
            reader_policy: None,
            tables: HashMap::new(),
            data_dir: data_dir.to_path_buf(),
        }
    }
    fn allocate_publication_revision(&mut self, floor: u64) -> Result<u64> {
        let next = self
            .publication_allocator
            .max(floor)
            .checked_add(1)
            .context("catalog publication revision exhausted")?;
        self.publication_allocator = next;
        Ok(next)
    }
    fn table_for_mutation(&mut self, name: &str) -> Result<&mut TableMetadata> {
        let current = self
            .tables
            .get(name)
            .with_context(|| format!("table '{name}' not found"))?
            .publication_revision;
        let next = self.allocate_publication_revision(current)?;
        let table = self
            .tables
            .get_mut(name)
            .context("validated catalog table disappeared")?;
        table.publication_revision = next;
        Ok(table)
    }
    pub fn insert_table_snapshot(&mut self, name: String, mut table: TableMetadata) -> Result<()> {
        let floor = self
            .tables
            .get(&name)
            .map_or(table.publication_revision, |previous| {
                previous
                    .publication_revision
                    .max(table.publication_revision)
            });
        table.publication_revision = self.allocate_publication_revision(floor)?;
        self.tables.insert(name, table);
        Ok(())
    }
    pub fn set_reader_policy(&mut self, policy: &crate::read_lifetime::ReaderPolicy) -> Result<()> {
        policy.validate()?;
        if let Some(previous) = &self.reader_policy {
            anyhow::ensure!(previous == policy, "reader policy cannot be hot edited");
        }
        for table in self.tables.values() {
            if let Some(previous) = &table.reader_policy {
                anyhow::ensure!(
                    previous == policy,
                    "reader policy cannot be hot edited; use coordinated rollout"
                );
            }
        }
        let base = self
            .tables
            .values()
            .fold(self.publication_allocator, |revision, table| {
                revision.max(table.publication_revision)
            });
        let last = base
            .checked_add(u64::try_from(self.tables.len())?)
            .context("catalog publication revision exhausted")?;
        let mut next = base;
        for table in self.tables.values_mut() {
            next += 1; // Entire range checked before any mutation.
            table.publication_revision = next;
            table.reader_policy = Some(policy.clone());
        }
        self.publication_allocator = last;
        self.reader_policy = Some(policy.clone());
        Ok(())
    }
    /// Load the catalog from `{data_dir}/catalog.json`.
    ///
    /// If the file does not exist, returns an empty catalog.
    /// If the file exists but is malformed, returns an error.
    pub fn load(data_dir: &Path) -> Result<Self> {
        anyhow::ensure!(
            !data_dir.join("catalog.publication-intent").try_exists()?,
            "catalog publication quarantined; inspect catalog.publication-intent before reconciliation"
        );
        let catalog_path = data_dir.join("catalog.json");

        if !catalog_path.exists() {
            return Ok(Self {
                publication_allocator: 0,
                publication_uncertain: std::sync::atomic::AtomicBool::new(false),
                reader_policy: None,
                tables: HashMap::new(),
                data_dir: data_dir.to_path_buf(),
            });
        }

        let contents = std::fs::read_to_string(&catalog_path)
            .with_context(|| format!("failed to read catalog file: {}", catalog_path.display()))?;

        let catalog_file: CatalogFile = serde_json::from_str(&contents)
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

            tables.insert(
                name,
                TableMetadata {
                    publication_revision: 0,
                    table_uuid: def.table_uuid,
                    reader_policy: def.reader_policy,
                    schema: runtime_schema,
                    segments: def.segments,
                    star_tree_config: def.star_tree_config,
                    ingestion_config,
                    transform_configs: def.transform_configs,
                    inverted_index_columns: def.inverted_index_columns,
                    bloom_filter_columns: def.bloom_filter_columns,
                    upsert_config: def.upsert_config,
                    sorted_column: def.sorted_column,
                    no_dictionary_columns: def.no_dictionary_columns,
                    range_index_columns: def.range_index_columns,
                },
            );
        }

        let catalog = Self {
            publication_allocator: 0,
            publication_uncertain: std::sync::atomic::AtomicBool::new(false),
            reader_policy: catalog_file.reader_policy,
            tables,
            data_dir: data_dir.to_path_buf(),
        };

        Ok(catalog)
    }

    /// Save the catalog to `{data_dir}/catalog.json` atomically.
    ///
    /// Writes to a temporary file in the same directory, then renames it into
    /// place. This ensures readers always see a complete file.
    pub fn ensure_publication_ready(&self) -> Result<()> {
        anyhow::ensure!(
            !self
                .publication_uncertain
                .load(std::sync::atomic::Ordering::Acquire)
                && !self
                    .data_dir
                    .join("catalog.publication-intent")
                    .try_exists()?,
            "catalog publication quarantined; inspect catalog.publication-intent before reconciliation"
        );
        Ok(())
    }

    pub fn save(&self) -> Result<()> {
        self.save_with_directory_sync(|| std::fs::File::open(&self.data_dir)?.sync_all())
    }

    fn serialize_catalog(&self) -> Result<String> {
        let mut table_defs = HashMap::with_capacity(self.tables.len());
        for (name, meta) in &self.tables {
            // Persist the base schema (without derived columns) so that the
            // on-disk format is always backward-compatible.  The full schema is
            // recomputed from base + transform_configs at load time.
            let schema_to_save = base_schema_for(meta);

            table_defs.insert(
                name.clone(),
                TableMetadataDef {
                    table_uuid: meta.table_uuid.clone(),
                    reader_policy: meta.reader_policy.clone(),
                    schema: SchemaDef::from_arrow_schema(&schema_to_save),
                    segments: meta.segments.clone(),
                    star_tree_config: meta.star_tree_config.clone(),
                    ingestion_config: meta
                        .ingestion_config
                        .as_ref()
                        .map(IngestionConfigDef::from_config),
                    transform_configs: meta.transform_configs.clone(),
                    inverted_index_columns: meta.inverted_index_columns.clone(),
                    bloom_filter_columns: meta.bloom_filter_columns.clone(),
                    upsert_config: meta.upsert_config.clone(),
                    sorted_column: meta.sorted_column.clone(),
                    no_dictionary_columns: meta.no_dictionary_columns.clone(),
                    range_index_columns: meta.range_index_columns.clone(),
                },
            );
        }

        let catalog_file = CatalogFile {
            reader_policy: self.reader_policy.clone(),
            version: 1,
            tables: table_defs,
        };

        serde_json::to_string_pretty(&catalog_file).context("failed to serialize catalog")
    }

    fn save_with_directory_sync(
        &self,
        mut sync: impl FnMut() -> std::io::Result<()>,
    ) -> Result<()> {
        self.ensure_publication_ready()?;
        let catalog_path = self.data_dir.join("catalog.json");
        let temp_path = self.data_dir.join("catalog.json.tmp");

        let json = self.serialize_catalog()?;

        std::fs::write(&temp_path, &json).with_context(|| {
            format!("failed to write temp catalog file: {}", temp_path.display())
        })?;

        std::fs::File::open(&temp_path)?
            .sync_all()
            .context("failed to sync catalog before publication")?;

        let prior = match std::fs::read(&catalog_path) {
            Ok(bytes) => Some(bytes),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(error).context("capture prior durable catalog"),
        };
        let intent = self.data_dir.join("catalog.publication-intent");
        let intent_bytes = serde_json::to_vec(&prior)?;
        let intent_file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&intent)?;
        std::io::Write::write_all(&mut &intent_file, &intent_bytes)?;
        intent_file.sync_all()?;
        std::fs::File::open(&self.data_dir)?.sync_all()?;
        let publication = std::fs::rename(&temp_path, &catalog_path).and_then(|()| sync());
        if let Err(publication_error) = publication {
            let restoration = (|| -> std::io::Result<()> {
                if let Some(prior) = &prior {
                    std::fs::write(&temp_path, prior)?;
                    std::fs::File::open(&temp_path)?.sync_all()?;
                    std::fs::rename(&temp_path, &catalog_path)?;
                } else {
                    match std::fs::remove_file(&catalog_path) {
                        Ok(()) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => return Err(error),
                    }
                }
                sync()
            })();
            if let Err(restoration_error) = restoration {
                self.publication_uncertain
                    .store(true, std::sync::atomic::Ordering::Release);
                return Err(CatalogPublicationUncertain(format!(
                    "publish: {publication_error}; restore: {restoration_error}"
                ))
                .into());
            }
            if let Err(error) = std::fs::remove_file(&intent).and_then(|()| sync()) {
                tracing::warn!(%error, "prior catalog restored; publication intent cleanup requires reconciliation");
            }
            return Err(publication_error)
                .context("catalog publication failed; prior durable state restored");
        }
        if let Err(error) = std::fs::remove_file(&intent).and_then(|()| sync()) {
            self.publication_uncertain
                .store(true, std::sync::atomic::Ordering::Release);
            return Err(CatalogPublicationUncertain(format!(
                "published catalog intent cleanup: {error}"
            ))
            .into());
        }

        Ok(())
    }

    /// Create a new table with the given name and schema.
    ///
    /// Returns an error if a table with the same name already exists.
    pub fn create_table(&mut self, name: &str, schema: SchemaRef) -> Result<()> {
        self.insert_new_table(name, schema, TableSettings::default(), &new_table_uuid())
    }

    /// Create a new table from its base schema and its settings.
    ///
    /// The settings are validated as [`Self::validate_settings`] does. The table's
    /// runtime schema is the base schema plus the columns its transforms derive.
    /// Returns an error if a table with the same name already exists or any
    /// setting is invalid.
    pub fn create_table_with_settings(
        &mut self,
        name: &str,
        base_schema: &Schema,
        settings: TableSettings,
    ) -> Result<()> {
        self.create_table_with_uuid(name, base_schema, settings, &new_table_uuid())
    }

    /// As [`Self::create_table_with_settings`], for a table whose native
    /// generation was already allocated (its Iceberg table was created for it).
    pub(crate) fn create_table_with_uuid(
        &mut self,
        name: &str,
        base_schema: &Schema,
        settings: TableSettings,
        table_uuid: &str,
    ) -> Result<()> {
        let schema = runtime_schema(name, base_schema, &settings)?;
        self.insert_new_table(name, schema, settings, table_uuid)
    }

    /// Insert a table that has no segments yet, with its runtime `schema`.
    fn insert_new_table(
        &mut self,
        name: &str,
        schema: SchemaRef,
        settings: TableSettings,
        table_uuid: &str,
    ) -> Result<()> {
        if self.tables.contains_key(name) {
            bail!("table '{name}' already exists");
        }
        let publication_revision = self.allocate_publication_revision(0)?;
        let mut table = TableMetadata {
            publication_revision,
            table_uuid: table_uuid.to_owned(),
            reader_policy: self.reader_policy.clone(),
            schema,
            segments: Vec::new(),
            star_tree_config: None,
            ingestion_config: None,
            transform_configs: None,
            inverted_index_columns: None,
            bloom_filter_columns: None,
            upsert_config: None,
            sorted_column: None,
            no_dictionary_columns: None,
            range_index_columns: None,
        };
        table.set_settings(settings);
        self.tables.insert(name.to_owned(), table);
        Ok(())
    }

    /// Check `settings` against the table: every setting must be valid for its
    /// schema (the base schema plus the columns the transforms derive) and star-tree
    /// and upsert must not both be set.
    ///
    /// Returns the runtime schema the table would have with `settings`.
    ///
    /// # Errors
    /// The table does not exist or a setting is invalid.
    pub fn validate_settings(
        &self,
        table_name: &str,
        settings: &TableSettings,
    ) -> Result<SchemaRef> {
        let table = self
            .tables
            .get(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;
        runtime_schema(table_name, &base_schema_for(table), settings)
    }

    /// Change a table's settings with `change`, the one in-memory way a table's
    /// configuration changes. Durable callers publish the settings to the table's
    /// Iceberg properties first (see
    /// [`crate::iceberg_sink::IcebergSink::update_table_config`]).
    ///
    /// Nothing changes unless every setting is valid. The runtime schema
    /// includes the columns the transforms derive.
    ///
    /// # Errors
    /// The table does not exist or a setting is invalid.
    pub fn apply_config(
        &mut self,
        table_name: &str,
        change: impl FnOnce(&mut TableSettings),
    ) -> Result<()> {
        let table = self
            .tables
            .get(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;
        let mut settings = table.settings();
        change(&mut settings);
        let schema = runtime_schema(table_name, &base_schema_for(table), &settings)?;
        let table = self.table_for_mutation(table_name)?;
        table.schema = schema;
        table.set_settings(settings);
        Ok(())
    }

    /// Install a table as Iceberg describes it: its declared schema (derived
    /// columns included) and its settings. A table the catalog already holds keeps
    /// its segments and identity; a table it does not hold starts with none.
    ///
    /// # Errors
    /// A setting is invalid for the declared schema.
    pub fn install_iceberg_table(
        &mut self,
        name: &str,
        declared_schema: SchemaRef,
        settings: TableSettings,
    ) -> Result<()> {
        let base = base_schema_without(&declared_schema, settings.transforms.as_deref());
        let validated = runtime_schema(name, &base, &settings)?;
        anyhow::ensure!(
            validated.fields().len() == declared_schema.fields().len()
                && validated
                    .fields()
                    .iter()
                    .zip(declared_schema.fields())
                    .all(|(derived, declared)| derived.name() == declared.name()),
            "table '{name}' declares columns its transforms do not derive"
        );
        if self.tables.contains_key(name) {
            let table = self.table_for_mutation(name)?;
            table.schema = declared_schema;
            table.set_settings(settings);
            return Ok(());
        }
        self.insert_new_table(name, declared_schema, settings, &new_table_uuid())
    }

    /// Remove every table whose name is not in `kept`; returns the removed names.
    /// Startup keeps exactly the tables Iceberg holds.
    pub fn retain_tables(&mut self, kept: &HashSet<String>) -> Result<Vec<String>> {
        let mut removed: Vec<String> = self
            .tables
            .keys()
            .filter(|name| !kept.contains(*name))
            .cloned()
            .collect();
        removed.sort_unstable();
        for name in &removed {
            self.drop_table(name)?;
        }
        Ok(removed)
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
        let table = self.table_for_mutation(table_name)?;

        if table.segments.iter().any(|s| s.id == segment.id) {
            tracing::info!(
                table = table_name,
                segment_id = segment.id,
                "segment already exists in catalog, skipping duplicate add"
            );
            return Ok(());
        }

        table.segments.push(segment);
        Ok(())
    }

    /// Replace a table's whole segment list.
    ///
    /// Startup recovery installs the list Iceberg holds, in commit order. Does
    /// NOT touch segment files on disk. Returns an error if the table does not
    /// exist.
    pub fn replace_segments(
        &mut self,
        table_name: &str,
        segments: Vec<SegmentMetadata>,
    ) -> Result<()> {
        self.table_for_mutation(table_name)?.segments = segments;
        Ok(())
    }

    /// Remove a table from the catalog.
    ///
    /// Returns an error if the table does not exist.
    /// Does NOT delete segment files on disk — the caller is responsible for that.
    pub fn drop_table(&mut self, name: &str) -> Result<()> {
        let previous = self
            .tables
            .get(name)
            .with_context(|| format!("table '{name}' not found"))?
            .publication_revision;
        self.allocate_publication_revision(previous)?;
        self.tables.remove(name);
        Ok(())
    }

    /// List the names of all tables in the catalog.
    pub fn list_tables(&self) -> Vec<&str> {
        self.tables.keys().map(String::as_str).collect()
    }

    /// Get a reference to the metadata for a specific table, if it exists.
    pub fn get_table(&self, name: &str) -> Option<&TableMetadata> {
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
        let table = self.table_for_mutation(table_name)?;

        let segment = table
            .segments
            .iter_mut()
            .find(|s| s.id == segment_id)
            .with_context(|| format!("segment '{segment_id}' not found in table '{table_name}'"))?;

        segment.index_config_hash = Some(config_hash.to_owned());
        segment.index_size_bytes = Some(size_bytes);
        segment.indexed_at = Some(indexed_at);
        Ok(())
    }

    /// Clear the index metadata for a specific segment (e.g. when the index is
    /// deleted or needs to be rebuilt).
    ///
    /// Resets `index_config_hash`, `index_size_bytes`, and `indexed_at` to
    /// `None`. Returns an error if the table or segment does not exist.
    pub fn clear_segment_index(&mut self, table_name: &str, segment_id: &str) -> Result<()> {
        let table = self.table_for_mutation(table_name)?;

        let segment = table
            .segments
            .iter_mut()
            .find(|s| s.id == segment_id)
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
        let table = self.table_for_mutation(table_name)?;

        let segment = table
            .segments
            .iter_mut()
            .find(|s| s.id == segment_id)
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
        let table = self.table_for_mutation(table_name)?;

        let segment = table
            .segments
            .iter_mut()
            .find(|s| s.id == segment_id)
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
        let table = self.table_for_mutation(table_name)?;

        let segment = table
            .segments
            .iter_mut()
            .find(|s| s.id == segment_id)
            .with_context(|| format!("segment '{segment_id}' not found in table '{table_name}'"))?;

        segment.range_index_hash = Some(hash.to_owned());
        Ok(())
    }

    /// Remove a segment by ID from a table's segment list.
    ///
    /// Does NOT delete segment files on disk — the caller is responsible for
    /// that. Returns an error if the table or segment does not exist.
    pub fn remove_segment(&mut self, table_name: &str, segment_id: &str) -> Result<()> {
        let table = self.table_for_mutation(table_name)?;
        let pos = table
            .segments
            .iter()
            .position(|s| s.id == segment_id)
            .with_context(|| format!("segment '{segment_id}' not found in table '{table_name}'"))?;
        table.segments.remove(pos);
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
    use crate::test_utils::write_valid_parquet;
    use chrono::TimeZone;
    use tempfile::TempDir;

    #[test]
    fn range_index_columns_must_exist_and_be_int64() {
        use datafusion::arrow::datatypes::{DataType, Field};
        let directory = tempfile::tempdir().unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("count", DataType::Int32, false),
        ]));
        let mut catalog = Catalog::load(directory.path()).unwrap();
        catalog.create_table("items", schema).unwrap();
        for column in ["name", "count"] {
            let error = catalog
                .apply_config("items", |s| s.range_columns = Some(vec![column.to_owned()]))
                .unwrap_err();
            assert!(
                error.to_string().contains("must be Int64"),
                "a non-Int64 range column must be refused at configuration, not fail a seal: {error}"
            );
        }
        let error = catalog
            .apply_config("items", |s| {
                s.range_columns = Some(vec!["absent".to_owned()])
            })
            .unwrap_err();
        assert!(error.to_string().contains("not found"));
        assert!(
            catalog
                .get_table("items")
                .unwrap()
                .range_index_columns()
                .is_none()
        );
        catalog
            .apply_config("items", |s| s.range_columns = Some(vec!["id".to_owned()]))
            .unwrap();
    }

    #[test]
    fn publication_revision_is_per_table_and_shadow_catalog_isolated() {
        let directory = tempfile::tempdir().unwrap();
        let schema = Arc::new(Schema::new(vec![datafusion::arrow::datatypes::Field::new(
            "id",
            datafusion::arrow::datatypes::DataType::Int64,
            false,
        )]));
        let mut live = Catalog::load(directory.path()).unwrap();
        live.create_table("items", schema.clone()).unwrap();
        live.create_table("profiles", schema).unwrap();
        let incoming = live.get_table("items").unwrap().clone();
        let item_revision = incoming.publication_revision();
        live.apply_config("profiles", |s| s.ingestion = None)
            .unwrap();
        assert_eq!(
            live.get_table("items").unwrap().publication_revision(),
            item_revision
        );
        let allocator = live.publication_allocator;
        let mut shadow = Catalog::empty(directory.path());
        shadow
            .insert_table_snapshot("items".into(), incoming)
            .unwrap();
        shadow
            .apply_config("items", |s| s.ingestion = None)
            .unwrap();
        assert!(shadow.get_table("items").unwrap().publication_revision() > item_revision);
        assert_eq!(
            live.get_table("items").unwrap().publication_revision(),
            item_revision
        );
        assert_eq!(live.publication_allocator, allocator);
    }

    #[test]
    fn publication_revision_stale_empty_restore_cannot_reuse_removed_stamp() {
        let directory = tempfile::tempdir().unwrap();
        let schema = Arc::new(Schema::empty());
        let mut catalog = Catalog::load(directory.path()).unwrap();
        catalog.create_table("items", schema.clone()).unwrap();
        let stale = catalog.get_table("items").unwrap().clone();
        catalog
            .apply_config("items", |s| s.ingestion = None)
            .unwrap();
        let removed_revision = catalog.get_table("items").unwrap().publication_revision();
        catalog.drop_table("items").unwrap();
        catalog.create_table("profiles", schema).unwrap();
        let prior_allocator = catalog.publication_allocator;
        catalog
            .insert_table_snapshot("items".into(), stale.clone())
            .unwrap();
        let restored = catalog.get_table("items").unwrap();
        assert_eq!(restored.table_uuid(), stale.table_uuid());
        assert!(restored.publication_revision() > removed_revision);
        assert!(restored.publication_revision() > prior_allocator);
        let prior_revision = restored.publication_revision();
        catalog
            .insert_table_snapshot("items".into(), stale)
            .unwrap();
        assert!(catalog.get_table("items").unwrap().publication_revision() > prior_revision);
    }

    #[test]
    fn publication_revision_overflow_leaves_allocator_and_tables_unchanged() {
        let directory = tempfile::tempdir().unwrap();
        let mut catalog = Catalog::load(directory.path()).unwrap();
        catalog
            .create_table("items", Arc::new(Schema::empty()))
            .unwrap();
        let before = catalog.get_table("items").unwrap().clone();
        catalog.publication_allocator = u64::MAX;
        assert!(
            catalog
                .apply_config("items", |s| s.ingestion = None)
                .is_err()
        );
        assert!(
            catalog
                .insert_table_snapshot("other".into(), before.clone())
                .is_err()
        );
        assert!(catalog.drop_table("items").is_err());
        assert_eq!(catalog.publication_allocator, u64::MAX);
        assert!(catalog.get_table("other").is_none());
        let after = catalog.get_table("items").unwrap();
        assert_eq!(after.publication_revision(), before.publication_revision());
        assert_eq!(after.table_uuid(), before.table_uuid());
        assert!(after.ingestion_config().is_none());
    }

    #[test]
    fn publication_revision_reader_policy_range_failure_is_atomic() {
        let directory = tempfile::tempdir().unwrap();
        let mut catalog = Catalog::load(directory.path()).unwrap();
        catalog
            .create_table("items", Arc::new(Schema::empty()))
            .unwrap();
        catalog
            .create_table("profiles", Arc::new(Schema::empty()))
            .unwrap();
        let before: Vec<_> = ["items", "profiles"]
            .map(|name| catalog.get_table(name).unwrap().publication_revision())
            .to_vec();
        catalog.publication_allocator = u64::MAX - 1;
        let policy =
            crate::read_lifetime::ReaderPolicy::production_defaults("revision-policy-test".into())
                .unwrap();
        assert!(catalog.set_reader_policy(&policy).is_err());
        assert_eq!(catalog.publication_allocator, u64::MAX - 1);
        assert!(catalog.reader_policy.is_none());
        for (index, name) in ["items", "profiles"].iter().enumerate() {
            let table = catalog.get_table(name).unwrap();
            assert_eq!(table.publication_revision(), before[index]);
            assert!(table.reader_policy().is_none());
        }
    }

    #[test]
    fn directory_sync_failure_restores_prior_durable_catalog() {
        let directory = TempDir::new().unwrap();
        let mut catalog = Catalog::load(directory.path()).unwrap();
        catalog.create_table("old", test_schema()).unwrap();
        catalog.save().unwrap();
        let prior = std::fs::read(directory.path().join("catalog.json")).unwrap();
        catalog.create_table("new", test_schema()).unwrap();
        let mut calls = 0;
        let error = catalog
            .save_with_directory_sync(|| {
                calls += 1;
                if calls == 1 {
                    Err(std::io::Error::other("injected post-rename sync failure"))
                } else {
                    std::fs::File::open(directory.path())?.sync_all()
                }
            })
            .unwrap_err();
        assert!(!error.is::<CatalogPublicationUncertain>());
        assert_eq!(
            std::fs::read(directory.path().join("catalog.json")).unwrap(),
            prior
        );
        let restored = Catalog::load(directory.path()).unwrap();
        assert!(restored.get_table("old").is_some());
        assert!(restored.get_table("new").is_none());
    }

    #[test]
    fn failed_restoration_quarantines_publication_and_restart() {
        let directory = TempDir::new().unwrap();
        let mut catalog = Catalog::load(directory.path()).unwrap();
        catalog.create_table("old", test_schema()).unwrap();
        catalog.save().unwrap();
        catalog.create_table("new", test_schema()).unwrap();
        let error = catalog
            .save_with_directory_sync(|| Err(std::io::Error::other("injected sync failure")))
            .unwrap_err();
        assert!(
            error
                .context("caller context")
                .is::<CatalogPublicationUncertain>()
        );
        assert!(directory.path().join("catalog.publication-intent").exists());
        assert!(catalog.ensure_publication_ready().is_err());
        assert!(catalog.save().is_err());
        assert!(Catalog::load(directory.path()).is_err());
    }

    #[test]
    fn failed_first_publication_restores_durable_absence() {
        let directory = TempDir::new().unwrap();
        let mut catalog = Catalog::load(directory.path()).unwrap();
        catalog.create_table("new", test_schema()).unwrap();
        let mut calls = 0;
        let error = catalog
            .save_with_directory_sync(|| {
                calls += 1;
                if calls == 1 {
                    Err(std::io::Error::other("injected first-save sync failure"))
                } else {
                    std::fs::File::open(directory.path())?.sync_all()
                }
            })
            .unwrap_err();
        assert!(!error.is::<CatalogPublicationUncertain>());
        assert!(!directory.path().join("catalog.json").exists());
        assert!(
            Catalog::load(directory.path())
                .unwrap()
                .list_tables()
                .is_empty()
        );
    }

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
            inverted_index_hash: None,
            bloom_filter_hash: None,
            range_index_hash: None,
            parquet_location: None,
        }
    }

    // -- FieldDef / SchemaDef round-trip tests --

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
            .create_table_with_settings(
                "analytics",
                &olap_schema(),
                TableSettings {
                    star_tree: Some(config.clone()),
                    upsert: None,
                    ..Default::default()
                },
            )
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
            .create_table_with_settings(
                "analytics",
                &olap_schema(),
                TableSettings {
                    star_tree: Some(test_star_tree_config()),
                    upsert: None,
                    ..Default::default()
                },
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

        let result = catalog.create_table_with_settings(
            "analytics",
            &olap_schema(),
            TableSettings {
                star_tree: Some(invalid_config),
                upsert: None,
                ..Default::default()
            },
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

        let result = catalog.create_table_with_settings(
            "analytics",
            &olap_schema(),
            TableSettings {
                star_tree: Some(bad_metric_config),
                upsert: None,
                ..Default::default()
            },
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
    fn applying_star_tree_config_on_existing_table() {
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
            .apply_config("analytics", |s| s.star_tree = Some(config.clone()))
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
    fn applying_star_tree_config_missing_table_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let config = test_star_tree_config();
        let result = catalog.apply_config("nonexistent", |s| s.star_tree = Some(config));
        assert!(result.is_err(), "should fail for missing table");
        assert!(
            result.unwrap_err().to_string().contains("not found"),
            "error should mention 'not found'"
        );
    }

    #[test]
    fn applying_star_tree_config_rejects_invalid_config() {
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

        let result = catalog.apply_config("analytics", |s| s.star_tree = Some(bad_config));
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
    fn applying_and_get_ingestion_config() {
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
            .apply_config("events", |s| s.ingestion = Some(config.clone()))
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
    fn clearing_ingestion_config() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        catalog
            .apply_config("events", |s| {
                s.ingestion = Some(test_ingestion_config("events"))
            })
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
            .apply_config("events", |s| s.ingestion = None)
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
    fn applying_ingestion_config_missing_table_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let result = catalog.apply_config("nonexistent", |s| {
            s.ingestion = Some(test_ingestion_config("x"))
        });
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("not found"),
            "error should mention 'not found'"
        );
    }

    #[test]
    fn clearing_ingestion_config_missing_table_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let result = catalog.apply_config("nonexistent", |s| s.ingestion = None);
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
            .apply_config("events", |s| s.ingestion = Some(config))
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
            .apply_config("events", |s| {
                s.ingestion = Some(test_ingestion_config("events"))
            })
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
    fn clearing_star_tree_config_success() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table_with_settings(
                "analytics",
                &olap_schema(),
                TableSettings {
                    star_tree: Some(test_star_tree_config()),
                    upsert: None,
                    ..Default::default()
                },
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
            .apply_config("analytics", |s| s.star_tree = None)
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
    fn clearing_star_tree_config_missing_table_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let result = catalog.apply_config("nonexistent", |s| s.star_tree = None);
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("not found"),
            "error should mention 'not found'"
        );
    }

    #[test]
    fn clearing_star_tree_config_is_idempotent() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("plain", test_schema())
            .expect("should create table without config");

        // Clear on a table that never had a config — should succeed.
        catalog
            .apply_config("plain", |s| s.star_tree = None)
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
    fn clearing_star_tree_config_round_trip() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path();

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table_with_settings(
                "analytics",
                &olap_schema(),
                TableSettings {
                    star_tree: Some(test_star_tree_config()),
                    upsert: None,
                    ..Default::default()
                },
            )
            .expect("should create table with config");
        catalog
            .apply_config("analytics", |s| s.star_tree = None)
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
    fn applying_and_get_transform_configs() {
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
            .apply_config("events", |s| s.transforms = Some(configs.clone()))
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
    fn clearing_transform_configs() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", ts_schema())
            .expect("should create table");

        catalog
            .apply_config("events", |s| s.transforms = Some(test_transform_configs()))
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
            .apply_config("events", |s| s.transforms = None)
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
            .apply_config("events", |s| s.transforms = Some(test_transform_configs()))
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
            .apply_config("events", |s| s.transforms = Some(test_transform_configs()))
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
    fn applying_transform_configs_missing_table_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let result = catalog.apply_config("nonexistent", |s| {
            s.transforms = Some(test_transform_configs())
        });
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("not found"),
            "error should mention 'not found'"
        );
    }

    #[test]
    fn applying_transform_configs_rejects_invalid_source_column() {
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

        let result = catalog.apply_config("events", |s| s.transforms = Some(bad_configs));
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
    fn applying_transform_configs_updates_runtime_schema_with_derived_columns() {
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
            .apply_config("events", |s| s.transforms = Some(test_transform_configs()))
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
    fn clearing_transform_configs_reverts_schema_to_base() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", ts_schema())
            .expect("should create table");

        let original_schema = catalog.get_table("events").unwrap().schema().clone();

        catalog
            .apply_config("events", |s| s.transforms = Some(test_transform_configs()))
            .expect("should set transforms");
        assert_eq!(
            catalog.get_table("events").unwrap().schema().fields().len(),
            5,
            "should have 5 fields with transforms"
        );

        catalog
            .apply_config("events", |s| s.transforms = None)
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
            .apply_config("events", |s| s.transforms = Some(test_transform_configs()))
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
            .apply_config("analytics", |s| s.transforms = Some(transforms))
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

        let result = catalog.apply_config("analytics", |s| s.star_tree = Some(star_tree));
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
            .apply_config("events", |s| s.transforms = Some(test_transform_configs()))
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

    // -- Inverted index columns tests --

    #[test]
    fn applying_and_get_inverted_index_columns() {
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
            .apply_config("events", |s| {
                s.inverted_columns = Some(vec!["name".to_owned()])
            })
            .expect("should set inverted index columns");

        let stored = catalog
            .get_table("events")
            .unwrap()
            .inverted_index_columns()
            .expect("inverted_index_columns should be set");
        assert_eq!(stored, &["name"]);
    }

    #[test]
    fn clearing_inverted_index_columns() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        catalog
            .apply_config("events", |s| {
                s.inverted_columns = Some(vec!["name".to_owned()])
            })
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
            .apply_config("events", |s| s.inverted_columns = None)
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
    fn applying_inverted_index_columns_validates_column_exists() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        let result = catalog.apply_config("events", |s| {
            s.inverted_columns = Some(vec!["nonexistent".to_owned()])
        });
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
    fn applying_inverted_index_columns_missing_table_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let result = catalog.apply_config("nonexistent", |s| {
            s.inverted_columns = Some(vec!["col".to_owned()])
        });
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("not found"),
            "error should mention 'not found'"
        );
    }

    #[test]
    fn clearing_inverted_index_columns_missing_table_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let result = catalog.apply_config("nonexistent", |s| s.inverted_columns = None);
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
            .apply_config("events", |s| {
                s.inverted_columns = Some(vec!["name".to_owned(), "id".to_owned()])
            })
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
            .apply_config("events", |s| {
                s.inverted_columns = Some(vec!["name".to_owned()])
            })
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
    fn applying_transform_configs_replaces_previous_derived_columns() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", ts_schema())
            .expect("should create table");

        // Set initial transforms.
        catalog
            .apply_config("events", |s| s.transforms = Some(test_transform_configs()))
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
            .apply_config("events", |s| s.transforms = Some(new_configs))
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
    fn applying_and_get_bloom_filter_columns() {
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
            .apply_config("events", |s| s.bloom_columns = Some(test_bloom_configs()))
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
    fn clearing_bloom_filter_columns() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        catalog
            .apply_config("events", |s| s.bloom_columns = Some(test_bloom_configs()))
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
            .apply_config("events", |s| s.bloom_columns = None)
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
    fn applying_bloom_filter_columns_validates_column_exists() {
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

        let result = catalog.apply_config("events", |s| s.bloom_columns = Some(bad_configs));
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
    fn applying_bloom_filter_columns_missing_table_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let result = catalog.apply_config("nonexistent", |s| {
            s.bloom_columns = Some(vec![BloomFilterColumnConfig {
                column: "col".to_owned(),
                fpp: 0.01,
                ndv: None,
            }])
        });
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("not found"),
            "error should mention 'not found'"
        );
    }

    #[test]
    fn clearing_bloom_filter_columns_missing_table_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let result = catalog.apply_config("nonexistent", |s| s.bloom_columns = None);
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
            .apply_config("events", |s| s.bloom_columns = Some(test_bloom_configs()))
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
            .apply_config("events", |s| s.bloom_columns = Some(test_bloom_configs()))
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
            .create_table_with_settings(
                "profiles",
                &upsert_schema(),
                TableSettings {
                    star_tree: None,
                    upsert: Some(config.clone()),
                    ..Default::default()
                },
            )
            .expect("should create upsert table");

        let table = catalog.get_table("profiles").expect("table should exist");
        assert_eq!(table.upsert_config(), Some(&config));
        assert!(table.star_tree_config().is_none());
    }

    #[test]
    fn create_table_rejects_star_tree_and_upsert_together() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");

        let result = catalog.create_table_with_settings(
            "bad",
            &olap_schema(),
            TableSettings {
                star_tree: Some(test_star_tree_config()),
                upsert: Some(test_upsert_config()),
                ..Default::default()
            },
        );
        assert!(result.is_err(), "should reject star-tree + upsert");

        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("cannot have both star-tree index and upsert config"),
            "error should mention incompatibility, got: {err}"
        );
    }

    #[test]
    fn applying_upsert_config_on_existing_table() {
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
            .apply_config("profiles", |s| s.upsert = Some(config.clone()))
            .expect("should set upsert config");

        assert_eq!(
            catalog.get_table("profiles").unwrap().upsert_config(),
            Some(&config),
        );
    }

    #[test]
    fn applying_upsert_config_rejects_when_star_tree_exists() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table_with_settings(
                "analytics",
                &olap_schema(),
                TableSettings {
                    star_tree: Some(test_star_tree_config()),
                    upsert: None,
                    ..Default::default()
                },
            )
            .expect("should create table with star-tree");

        let result = catalog.apply_config("analytics", |s| s.upsert = Some(test_upsert_config()));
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
            .create_table_with_settings(
                "profiles",
                &upsert_schema(),
                TableSettings {
                    star_tree: None,
                    upsert: Some(test_upsert_config()),
                    ..Default::default()
                },
            )
            .expect("should create upsert table");

        let result =
            catalog.apply_config("profiles", |s| s.star_tree = Some(test_star_tree_config()));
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
    fn clearing_upsert_config() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table_with_settings(
                "profiles",
                &upsert_schema(),
                TableSettings {
                    star_tree: None,
                    upsert: Some(test_upsert_config()),
                    ..Default::default()
                },
            )
            .expect("should create");

        catalog
            .apply_config("profiles", |s| s.upsert = None)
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
            comparison_column: None,
            max_entries: None,
        };

        let mut catalog = Catalog::load(data_dir).expect("should load");
        catalog
            .create_table_with_settings(
                "profiles",
                &upsert_schema(),
                TableSettings {
                    star_tree: None,
                    upsert: Some(config.clone()),
                    ..Default::default()
                },
            )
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

    #[test]
    fn apply_config_changes_nothing_unless_every_setting_is_valid() {
        let tmp = TempDir::new().unwrap();
        let mut catalog = Catalog::load(tmp.path()).unwrap();
        catalog.create_table("events", olap_schema()).unwrap();
        catalog
            .apply_config("events", |s| {
                s.inverted_columns = Some(vec!["country".to_owned()])
            })
            .unwrap();
        let before = catalog.get_table("events").unwrap().publication_revision();

        let error = catalog
            .apply_config("events", |s| {
                s.sorted_column = Some("country".to_owned());
                s.inverted_columns = Some(vec!["absent".to_owned()]);
            })
            .unwrap_err();
        assert!(
            format!("{error:#}").contains("column 'absent' not found"),
            "{error:#}"
        );
        let table = catalog.get_table("events").unwrap();
        assert_eq!(
            table.inverted_index_columns(),
            Some(["country".to_owned()].as_slice())
        );
        assert_eq!(table.sorted_column(), None, "the valid half did not apply");
        assert_eq!(table.publication_revision(), before, "no publication");
    }

    #[test]
    fn install_iceberg_table_keeps_the_segments_and_identity_of_a_known_table() {
        let tmp = TempDir::new().unwrap();
        let mut catalog = Catalog::load(tmp.path()).unwrap();
        catalog.create_table("events", olap_schema()).unwrap();
        catalog.add_segment("events", test_segment("s1")).unwrap();
        let uuid = catalog.get_table("events").unwrap().table_uuid().to_owned();

        catalog
            .install_iceberg_table(
                "events",
                olap_schema(),
                TableSettings {
                    sorted_column: Some("country".to_owned()),
                    ..TableSettings::default()
                },
            )
            .unwrap();
        let table = catalog.get_table("events").unwrap();
        assert_eq!(table.sorted_column(), Some("country"));
        assert_eq!(table.segments().len(), 1);
        assert_eq!(table.table_uuid(), uuid);

        catalog
            .install_iceberg_table("fresh", olap_schema(), TableSettings::default())
            .unwrap();
        assert!(catalog.get_table("fresh").unwrap().segments().is_empty());
    }

    #[test]
    fn install_iceberg_table_refuses_settings_its_schema_cannot_hold() {
        let tmp = TempDir::new().unwrap();
        let mut catalog = Catalog::load(tmp.path()).unwrap();
        let error = catalog
            .install_iceberg_table(
                "events",
                olap_schema(),
                TableSettings {
                    inverted_columns: Some(vec!["absent".to_owned()]),
                    ..TableSettings::default()
                },
            )
            .unwrap_err();
        assert!(format!("{error:#}").contains("not found"), "{error:#}");
        assert!(catalog.get_table("events").is_none());
    }

    #[test]
    fn retain_tables_removes_the_unlisted_and_names_them() {
        let tmp = TempDir::new().unwrap();
        let mut catalog = Catalog::load(tmp.path()).unwrap();
        for name in ["keep", "gone_b", "gone_a"] {
            catalog.create_table(name, olap_schema()).unwrap();
        }
        let removed = catalog
            .retain_tables(&HashSet::from(["keep".to_owned()]))
            .unwrap();
        assert_eq!(removed, ["gone_a", "gone_b"]);
        assert_eq!(catalog.list_tables(), ["keep"]);
    }
}
