use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::index_state::{IndexKind, IndexRecord, IndexState, SegmentIndexes};
use crate::ingestion::config::IngestionConfig;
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
// Serde-friendly intermediate types for Arrow schema
// ---------------------------------------------------------------------------

/// Serializable representation of a single Arrow field.
///
/// Arrow's `Field` / `DataType` don't implement serde traits, so the table config
/// files use this intermediate struct. `data_type` is stored as a custom
/// string representation that handles both simple types (via `DataType::Display`)
/// and compound types like `List(name:inner_type:nullable)`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FieldDef {
    pub name: String,
    #[serde(alias = "type")]
    pub data_type: String,
    pub nullable: bool,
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
    pub fn to_arrow_field(&self) -> Result<Field> {
        let dt = data_type_from_string(&self.data_type)?;
        Ok(Field::new(&self.name, dt, self.nullable))
    }
}

// ---------------------------------------------------------------------------
// Public types
// ---------------------------------------------------------------------------

/// Metadata for a single immutable segment within a table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentMetadata {
    /// Segment identifier. Streaming segments use
    /// `{table_name}__p{partition}__o{latest_offset}`; `.load` segments a ULID.
    pub id: String,
    /// Number of rows in this segment's Parquet file.
    pub row_count: usize,
    /// Size of the Parquet file in bytes.
    pub size_bytes: u64,
    /// Where the committed Parquet file lives: an `s3://` URL or a local path.
    pub parquet_location: String,
    /// The sidecar indexes built for this segment. Kept beside the index files in
    /// `indexes.json`; see [`crate::index_state`].
    pub indexes: SegmentIndexes,
}

impl SegmentMetadata {
    /// The local Parquet file, or `None` when the file lives in object storage.
    pub(crate) fn local_parquet_path(&self) -> Option<PathBuf> {
        if self.parquet_location.starts_with("s3://") {
            None
        } else {
            Some(PathBuf::from(&self.parquet_location))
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
    settings: TableSettings,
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
    pub const fn settings(&self) -> &TableSettings {
        &self.settings
    }

    /// The base schema (without derived transform columns).
    ///
    /// This is the schema that matches the raw ingestion data — use it for
    /// deserializing messages from Kafka. The full schema (with derived
    /// columns) is available via [`schema()`].
    pub fn base_schema(&self) -> SchemaRef {
        if self.settings.transforms.is_none() {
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
        self.settings.star_tree.as_ref()
    }

    /// The saved ingestion config, if any.
    pub const fn ingestion_config(&self) -> Option<&IngestionConfig> {
        self.settings.ingestion.as_ref()
    }

    /// The transform configs, if any.
    pub fn transform_configs(&self) -> Option<&[TransformConfig]> {
        self.settings.transforms.as_deref()
    }

    /// The columns configured for inverted (bitmap) indexes, if any.
    pub fn inverted_index_columns(&self) -> Option<&[String]> {
        self.settings.inverted_columns.as_deref()
    }

    /// The columns configured for range (bit-sliced) indexes, if any.
    pub fn range_index_columns(&self) -> Option<&[String]> {
        self.settings.range_columns.as_deref()
    }

    /// The per-column bloom filter configs, if any.
    pub fn bloom_filter_columns(&self) -> Option<&[BloomFilterColumnConfig]> {
        self.settings.bloom_columns.as_deref()
    }

    /// The bloom filter column names as a plain `Vec<String>`.
    pub fn bloom_filter_column_names(&self) -> Vec<String> {
        self.settings
            .bloom_columns
            .as_deref()
            .map_or_else(Vec::new, |configs| {
                configs.iter().map(|c| c.column.clone()).collect()
            })
    }

    /// The upsert (primary-key deduplication) config, if any.
    pub const fn upsert_config(&self) -> Option<&UpsertConfig> {
        self.settings.upsert.as_ref()
    }

    /// The column to sort by when flushing to Parquet, if any.
    pub fn sorted_column(&self) -> Option<&str> {
        self.settings.sorted_column.as_deref()
    }

    /// Columns that should not use dictionary encoding, if any.
    pub fn no_dictionary_columns(&self) -> Option<&[String]> {
        self.settings.no_dictionary_columns.as_deref()
    }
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
    base_schema_without(&table.schema, table.settings.transforms.as_deref())
}

/// In-memory catalog that tracks all tables and their segments.
///
/// Nothing in it is persisted by the catalog itself. Startup fills it from Iceberg
/// (the tables, their settings and their committed segments); the only local
/// state is each segment's `indexes.json`, written by [`Self::set_segment_index`]
/// and by the seal.
#[derive(Debug)]
pub struct Catalog {
    // Independent scalar in read-view Catalogs; readers compare their table stamp only.
    publication_allocator: u64,
    reader_policy: Option<crate::read_lifetime::ReaderPolicy>,
    tables: HashMap<String, TableMetadata>,
    data_dir: PathBuf,
}

pub(crate) fn new_table_uuid() -> String {
    uuid::Uuid::new_v4().to_string()
}

impl Catalog {
    pub fn new(data_dir: &Path) -> Self {
        Self {
            publication_allocator: 0,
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
        let table = TableMetadata {
            publication_revision,
            table_uuid: table_uuid.to_owned(),
            reader_policy: self.reader_policy.clone(),
            schema,
            segments: Vec::new(),
            settings,
        };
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
        let mut settings = table.settings().clone();
        change(&mut settings);
        let schema = runtime_schema(table_name, &base_schema_for(table), &settings)?;
        let table = self.table_for_mutation(table_name)?;
        table.schema = schema;
        table.settings = settings;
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
            table.settings = settings;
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

    /// Record that `segment_id` has (`Some`) or no longer has (`None`) the index
    /// of `kind`, in the segment's `indexes.json` and in memory.
    ///
    /// The file is written first; nothing changes in memory if that fails.
    ///
    /// # Errors
    /// The table or segment does not exist, or `indexes.json` cannot be written.
    pub fn set_segment_index(
        &mut self,
        table_name: &str,
        segment_id: &str,
        kind: IndexKind,
        state: Option<IndexState>,
    ) -> Result<()> {
        let segment_dir = self
            .data_dir
            .join("tables")
            .join(table_name)
            .join(segment_id);
        let table = self.table_for_mutation(table_name)?;
        let segment = table
            .segments
            .iter_mut()
            .find(|s| s.id == segment_id)
            .with_context(|| format!("segment '{segment_id}' not found in table '{table_name}'"))?;
        let mut indexes = segment.indexes.clone();
        indexes.set(kind, state);
        IndexRecord {
            parquet_location: segment.parquet_location.clone(),
            row_count: segment.row_count,
            indexes: indexes.clone(),
        }
        .write(&segment_dir)?;
        segment.indexes = indexes;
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
        let mut catalog = Catalog::new(directory.path());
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
        let mut live = Catalog::new(directory.path());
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
        let mut shadow = Catalog::new(directory.path());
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
        let mut catalog = Catalog::new(directory.path());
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
        let mut catalog = Catalog::new(directory.path());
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
        let mut catalog = Catalog::new(directory.path());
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
            parquet_location: format!("/data/tables/t/{id}/data.parquet"),
            indexes: SegmentIndexes::default(),
        }
    }

    // -- Catalog JSON serialization round-trip --

    // -- create_table tests --

    #[test]
    fn create_table_success() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());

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
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());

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
        let catalog = Catalog::new(tmp.path());
        assert!(catalog.list_tables().is_empty());
    }

    #[test]
    fn list_tables_multiple() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::new(tmp.path());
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

    // -- data_dir accessor test --

    #[test]
    fn data_dir_accessor() {
        let tmp = TempDir::new().expect("should create temp dir");
        let catalog = Catalog::new(tmp.path());
        assert_eq!(catalog.data_dir(), tmp.path());
    }

    // -- validate_schema tests --

    #[test]
    fn validate_schema_new_table_always_passes() {
        let tmp = TempDir::new().expect("should create temp dir");
        let catalog = Catalog::new(tmp.path());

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
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());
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

    // -- Catalog JSON format verification --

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
    fn create_table_with_config_rejects_invalid_star_tree_config() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::new(tmp.path());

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
        let mut catalog = Catalog::new(tmp.path());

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

        let mut catalog = Catalog::new(data_dir);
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
    }

    #[test]
    fn applying_star_tree_config_missing_table_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::new(tmp.path());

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
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());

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
        let mut catalog = Catalog::new(tmp.path());

        let result = catalog.apply_config("nonexistent", |s| s.ingestion = None);
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("not found"),
            "error should mention 'not found'"
        );
    }

    // -- Segment index metadata tests --

    // -- update_segment_index tests --

    // -- clear_segment_index tests --

    // -- clear_star_tree_config tests --

    #[test]
    fn clearing_star_tree_config_success() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::new(tmp.path());
        catalog
            .create_table_with_settings(
                "analytics",
                &olap_schema(),
                TableSettings {
                    star_tree: Some(test_star_tree_config()),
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
        let mut catalog = Catalog::new(tmp.path());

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
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());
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
    fn applying_transform_configs_missing_table_errors() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::new(tmp.path());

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
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());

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

    // -- remove_segment tests --

    #[test]
    fn remove_segment_success() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());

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
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());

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
        let mut catalog = Catalog::new(tmp.path());

        let result = catalog.apply_config("nonexistent", |s| s.inverted_columns = None);
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("not found"),
            "error should mention 'not found'"
        );
    }

    #[test]
    fn applying_transform_configs_replaces_previous_derived_columns() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());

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
        let mut catalog = Catalog::new(tmp.path());

        let result = catalog.apply_config("nonexistent", |s| s.bloom_columns = None);
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("not found"),
            "error should mention 'not found'"
        );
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
        let mut catalog = Catalog::new(tmp.path());

        let config = test_upsert_config();
        catalog
            .create_table_with_settings(
                "profiles",
                &upsert_schema(),
                TableSettings {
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
        let mut catalog = Catalog::new(tmp.path());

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
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());
        catalog
            .create_table_with_settings(
                "analytics",
                &olap_schema(),
                TableSettings {
                    star_tree: Some(test_star_tree_config()),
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
        let mut catalog = Catalog::new(tmp.path());
        catalog
            .create_table_with_settings(
                "profiles",
                &upsert_schema(),
                TableSettings {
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
        let mut catalog = Catalog::new(tmp.path());
        catalog
            .create_table_with_settings(
                "profiles",
                &upsert_schema(),
                TableSettings {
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
    fn apply_config_changes_nothing_unless_every_setting_is_valid() {
        let tmp = TempDir::new().unwrap();
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());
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
        let mut catalog = Catalog::new(tmp.path());
        for name in ["keep", "gone_b", "gone_a"] {
            catalog.create_table(name, olap_schema()).unwrap();
        }
        let removed = catalog
            .retain_tables(&HashSet::from(["keep".to_owned()]))
            .unwrap();
        assert_eq!(removed, ["gone_a", "gone_b"]);
        assert_eq!(catalog.list_tables(), ["keep"]);
    }

    fn catalog_with_segment(directory: &TempDir) -> Catalog {
        let mut catalog = Catalog::new(directory.path());
        catalog.create_table("events", test_schema()).unwrap();
        catalog
            .add_segment("events", test_segment("seg-1"))
            .unwrap();
        std::fs::create_dir_all(directory.path().join("tables/events/seg-1")).unwrap();
        catalog
    }

    #[test]
    fn set_segment_index_updates_memory_and_the_segment_record() {
        let directory = tempfile::tempdir().unwrap();
        let mut catalog = catalog_with_segment(&directory);
        let state = IndexState::built_now("hash-a".to_owned(), Some(64));
        catalog
            .set_segment_index("events", "seg-1", IndexKind::StarTree, Some(state.clone()))
            .unwrap();

        let indexes = &catalog.get_table("events").unwrap().segments()[0].indexes;
        assert_eq!(indexes.star_tree, Some(state));
        assert_eq!(indexes.inverted, None);
        let record = IndexRecord::read(&directory.path().join("tables/events/seg-1"))
            .unwrap()
            .expect("the record is written beside the index files");
        assert_eq!(&record.indexes, indexes);
        assert_eq!(record.parquet_location, "/data/tables/t/seg-1/data.parquet");
        assert_eq!(record.row_count, 1000);
    }

    #[test]
    fn set_segment_index_keeps_the_other_kinds_and_none_clears_one() {
        let directory = tempfile::tempdir().unwrap();
        let mut catalog = catalog_with_segment(&directory);
        for (kind, hash) in [
            (IndexKind::StarTree, "s"),
            (IndexKind::Inverted, "i"),
            (IndexKind::Range, "r"),
        ] {
            catalog
                .set_segment_index(
                    "events",
                    "seg-1",
                    kind,
                    Some(IndexState::built_now(hash.to_owned(), None)),
                )
                .unwrap();
        }
        catalog
            .set_segment_index("events", "seg-1", IndexKind::Inverted, None)
            .unwrap();

        let indexes = &catalog.get_table("events").unwrap().segments()[0].indexes;
        assert_eq!(indexes.config_hash(IndexKind::StarTree), Some("s"));
        assert_eq!(indexes.config_hash(IndexKind::Inverted), None);
        assert_eq!(indexes.config_hash(IndexKind::Range), Some("r"));
        let record = IndexRecord::read(&directory.path().join("tables/events/seg-1"))
            .unwrap()
            .unwrap();
        assert_eq!(&record.indexes, indexes);
    }

    #[test]
    fn set_segment_index_for_a_missing_table_or_segment_errors_and_writes_nothing() {
        let directory = tempfile::tempdir().unwrap();
        let mut catalog = catalog_with_segment(&directory);
        let state = Some(IndexState::built_now("h".to_owned(), None));
        assert!(
            catalog
                .set_segment_index("nope", "seg-1", IndexKind::Range, state.clone())
                .is_err()
        );
        assert!(
            catalog
                .set_segment_index("events", "nope", IndexKind::Range, state)
                .is_err()
        );
        assert!(!directory.path().join("tables/events/nope").exists());
        assert!(
            IndexRecord::read(&directory.path().join("tables/events/seg-1"))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn a_failed_record_write_leaves_the_segment_unchanged() {
        let directory = tempfile::tempdir().unwrap();
        let mut catalog = catalog_with_segment(&directory);
        // The segment directory is a file, so the record cannot be written.
        let segment_dir = directory.path().join("tables/events/seg-1");
        std::fs::remove_dir(&segment_dir).unwrap();
        std::fs::write(&segment_dir, b"not a directory").unwrap();
        let error = catalog
            .set_segment_index(
                "events",
                "seg-1",
                IndexKind::Range,
                Some(IndexState::built_now("h".to_owned(), None)),
            )
            .unwrap_err();
        assert!(!error.to_string().is_empty());
        assert_eq!(
            catalog.get_table("events").unwrap().segments()[0].indexes,
            SegmentIndexes::default()
        );
    }
}
