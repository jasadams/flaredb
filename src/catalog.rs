use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// Serde-friendly intermediate types for Arrow schema
// ---------------------------------------------------------------------------

/// Serializable representation of a single Arrow field.
///
/// Arrow's `Field` / `DataType` don't implement serde traits, so we use this
/// intermediate struct for JSON persistence. `data_type` is stored as the
/// string produced by `DataType::Display` and parsed back via `DataType::FromStr`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct FieldDef {
    name: String,
    data_type: String,
    nullable: bool,
}

impl FieldDef {
    fn from_arrow_field(field: &Field) -> Self {
        Self {
            name: field.name().clone(),
            data_type: field.data_type().to_string(),
            nullable: field.is_nullable(),
        }
    }

    fn to_arrow_field(&self) -> Result<Field> {
        let dt: DataType = self
            .data_type
            .parse()
            .map_err(|e| anyhow::anyhow!("failed to parse data type '{}': {e}", self.data_type))?;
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
}

// ---------------------------------------------------------------------------
// Public types
// ---------------------------------------------------------------------------

/// Metadata for a single immutable segment within a table.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct SegmentMetadata {
    /// ULID identifier for this segment.
    pub(crate) id: String,
    /// Number of rows in this segment's Parquet file.
    pub(crate) row_count: usize,
    /// Size of the Parquet file in bytes.
    pub(crate) size_bytes: u64,
    /// When this segment was created.
    pub(crate) created_at: DateTime<Utc>,
}

/// Metadata for a table: its Arrow schema plus the list of segments.
#[derive(Debug, Clone)]
pub(crate) struct TableMetadata {
    schema: SchemaRef,
    segments: Vec<SegmentMetadata>,
}

impl TableMetadata {
    /// The Arrow schema for this table.
    pub(crate) const fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// The segments belonging to this table.
    pub(crate) fn segments(&self) -> &[SegmentMetadata] {
        &self.segments
    }
}

/// On-disk catalog format: version marker plus tables map.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct CatalogFile {
    version: u32,
    tables: HashMap<String, TableMetadataDef>,
}

/// In-memory catalog that tracks all tables and their segments.
///
/// Persisted as `catalog.json` in the data directory. All mutations must be
/// followed by a `save()` call to persist changes.
#[derive(Debug)]
pub(crate) struct Catalog {
    tables: HashMap<String, TableMetadata>,
    data_dir: PathBuf,
}

impl Catalog {
    /// Load the catalog from `{data_dir}/catalog.json`.
    ///
    /// If the file does not exist, returns an empty catalog.
    /// If the file exists but is malformed, returns an error.
    pub(crate) fn load(data_dir: &Path) -> Result<Self> {
        let catalog_path = data_dir.join("catalog.json");

        if !catalog_path.exists() {
            return Ok(Self {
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
            tables.insert(
                name,
                TableMetadata {
                    schema,
                    segments: def.segments,
                },
            );
        }

        Ok(Self {
            tables,
            data_dir: data_dir.to_path_buf(),
        })
    }

    /// Save the catalog to `{data_dir}/catalog.json` atomically.
    ///
    /// Writes to a temporary file in the same directory, then renames it into
    /// place. This ensures readers always see a complete file.
    pub(crate) fn save(&self) -> Result<()> {
        let catalog_path = self.data_dir.join("catalog.json");
        let temp_path = self.data_dir.join("catalog.json.tmp");

        let mut table_defs = HashMap::with_capacity(self.tables.len());
        for (name, meta) in &self.tables {
            table_defs.insert(
                name.clone(),
                TableMetadataDef {
                    schema: SchemaDef::from_arrow_schema(&meta.schema),
                    segments: meta.segments.clone(),
                },
            );
        }

        let catalog_file = CatalogFile {
            version: 1,
            tables: table_defs,
        };

        let json =
            serde_json::to_string_pretty(&catalog_file).context("failed to serialize catalog")?;

        std::fs::write(&temp_path, &json).with_context(|| {
            format!("failed to write temp catalog file: {}", temp_path.display())
        })?;

        std::fs::rename(&temp_path, &catalog_path).with_context(|| {
            format!(
                "failed to rename temp catalog file {} -> {}",
                temp_path.display(),
                catalog_path.display()
            )
        })?;

        Ok(())
    }

    /// Create a new table with the given name and schema.
    ///
    /// Returns an error if a table with the same name already exists.
    pub(crate) fn create_table(&mut self, name: &str, schema: SchemaRef) -> Result<()> {
        if self.tables.contains_key(name) {
            bail!("table '{name}' already exists");
        }

        self.tables.insert(
            name.to_owned(),
            TableMetadata {
                schema,
                segments: Vec::new(),
            },
        );

        Ok(())
    }

    /// Add a segment to an existing table.
    ///
    /// Returns an error if the table does not exist.
    pub(crate) fn add_segment(&mut self, table_name: &str, segment: SegmentMetadata) -> Result<()> {
        let table = self
            .tables
            .get_mut(table_name)
            .with_context(|| format!("table '{table_name}' not found"))?;

        table.segments.push(segment);
        Ok(())
    }

    /// Remove a table from the catalog.
    ///
    /// Returns an error if the table does not exist.
    /// Does NOT delete segment files on disk — the caller is responsible for that.
    pub(crate) fn drop_table(&mut self, name: &str) -> Result<()> {
        if self.tables.remove(name).is_none() {
            bail!("table '{name}' not found");
        }
        Ok(())
    }

    /// List the names of all tables in the catalog.
    pub(crate) fn list_tables(&self) -> Vec<&str> {
        self.tables.keys().map(String::as_str).collect()
    }

    /// Get a reference to the metadata for a specific table, if it exists.
    pub(crate) fn get_table(&self, name: &str) -> Option<&TableMetadata> {
        self.tables.get(name)
    }

    /// The data directory this catalog is associated with.
    pub(crate) fn data_dir(&self) -> &Path {
        &self.data_dir
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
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
}
