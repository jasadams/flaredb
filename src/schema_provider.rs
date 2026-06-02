use std::any::Any;
use std::collections::HashMap;
use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use datafusion::catalog::{SchemaProvider, TableProvider};
use datafusion::common::DataFusionError;

use crate::catalog::Catalog;
use crate::inverted_index::{INVERTED_INDEX_FILENAME, InvertedIndex};
use crate::table_provider::SegmentTable;

/// A `DataFusion` [`SchemaProvider`] backed by the OLAP catalog.
///
/// `OlapSchema` resolves table names to [`SegmentTable`] instances by reading
/// metadata from the shared [`Catalog`]. This is the glue that lets `DataFusion`'s
/// SQL engine query tables managed by rust-olap without manual per-table
/// registration.
///
/// The `overrides` map holds table providers that were explicitly registered
/// via [`SchemaProvider::register_table`] (e.g., a [`MutableTableProvider`]
/// during streaming ingestion). When a table name appears in `overrides`, the
/// override takes precedence over the catalog-backed `SegmentTable`.
pub struct OlapSchema {
    catalog: Arc<RwLock<Catalog>>,
    overrides: RwLock<HashMap<String, Arc<dyn TableProvider>>>,
    /// Cache of deserialized inverted indexes keyed by `data.parquet` path.
    ///
    /// Indexes are loaded once on first access and reused for all subsequent
    /// queries, avoiding repeated disk I/O of `inverted.idx` files.
    inverted_cache: RwLock<HashMap<PathBuf, Arc<InvertedIndex>>>,
}

impl fmt::Debug for OlapSchema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OlapSchema")
            .field("catalog", &"<locked>")
            .finish()
    }
}

impl OlapSchema {
    /// Create a new `OlapSchema` wrapping the given shared catalog.
    pub fn new(catalog: Arc<RwLock<Catalog>>) -> Self {
        Self {
            catalog,
            overrides: RwLock::new(HashMap::new()),
            inverted_cache: RwLock::new(HashMap::new()),
        }
    }

    /// Load inverted indexes for the given segment paths, using the cache
    /// to avoid re-reading indexes that were already deserialized.
    ///
    /// New indexes are read from disk and inserted into the cache. Returns
    /// a map suitable for passing to [`SegmentTable::new`].
    ///
    /// Note: the cache reflects the index version at first-load time. If the
    /// background indexer rebuilds an existing `inverted.idx`, the cached
    /// entry will be stale until the next process restart. This is safe
    /// (the old index is valid, just not reflecting the latest build) but
    /// means post-rebuild queries won't benefit from the updated index
    /// until restart.
    fn load_inverted_indexes(
        &self,
        segment_paths: &[PathBuf],
    ) -> Result<HashMap<PathBuf, Arc<InvertedIndex>>, DataFusionError> {
        let mut cache = self
            .inverted_cache
            .write()
            .map_err(|e| DataFusionError::Internal(format!("inverted_cache lock poisoned: {e}")))?;
        let mut result = HashMap::with_capacity(segment_paths.len());

        for path in segment_paths {
            if let Some(idx) = cache.get(path) {
                result.insert(path.clone(), Arc::clone(idx));
                continue;
            }

            let Some(segment_dir) = path.parent() else {
                continue;
            };
            let idx_path = segment_dir.join(INVERTED_INDEX_FILENAME);
            if !idx_path.exists() {
                continue;
            }

            let idx = (|| -> anyhow::Result<InvertedIndex> {
                let mut f = std::fs::File::open(&idx_path)?;
                InvertedIndex::read_from(&mut f)
            })();

            match idx {
                Ok(idx) => {
                    let arc_idx = Arc::new(idx);
                    cache.insert(path.clone(), Arc::clone(&arc_idx));
                    result.insert(path.clone(), arc_idx);
                }
                Err(e) => {
                    tracing::warn!(
                        "failed to load inverted index from {}: {e:#}",
                        idx_path.display()
                    );
                }
            }
        }

        drop(cache);
        Ok(result)
    }
}

#[async_trait]
impl SchemaProvider for OlapSchema {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn table_names(&self) -> Vec<String> {
        let mut names: Vec<String> = match self.catalog.read() {
            Ok(catalog) => catalog
                .list_tables()
                .into_iter()
                .map(String::from)
                .collect(),
            Err(e) => {
                eprintln!("BUG: catalog RwLock poisoned in table_names(): {e}");
                Vec::new()
            }
        };

        // Merge in any override names not already present from the catalog.
        if let Ok(overrides) = self.overrides.read() {
            for key in overrides.keys() {
                if !names.contains(key) {
                    names.push(key.clone());
                }
            }
        }

        names
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>, DataFusionError> {
        // Check overrides first — an explicitly registered provider (e.g. a
        // MutableTableProvider during streaming ingestion) takes precedence
        // over the catalog-backed SegmentTable.
        if let Ok(overrides) = self.overrides.read()
            && let Some(provider) = overrides.get(name)
        {
            return Ok(Some(Arc::clone(provider)));
        }

        let catalog = self
            .catalog
            .read()
            .map_err(|e| DataFusionError::Internal(format!("catalog lock poisoned: {e}")))?;

        let Some(table_meta) = catalog.get_table(name) else {
            return Ok(None);
        };

        let schema = Arc::clone(table_meta.schema());

        let segment_paths: Vec<_> = table_meta
            .segments()
            .iter()
            .map(|seg| {
                catalog
                    .data_dir()
                    .join("tables")
                    .join(name)
                    .join(&seg.id)
                    .join("data.parquet")
            })
            .collect();

        let bloom_filter_columns = table_meta.bloom_filter_column_names();

        drop(catalog);

        let inverted_indexes = self.load_inverted_indexes(&segment_paths)?;

        Ok(Some(Arc::new(SegmentTable::new(
            schema,
            segment_paths,
            bloom_filter_columns,
            inverted_indexes,
        ))))
    }

    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> datafusion::common::Result<Option<Arc<dyn TableProvider>>> {
        let mut overrides = self
            .overrides
            .write()
            .map_err(|e| DataFusionError::Internal(format!("overrides lock poisoned: {e}")))?;
        Ok(overrides.insert(name, table))
    }

    fn deregister_table(
        &self,
        name: &str,
    ) -> datafusion::common::Result<Option<Arc<dyn TableProvider>>> {
        let mut overrides = self
            .overrides
            .write()
            .map_err(|e| DataFusionError::Internal(format!("overrides lock poisoned: {e}")))?;
        Ok(overrides.remove(name))
    }

    fn table_exist(&self, name: &str) -> bool {
        // Check overrides first.
        if let Ok(overrides) = self.overrides.read()
            && overrides.contains_key(name)
        {
            return true;
        }

        match self.catalog.read() {
            Ok(catalog) => catalog.get_table(name).is_some(),
            Err(e) => {
                eprintln!("BUG: catalog RwLock poisoned in table_exist(): {e}");
                false
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::SegmentMetadata;
    use crate::segment::write_segment;
    use chrono::{TimeZone, Utc};
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::prelude::SessionContext;
    use std::path::PathBuf;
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
        }
    }

    /// Helper: write a CSV file to the given directory.
    fn write_csv(dir: &std::path::Path, name: &str, content: &str) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, content).expect("failed to write CSV file");
        path
    }

    #[test]
    fn table_names_empty_catalog() {
        let tmp = TempDir::new().expect("should create temp dir");
        let catalog = Catalog::load(tmp.path()).expect("should load empty catalog");
        let schema = OlapSchema::new(Arc::new(RwLock::new(catalog)));

        assert!(
            schema.table_names().is_empty(),
            "empty catalog should have no table names"
        );
    }

    #[test]
    fn table_names_returns_all_tables() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("alpha", test_schema())
            .expect("should create table");
        catalog
            .create_table("beta", test_schema())
            .expect("should create table");

        let schema = OlapSchema::new(Arc::new(RwLock::new(catalog)));
        let mut names = schema.table_names();
        names.sort();
        assert_eq!(names, vec!["alpha", "beta"]);
    }

    #[test]
    fn table_exist_returns_true_for_existing_table() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        let schema = OlapSchema::new(Arc::new(RwLock::new(catalog)));
        assert!(schema.table_exist("events"), "existing table should exist");
        assert!(
            !schema.table_exist("nonexistent"),
            "missing table should not exist"
        );
    }

    #[tokio::test]
    async fn table_returns_none_for_missing_table() {
        let tmp = TempDir::new().expect("should create temp dir");
        let catalog = Catalog::load(tmp.path()).expect("should load");
        let schema = OlapSchema::new(Arc::new(RwLock::new(catalog)));

        let result = schema
            .table("nonexistent")
            .await
            .expect("should not error for missing table");
        assert!(result.is_none(), "missing table should return None");
    }

    #[tokio::test]
    async fn table_returns_segment_table_for_existing_table() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("orders", test_schema())
            .expect("should create table");
        catalog
            .add_segment("orders", test_segment("seg001"))
            .expect("should add segment");

        let schema = OlapSchema::new(Arc::new(RwLock::new(catalog)));

        let result = schema
            .table("orders")
            .await
            .expect("should not error for existing table");
        assert!(
            result.is_some(),
            "existing table should return Some(TableProvider)"
        );

        let provider = result.expect("already checked is_some");
        assert_eq!(
            provider.schema(),
            test_schema(),
            "returned provider should have the table's schema"
        );
    }

    #[tokio::test]
    async fn integration_register_olap_schema_and_query_table() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("should create csv dir");

        // Write two CSV files with the same schema.
        let csv1 = write_csv(
            &csv_dir,
            "batch1.csv",
            "city,country,population\nTokyo,Japan,13960000\nDelhi,India,11030000\n",
        );
        let csv2 = write_csv(
            &csv_dir,
            "batch2.csv",
            "city,country,population\nLondon,UK,8982000\nParis,France,2161000\nBerlin,Germany,3645000\n",
        );

        // Write segments to disk using the segment writer.
        let (schema, meta1) = write_segment(&csv1, "cities", &data_dir, None, None, None)
            .await
            .expect("write_segment for batch1 should succeed");
        let (_schema2, meta2) = write_segment(&csv2, "cities", &data_dir, None, None, None)
            .await
            .expect("write_segment for batch2 should succeed");

        // Build a catalog with the table and both segments.
        let mut catalog = Catalog::load(&data_dir).expect("should load catalog");
        catalog
            .create_table("cities", schema)
            .expect("should create table");
        catalog
            .add_segment("cities", meta1)
            .expect("should add segment 1");
        catalog
            .add_segment("cities", meta2)
            .expect("should add segment 2");

        // Create OlapSchema and register it with DataFusion as the "public" schema.
        let olap_schema = OlapSchema::new(Arc::new(RwLock::new(catalog)));
        let ctx = SessionContext::new();

        let catalog_provider = ctx
            .catalog("datafusion")
            .expect("default catalog should exist");
        catalog_provider
            .register_schema("public", Arc::new(olap_schema))
            .expect("should register schema");

        // Query: COUNT(*) should return 5 (2 + 3 rows from two segments).
        let df = ctx
            .sql("SELECT COUNT(*) AS cnt FROM cities")
            .await
            .expect("SQL query should succeed");
        let results = df.collect().await.expect("collect should succeed");

        assert_eq!(results.len(), 1, "should have one result batch");
        let batch = &results[0];
        let count_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .expect("count column should be Int64");
        assert_eq!(
            count_col.value(0),
            5,
            "COUNT(*) should return 5 (2 + 3 rows from two segments)"
        );

        // Query: filter by country.
        let df = ctx
            .sql("SELECT city FROM cities WHERE country = 'Japan'")
            .await
            .expect("SQL query should succeed");
        let results = df.collect().await.expect("collect should succeed");

        let row_count: usize = results.iter().map(|b| b.num_rows()).sum();
        assert_eq!(row_count, 1, "only Tokyo should match country = 'Japan'");

        let city_col = results[0]
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .expect("city column should be StringArray");
        assert_eq!(city_col.value(0), "Tokyo");
    }
}
