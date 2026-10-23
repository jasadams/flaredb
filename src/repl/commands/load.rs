use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result, bail};

use rust_olap::catalog::Catalog;
use rust_olap::indexer::{BackgroundIndexer, IndexAction, IndexJob};
use rust_olap::segment::write_segment;

pub async fn handle_load(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    path: &str,
    table_name: &str,
    indexer: &BackgroundIndexer,
    object_store_config: Option<&rust_olap::object_storage::ObjectStorageConfig>,
) -> Result<()> {
    let source_path = Path::new(path);
    if !source_path.exists() {
        bail!("File not found: {path}");
    }

    let (
        transforms,
        inverted_index_columns,
        bloom_filter_columns,
        sorted_column,
        no_dictionary_columns,
    ) = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.ensure_publication_ready()?;
        let table = cat.get_table(table_name);
        let t = table.and_then(|t| t.transform_configs().map(<[_]>::to_vec));
        let inv = table.and_then(|t| t.inverted_index_columns().map(<[_]>::to_vec));
        let bloom = table.and_then(|t| t.bloom_filter_columns().map(<[_]>::to_vec));
        let sorted = table.and_then(|t| t.sorted_column().map(String::from));
        let ndc = table.and_then(|t| t.no_dictionary_columns().map(<[_]>::to_vec));
        drop(cat);
        (t, inv, bloom, sorted, ndc)
    };

    let (schema, metadata) = write_segment(
        source_path,
        table_name,
        data_dir,
        transforms.as_deref(),
        inverted_index_columns.as_deref(),
        bloom_filter_columns.as_deref(),
        sorted_column.as_deref(),
        no_dictionary_columns.as_deref(),
        object_store_config,
    )
    .await?;
    let row_count = metadata.row_count;
    let segment_id = metadata.id.clone();

    let cleanup_segment = |reason: &str| {
        let segment_dir = data_dir.join("tables").join(table_name).join(&segment_id);
        if segment_dir.exists() {
            match std::fs::remove_dir_all(&segment_dir) {
                Ok(()) => {
                    eprintln!("Cleaned up orphaned segment {segment_id} after {reason}");
                }
                Err(e) => {
                    eprintln!("Warning: failed to clean up orphaned segment {segment_id}: {e}");
                }
            }
        }
    };

    let save_result = {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;

        if let Err(e) = cat.validate_schema(table_name, &schema) {
            cleanup_segment("schema validation failure");
            return Err(e);
        }

        let result = save_loaded_membership(&mut cat, table_name, schema, metadata);
        drop(cat);
        result
    };

    if let Err(error) = save_result {
        if !error.is::<rust_olap::catalog::CatalogPublicationUncertain>() {
            cleanup_segment("save failure");
        }
        return Err(error);
    }

    let star_tree_config = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.get_table(table_name)
            .and_then(|t| t.star_tree_config().cloned())
    };

    if let Some(config) = star_tree_config {
        let config_hash = config.config_hash();
        indexer.submit(vec![IndexJob {
            table_name: table_name.to_owned(),
            segment_id: segment_id.clone(),
            action: IndexAction::StarTree {
                config,
                config_hash,
            },
        }]);
    }

    println!("Loaded {row_count} rows into '{table_name}' from {path}");
    Ok(())
}

fn save_loaded_membership(
    catalog: &mut Catalog,
    table_name: &str,
    schema: datafusion::arrow::datatypes::SchemaRef,
    metadata: rust_olap::catalog::SegmentMetadata,
) -> Result<()> {
    catalog.ensure_publication_ready()?;
    let previous = catalog.get_table(table_name).cloned();
    if previous.is_none() {
        catalog.create_table(table_name, schema)?;
    }
    catalog.add_segment(table_name, metadata)?;
    let result = catalog.save().context("failed to save catalog after load");
    if result
        .as_ref()
        .is_err_and(|error| !error.is::<rust_olap::catalog::CatalogPublicationUncertain>())
    {
        if let Some(previous) = previous {
            catalog.insert_table_snapshot(table_name.to_owned(), previous)?;
        } else {
            catalog.drop_table(table_name)?;
        }
    }
    result
}
