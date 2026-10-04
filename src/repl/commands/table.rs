use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result, bail};

use rust_olap::catalog::{Catalog, FieldDef};
use rust_olap::upsert::UpsertConfig;

pub fn handle_tables(catalog: &Arc<RwLock<Catalog>>) -> Result<()> {
    let cat = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
    let mut names: Vec<&str> = cat.list_tables();
    names.sort_unstable();
    let table_info: Vec<(String, usize, usize)> = names
        .iter()
        .filter_map(|name| {
            cat.get_table(name).map(|table| {
                let segment_count = table.segments().len();
                let total_rows: usize = table.segments().iter().map(|s| s.row_count).sum();
                ((*name).to_owned(), segment_count, total_rows)
            })
        })
        .collect();
    drop(cat);

    if table_info.is_empty() {
        println!("No tables registered. Use .load <path> <table_name>");
        return Ok(());
    }

    for (name, segment_count, total_rows) in &table_info {
        println!("  {name}  ({segment_count} segments, {total_rows} rows)");
    }

    Ok(())
}

pub fn handle_schema(catalog: &Arc<RwLock<Catalog>>, table_name: &str) -> Result<()> {
    let cat = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
    let table = cat
        .get_table(table_name)
        .with_context(|| format!("table '{table_name}' not found"))?;
    let schema = Arc::clone(table.schema());
    drop(cat);

    for field in schema.fields() {
        println!("  {:<30} {}", field.name(), field.data_type());
    }

    Ok(())
}

pub fn handle_drop(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    table_name: &str,
    decoded_column_cache: Option<&rust_olap::column_cache::DecodedColumnCache>,
) -> Result<()> {
    let retired_locations = {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let mut locations = Vec::new();
        if decoded_column_cache.is_some() {
            let table = cat
                .get_table(table_name)
                .with_context(|| format!("table '{table_name}' not found"))?;
            for segment in table.segments() {
                if let Some(location) = &segment.parquet_location {
                    locations.push(location.clone());
                }
                let path = data_dir
                    .join("tables")
                    .join(table_name)
                    .join(&segment.id)
                    .join("data.parquet");
                if path.exists() {
                    let canonical = std::fs::canonicalize(&path).with_context(|| {
                        format!("resolve dropped Parquet identity: {}", path.display())
                    })?;
                    locations.push(canonical.to_string_lossy().into_owned());
                }
            }
        }
        cat.drop_table(table_name)?;
        cat.save().context("failed to save catalog after drop")?;
        locations
    };

    let table_dir = data_dir.join("tables").join(table_name);
    let deletion = if table_dir.exists() {
        rust_olap::file_lifetime::with_local_mutation(|| {
            std::fs::remove_dir_all(&table_dir)?;
            Ok(())
        })
    } else {
        Ok(())
    };
    if let Some(cache) = decoded_column_cache {
        for location in retired_locations {
            cache.invalidate_location(&location);
        }
    }
    deletion
        .with_context(|| format!("failed to delete table directory: {}", table_dir.display()))?;

    println!("Dropped table '{table_name}'");
    Ok(())
}

pub fn handle_create(catalog: &Arc<RwLock<Catalog>>, args: &str) -> Result<()> {
    let (table_name, schema_json, upsert_json) = parse_create_args(args)?;

    let field_defs: Vec<FieldDef> =
        serde_json::from_str(&schema_json).context("failed to parse schema JSON")?;

    if field_defs.is_empty() {
        bail!("schema must have at least one field");
    }

    let fields: Vec<datafusion::arrow::datatypes::Field> = field_defs
        .iter()
        .map(FieldDef::to_arrow_field)
        .collect::<anyhow::Result<_>>()?;

    let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(fields));

    let upsert_config: Option<UpsertConfig> = upsert_json
        .map(|json| serde_json::from_str(&json))
        .transpose()
        .context("failed to parse upsert config JSON")?;

    {
        let mut cat = catalog
            .write()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.create_table_with_config(&table_name, schema, None, upsert_config)?;
        cat.save().context("failed to save catalog")?;
    }

    println!("Created table '{table_name}'");
    Ok(())
}

fn parse_create_args(args: &str) -> Result<(String, String, Option<String>)> {
    let args = args.trim();
    let space_idx = args
        .find(char::is_whitespace)
        .context("Usage: .create <table_name> '<schema_json>' [--upsert '<upsert_json>']")?;

    let table_name = args[..space_idx].to_owned();
    let rest = args[space_idx..].trim();

    let (schema_json, rest) =
        extract_single_quoted(rest).context("schema JSON must be wrapped in single quotes")?;

    let upsert_json = if let Some(after_flag) = rest.strip_prefix("--upsert") {
        let (json, _) = extract_single_quoted(after_flag.trim())
            .context("upsert JSON must be wrapped in single quotes")?;
        Some(json)
    } else {
        None
    };

    Ok((table_name, schema_json, upsert_json))
}

pub(super) fn extract_single_quoted(s: &str) -> Option<(String, &str)> {
    let s = s.trim();
    let s = s.strip_prefix('\'')?;
    let end = s.find('\'')?;
    let content = s[..end].to_owned();
    let rest = s[end + 1..].trim();
    Some((content, rest))
}
