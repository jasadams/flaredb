//! Creating a table, and what a table holds.

use std::sync::RwLock;

use anyhow::Result;

use crate::bitmap_registry::{BitmapRegistry, table_validity};
use crate::catalog::{Catalog, SegmentMetadata};
use crate::iceberg_sink::IcebergSink;
use crate::ingestion::live_table::{LiveTableRegistry, get_live_table};
use crate::table_settings::TableSettings;
use crate::table_snapshot::{MutableSegmentView, RowCounts};
use crate::upsert::PkIndexRegistry;

/// Refuse a schema given by a caller that has no columns.
///
/// # Errors
/// The schema is empty.
pub fn ensure_has_fields(schema: &datafusion::arrow::datatypes::Schema) -> Result<()> {
    anyhow::ensure!(
        !schema.fields().is_empty(),
        "schema must have at least one field"
    );
    Ok(())
}

/// Create a table with its settings, in Iceberg and in memory.
///
/// Every way of
/// creating a table with settings goes through here, so an upsert table has a key
/// index as soon as it exists. The index (its keyspace) is created first, so a
/// store that cannot create it refuses the table before anything else is created;
/// a failed create removes it.
///
/// # Errors
/// The key index or the table cannot be created.
pub async fn create_table_with_key_index(
    catalog: &RwLock<Catalog>,
    sink: &IcebergSink,
    pk_index: &PkIndexRegistry,
    table_name: &str,
    schema: &datafusion::arrow::datatypes::Schema,
    settings: TableSettings,
) -> Result<()> {
    let added = match settings.upsert.as_ref() {
        Some(upsert) if pk_index.get(table_name)?.is_none() => {
            pk_index.create_table_index(table_name, upsert)?;
            true
        }
        _ => false,
    };
    if let Err(error) = sink
        .create_table(catalog, table_name, schema, settings)
        .await
    {
        if added {
            pk_index.release_table(table_name)?;
        }
        return Err(error);
    }
    Ok(())
}

#[derive(Debug)]
pub struct Rows {
    pub counts: RowCounts,
    /// Rows stored in memory, not yet saved, and the bytes they hold.
    pub in_memory: usize,
    pub in_memory_bytes: u64,
}

/// A table's saved segments and rows at one moment, for `.tables` and
/// `.describe`.
///
/// A table with a live provider is read from one published
/// snapshot, so a seal cannot show its rows twice or not at all. Any other table
/// is changed only by commands typed at this prompt: its segments are the
/// catalog's (`catalog_segments`).
pub fn published_contents(
    table_name: &str,
    catalog_segments: Vec<SegmentMetadata>,
    providers: &LiveTableRegistry,
    bitmaps: &BitmapRegistry,
) -> Result<(Vec<SegmentMetadata>, Rows)> {
    if let Some(provider) = get_live_table(providers, table_name) {
        let snapshot = provider.snapshot()?;
        let mutable = snapshot.mutable();
        let rows = Rows {
            counts: snapshot.row_counts()?,
            in_memory: mutable.iter().map(MutableSegmentView::visible_rows).sum(),
            in_memory_bytes: mutable
                .iter()
                .filter(|view| view.visible_rows() > 0)
                .map(|view| view.segment().estimated_bytes())
                .sum(),
        };
        return Ok((snapshot.sealed_metadata().to_vec(), rows));
    }
    let validity = table_validity(bitmaps, table_name)?;
    let rows = Rows {
        counts: RowCounts::sealed(&catalog_segments, validity.as_ref())?,
        in_memory: 0,
        in_memory_bytes: 0,
    };
    Ok((catalog_segments, rows))
}

/// The size of a table's saved Parquet data files, as recorded per segment.
pub fn saved_data_bytes(segments: &[SegmentMetadata]) -> u64 {
    segments.iter().map(|segment| segment.size_bytes).sum()
}
