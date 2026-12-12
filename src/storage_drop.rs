//! DROP TABLE: the Iceberg table is the durable record, and the local table
//! directory is disposable state.
//!
//! The sequence is:
//!
//! 1. The table leaves the in-memory catalog, so no new query can plan against
//!    it (the command handler stops its ingestion first).
//! 2. The Iceberg table is dropped through the catalog. This is the durable
//!    step; a crash before it leaves the table intact.
//! 3. The table's local directory (index sidecars and any other local state) is
//!    deleted. A crash between steps 2 and 3 leaves the directory behind;
//!    startup deletes every local table directory Iceberg does not hold, or one
//!    whose recorded generation differs from the current table's.
//!
//! The catalog's `drop_table` removes the table's pointer only: the data and
//! metadata files of the dropped table stay in the warehouse for both the file
//! catalog and a REST catalog (neither is asked to purge them).
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};
use tokio::sync::Mutex;

use crate::bitmap_registry::BitmapRegistry;
use crate::catalog::Catalog;
use crate::iceberg_sink::IcebergSink;
use crate::ingestion::mutable_table_provider::TableProviderRegistry;
use crate::query_exec::MutableSegmentsRegistry;
use crate::upsert::PkIndexRegistry;

/// The Iceberg drop was refused while the targeted table was still present.
///
/// The in-memory catalog entry and the generation fence were restored; nothing
/// was dropped. The command handler re-registers the session provider and
/// restarts the table's ingestion.
#[derive(Debug)]
pub struct DropNotPublished {
    pub error: anyhow::Error,
}

impl std::fmt::Display for DropNotPublished {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "DROP not published; the table is still in Iceberg: {:#}",
            self.error
        )
    }
}

impl std::error::Error for DropNotPublished {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.error.as_ref())
    }
}

/// The table left memory and its Iceberg table is gone or its outcome is unknown.
///
/// Local cleanup was attempted; `locations` are the dropped table's segment data
/// files so the caller can invalidate caches that key on them. The caller also
/// clears the table's health entries.
#[derive(Debug)]
pub struct DropAfterDurableStep {
    pub error: anyhow::Error,
    pub locations: Vec<String>,
}

impl std::fmt::Display for DropAfterDurableStep {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{:#}", self.error)
    }
}

impl std::error::Error for DropAfterDurableStep {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.error.as_ref())
    }
}

/// The per-table in-memory state a DROP releases.
///
/// Every field is optional so a caller that has no such registry (a bare
/// storage test, or a process without ingestion) can pass
/// [`DropRegistries::default`].
#[derive(Debug, Default)]
pub struct DropRegistries<'a> {
    /// Upsert validity bitmaps; the one validity store.
    pub bitmaps: Option<&'a BitmapRegistry>,
    /// The upsert primary-key index / manager.
    pub pk_index: Option<&'a PkIndexRegistry>,
    /// The published `MutableTableProvider`, including its snapshot cell.
    pub table_providers: Option<&'a TableProviderRegistry>,
    /// The partition-keyed mutable segment lists.
    pub mutable_segments: Option<&'a MutableSegmentsRegistry>,
    /// Ingestion health entries (`<table>` and `<table>:p<partition>`).
    pub health: Option<&'a crate::health::HealthRegistry>,
}

/// Drop `name`: remove it from memory, drop its Iceberg table, then delete its
/// local directory. Returns the dropped table's segment locations so the caller
/// can invalidate caches that key on them.
///
/// If the Iceberg drop fails while the very table the DROP targeted is still
/// present, the in-memory catalog entry is restored and the error is returned:
/// nothing was dropped. A failure whose outcome is unknown finishes the local
/// cleanup and is still reported; a restart resolves the durable state from
/// Iceberg.
///
/// # Errors
/// The table is not in the catalog, a lock is poisoned, the Iceberg drop fails,
/// or the local directory cannot be deleted.
pub async fn drop_table(
    catalog: Arc<RwLock<Catalog>>,
    data_dir: PathBuf,
    name: String,
    sink: Arc<IcebergSink>,
    registries: DropRegistries<'_>,
) -> Result<Vec<String>> {
    let catalog_handle = Arc::clone(&catalog);
    let (table, table_uuid, locations) = {
        let mut catalog = catalog
            .write()
            .map_err(|error| anyhow::anyhow!("catalog poisoned: {error}"))?;
        let table = catalog
            .get_table(&name)
            .with_context(|| format!("table '{name}' not found"))?
            .clone();
        let locations = table
            .segments()
            .iter()
            .map(|segment| segment.parquet_location.clone())
            .collect();
        let table_uuid = table.table_uuid().to_owned();
        catalog.drop_table(&name)?;
        drop(catalog);
        (table, table_uuid, locations)
    };

    let maintenance: Arc<Mutex<()>> = sink.maintenance_gate();
    let publication = maintenance.lock().await;
    // A seal of the dropped generation that was already queued must not
    // recreate the table after the catalog drop below.
    sink.fence_table_generation(&name, &table_uuid)?;
    let ident = iceberg::TableIdent::new(sink.namespace().clone(), name.clone());
    let durable = async {
        if sink.catalog().table_exists(&ident).await? {
            sink.drop_owned_table_under_maintenance(&name).await?;
        }
        Ok::<(), anyhow::Error>(())
    }
    .await;
    let error = match durable {
        Ok(()) => None,
        Err(error) => {
            match targeted_table_is_present(&sink, &name, &table_uuid).await {
                Ok(true) => {
                    // The table is certainly still in Iceberg: nothing was dropped.
                    sink.reopen_table_generation(&name, &table_uuid)?;
                    catalog_handle
                        .write()
                        .map_err(|poison| anyhow::anyhow!("catalog poisoned: {poison}"))?
                        .insert_table_snapshot(name.clone(), table)?;
                    return Err(anyhow::Error::new(DropNotPublished { error }));
                }
                Ok(false) => {}
                Err(check) => {
                    // The outcome is unknown, so the DROP goes ahead; a restart
                    // resolves the durable state from Iceberg.
                    tracing::warn!(table = %name, "DROP outcome check failed: {check:#}");
                }
            }
            Some(error)
        }
    };
    drop(publication);
    drop(maintenance);

    if let Err(error) = release_in_memory_state(&name, &registries) {
        return Err(anyhow::Error::new(DropAfterDurableStep {
            error,
            locations,
        }));
    }
    if let Err(error) = remove_local_directory(&data_dir.join("tables").join(&name)).await {
        return Err(anyhow::Error::new(DropAfterDurableStep {
            error,
            locations,
        }));
    }

    if let Some(error) = error {
        return Err(anyhow::Error::new(DropAfterDurableStep {
            error,
            locations,
        }));
    }
    Ok(locations)
}

/// Whether the very table the DROP targeted is still in Iceberg, so the DROP
/// certainly did nothing. A table of the name with another UUID was created
/// after a drop whose response was lost; that is not the targeted table.
async fn targeted_table_is_present(
    sink: &IcebergSink,
    name: &str,
    table_uuid: &str,
) -> Result<bool> {
    let ident = iceberg::TableIdent::new(sink.namespace().clone(), name.to_owned());
    if !sink.catalog().table_exists(&ident).await? {
        return Ok(false);
    }
    let current = sink.load_owned_table(name).await?;
    Ok(current.metadata().uuid().to_string() == table_uuid)
}

fn release_in_memory_state(name: &str, registries: &DropRegistries<'_>) -> Result<()> {
    if let Some(bitmaps) = registries.bitmaps {
        crate::bitmap_registry::remove_table_bitmaps(bitmaps, name)?;
    }
    if let Some(pk_index) = registries.pk_index {
        pk_index
            .write()
            .map_err(|error| anyhow::anyhow!("pk registry poisoned: {error}"))?
            .remove(name);
    }
    if let Some(table_providers) = registries.table_providers {
        crate::ingestion::mutable_table_provider::deregister_table_provider(table_providers, name)?;
    }
    if let Some(mutable_segments) = registries.mutable_segments {
        mutable_segments
            .write()
            .map_err(|error| anyhow::anyhow!("mutable segments registry poisoned: {error}"))?
            .remove(name);
    }
    if let Some(health) = registries.health {
        let prefix = format!("{name}:p");
        health
            .write()
            .map_err(|error| anyhow::anyhow!("ingestion health registry poisoned: {error}"))?
            .retain(|entry, _| entry != name && !entry.starts_with(&prefix));
    }
    Ok(())
}

async fn remove_local_directory(source: &Path) -> Result<()> {
    match tokio::fs::remove_dir_all(source).await {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error)
            .with_context(|| format!("delete local table directory '{}'", source.display())),
    }
}
