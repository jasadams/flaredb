//! Durable generation-fenced DROP. Storage owns publication and replay; command
//! handlers only dispatch the operation and invalidate disposable caches.
use crate::catalog::Catalog;
use crate::iceberg_sink::IcebergSink;
use crate::reader_retirement::{RetirementRoot, RetirementState, prepare_writer_root};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

#[derive(Serialize, Deserialize)]
struct PendingDrop {
    name: String,
    native_uuid: String,
    owned_uuid: Option<String>,
}
fn persist_pending(path: &Path, pending: &PendingDrop) -> Result<()> {
    std::fs::create_dir_all(path.parent().context("DROP descriptor parent missing")?)?;
    let tmp = path.with_extension("tmp");
    let file = std::fs::File::create(&tmp)?;
    serde_json::to_writer(&file, pending)?;
    file.sync_all()?;
    std::fs::rename(tmp, path)?;
    std::fs::File::open(path.parent().context("DROP descriptor parent missing")?)?.sync_all()?;
    Ok(())
}
fn remove_pending(path: &Path) -> Result<()> {
    std::fs::remove_file(path)?;
    std::fs::File::open(path.parent().context("DROP descriptor parent missing")?)?.sync_all()?;
    Ok(())
}
async fn finish_shared(sink: &IcebergSink, pending: &PendingDrop) -> Result<()> {
    sink.fence_table_generation(&pending.name, &pending.native_uuid)?;
    let ident = iceberg::TableIdent::new(sink.namespace().clone(), pending.name.clone());
    if sink.catalog().table_exists(&ident).await? {
        let table = sink.load_owned_table(&pending.name).await?;
        // A table of this name with another UUID was created after the DROP: the
        // dropped generation is already gone and the new table is not ours to drop.
        if pending.owned_uuid.as_deref() == Some(table.metadata().uuid().to_string().as_str()) {
            sink.drop_owned_table_under_maintenance(&pending.name)
                .await
                .context(
                    "owned DROP publication uncertain; durable pending descriptor retained for restart",
                )?;
        }
    }
    Ok(())
}

/// The id of a DROP's retirement root page. It names the page's objects, because a
/// root is immutable: a DROP that was refused and is tried again after the table
/// gained a segment prepares a different page, not a conflicting one. A page left
/// by the refused attempt only lists files of the table, which stay vetoed from
/// collection while the table is current.
fn drop_root_id(table_uuid: &str, page: usize, objects: &[String]) -> String {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    for object in objects {
        digest.update(object.as_bytes());
        digest.update([0]);
    }
    let digest = format!("{:x}", digest.finalize());
    let short = &digest[..16];
    format!("drop-{table_uuid}-{page}-{short}")
}

/// Whether the very table a DROP targeted is still in Iceberg, so the DROP
/// certainly did nothing. A table of the name with another UUID was created after
/// a drop whose response was lost; that is not the targeted table.
async fn targeted_table_is_present(sink: &IcebergSink, pending: &PendingDrop) -> Result<bool> {
    let ident = iceberg::TableIdent::new(sink.namespace().clone(), pending.name.clone());
    if !sink.catalog().table_exists(&ident).await? {
        return Ok(false);
    }
    let current = sink.load_owned_table(&pending.name).await?;
    Ok(pending.owned_uuid.as_deref() == Some(current.metadata().uuid().to_string().as_str()))
}

fn prepare_drop_objects(
    data_dir: &Path,
    table_uuid: &str,
    policy: &crate::read_lifetime::ReaderPolicy,
    objects: &[String],
) -> Result<()> {
    for (page, objects) in objects.chunks(1024).enumerate() {
        ensure!(
            prepare_writer_root(
                data_dir,
                RetirementRoot {
                    root_id: drop_root_id(table_uuid, page, objects),
                    table_uuid: table_uuid.to_owned(),
                    authority: data_dir.to_string_lossy().into_owned(),
                    identity: format!("drop:{table_uuid}"),
                    policy_id: policy.policy_id.clone(),
                    objects: objects.to_vec(),
                    state: RetirementState::Prepared,
                    next_object: 0,
                    retained_bytes: 0,
                }
            )?,
            "writer retirement gate not installed"
        );
    }
    Ok(())
}

/// Catalog -> owned-maintenance -> file-retirement order matches admission and
/// collector.
///
/// The one durable step is dropping the Iceberg table (its catalog
/// pointer), under the sink's maintenance gate; the table then leaves the
/// in-memory catalog. A crash before that step is rolled forward at restart from
/// the pending-DROP descriptor.
pub async fn drop_table(
    catalog: Arc<RwLock<Catalog>>,
    data_dir: PathBuf,
    name: String,
    sink: Arc<IcebergSink>,
) -> Result<Vec<String>> {
    tokio::task::spawn_blocking(move || {
        let runtime = tokio::runtime::Handle::current();
        let mut catalog = catalog
            .write()
            .map_err(|error| anyhow::anyhow!("catalog poisoned: {error}"))?;
        let table = catalog
            .get_table(&name)
            .with_context(|| format!("table '{name}' not found"))?
            .clone();
        // Legacy native stores can remove logical visibility while retaining
        // their immutable archive indefinitely. Unknown policy never authorizes
        // physical collection.
        let policy = table.reader_policy().cloned();
        let gate = sink.maintenance_gate();
        let _publication = runtime.block_on(gate.lock());
        let owned = runtime.block_on(async {
            let ident = iceberg::TableIdent::new(sink.namespace().clone(), name.clone());
            if sink.catalog().table_exists(&ident).await? {
                Ok::<_, anyhow::Error>(Some(sink.load_owned_table(&name).await?))
            } else {
                Ok(None)
            }
        })?;
        if let Some(owned) = &owned {
            crate::owned_retirement::journal_owned_drop(
                owned,
                &data_dir,
                table.table_uuid(),
                &data_dir.to_string_lossy(),
                policy
                    .as_ref()
                    .context("owned DROP requires persisted retirement policy")?,
            )?;
        }
        let source = data_dir.join("tables").join(&name);
        let archive = data_dir
            .join("reader-retirement/data")
            .join(table.table_uuid());
        let locations: Vec<String> = table
            .segments()
            .iter()
            .map(|segment| segment.parquet_location.clone())
            .collect();
        // A data file inside the table's own directory is retired with the
        // archive of that directory, not as an object of its own.
        let mut objects: Vec<String> = locations
            .iter()
            .filter(|location| !Path::new(location.as_str()).starts_with(&source))
            .cloned()
            .collect();
        if source.try_exists()? {
            objects.push(archive.to_string_lossy().into_owned());
        }
        if let Some(policy) = &policy {
            prepare_drop_objects(&data_dir, table.table_uuid(), policy, &objects)?;
        }
        let pending = PendingDrop {
            name: name.clone(),
            native_uuid: table.table_uuid().to_owned(),
            owned_uuid: owned
                .as_ref()
                .map(|table| table.metadata().uuid().to_string()),
        };
        let descriptor = data_dir
            .join("reader-pending-drops")
            .join(format!("{}.json", table.table_uuid()));
        persist_pending(&descriptor, &pending)?;
        if source.try_exists()? {
            std::fs::create_dir_all(archive.parent().context("DROP archive parent missing")?)?;
            crate::file_lifetime::with_local_mutation(|| {
                std::fs::rename(&source, &archive)?;
                Ok(())
            })?;
        }
        if let Err(error) = runtime.block_on(finish_shared(&sink, &pending)) {
            let still_there = runtime.block_on(targeted_table_is_present(&sink, &pending));
            if matches!(still_there, Ok(true)) {
                // The table is certainly still in Iceberg: nothing was dropped.
                if archive.try_exists()? {
                    crate::file_lifetime::with_local_mutation(|| {
                        std::fs::rename(&archive, &source)?;
                        Ok(())
                    })?;
                }
                sink.reopen_table_generation(&name, table.table_uuid())?;
                remove_pending(&descriptor)?;
                return Err(error).context("DROP not published; storage restored");
            }
            // The Iceberg table is gone or its state is unknown: the DROP goes
            // ahead. The table leaves memory now, the descriptor stays, and
            // restart finishes whatever the Iceberg drop left undone.
            catalog.drop_table(&name)?;
            return Err(error);
        }
        catalog.drop_table(&name)?;
        remove_pending(&descriptor)?;
        drop(catalog);
        Ok(locations)
    })
    .await
    .context("DROP storage worker failed")?
}

/// Run before ingestion/query admission after startup sink construction. A
/// fresh authoritative UUID prevents replay from dropping a recreated table.
pub async fn recover_pending_drops(data_dir: &Path, sink: &Arc<IcebergSink>) -> Result<usize> {
    let directory = data_dir.join("reader-pending-drops");
    if !directory.try_exists()? {
        return Ok(0);
    }
    let mut completed = 0;
    for entry in std::fs::read_dir(directory)? {
        let path = entry?.path();
        if path.extension().is_none_or(|extension| extension != "json") {
            continue;
        }
        let pending: PendingDrop = serde_json::from_reader(std::fs::File::open(&path)?)?;
        let gate = sink.maintenance_gate();
        let _publication = gate.lock().await;
        finish_shared(sink, &pending).await?;
        remove_pending(&path)?;
        completed += 1;
    }
    Ok(completed)
}
