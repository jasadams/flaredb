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
        ensure!(
            pending.owned_uuid.as_deref() == Some(table.metadata().uuid().to_string().as_str()),
            "pending DROP shared UUID changed; preserve and inspect descriptor"
        );
        sink.drop_owned_table_under_maintenance(&pending.name)
            .await
            .context(
                "owned DROP publication uncertain; durable pending descriptor retained for restart",
            )?;
    }
    Ok(())
}

fn publish_native_drop(
    catalog: &mut Catalog,
    name: &str,
    table: crate::catalog::TableMetadata,
    source: &Path,
    archive: &Path,
    descriptor: &Path,
) -> Result<()> {
    catalog.drop_table(name)?;
    if let Err(error) = catalog.save() {
        if error.is::<crate::catalog::CatalogPublicationUncertain>() {
            return Err(error);
        }
        catalog.insert_table_snapshot(name.to_owned(), table)?;
        if archive.try_exists()? {
            crate::file_lifetime::with_local_mutation(|| {
                std::fs::rename(archive, source)?;
                Ok(())
            })?;
        }
        remove_pending(descriptor)?;
        return Err(error).context("native DROP publication restored before shared removal");
    }
    std::fs::File::open(catalog.data_dir().join("catalog.json"))?.sync_all()?;
    std::fs::File::open(catalog.data_dir())?.sync_all()?;
    Ok(())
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
                    root_id: format!("drop-{table_uuid}-{page}"),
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
/// collector. Native durable non-admission precedes irreversible shared removal.
pub async fn drop_table(
    catalog: Arc<RwLock<Catalog>>,
    data_dir: PathBuf,
    name: String,
    sink: Option<Arc<IcebergSink>>,
) -> Result<Vec<String>> {
    tokio::task::spawn_blocking(move || {
        let runtime = tokio::runtime::Handle::current();
        let mut catalog = catalog
            .write()
            .map_err(|error| anyhow::anyhow!("catalog poisoned: {error}"))?;
        catalog.ensure_publication_ready()?;
        let table = catalog
            .get_table(&name)
            .with_context(|| format!("table '{name}' not found"))?
            .clone();
        // Legacy native stores can remove logical visibility while retaining
        // their immutable archive indefinitely. Unknown policy never authorizes
        // physical collection.
        let policy = table.reader_policy().cloned();
        let gate = sink.as_ref().map(|sink| sink.maintenance_gate());
        let _publication = gate.as_ref().map(|gate| runtime.block_on(gate.lock()));
        let owned = if let Some(sink) = &sink {
            runtime.block_on(async {
                let ident = iceberg::TableIdent::new(sink.namespace().clone(), name.clone());
                if sink.catalog().table_exists(&ident).await? {
                    Ok::<_, anyhow::Error>(Some(sink.load_owned_table(&name).await?))
                } else {
                    Ok(None)
                }
            })?
        } else {
            None
        };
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
        let mut objects: Vec<String> = table
            .segments()
            .iter()
            .filter_map(|segment| segment.parquet_location.clone())
            .collect();
        let locations = objects.clone();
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
        publish_native_drop(&mut catalog, &name, table, &source, &archive, &descriptor)?;
        if let Some(sink) = &sink {
            runtime.block_on(finish_shared(sink, &pending))?;
        }
        ensure!(
            catalog.get_table(&name).is_none(),
            "native DROP visibility unexpectedly restored"
        );
        remove_pending(&descriptor)?;
        drop(catalog);
        Ok(locations)
    })
    .await
    .context("DROP storage worker failed")?
}

/// Run before ingestion/query admission after startup sink construction. A
/// fresh authoritative UUID prevents replay from dropping a recreated table.
pub async fn recover_pending_drops(
    data_dir: &Path,
    native: &Arc<RwLock<Catalog>>,
    sink: Option<&Arc<IcebergSink>>,
) -> Result<usize> {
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
        let prepublication = native
            .read()
            .map_err(|error| anyhow::anyhow!("pending DROP catalog poisoned: {error}"))?
            .get_table(&pending.name)
            .is_some_and(|table| table.table_uuid() == pending.native_uuid);
        if prepublication {
            let source = data_dir.join("tables").join(&pending.name);
            let archive = data_dir
                .join("reader-retirement/data")
                .join(&pending.native_uuid);
            if archive.try_exists()? && !source.try_exists()? {
                crate::file_lifetime::with_local_mutation(|| {
                    std::fs::rename(&archive, &source)?;
                    Ok(())
                })?;
            }
            remove_pending(&path)?;
            completed += 1;
            continue;
        }
        if let Some(sink) = sink {
            let gate = sink.maintenance_gate();
            let _publication = gate.lock().await;
            finish_shared(sink, &pending).await?;
        } else {
            ensure!(
                pending.owned_uuid.is_none(),
                "pending owned DROP requires configured sink before admission"
            );
        }
        remove_pending(&path)?;
        completed += 1;
    }
    Ok(completed)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn failed_native_drop_restoration_advances_runtime_publication_revision() {
        let directory = tempfile::tempdir().unwrap();
        let mut catalog = Catalog::load(directory.path()).unwrap();
        catalog
            .create_table(
                "items",
                Arc::new(datafusion::arrow::datatypes::Schema::empty()),
            )
            .unwrap();
        catalog.save().unwrap();
        let durable_before = std::fs::read(directory.path().join("catalog.json")).unwrap();
        let table = catalog.get_table("items").unwrap().clone();
        let before_revision = table.publication_revision();
        let before_uuid = table.table_uuid().to_owned();
        let source = directory.path().join("tables/items");
        let archive = directory
            .path()
            .join("reader-retirement/data")
            .join(&before_uuid);
        std::fs::create_dir_all(&source).unwrap();
        std::fs::write(source.join("row-owner"), b"preserved").unwrap();
        std::fs::create_dir_all(archive.parent().unwrap()).unwrap();
        std::fs::rename(&source, &archive).unwrap();
        let descriptor = directory
            .path()
            .join("reader-pending-drops")
            .join(format!("{before_uuid}.json"));
        persist_pending(
            &descriptor,
            &PendingDrop {
                name: "items".into(),
                native_uuid: before_uuid.clone(),
                owned_uuid: None,
            },
        )
        .unwrap();
        // Real filesystem failure occurs before durable catalog publication.
        std::fs::create_dir(directory.path().join("catalog.json.tmp")).unwrap();
        assert!(
            publish_native_drop(&mut catalog, "items", table, &source, &archive, &descriptor)
                .is_err()
        );
        let restored = catalog.get_table("items").unwrap();
        assert_eq!(restored.table_uuid(), before_uuid);
        assert!(restored.publication_revision() > before_revision);
        assert_eq!(
            std::fs::read(source.join("row-owner")).unwrap(),
            b"preserved"
        );
        assert!(!archive.exists());
        assert!(!descriptor.exists());
        assert_eq!(
            std::fs::read(directory.path().join("catalog.json")).unwrap(),
            durable_before
        );
    }
}
