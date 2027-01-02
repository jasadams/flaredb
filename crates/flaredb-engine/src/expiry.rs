//! Removing a table's old history: the snapshots replaced more than
//! [`RETENTION`] ago, and the files that no remaining snapshot uses.
//!
//! What to delete is worked out from Iceberg's metadata alone, never by listing
//! a folder, which also holds the files of saves and merges not yet committed.
//! A table's history is one chain of snapshots, so this is Iceberg's
//! incremental cleanup (`IncrementalFileCleanup`): a file leaves the table at
//! the snapshot that records it as deleted, and once every earlier snapshot is
//! removed nothing can read it. The cost follows the removed snapshots and the
//! files they release, not the size of the table.

use std::collections::{BTreeSet, HashSet};
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result};
use futures::{StreamExt, TryStreamExt};
use iceberg::Runtime;
use iceberg::spec::{ManifestList, ManifestStatus, SnapshotRef};
use iceberg::table::Table;
use tokio_util::sync::CancellationToken;

use crate::iceberg_sink::{IcebergSink, data_file_id, snapshot_chain};

/// How long history is kept after it is replaced: a file a merge replaced is on
/// disk for a day more, and a query or another Iceberg reader has that long to
/// finish with it.
pub const RETENTION: Duration = Duration::from_hours(24);

/// What one removal takes away.
#[derive(Debug, Default)]
struct Removal {
    /// The oldest snapshots of the chain.
    snapshots: Vec<i64>,
    /// Data and delete files no remaining snapshot holds.
    content_files: BTreeSet<String>,
    manifests: BTreeSet<String>,
    manifest_lists: BTreeSet<String>,
}

/// Remove the history of `table` that was replaced more than [`RETENTION`]
/// before `now_ms`, never the current snapshot, and delete what only it used,
/// with the index folders of the deleted data files.
///
/// `cancel` stops it: before the commit nothing has changed. During or after
/// the commit, whatever was not yet deleted is left on disk, as after a kill.
///
/// Returns when, in milliseconds since the epoch, the oldest snapshot left can
/// next be removed; `None` when only the current one is left.
///
/// # Errors
/// The history cannot be read, is not one chain, or the commit fails. Nothing
/// has been deleted. A file that cannot be deleted is logged, not an error.
pub async fn expire(
    sink: &IcebergSink,
    data_dir: &Path,
    table: &str,
    now_ms: i64,
    cancel: &CancellationToken,
) -> Result<Option<i64>> {
    let loaded = tokio::select! {
        loaded = sink.load_owned_table(table) => loaded?,
        () = cancel.cancelled() => return Ok(None),
    };
    let loaded = without_cache(&loaded)?;
    let chain = history(&loaded)?;
    let retention = i64::try_from(RETENTION.as_millis()).context("retention")?;
    let committed: Vec<i64> = chain.iter().map(|s| s.timestamp_ms()).collect();
    let oldest_kept = oldest_kept(&committed, now_ms - retention);
    let next = (oldest_kept > 0).then(|| chain[oldest_kept - 1].timestamp_ms() + retention);
    if oldest_kept + 1 >= chain.len() {
        return Ok(next);
    }

    let removal = tokio::select! {
        removal = plan(&loaded, &chain, oldest_kept) => removal?,
        () = cancel.cancelled() => return Ok(next),
    };
    if cancel.is_cancelled() {
        return Ok(next);
    }
    let committed = tokio::select! {
        committed = commit(sink, table, &removal.snapshots) => committed,
        () = cancel.cancelled() => return Ok(next),
    };
    committed?;
    tracing::info!(
        table,
        snapshots = removal.snapshots.len(),
        files = removal.content_files.len(),
        manifests = removal.manifests.len(),
        "removed old table history"
    );

    let content: Vec<String> = removal.content_files.into_iter().collect();
    sink.delete_files(&loaded, &content, cancel).await;
    delete_index_folders(&data_dir.join("tables").join(table), &content, cancel).await;
    let metadata: Vec<String> = removal
        .manifests
        .into_iter()
        .chain(removal.manifest_lists)
        .collect();
    sink.delete_files(&loaded, &metadata, cancel).await;
    Ok(next)
}

/// `table` without its object cache, which would keep every manifest list the
/// removal reads (it weighs one at the size of its header, not its entries).
fn without_cache(table: &Table) -> Result<Table> {
    let mut builder = Table::builder()
        .identifier(table.identifier().clone())
        .metadata(table.metadata_ref())
        .file_io(table.file_io().clone())
        .runtime(Runtime::try_current()?)
        .disable_cache();
    if let Some(location) = table.metadata_location() {
        builder = builder.metadata_location(location);
    }
    builder.build().context("open the table without a cache")
}

/// Remove `snapshots` from `table`. A commit can land and still return an
/// error; their files could not be found again, so that counts as done.
async fn commit(sink: &IcebergSink, table: &str, snapshots: &[i64]) -> Result<()> {
    let Err(error) = sink.remove_snapshots(table, snapshots).await else {
        return Ok(());
    };
    let Ok(now) = sink.load_owned_table(table).await else {
        return Err(error);
    };
    let metadata = now.metadata();
    if snapshots
        .iter()
        .any(|id| metadata.snapshot_by_id(*id).is_some())
    {
        return Err(error);
    }
    tracing::warn!(
        table,
        "old history was removed although its commit returned an error: {error:#}"
    );
    Ok(())
}

/// The place, in a history whose commit times are `committed` newest first, of
/// the oldest snapshot to keep when everything replaced by `cutoff` goes. A
/// snapshot is replaced when the next one is committed, so one stays until its
/// successor is old enough; the current one has none.
const fn oldest_kept(committed: &[i64], cutoff: i64) -> usize {
    let mut oldest = committed.len().saturating_sub(1);
    while oldest > 0 && committed[oldest - 1] <= cutoff {
        oldest -= 1;
    }
    oldest
}

/// The table's history, which must be all the snapshots it has.
fn history(table: &Table) -> Result<Vec<SnapshotRef>> {
    let chain = snapshot_chain(table);
    // A snapshot beside the chain (a branch another tool made) may use files
    // the chain no longer does.
    anyhow::ensure!(
        chain.len() == table.metadata().snapshots().len(),
        "the table has snapshots outside the history of its current one; \
         its old history is not removed"
    );
    Ok(chain)
}

/// What removing every snapshot older than `chain[oldest_kept]` releases.
async fn plan(table: &Table, chain: &[SnapshotRef], oldest_kept: usize) -> Result<Removal> {
    let removed = &chain[oldest_kept + 1..];
    let mut removal = Removal {
        snapshots: removed.iter().map(|s| s.snapshot_id()).collect(),
        ..Removal::default()
    };

    // The files each snapshot from the new oldest upward took out of the table,
    // where its parent is one of the removed snapshots. The present oldest
    // snapshot's parent went in an earlier removal, which dealt with it.
    for snapshot in &chain[oldest_kept..chain.len() - 1] {
        let list = manifest_list(table, snapshot).await?;
        let written = list.entries().iter().filter(|manifest| {
            manifest.added_snapshot_id == snapshot.snapshot_id() && manifest.has_deleted_files()
        });
        for manifest in written {
            let manifest = table
                .manifest_reader()
                .read(manifest)
                .await
                .with_context(|| format!("read manifest '{}'", manifest.manifest_path))?;
            removal.content_files.extend(
                manifest
                    .entries()
                    .iter()
                    .filter(|entry| entry.status() == ManifestStatus::Deleted)
                    .map(|entry| entry.file_path().to_owned()),
            );
        }
    }

    // A manifest that has left the table never returns, so one a removed
    // snapshot lists is still used only if the new oldest lists it too.
    let kept: HashSet<String> = manifest_list(table, &chain[oldest_kept])
        .await?
        .entries()
        .iter()
        .map(|manifest| manifest.manifest_path.clone())
        .collect();
    let reads: Vec<_> = removed
        .iter()
        .map(|snapshot| async move {
            anyhow::Ok((
                snapshot.manifest_list().to_owned(),
                manifest_list(table, snapshot).await?,
            ))
        })
        .collect();
    // One list at a time is reduced: each names every manifest of its snapshot,
    // so holding all of them would follow the size of the table.
    let mut lists =
        futures::stream::iter(reads).buffered(crate::query_exec::max_concurrent_segment_scans());
    while let Some((location, list)) = lists.try_next().await? {
        removal.manifests.extend(
            list.entries()
                .iter()
                .filter(|manifest| !kept.contains(&manifest.manifest_path))
                .map(|manifest| manifest.manifest_path.clone()),
        );
        removal.manifest_lists.insert(location);
    }
    Ok(removal)
}

async fn manifest_list(
    table: &Table,
    snapshot: &SnapshotRef,
) -> Result<std::sync::Arc<ManifestList>> {
    table
        .manifest_list_reader(snapshot)
        .load()
        .await
        .with_context(|| format!("load manifest list '{}'", snapshot.manifest_list()))
}

/// Delete the index folder of each data file in `files` (a delete file has
/// none). One that cannot be deleted is logged and does not stop the others.
async fn delete_index_folders(table_dir: &Path, files: &[String], cancel: &CancellationToken) {
    for url in files {
        if cancel.is_cancelled() {
            break;
        }
        let folder = match data_file_id(url) {
            Ok(id) => table_dir.join(id),
            Err(error) => {
                tracing::warn!(file = url, "no index folder to delete: {error:#}");
                continue;
            }
        };
        match tokio::fs::remove_dir_all(&folder).await {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                tracing::warn!(folder = %folder.display(), "failed to delete an index folder: {error}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::oldest_kept;

    #[test]
    fn a_snapshot_stays_until_its_successor_is_old() {
        // Newest first: committed at 300, 200 and 10.
        let committed = [300, 200, 10];
        // The snapshot of 10 was replaced at 200.
        assert_eq!(oldest_kept(&committed, 199), 2);
        assert_eq!(oldest_kept(&committed, 200), 1);
        assert_eq!(oldest_kept(&committed, 299), 1);
        // The current snapshot stays however old it is.
        assert_eq!(oldest_kept(&committed, 1_000_000), 0);
        assert_eq!(oldest_kept(&[5], 1_000_000), 0);
        assert_eq!(oldest_kept(&[], 1_000_000), 0);
    }
}
