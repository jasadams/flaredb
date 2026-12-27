//! Startup recovery status, and orderly shutdown.

use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};
use datafusion::prelude::SessionContext;

use super::EngineState;
use super::notice::Notices;
use super::recovery::{self, recover_indexes};
use crate::catalog::Catalog;
use crate::health::TaskHealthRegistry;

/// Seed the recovery registry from the catalog (FLA-121).
///
/// A table whose PK index must be rebuilt on restart (has an `ingestion_config`
/// AND an upsert config) is gated `Recovering`; every other table is seeded
/// `Ready` so it serves immediately.
pub(crate) fn seed_recovery_registry(
    registry: &crate::health::RecoveryRegistry,
    catalog: &Arc<RwLock<Catalog>>,
) -> Result<()> {
    // Snapshot table→status under the catalog read lock, then release it before
    // writing the registry (avoids holding two locks at once).
    let statuses: Vec<(String, crate::health::RecoveryStatus)> = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.list_tables()
            .into_iter()
            .filter_map(|name| {
                let table = cat.get_table(name)?;
                let needs_recovery =
                    table.running_ingestion_config().is_some() && table.upsert_config().is_some();
                let status = if needs_recovery {
                    crate::health::RecoveryStatus::Recovering
                } else {
                    crate::health::RecoveryStatus::Ready
                };
                Some((name.to_owned(), status))
            })
            .collect()
    };
    for (name, status) in statuses {
        crate::health::mark(registry, &name, status).context("failed to seed recovery registry")?;
    }
    Ok(())
}

/// Mark every table currently in the catalog `Ready` (used by the REPL branch,
/// which is never gated).
pub(crate) fn mark_all_ready(
    notices: &Notices,
    registry: &crate::health::RecoveryRegistry,
    catalog: &Arc<RwLock<Catalog>>,
) {
    let names: Vec<String> = {
        let Ok(cat) = catalog.read() else {
            notices.warn(format_args!(
                "BUG: catalog lock poisoned while marking tables ready"
            ));
            return;
        };
        cat.list_tables().into_iter().map(str::to_owned).collect()
    };
    for name in names {
        // A table whose committed state could not be rebuilt stays refused.
        if crate::health::status_nonblocking(registry, &name)
            == Some(crate::health::RecoveryStatus::Unavailable)
        {
            continue;
        }
        if let Err(e) = crate::health::mark(registry, &name, crate::health::RecoveryStatus::Ready) {
            notices.warn(format_args!("Warning: failed to mark '{name}' ready: {e}"));
        }
    }
}

pub fn record_startup_error(
    notices: &Notices,
    registry: &TaskHealthRegistry,
    name: &str,
    error: &anyhow::Error,
) {
    notices.warn(format_args!("{name} error (continuing): {error:#}"));
    match registry.write() {
        Ok(mut health) => {
            health.insert(
                name.to_owned(),
                crate::health::BackgroundTaskHealth {
                    name: name.to_owned(),
                    status: "error".to_owned(),
                    error: Some(format!("{error:#}")),
                },
            );
        }
        Err(poisoned) => notices.warn(format_args!("failed to record startup error: {poisoned}")),
    }
}

pub fn seed_unstarted_tables(
    registry: &crate::health::RecoveryRegistry,
    catalog: &Arc<RwLock<Catalog>>,
) -> Result<()> {
    let pending = {
        let catalog = catalog
            .read()
            .map_err(|error| anyhow::anyhow!("catalog poisoned: {error}"))?;
        catalog
            .list_tables()
            .into_iter()
            .map(|name| {
                let table = catalog
                    .get_table(name)
                    .context("listed table disappeared")?;
                let status = if table.running_ingestion_config().is_some() {
                    crate::health::RecoveryStatus::Failed
                } else {
                    crate::health::RecoveryStatus::Ready
                };
                Ok((name.to_owned(), status))
            })
            .collect::<Result<Vec<_>>>()?
    };
    for (name, status) in pending {
        // Preserve explicit successful and failed source-start statuses.
        crate::health::mark_if_absent(registry, &name, status)?;
    }
    Ok(())
}

/// Run startup recovery in the background, flipping each table to `Ready` as its
/// ingestion pipeline resumes (`Failed` on a per-table error). A single table's
/// failure never aborts the others or process startup (FLA-121).
pub(crate) fn run_background_recovery(
    ctx: &SessionContext,
    data_dir: &std::path::Path,
    catalog: &Arc<RwLock<Catalog>>,
    state: &mut EngineState,
    recovery_registry: &crate::health::RecoveryRegistry,
) {
    if let Err(e) = recovery::recover_ingestions_tracked(ctx, data_dir, catalog, state) {
        record_startup_error(&state.notices, &state.task_health, "ingestion-recovery", &e);
    }
    if let Err(e) = seed_unstarted_tables(recovery_registry, catalog) {
        record_startup_error(&state.notices, &state.task_health, "recovery-status", &e);
    }

    if let Err(e) = recover_indexes(catalog, data_dir, state) {
        state
            .notices
            .warn(format_args!("Index recovery error (continuing): {e:#}"));
    }
}

/// Orderly shutdown of ingestion tasks and background workers owned by
/// `state`.
pub(crate) async fn shutdown_state(state: &mut EngineState) {
    for ingestion in state.active_ingestions.values() {
        if let Some(stream) = &ingestion.stream {
            stream.request_stop();
        }
    }
    for (table_name, mut ingestion) in state.active_ingestions.drain() {
        if let Err(e) = ingestion.stop().await {
            state.notices.warn(format_args!(
                "Warning: failed to flush ingestion for {table_name}: {e:#}"
            ));
        }
    }
    if let Some(connector) = &state.stream_connector
        && let Err(error) = connector.shutdown().await
    {
        state.notices.warn(format_args!(
            "Warning: ingestion runtime shutdown failed: {error:#}"
        ));
    }
    match state.mutable_segments_registry.write() {
        Ok(mut registry) => registry.clear(),
        Err(e) => state.notices.warn(format_args!(
            "Warning: mutable segments registry lock poisoned on shutdown: {e}"
        )),
    }

    state.indexer.shutdown().await;
}
