//! Startup recovery status, and orderly shutdown.

use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};

use super::EngineState;
use super::notice::Notices;
use crate::catalog::Catalog;
use crate::health::TaskHealthRegistry;

/// Mark every table in the catalog `Ready` in the recovery registry (FLA-121).
/// A table whose committed state then fails to rebuild is marked `Unavailable`.
pub(crate) fn seed_recovery_registry(
    registry: &crate::health::RecoveryRegistry,
    catalog: &Arc<RwLock<Catalog>>,
) -> Result<()> {
    // The names are copied out so the two locks are never held at once.
    let names: Vec<String> = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?
        .list_tables()
        .into_iter()
        .map(str::to_owned)
        .collect();
    for name in names {
        crate::health::mark(registry, &name, crate::health::RecoveryStatus::Ready)
            .context("failed to seed recovery registry")?;
    }
    Ok(())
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
