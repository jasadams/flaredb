//! The network listeners the flags ask for, each behind its Cargo feature.

#[cfg(any(feature = "http", feature = "flight"))]
use std::net::SocketAddr;
#[cfg(feature = "http")]
use std::sync::Arc;
#[cfg(any(feature = "http", feature = "flight"))]
use std::time::Duration;

use anyhow::Result;
use flaredb_engine::engine::Engine;
#[cfg(any(feature = "http", feature = "flight"))]
use {anyhow::Context as _, tokio::net::TcpListener};

#[cfg(feature = "http")]
use crate::cli;
use crate::cli::Cli;

/// What the HTTP server reports about the process, taken before the database is
/// opened so that everything the engine records is counted.
#[cfg(feature = "http")]
pub struct ProcessStats {
    pub start_time: std::time::Instant,
    pub metrics_handle: Option<metrics_exporter_prometheus::PrometheusHandle>,
}

/// The bound listeners, not yet served.
pub struct Listeners {
    #[cfg(feature = "http")]
    http: Option<TcpListener>,
    #[cfg(feature = "flight")]
    flight: Option<TcpListener>,
}

impl Listeners {
    /// Bind every listener asked for before anything is served, so a taken
    /// address stops the process instead of leaving it running without one.
    #[cfg_attr(
        not(any(feature = "http", feature = "flight")),
        allow(unused_variables, clippy::unused_async)
    )]
    pub async fn bind(cli: &Cli) -> Result<Self> {
        #[cfg(feature = "http")]
        let default_http = match std::env::var(cli::DEFAULT_HTTP_ENV) {
            Ok(address) => Some(address),
            Err(std::env::VarError::NotPresent) => None,
            Err(error) => return Err(error).context(cli::DEFAULT_HTTP_ENV),
        };
        #[cfg(feature = "flight")]
        if cli.flight.is_some() && cli.flight_token.as_deref() == Some("") {
            anyhow::bail!(
                "--flight-token must not be empty; omit the flag to disable authentication"
            );
        }
        Ok(Self {
            #[cfg(feature = "http")]
            http: bind_listener(
                "HTTP",
                cli::http_address(
                    cli.http.as_deref(),
                    cli.flight_address(),
                    default_http.as_deref(),
                ),
            )
            .await?,
            #[cfg(feature = "flight")]
            flight: bind_listener("Flight SQL", cli.flight.as_deref()).await?,
        })
    }

    /// Whether any listener was asked for.
    pub const fn any(&self) -> bool {
        let any = false;
        #[cfg(feature = "http")]
        let any = any || self.http.is_some();
        #[cfg(feature = "flight")]
        let any = any || self.flight.is_some();
        any
    }

    /// Serve each listener in a task of its own.
    #[cfg_attr(
        not(any(feature = "http", feature = "flight")),
        allow(unused_variables, clippy::unused_self)
    )]
    pub fn serve(self, engine: &Engine, cli: &Cli, #[cfg(feature = "http")] process: ProcessStats) {
        #[cfg(feature = "http")]
        if let Some(listener) = self.http {
            let http_state = crate::http_api::AppState {
                ctx: engine.session().clone(),
                catalog: Arc::clone(engine.catalog()),
                start_time: process.start_time,
                ingestion_health: Arc::clone(engine.ingestion_health()),
                task_health: Arc::clone(engine.task_health()),
                recovery: Arc::clone(engine.recovery_status()),
                query_timeout: Duration::from_secs(cli.query_timeout_secs),
                metrics_handle: process.metrics_handle,
            };
            tokio::spawn(async move {
                if let Err(e) = crate::http_api::start_http_server(listener, http_state).await {
                    eprintln!("HTTP server error: {e:#}");
                }
            });
        }

        #[cfg(feature = "flight")]
        if let Some(listener) = self.flight {
            let flight_ctx = engine.session().clone();
            let flight_token = cli.flight_token.clone();
            let query_timeout = Duration::from_secs(cli.query_timeout_secs);
            tokio::spawn(async move {
                if let Err(e) = crate::flight_sql::start_flight_sql_server(
                    listener,
                    flight_ctx,
                    flight_token,
                    query_timeout,
                )
                .await
                {
                    eprintln!("Flight SQL server error: {e:#}");
                }
            });
        }
    }
}

/// Bind a listener for `address`, when one was given.
#[cfg(any(feature = "http", feature = "flight"))]
async fn bind_listener(name: &str, address: Option<&str>) -> Result<Option<TcpListener>> {
    let Some(address) = address else {
        return Ok(None);
    };
    let socket: SocketAddr = address
        .parse()
        .with_context(|| format!("invalid {name} listen address: {address}"))?;
    let listener = TcpListener::bind(socket)
        .await
        .with_context(|| format!("failed to bind {name} server to {address}"))?;
    Ok(Some(listener))
}
