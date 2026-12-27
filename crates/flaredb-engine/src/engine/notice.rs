//! Progress and warnings the engine reports while it works. The server prints
//! them; an embedding program chooses what to do with them.

use std::fmt;
use std::sync::Arc;

/// One line the engine reports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Notice {
    /// Progress: tables created, recovery and ingestion steps.
    Info(String),
    /// Something that failed without stopping the operation.
    Warning(String),
}

/// Where the engine sends its notices. The default logs them with `tracing`.
#[derive(Clone)]
pub struct Notices(Arc<dyn Fn(Notice) + Send + Sync>);

impl Notices {
    pub fn new(receive: impl Fn(Notice) + Send + Sync + 'static) -> Self {
        Self(Arc::new(receive))
    }

    pub(crate) fn info(&self, message: fmt::Arguments<'_>) {
        (self.0)(Notice::Info(message.to_string()));
    }

    pub(crate) fn warn(&self, message: fmt::Arguments<'_>) {
        (self.0)(Notice::Warning(message.to_string()));
    }
}

impl Default for Notices {
    fn default() -> Self {
        Self::new(|notice| match notice {
            Notice::Info(message) => tracing::info!("{message}"),
            Notice::Warning(message) => tracing::warn!("{message}"),
        })
    }
}

impl fmt::Debug for Notices {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Notices")
    }
}
