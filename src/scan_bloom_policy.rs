// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Session-scoped switches for the native scan's bloom policies.
//!
//! Defaults are exactly the production values, so a session that does not set
//! this extension behaves byte-for-byte as it did before the extension existed.
//! The extension exists so a measurement can compare the two bloom strategies
//! through one session instead of needing production code paths that nothing
//! else can reach.
//!
//! # Why an extension rather than `DataFusion`'s own option
//!
//! `datafusion.execution.parquet.bloom_filter_on_read` looks like the natural
//! place for [`ScanBloomPolicy::on_read`], and it is what the native scan
//! eventually should read. It is not usable yet: `DataFusion`'s own default for
//! that option is `true`, while this engine's production default is `false`
//! (`crate::default_session_config`). Honouring it directly would silently turn
//! on-read bloom on for every session built from a bare
//! `SessionConfig::new()` / `SessionContext::new()` — a behaviour change
//! outside this ticket's authority. [`ScanBloomPolicy::on_read`] therefore
//! defaults to `false`, matching production, and is set explicitly only where a
//! measurement needs it.
//!
//! Phase 1's single session builder should fold this flag into
//! `datafusion.execution.parquet.bloom_filter_on_read` once every session is
//! built through that builder.

/// Which bloom strategies a scan may use.
///
/// The two switches are independent because the engine has two bloom paths: the
/// plan-time pruning that IS our index (FLA-128) and `DataFusion`'s on-read
/// pruning that FLA-132 turned off.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScanBloomPolicy {
    /// Honour `datafusion.execution.parquet.bloom_filter_on_read` on the scan's
    /// `ParquetSource`, letting `DataFusion` prune row groups from the embedded
    /// bloom bitsets while reading.
    ///
    /// Default `false`, which is today's production behaviour: the provider
    /// pins the source's flag off so on-read bloom never runs (FLA-132).
    pub on_read: bool,
    /// Use the engine's own plan-time bloom pruning, which loads a segment's
    /// bloom filters while planning and prunes whole segments whose filter
    /// proves the predicate absent (FLA-128).
    ///
    /// Default `true`, which is today's production behaviour. Turning it off
    /// leaves statistics and inverted-index pruning untouched; only the
    /// plan-time bloom stage is skipped.
    pub plan_time_pruning: bool,
}

impl Default for ScanBloomPolicy {
    /// Today's production behaviour: on-read bloom off, plan-time pruning on.
    fn default() -> Self {
        Self {
            on_read: false,
            plan_time_pruning: true,
        }
    }
}

impl ScanBloomPolicy {
    /// The policy a session configured with `config` asked for, or the
    /// production default when the session did not set the extension.
    #[must_use]
    pub fn from_session(config: &datafusion::prelude::SessionConfig) -> Self {
        config
            .get_extension::<Self>()
            .map_or_else(Self::default, |policy| *policy)
    }
}

#[cfg(test)]
mod tests {
    use super::ScanBloomPolicy;

    #[test]
    fn defaults_match_production_values() {
        let policy = ScanBloomPolicy::default();
        assert!(
            !policy.on_read,
            "production pins on-read bloom off (FLA-132); the default must not enable it"
        );
        assert!(
            policy.plan_time_pruning,
            "production relies on plan-time bloom pruning (FLA-128); the default must keep it"
        );
    }

    #[test]
    fn absent_extension_yields_production_defaults() {
        let config = datafusion::prelude::SessionConfig::new();
        assert_eq!(
            ScanBloomPolicy::from_session(&config),
            ScanBloomPolicy::default(),
            "a session that never set the extension must behave exactly as production does"
        );
    }

    #[test]
    fn session_extension_overrides_each_switch_independently() {
        let config = datafusion::prelude::SessionConfig::new().with_extension(std::sync::Arc::new(
            ScanBloomPolicy {
                on_read: true,
                plan_time_pruning: false,
            },
        ));
        let policy = ScanBloomPolicy::from_session(&config);
        assert!(policy.on_read, "on_read must come from the session");
        assert!(
            !policy.plan_time_pruning,
            "plan_time_pruning must come from the session"
        );
    }
}
