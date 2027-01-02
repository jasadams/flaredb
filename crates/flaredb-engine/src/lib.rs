// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! `FlareDB`'s storage and queries as a library (FLA-275).
//!
//! # Supported interface
//!
//! [`engine::Engine`] is what a program embedding `FlareDB` uses, together with
//! what its methods take and return: [`engine::EngineOptions`] and the types in
//! it, [`engine::notice`], `catalog`, `table_settings`, `table_config`,
//! `star_tree`'s config types, `ingestion`'s config types, `file_load`'s
//! progress, `indexer`'s status, the `health` registries, `query_path` and
//! `DataFusion`'s `SessionContext`.
//!
//! [`write`] is how a program streams its own rows into a table:
//! [`Engine::open_writer`](engine::Engine::open_writer) returns its
//! [`write::TableWriter`].
//!
//! Every other public item, [`engine::EngineState`] and
//! [`Engine::parts`](engine::Engine::parts) included, is open only for this
//! repository's server and tests, and may change at any time.

pub mod bitmap_registry;
mod blocking;
pub mod bloom_filter;
pub mod bounded_query;
pub mod byte_size;
pub mod cache_memory_pool;
pub mod cached_parquet_source;
pub mod catalog;
pub mod column_cache;
pub mod committed_recovery;
mod durable_file;
pub mod engine;
pub mod expiry;
pub mod file_load;
pub mod health;
pub mod hll;
pub mod iceberg_attach;
pub mod iceberg_file_catalog;
pub mod iceberg_object_store;
pub mod iceberg_schema;
pub mod iceberg_sink;
pub mod iceberg_startree;
mod index_build;
pub mod index_cache;
pub mod index_catalog;
mod index_filter;
pub mod index_memory;
pub mod index_parts;
mod index_staging;
pub mod index_state;
pub mod indexer;
pub mod ingestion;
pub mod inverted_index;
pub mod load_reader;
pub(crate) mod load_source;
pub mod merge;
pub mod object_storage;
pub(crate) mod owned_catalog_read;
mod parquet_footer;
pub(crate) mod parquet_object_reader;
pub mod parquet_segment;
pub mod query_exec;
pub mod query_path;
pub mod query_tmp;
mod range_bitmap;
pub mod scan_bloom_policy;
pub mod schema_provider;
pub mod segment;
pub(crate) mod segment_index;
mod segment_indexes;
pub mod segment_query;
pub mod session;
pub mod star_tree;
pub mod storage_drop;
mod system_memory;
pub mod table_config;
pub mod table_provider;
pub mod table_settings;
mod table_snapshot;
pub mod udaf;
pub mod upsert;
pub mod write;

// Fails the build when a workspace lacks FlareDB's [patch] entries (README.md).
const _: ((), ()) = (
    datafusion_datasource_parquet::FLAREDB_PATCHED,
    datafusion_physical_plan::FLAREDB_PATCHED,
);

pub fn default_session_config() -> datafusion::prelude::SessionConfig {
    datafusion::prelude::SessionConfig::new()
        .set_bool("datafusion.execution.parquet.pushdown_filters", true)
        .set_bool("datafusion.execution.parquet.reorder_filters", true)
        .set_bool("datafusion.execution.parquet.enable_page_index", true)
        .set_bool("datafusion.execution.parquet.bloom_filter_on_read", false)
}

/// Register an S3-compatible object store on the given [`datafusion::prelude::SessionContext`].
///
/// After this call, `DataFusion` can resolve `s3://{bucket}/...` URLs to the
/// configured store. Called once at startup when `--s3-endpoint` and
/// `--s3-bucket` are both provided.
pub fn register_s3_object_store(
    ctx: &datafusion::prelude::SessionContext,
    config: &object_storage::ObjectStorageConfig,
) -> anyhow::Result<()> {
    use anyhow::Context as _;
    let store = object_storage::build_object_store(config)?;
    let url = url::Url::parse(&format!("s3://{}/", config.bucket))
        .with_context(|| format!("invalid S3 bucket name: '{}'", config.bucket))?;
    ctx.runtime_env().register_object_store(&url, store);
    Ok(())
}

#[cfg(test)]
pub mod test_utils;
