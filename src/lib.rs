// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

pub mod bitmap_registry;
pub mod bloom_filter;
pub mod cache_memory_pool;
pub mod cached_parquet_source;
pub mod catalog;
pub mod column_cache;
pub mod committed_recovery;
pub mod deadline_storage;
mod durable_file;
pub mod file_lifetime;
pub mod file_load;
pub mod health;
pub mod hll;
pub mod iceberg_attach;
pub mod iceberg_file_catalog;
pub mod iceberg_object_store;
pub mod iceberg_schema;
pub mod iceberg_sink;
pub mod iceberg_startree;
pub mod index_cache;
pub mod index_catalog;
pub mod index_filter;
pub mod index_state;
pub mod indexer;
pub mod ingestion;
pub mod inverted_index;
pub mod managed_query;
pub mod object_storage;
pub(crate) mod owned_catalog_read;
pub mod owned_recovery;
pub mod owned_retirement;
pub mod parquet_metadata_cache;
pub(crate) mod parquet_object_reader;
pub mod parquet_segment;
pub mod query_exec;
pub mod query_path;
pub mod range_bitmap;
pub mod read_lifetime;
pub mod reader_retirement;
pub mod scan_bloom_policy;
pub mod schema_provider;
pub mod segment;
pub mod segment_indexes;
pub mod segment_query;
pub mod session;
pub mod star_tree;
pub mod storage_drop;
pub mod table_config;
pub mod table_provider;
pub mod table_settings;
pub mod table_snapshot;
pub mod udaf;
pub mod upsert;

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

pub mod memory_budget;
pub mod memory_config;
