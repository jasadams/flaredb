// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

mod bitmap_journal;
pub mod bitmap_registry;
pub mod bloom_filter;
pub mod cache_memory_pool;
pub mod cached_parquet_source;
pub mod catalog;
pub mod column_cache;
pub mod compaction;
pub mod cube_index;
mod directory_generation;
pub mod file_lifetime;
pub mod health;
pub mod hll;
pub mod iceberg_attach;
pub mod iceberg_schema;
pub mod iceberg_sink;
pub mod iceberg_startree;
pub mod index_cache;
pub mod index_catalog;
pub mod index_filter;
pub mod index_memory;
pub mod indexer;
pub mod ingestion;
pub mod inverted_index;
pub(crate) mod local_validity;

pub use bitmap_journal::Allocator as BitmapAllocationPolicy;
pub use local_validity::{
    RecoveryBitmap, RecoveryReference, RecoverySegment, StartupValidity,
    load_committed as load_committed_validity,
};
pub mod object_storage;
pub(crate) mod parquet_admitted_decode;
pub(crate) mod parquet_admitted_reader;
pub(crate) mod parquet_decode_lengths;
pub(crate) mod parquet_decode_memory;
pub(crate) mod parquet_memory;
pub mod parquet_metadata_cache;
pub(crate) mod parquet_object_reader;
mod parquet_page_budget;
pub mod parquet_segment;
pub mod query_exec;
pub mod query_path;
pub mod range_bitmap;
pub mod read_replica;
pub mod retention;
pub mod schema_provider;
pub mod segment;
pub mod segment_indexes;
pub mod segment_query;
pub mod shared_validity;
pub mod star_tree;
pub mod table_config;
pub mod table_provider;
pub mod topk_pushdown;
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
