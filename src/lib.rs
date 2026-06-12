// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

pub mod bitmap_registry;
pub mod bloom_filter;
pub mod catalog;
pub mod compaction;
pub mod cube_index;
pub mod health;
pub mod hll;
pub mod index_cache;
pub mod index_filter;
pub mod indexer;
pub mod ingestion;
pub mod inverted_index;
pub mod parquet_metadata_cache;
pub mod parquet_segment;
pub mod query_exec;
pub mod query_path;
pub mod range_bitmap;
pub mod retention;
pub mod schema_provider;
pub mod segment;
pub mod segment_indexes;
pub mod segment_query;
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

#[cfg(test)]
pub mod test_utils;
