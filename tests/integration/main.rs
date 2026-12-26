//! The one integration-test crate. Each file in this directory is a module of
//! it, so the test code is linked once instead of once per file
//! (https://matklad.github.io/2021/02/27/delete-cargo-integration-tests.html).

mod common;

#[path = "../../src/flight_sql.rs"]
mod flight_sql;
#[path = "../../src/http_api.rs"]
mod http_api;

mod admitted_filter_pushdown_e2e;
mod column_cache_memory_pressure;
mod concurrent_ingest_query_e2e;
mod datafusion55_scan_e2e;
mod decoded_column_cache_e2e;
mod fla198_bloom_measurement;
mod fla219_bloom_typed_literals;
mod fla221_mutable_scalar_types_e2e;
mod fla227_seal_e2e;
mod fla227_type_bridge_e2e;
mod fla230_bloom_applies_to_new_seals;
mod fla231_restart_from_iceberg_e2e;
mod fla232_one_validity_store_e2e;
mod fla242_index_generation_e2e;
mod fla249_validity_cost;
mod fla252_data_file_names_e2e;
mod fla259_load_schema_e2e;
mod fla263_index_build_failure_e2e;
mod fla267_float32_e2e;
mod fla267_pruning_e2e;
mod float_nan_pruning_e2e;
mod footer_cache_e2e;
mod foreign_snapshot_e2e;
mod iceberg_attach_e2e;
mod iceberg_hybrid_e2e;
mod iceberg_interop_e2e;
mod iceberg_mor_postdelete;
mod iceberg_object_store_e2e;
mod iceberg_optional_snapshot_schema;
mod iceberg_sink_e2e;
mod iceberg_startree_e2e;
mod index_count_startree_gate;
mod index_lifecycle_e2e;
mod information_schema_e2e;
mod ingest_crash_restart_e2e;
mod ingestion_env_e2e;
mod initial_bitmap_publication;
mod inlist_null_e2e;
#[cfg(target_os = "linux")]
mod jemalloc_e2e;
mod join_cancel_e2e;
mod kafka_ingest_e2e;
mod load_file_e2e;
mod managed_point_filter_pushdown;
mod minmax_dynamic_filter_e2e;
mod mutable_provider_index_cache;
mod mutable_provider_upsert_validity_fla127;
mod native_snapshot_join_e2e;
mod partial_state_equivalence_e2e;
mod plan_baseline;
mod prune_probe_cache;
mod prune_probe_startree_gate;
mod query_path_e2e;
mod query_timeout_e2e;
mod s3_inmemory_e2e;
mod s3_upsert_concurrent_e2e;
mod segment_pruning_e2e;
mod selective_scan_cache_e2e;
mod server_process_e2e;
mod shared_scan_provider_e2e;
mod star_tree_e2e;
mod star_tree_partial_state_spike;
mod table_snapshot_e2e;
mod upsert_e2e;
mod upsert_key_store_spike;
mod upsert_scan_bitmap_order;
