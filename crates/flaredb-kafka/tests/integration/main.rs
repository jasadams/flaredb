//! The one integration-test crate. Each file in this directory is a module of
//! it, so the test code is linked once instead of once per file
//! (https://matklad.github.io/2021/02/27/delete-cargo-integration-tests.html).

// The engine's fixtures, shared with its own tests.
#[path = "../../../flaredb-engine/tests/integration/common/mod.rs"]
mod common;
mod redpanda;

mod engine_resume_e2e;
mod fla221_mutable_scalar_types_e2e;
mod kafka_ingest_e2e;
