# FlareDB (rust-olap) Build & Test Procedures

## Worktree Setup
- Not required for now -- FlareDB does not use worktrees for backlog work
- Work directly in /home/jason/repos/rust-olap on a feature branch

## Build Commands
- Quick check: `cargo build`
- Run binary: `cargo run`

## Test Commands
- `cargo test`
- `cargo clippy` (pedantic + nursery enabled, zero warnings required)
- `cargo fmt --check`

## Pre-commit Check
- `cargo fmt --check && cargo clippy && cargo test`

## Verification
- Run `cargo test` to verify all tests pass
- For star-tree index changes: run with `RUST_LOG=rust_olap=debug` and verify query log shows correct path (star-tree index vs parquet scan)
- Manual REPL testing: use the quit/restart pattern from docs/TESTING.md as sync barrier for background indexer

## Notes
- Pure Rust policy: no C/C++ FFI (only approved exception: rdkafka)
- unsafe code is forbidden at the compiler level
- anyhow::Result for error handling, never Box<dyn Error> or .unwrap() in production paths
