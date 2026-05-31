# FlareDB (rust-olap) Build & Test Procedures

## Worktree Setup
- Create a git worktree for each ticket to isolate sub-agent work from the main repo
- Base directory: `/home/jason/repos/rust-olap-worktrees`
- Setup:
  ```bash
  mkdir -p /home/jason/repos/rust-olap-worktrees
  BRANCH="feature/fla-NN-short-name"
  git -C /home/jason/repos/rust-olap branch "$BRANCH" feature/fla-1-http-query-api
  git -C /home/jason/repos/rust-olap worktree add "/home/jason/repos/rust-olap-worktrees/$BRANCH" "$BRANCH"
  ```
- All sub-agent work runs in the worktree directory, NOT the main repo
- Pass the worktree path to every sub-agent prompt

## Worktree Cleanup
- After merge: `git -C /home/jason/repos/rust-olap worktree remove "/home/jason/repos/rust-olap-worktrees/$BRANCH"`
- Then: `git -C /home/jason/repos/rust-olap branch -d "$BRANCH"`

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
