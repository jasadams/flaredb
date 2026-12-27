# FlareDB Build & Test Procedures

## Worktree Setup
- Create a git worktree for each ticket to isolate sub-agent work from the main checkout
- The checkout's directory name and location differ between machines (for example
  `rust-olap` on one, `flaredb` on another). Worktrees go in a sibling directory named
  after the main checkout with `-worktrees` appended. Derive both from git rather than
  hard-coding them; this works from the main checkout or from any of its worktrees:
  ```bash
  MAIN=$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")
  WT_BASE="$(dirname "$MAIN")/$(basename "$MAIN")-worktrees"
  BRANCH="feature/fla-NN-short-name"
  mkdir -p "$WT_BASE"
  git -C "$MAIN" fetch origin main
  git -C "$MAIN" worktree add -b "$BRANCH" "$WT_BASE/$BRANCH" origin/main
  ```
- All sub-agent work runs in the worktree directory, NOT the main checkout
- Pass the worktree's absolute path to every sub-agent prompt

## Worktree Cleanup
- After merge, with `MAIN` and `WT_BASE` set as above:
  `git -C "$MAIN" worktree remove "$WT_BASE/$BRANCH"`
- Then: `git -C "$MAIN" branch -d "$BRANCH"`

## Local build queue

Use `scripts/dev-build` for compilation. On this machine it delegates to
`rust-build`, which queues builds across repositories and worktrees using
`${XDG_CACHE_HOME:-$HOME/.cache}/rust-build/build.lock`. All local agents must
use this entry point for Cargo, Trunk, and container build commands; direct
invocations bypass the queue. On other machines and CI it runs the command
directly if `rust-build` is unavailable.

The lock covers compilation only. Build the executable first, then run it
directly; do not queue `cargo run`, `cargo watch`, `trunk serve`, or a development
server for its entire lifetime. Do not stop an existing build to adopt this setup.

## Build Commands
- Quick check: `scripts/dev-build cargo check --locked`
- Build: `scripts/dev-build cargo build --locked`
- Run binary: `cargo run`

## Test Commands
- `scripts/dev-build cargo test --locked`
- Query-heavy local tests: `scripts/dev-build cargo test --locked --profile fast-test -p <crate> --test integration <file>::<filter>` (light optimization, incremental; use `--release` for benchmarks)
- `scripts/dev-build cargo clippy --locked` (pedantic + nursery enabled, zero warnings required)
- `cargo fmt --check`

## Pre-commit Check
- `cargo fmt --check && scripts/dev-build cargo clippy --locked && scripts/dev-build cargo test --locked`

## Pull request executable validation

`.github/workflows/pr-validation.yml` runs on every pull request, including drafts
and changes to source, tests, Cargo manifests/lockfiles, vendored dependencies,
and other executable inputs. It checks out the exact PR head SHA and verifies it,
uses the Rust version pinned in `rust-toolchain.toml` (1.98.0, above `Cargo.toml`'s
minimum `rust-version` of 1.95) with rustfmt and clippy, then runs these gates in order:

```bash
cargo fmt --check
scripts/dev-build cargo check --locked --tests
scripts/dev-build cargo clippy --locked --lib --bins -- -D warnings
# fails if `rdkafka` appears in the engine's dependency tree
cargo tree --locked -p flaredb-engine --target all -e normal,build,dev --prefix none
# once each with http, flight and repl left out
scripts/dev-build cargo check --locked -p flaredb-server --no-default-features --features <two of the three>
scripts/dev-build cargo insta test --workspace --unreferenced=reject --no-quiet
```

The CI toolchain matches the locally validated compiler. Rolling stable selected
Rust 1.99.0 and introduced strict `double_must_use` failures in `async_trait`
expansions plus an atomic `fetch_update` deprecation failure; compiler/lint
upgrades require explicit review and validation. Rust 1.99 compatibility is tracked
separately in **FLA-155**.
`rust-toolchain.toml` is the only place the version is set: rustup reads it for every
local `cargo` command and CI installs from it, so local builds and CI use the same
compiler and one build folder. Do not add `+<version>` to cargo commands. Changing the
version is a reviewed change to that file; the pin does not establish compatibility with
newer Rust.

The repository is a workspace of `crates/flaredb-engine`, `crates/flaredb-kafka` and
`crates/flaredb-server`. Each
crate's integration tests are one binary (`crates/<crate>/tests/integration/main.rs`, every
file a module), so linking DataFusion, Arrow and Iceberg happens once per crate. Add a test
file as a `mod` line in that crate's `main.rs`; put it in the crate whose behaviour it tests.
Name the crate to run one file: `cargo test -p flaredb-engine --test integration <file>::`. Keep a test out of it only if it needs its own process.

Tests use the default profile and features. Strict clippy covers production
library/binary targets; the separate test/example lint backlog remains FLA-140.
The Iceberg end-to-end tests that use the writer's own file catalog (a local or
in-memory `s3://` warehouse) run in the regular suite with no container runtime.
The Iceberg interoperability tests (`crates/flaredb-engine/tests/integration/iceberg_interop_e2e.rs`) also run in
the regular suite, but they start their own REST catalog and MinIO containers and
need the pinned PyIceberg venv (`scripts/iceberg-interop/setup-venv.sh`); CI
installs it, and a missing interpreter, a wrong PyIceberg/pyarrow version or a
missing container runtime fails the test (never skips), so a local full-suite run
and a review see the same gate.
The regular suite leaves `#[ignore]` cases unexecuted: the ones that need a real
external service (a foreign REST catalog with MinIO, real MinIO, a Kafka broker)
and one blocked upstream. Each carries a one-line reason and, in its module docs,
the setup it needs; green regular CI does not establish that these ignored cases
passed. Honor each test's documented prerequisites and blockers when selecting
cases for a separate integration gate. `docs/TESTING.md` lists them.
Cargo dependency caching is keyed by the Rust toolchain and dependency/config
inputs; cache hits never skip validation commands.
`.github/workflows/warm-rust-dependencies.yml` seeds this cache on trusted `main`
pushes (or manual dispatch on `main`). It compiles the same default check, clippy,
and test dependencies, without running tests or providing `Executable validation`.
Both workflows use an explicit shared cache namespace, because rust-cache otherwise
includes the job ID. The namespace also hashes `.cargo/**`, `vendor/**`,
`scripts/dev-build`, and `rust-toolchain.toml`, preventing fallback restores across native/config/path dependency
changes; rust-cache adds the OS/architecture, installed Rust toolchains, compiler
environment, Cargo manifests/lockfiles, and Cargo configuration to its keys.
Source-only main pushes can skip cache warming on an exact hit: workspace outputs
are removed before saving, and every PR still runs every validation gate. Lockfile
changes can restore compatible dependency artifacts via rust-cache's fallback key;
Cargo determines what needs rebuilding. Main caches are available to sibling PRs;
PR merge-ref caches are scoped to their own PR. Keep both cache inputs/toolchain,
default profiles/features, and warm-up commands aligned when changing validation.
After merging, verify a cache saved under `refs/heads/main` and a subsequent PR's
restore key/cache-hit logs, then compare actual validation elapsed times. This
configuration alone does not establish a measured speedup.
To address the observed hosted-runner disk exhaustion while linking tests, the
workflow removes only unused preinstalled Android, .NET, GHCup, and CodeQL SDK
directories from its disposable GitHub-hosted Ubuntu VM before checkout/build.
It logs filesystem capacity before and after cleanup and disk usage on failure.
This CI-only capacity preparation preserves Rust/native build tools, repository
data, the compiler pin, default profiles/features, and every validation gate.
The workflow has only `contents: read`, persists no checkout credentials, and
cancels obsolete runs for the same PR. It does not publish artifacts or deploy.
Treat `Executable validation` as passing only after all steps finish successfully
for the current PR head; an empty, skipped, cancelled, or older check is no pass.

## Efficient validation for backlog-fast

`backlog-fast` reads this file before implementation. Use the following order
to catch API and lint problems before paying for executable linking:

1. Run `cargo fmt --check`, then the narrowest applicable
   `scripts/dev-build cargo check --locked`. When dependencies or shared APIs
   change, include `--tests` (or `--all-targets` when examples/binaries are also
   affected) to catch fixture API errors without building test executables.
2. Run `scripts/dev-build cargo clippy --locked -- -D warnings` and any
   additional target/feature checks required by the ticket or CI. Fix findings
   introduced by the change before building executables.
3. Run focused behavioral tests for the change. Use the default test profile
   for ordinary tests and `--profile fast-test` for query-heavy tests. Preserve
   index-path, cache/IO, visibility, ordering, and corruption assertions.
4. After the diff stabilizes, run the required broader tests and CI checks
   once. Repeat only the checks affected by subsequent edits or failures.
   Fast-worker handoff still requires the skill's review and green-CI gates.
5. Reserve `--release` builds for explicitly requested release artifacts or
   performance measurements. For benchmarks, preserve the baseline executable
   and its provenance, finish correctness/lint repairs, then build and capture
   the final optimized executable. Run timings only after competing builds
   finish and the user has authorized the benchmark window.

Keep the toolchain, features, profile, and target directory stable during each
validation phase. Use the build queue above; avoid duplicate Cargo jobs and
fresh target directories merely to run checks concurrently. Wait for the actual
exit status and record the command and result; an active process is not a pass.

An unrelated existing failure is separate work. Confirm its origin, record the
evidence and a follow-up ticket, and keep new-code checks explicit. Do not expand
a feature ticket into repository-wide lint cleanup or weaken assertions/lints
to make a gate pass. If a required gate remains blocked, report that limitation
and follow the skill's existing-failure procedure rather than claiming success.
The test/example lint backlog discovered during FLA-18 is tracked in **FLA-140**.

Lint cleanup must preserve fixture payloads. Numeric separators belong in Rust
numeric literals, not inside CSV/SQL/JSON strings: changing a numeric CSV field
to `13_960_000`, for example, changes schema inference to a string. Run the
affected behavioral tests after cleanup instead of relying on a lint pass alone.

## Verification
- Run `scripts/dev-build cargo test --locked` to verify all tests pass
- For star-tree index changes: run with `RUST_LOG=flaredb_engine=debug` and verify query log shows correct path (star-tree index vs parquet scan)
- Manual REPL testing: use the quit/restart pattern from docs/TESTING.md as sync barrier for background indexer

## Notes
- Pure Rust policy: no C/C++ FFI (only approved exceptions: rdkafka, and jemalloc on Linux). Linux builds need a C compiler and `make` (and `cmake` for librdkafka)
- unsafe code is forbidden at the compiler level
- anyhow::Result for error handling, never Box<dyn Error> or .unwrap() in production paths
