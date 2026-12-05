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
- Query-heavy local tests: `scripts/dev-build cargo test --locked --profile fast-test --test <target> <filter>` (light optimization, incremental; use `--release` for benchmarks)
- `scripts/dev-build cargo clippy --locked` (pedantic + nursery enabled, zero warnings required)
- `cargo fmt --check`

## Pre-commit Check
- `cargo fmt --check && scripts/dev-build cargo clippy --locked && scripts/dev-build cargo test --locked`

## Pull request executable validation

`.github/workflows/pr-validation.yml` runs on every pull request, including drafts
and changes to source, tests, Cargo manifests/lockfiles, vendored dependencies,
and other executable inputs. It checks out the exact PR head SHA and verifies it,
uses Rust 1.98.0 (above `Cargo.toml`'s minimum `rust-version` of 1.95) with rustfmt
and clippy, then runs these gates in order:

```bash
cargo fmt --check
scripts/dev-build cargo check --locked --tests
scripts/dev-build cargo clippy --locked --lib --bins -- -D warnings
scripts/dev-build cargo test --locked
```

The CI toolchain matches the locally validated compiler. Rolling stable selected
Rust 1.99.0 and introduced strict `double_must_use` failures in `async_trait`
expansions plus an atomic `fetch_update` deprecation failure; compiler/lint
upgrades require explicit review and validation. Rust 1.99 compatibility is tracked
separately in **FLA-155**.
To reproduce CI locally, install Rust 1.98.0 with rustfmt and clippy and insert
`+1.98.0` immediately after `cargo` in each command above. The pin preserves all
strict lint and test gates; it does not establish compatibility with newer Rust.

Tests use the default profile and features. Strict clippy covers production
library/binary targets; the separate test/example lint backlog remains FLA-140.
The regular suite leaves `#[ignore]` external-storage/backend cases unexecuted.
Those require separate integration gates against real MinIO/Iceberg services,
including the required container runtime and backend setup; green regular CI
does not establish that these ignored cases passed. Honor each test's documented
prerequisites and blockers when selecting cases for those gates.
Cargo dependency caching is keyed by the Rust toolchain and dependency/config
inputs; cache hits never skip validation commands.
`.github/workflows/warm-rust-dependencies.yml` seeds this cache on trusted `main`
pushes (or manual dispatch on `main`). It compiles the same default check, clippy,
and test dependencies, without running tests or providing `Executable validation`.
Both workflows use an explicit shared cache namespace, because rust-cache otherwise
includes the job ID. The namespace also hashes `.cargo/**`, `vendor/**`, and
`scripts/dev-build`, preventing fallback restores across native/config/path dependency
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
- For star-tree index changes: run with `RUST_LOG=rust_olap=debug` and verify query log shows correct path (star-tree index vs parquet scan)
- Manual REPL testing: use the quit/restart pattern from docs/TESTING.md as sync barrier for background indexer

## Notes
- Pure Rust policy: no C/C++ FFI (only approved exception: rdkafka)
- unsafe code is forbidden at the compiler level
- anyhow::Result for error handling, never Box<dyn Error> or .unwrap() in production paths

## Stranded ticket reclamation tooling

Run this repository's scripts from its checkout or ticket worktree. Requirements:
Python 3, Git, and authenticated `gh` access to the actual `origin` repository.
Discover the default branch from `origin`; do not assume it is `main`.

Use `scripts/check-ticket-in-flight.sh TICKET` before claiming work. Only exit 0
permits claiming; reported existing work or incomplete checks must be investigated.

`scripts/mark-worktree-stranded.sh` and `scripts/mark-branch-stranded.sh` are
preservation tools, not abandonment detectors. Run them only after the canonical
`backlog-fast` skill's conservative abandonment checks and per-ticket reservation,
then recheck ownership before writing. An existing PR prevents reclamation.
Preserve uncommitted files, unpublished commits, other agents' claims and validation
evidence. These tools do not remove worktrees or update Trakkt ticket statuses.
Do not use elapsed time alone as proof that an agent has abandoned a ticket.

For tooling-only changes, run:

```bash
python3 -m unittest discover -s scripts/tests -p test_ticket_worktrees.py -v
bash -n scripts/check-ticket-in-flight.sh scripts/mark-worktree-stranded.sh scripts/mark-branch-stranded.sh
```

Product compilation is not needed to validate changes limited to these
Git/worktree tools.
