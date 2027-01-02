# Coding Standards — rust-olap

Standards for writing performant, maintainable, idiomatic Rust in this codebase.

## Toolchain

- **Edition**: 2024
- **Lints**: clippy pedantic + nursery enabled in `Cargo.toml` under `[lints.clippy]`
- **Formatting**: `cargo fmt` (rustfmt) — run before every commit
- **Checks before merge**: `cargo fmt --check && cargo clippy && cargo test`
- **Unsafe code**: Forbidden via `unsafe_code = "forbid"` in `[lints.rust]`

## Error handling

- Use `anyhow::Result` for application-level functions (REPL, CLI, orchestration).
- Use `thiserror` for library-level error types when callers need to match on variants.
- Never use `.unwrap()` or `.expect()` in production code paths. Use `.context("why")?` from anyhow instead.
- `.unwrap()` is acceptable only in tests and code provably infallible (e.g., regex compilation of a literal).
- Never silently swallow errors. Either propagate with `?` or log/print the failure.

## Performance

- **Prefer zero-copy**: Use `&str`, `&[u8]`, and Arrow's zero-copy slicing over cloning data.
- **Avoid unnecessary allocations**: Prefer iterators over collecting into `Vec` when possible. Use `with_capacity` when the size is known.
- **Batch operations**: Work on Arrow `RecordBatch` and columnar arrays, not row-by-row. The entire point of this project is columnar performance.
- **Async discipline**: Use `tokio` for I/O-bound work. Never block the async runtime with CPU-heavy work — use `tokio::task::spawn_blocking` for expensive computations. Never call `std::thread::sleep` (or any blocking sync primitive) from an `async fn` or a function reachable from one — it parks a tokio worker and silently reduces runtime parallelism. For a short-lived lock that may be contended, prefer a non-blocking `try_read()/try_write()` returning `None` over a blocking retry loop.
- **No cost excused by small sizes on a query path**: Code on a query path whose cost is accepted because today's data is small (a linear scan of a cache, a list walked per file, work per file that grows with the file count) is a defect, and a change containing it cannot merge. A comment saying the cost is fine at typical sizes is the sign of one. Watch in particular for work done under a lock that every query shares.
- **Minimize string formatting in hot paths**: Pre-compute or cache formatted strings when used repeatedly.
- **Bound per-segment I/O concurrency**: Never fan out unbounded `FuturesUnordered` over segments (one `head()`/footer read each explodes at 100+ segments). Drive per-segment async work through `futures::stream::iter(...).buffer_unordered(max_concurrent_segment_scans())` — the established, env-overridable cap. Materializing the `Vec<impl Future>` does not poll them, so `buffer_unordered` genuinely governs concurrency.

## Code organization

- One module per logical concern. Code an embedding program needs belongs in `flaredb-engine`, and command-line, listener and prompt code in `flaredb-server`, each in focused modules (e.g., `repl`, `storage`, `index`).
- Public API surface should be minimal. Default to `pub(crate)` visibility; only use `pub` for items that need to be exposed externally.
- Keep functions short and single-purpose. If a function has more than one reason to change, split it.

## Naming

- Follow Rust conventions: `snake_case` for functions/variables, `CamelCase` for types/traits, `SCREAMING_SNAKE_CASE` for constants.
- Name things for what they represent, not how they're implemented. `table_schema` not `get_schema_from_catalog_hashmap`.
- Boolean variables/functions: use `is_`, `has_`, `should_` prefixes.

## Dependencies

- **Pure Rust only**: No C/C++ FFI, no `-sys` crates, no JNI. If a dependency pulls in non-Rust code, find an alternative or ask the user. The approved exceptions are listed in `CLAUDE.md`.
- **Minimize dependency count**: Prefer standard library when it's close enough. Don't add a crate for something achievable in 10 lines.
- **Pin major versions**: Use `"53"` not `"*"` in Cargo.toml.

## Testing

- Every module should have a `#[cfg(test)] mod tests` block.
- Test behavior, not implementation. Tests should survive refactoring.
- Use `assert_eq!` with descriptive messages for clarity on failure.
- Integration tests that exercise SQL end-to-end go in `tests/`.
- Aim for tests that run in under 1 second each.
- **Merge/ordering correctness needs overlapping fixtures**: A test that proves a multi-file sort-merge is correct must use segments with *overlapping/interleaved* value ranges (e.g. stride layout: segment `i` holds `ts = i, i+N, i+2N, …`). Disjoint per-segment ranges pass even under a naive concatenation that never merges — they cannot catch a mis-merge. Reserve disjoint fixtures for pruning tests, not ordering tests.
- **Don't assert against `Debug`/`Display` string output**: Capturing `format!("{x:?}")` and substring-matching couples the test to a formatting impl. Downcast to the typed node (e.g. `Column::name()`) and assert on the value. Exception: EXPLAIN-plan substrings that are format-controlled, stable public strings (e.g. `reverse_row_groups`, `DynamicFilter [`) are acceptable plan-shape assertions.
- **In-memory object store proves path, not cold latency**: An `InMemory` store has zero network latency and no cold-cache concept, so it validates pruning/short-circuit *logic* (IO counts, index-load counts) but cannot verify a cold end-to-end latency claim. Latency-sensitive ACs require a real or latency-injected store.

## Patterns to follow

```rust
// GOOD: propagate errors with context
let catalog = ctx.catalog("datafusion").context("default catalog not found")?;

// BAD: panic on failure
let catalog = ctx.catalog("datafusion").unwrap();

// GOOD: zero-copy iteration
let count: usize = batches.iter().map(RecordBatch::num_rows).sum();

// BAD: unnecessary collect
let counts: Vec<usize> = batches.iter().map(|b| b.num_rows()).collect();
let count: usize = counts.iter().sum();

// GOOD: bail with clear message
bail!("Unsupported file type: .{ext} (use .csv or .parquet)");

// BAD: generic error boxing
Err(format!("bad: {ext}").into())
```

## Patterns to avoid

- **No `Box<dyn Error>`**: Use `anyhow::Result` instead.
- **No `std::process::exit()`**: Return from functions and let `main` handle shutdown.
- **No string-based dispatch**: Use enums and match arms, not `if input == "thing"` chains as the codebase grows.
- **No premature optimization**: Profile first, then optimize. But do write code that doesn't fight the optimizer (avoid unnecessary allocations, prefer stack values).
- **No fallback/degraded-mode code**: Fix the root cause instead of papering over it. A `.unwrap_or(default)` / `.unwrap_or_default()` that coincidentally equals the production default is the most dangerous form — it masks the error instead of surfacing it. When an invariant is established upstream (e.g. an `ensure!`/`is_some_and` guard), make it explicit with `.expect("reason it cannot fail")`, not a silent default.
- **No lint suppression as a fix**: Resolve clippy findings structurally, never with `#[allow(...)]`. A `too_many_arguments`/`too_many_lines` warning is a signal to extract a context struct or decompose the function — suppressing it just hides growing complexity in a critical path. Reserve `#[expect(..., reason = "...")]` (over `#[allow]`) for the rare genuinely-justified case, and always document why.
