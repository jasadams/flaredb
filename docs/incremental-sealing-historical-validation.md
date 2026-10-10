# Historical incremental sealing validation

These runs were recorded on 5 October 2026 in the isolated FLA-148 worktree
based on origin/main `8cbc66a`, before the per-document journal, atomic local
validity descriptor, pinned startup and shared-before-local-commit repairs.
The uncommitted source hash was not retained. This archive is historical
engineering evidence; none of these results validate the current source.

## Previous checks

Previously run on the isolated `feature/fla-148-incremental-sealing` branch from
`origin/main` (`8cbc66a`) with foreground `scripts/dev-build` commands:

- `cargo check --tests`: passed.
- `cargo clippy --lib --bins -- -D warnings`: passed.
- `cargo test --lib`: 1,203 passed, two existing/benchmark tests ignored.
- `query_path_e2e`: 106 passed, retaining index-path assertions.
- Decoded/shared/selective scan integrations: 41 passed, including concurrent
  query/compaction, mutable/sealed visibility, and stale doc-ID-space cases.
- Existing MinIO/Iceberg container fixtures remain ignored in that command:
  two hybrid and three sink tests require a container runtime.

New deterministic fixtures cover 1,000 clean segments plus one dirty old segment
(exactly two immutable blobs and one delta manifest), concurrent invalidation
surviving an older acknowledgement, local/shared publication failures and retry,
pending-generation restart, descriptor checkpoint crash fences, real M3 writer
and replica SQL, multi-partition uncommitted replacements, retained validity
versions, and a successful append with a lost response followed by head advance
and retry. Library tests passed before subsequent lint-only helper extraction;
final integrated validation will repeat the affected behavioral tests.

## Controlled fixed-RAM finalization benchmark

Executed the compiled ignored benchmark under a user systemd scope with
`MemoryMax=512M` and `MemorySwapMax=0`, through `scripts/dev-build`; exit status
zero. Each history size uses 16 local seals of 64 new rows and one dirty old
bitmap. Parquet writing is outside the measured finalization phase. Historical
descriptors and PK ownership are present; historical data payloads are synthetic.

| Historical segments | Median finalization (ms) | Maximum (ms) |
| --- | ---: | ---: |
| 100 | 1.411 | 2.053 |
| 1,000 | 1.407 | 1.849 |
| 10,000 | 1.380 | 1.529 |

That earlier snapshot asserted two bitmap clones and two local bitmap writes.
The repaired descriptor protocol now asserts one bitmap clone and four local
writes (two immutable versions plus two compatibility sidecars), with 128
affected PK visits (64 remap plus 64 rebuild removal), and one provider update.
The catalog checkpoint bytes did not change. These are deterministic workload
counters and a controlled finalization measurement, not production timing or a
claim that all worker memory is capped. In-memory resident PK state still grows
with history until FLA-149 supplies exact disk-backed lookup. The existing blind
`max_entries` eviction remains a known deduplication risk; its replacement and
correctness belong to the integrated FLA-149 result. FLA-147 admission and memory
lifetime accounting, FLA-149 cold exact deduplication, and the integrated
same-partition/manual-FLUSH fixture remain required for the overall scaling fix.
