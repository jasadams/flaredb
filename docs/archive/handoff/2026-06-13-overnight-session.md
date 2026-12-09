# Overnight session handoff — 2026-06-13

**Context**: Jason is asleep. The supervising agent (this session) manages junior
agents through the night: write ticket → dispatch agent → verify → next. Anything
needing a product/design decision is tagged `needs-jason` and PARKED. If you are a
fresh agent picking this up: read this file top to bottom, then check Trakkt (team
FLA) for ticket states.

## The day's arc (2026-06-12) — how we got here

Goal: local Pinot-vs-FlareDB benchmark (`benchmarks/query_benchmark.sh`, 45 queries).
Started with point lookups (Q37-Q41) 40-66x slower than Pinot (130-199ms vs 2-3ms).

Fixes landed, in order:
1. **Inverted index on `canonical_id`** (events table config) + **RowSelection** in
   `build_access_plan_from_bitmap()` (`src/table_provider.rs`) — row-level selection
   via ParquetAccessPlan instead of row-group-only skip.
2. **50K-row Parquet row groups** (`FLAREDB_ROW_GROUP_SIZE=50000` env, required at
   server start) + 64KB data pages (writer props in `src/segment.rs`). Required full
   re-ingest of benchmark dataset.
3. **ParquetMetaData cache** (commit c9182c3, then 5e6ce2d): `src/parquet_metadata_cache.rs`
   — LRU keyed path→metadata, stat-validated (size+mtime). Killed 29ms/query footer
   re-parse. Also disabled `bloom_filter_on_read` (redundant with our own pruning).
4. **FLA-97 (PR #74, merged)**: mutable-segment snapshot memoization
   (`src/ingestion/mutable_segment.rs`, generation-counter keyed). Killed ~40ms/query —
   DataFusion calls scan() ~8-10x per query and each call rebuilt the snapshot.
   THE single biggest win. Lesson learned twice today: measure, don't guess —
   attribution instrumentation (`query phases` log in src/http_api.rs, target
   `query_profile`) found in minutes what speculation missed for hours.
5. **FLA-99 (PR #75, merged)**: HLL "mismatches" were mis-documented error bounds.
   log2m=8 → σ=6.5% not 2%. Doc fix + benchmark `hll_ok` tolerance 5%→15%. No defect.

**Current benchmark state** (results: `benchmarks/results/20260612-133406.md`):
- 19 of 45 queries at/better than Pinot. Q37-Q41 now 3-11ms (was 130-199ms).
- Worst remaining: Q22 189ms/10.5x (misaligned timestamp range bypasses star-tree —
  see FLA-99 evidence + Phase 3 below), Q15 7x, Q25-Q28 ~27ms/7x, Q21 34ms/5.6x,
  Q42-Q45 ~11ms/3.6x.
- Remaining value-mismatch noise: Q03/Q08 (empty-result semantics on stale "last 30min"
  window — frozen dataset artifact), Q05 (profiles GROUP BY 78,211 vs 77,556 — possibly
  mutable-tail vs compacted-segment interplay, UNINVESTIGATED), Q12 (-Infinity vs null
  for AVG of zero rows), Q30/Q31/Q33 (ORDER BY tie-break differences on equal last_seen,
  probably benign), Q35/Q36 (timestamp trailing-zero formatting).
- NOTE: the script's "## Value Mismatches" footer lists ALL queries including OK ones —
  known script bug (jq-quoted "OK" != bare OK in the comparison). Ticket planned tonight.

## Benchmark environment (how to run things)

- **FlareDB**: native binary, NOT containerized.
  ```
  FLAREDB_ROW_GROUP_SIZE=50000 RUST_LOG='rust_olap=info,query_profile=debug' \
    target/release/rust-olap --data-dir /home/jason/flaredb-bench/data \
    --http 0.0.0.0:28099 --load-tables /home/jason/flaredb-bench/config \
    --brokers localhost:19092 --memory-limit 6G
  ```
  Port 28099. `X-Include-Stats: true` header → query_stats (path, elapsed_ms).
- **Pinot**: podman compose stack (`~/repos/arcstream/deploy`), broker on 18099.
  Redpanda on 19092 holds the frozen dataset (re-ingestable from offset 0).
- **Dataset**: frozen. events=27,713,793 / sessions=614,330 / profiles=389,036
  (profiles compacted during the day — now EXACTLY matches Pinot).
  `catalog.json.bak` exists in the data dir (was used to point brokers at a dead
  port for a mutable-tail-exclusion experiment; CURRENT catalog.json has live
  brokers localhost:19092 — correct state).
- **Benchmark**: `bash benchmarks/query_benchmark.sh 30` (~6 min). Warm both sides
  first. CHECK `top` FIRST — this box swap-thrashes; numbers are garbage under load.
  Use `cargo build/test -j 2` ALWAYS (machine constraint).
- Repo is on main @ origin (FLA-97 + FLA-99 merged). Local uncommitted: deploy config
  changes (canonical_id inverted index in events.json, profiles.json inverted index
  reduced to tenant_id-only), k8s yaml, untracked docs/. These are Jason's working
  state — do not commit or revert without instruction.

## Tonight's progress (updated 2026-06-13 ~01:35 local)

1. ✅ **FLA-100** (benchmark footer bug): PR #76 merged (verified+signed). Footer now
   lists only genuine mismatches: Q03 Q05 Q08 Q12 Q30 Q31 Q33 Q35 Q36.
2. ✅ **FLA-101** (design doc): docs/plans/2026-06-13-range-split-design.md. PARKED at
   needs-jason/In Review. Recommendation CHANGED from range-splitting to **per-segment
   vacuous-predicate elision** (~130 LOC, what Pinot does; drop raw event_time bound
   per segment when stats prove all rows satisfy it). Decision points on ticket.
3. ✅ **FLA-102** (star-tree attribution): Done, findings on ticket. Misaligned cluster
   dominated by parquet full-scan (elision fixes); Q42-45 dominated by mutable fan-out
   snapshot cast; per-segment star-tree cost already at Pinot budget; caches healthy.
4. ✅ **FLA-103** (fan-out snapshot memoization): PR #77 merged (verified+signed).
   snapshot_us 1724-4602µs → 10-38µs. Q42-Q45 dropped 10-11ms → 8-9ms in full bench.
   Main rebuilt, canonical binary running on :28099.
5. Post-FLA-103 full benchmark: benchmarks/results/20260612-153207.md.
   29 of 45 at ≤1.5x. Remaining ratio clusters: Q22 188ms/14x + Q25-28 ~26ms/7x +
   Q21 32ms/6x + Q15 15ms/7.5x — ALL of these are the misaligned-range cluster
   waiting on FLA-101 elision approval (Jason). Q42-45 now 2.6-4x (floor = exec_us
   agg throughput, parked). Q37/Q39 ~10ms/3.3x (point lookups, possible later pass).

## Completed later in the night (Q05 arc)

6. ✅ **FLA-104** (Q05 drift investigation): ROOT CAUSE FOUND — a real correctness
   bug. `query_via_scan_async` fed unordered multi-partition collect() batches into
   the POSITIONAL filter_batches_by_bitmap → nondeterministic wrong GROUP BY results
   on upsert tables. FLA-97/103 caches exonerated. Findings on ticket; In Review +
   needs-jason (Jason should read the chain FLA-104 → FLA-105).
7. ✅ **FLA-105** (the fix, P1): PR #78 merged (red-test-first: 40-row-group fixture
   reproduced the misattribution deterministically; fix = push bitmap into the read
   as ParquetAccessPlan/RowSelection, reusing build_access_plan_from_bitmap; caller
   audit done; doc contract added). Verified+signed. Q05: was 14-16 distinct values
   across 30 runs (77,017-78,211); now 30/30 = 78,211 exact Pinot match. Benchmark
   mismatch list reduced 9 → 8 (Q03 Q08 Q12 Q30 Q31 Q33 Q35 Q36, all known/cosmetic).
   Main rebuilt; canonical binary on :28099; post-replay sanity 15/15 = 78,211.
   NOTE: right after a restart Q05 wobbles slightly while the upsert tail replays
   from Kafka — wait for profiles offset 32,087,969 before correctness checks.

## Next queue (when work resumes)

1. After Jason approves FLA-101: implementation ticket for vacuous-predicate elision
   (design doc has file pointers, test plan, risks; ~130 src LOC + ~500 test LOC).
   This unlocks the whole misaligned-range cluster (Q15/Q21/Q22/Q25-28).
2. Physical-plan overhead (1.5-9.6ms/query, scales mildly with segment count, no
   internal timers exist) — measurement ticket after elision lands.
3. Parked w/ Jason: mutable exec_us agg throughput (HLL 4.7M rows/s + GROUP BY),
   log2m=12, benchmark HLL methodology, FLA-101 approval, FLA-104 review.
4. Remaining benchmark mismatches are all known/cosmetic: Q03/Q08 (empty-window
   semantics), Q12 (-Infinity vs null), Q30/31/33 (ORDER BY tie-break), Q35/36
   (timestamp trailing zeros). Could become one "SQL compat polish" ticket.

## Process note for future supervisors
Implementation agents repeatedly ended their turn "standing by" for background
builds/monitors instead of completing (FLA-103, FLA-105). When a completion
notification says "standing by", check the worktree state directly — commits are
usually already pushed; finish gates/swap/PR yourself rather than re-dispatching.

## Parked for Jason (do NOT act)

- log2m=12 sketch precision upgrade (product accuracy vs index size; needs Pinot-side
  change too for fair benchmark).
- Range-splitting design APPROVAL (FLA-101 output).
- Benchmark HLL methodology: FlareDB-vs-Pinot comparison is structurally wrong for HLL
  columns (independent noise); compare-vs-exact is right. Discussion point.
- Q35 "Corrupt footer" one-off (did not reproduce in latest runs; keep an eye out).

## Working agreements (from Jason, today)

- One ticket at a time; results reviewed before the next ticket is shaped.
- Tickets must carry evidence, file:line pointers, explicit non-goals, test
  requirements with query-path assertions (CLAUDE.md), and hard scope gates
  (FLA-99 needed a ⛔ PHASE 1 ONLY banner — soft "stop if unclear" gates fail).
- Measure before optimizing. We were wrong twice (decode → metadata → snapshots);
  instrumentation under `query_profile` target is the tool.
- Supervisor verifies merged work against the live benchmark instance before
  proceeding (FLA-97 verification caught the FLA-98 premise collapsing).
