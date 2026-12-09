# FLA-18 merge validation

The merge branch is isolated from the original dirty checkout. Original native
cache performance measurements and executable provenance remain in
`fla18-shared-memory-cache.md`; these measurements are not rerun or attributed
to a newer executable.

## First complete validation

Source commit: `f281946d1f58e630e4cb0eacc7e0cca2d75a2999`.

- Release frontend check, library/test/binary targets: exit 0.
- Release production/cache-target Clippy with `-D warnings`: exit 0.
- Cache correctness: 17 passed; shared-memory pressure: 8 passed.
- Full release Cargo test compilation completed. Library: 1,118 passed,
  1 ignored; backend: 69 passed. Execution stopped on a health fixture failure.
- All 32 freshly built executables then ran serially once: 1,423 passed,
  2 failed, 15 ignored. Failed tests were the snapshot wall-clock ratio and
  Bloom evaluation timer assertion. The health fixture passed this run.

These are actual unsuccessful suite results, not a green full-suite claim.
The exact health test passed an isolated diagnostic run and failed again in
another serial four-test run; repeated attempts are preserved, not discarded.

## Repair rationale

DataFusion 55 starts the Bloom evaluation timer before testing whether Bloom
reads are enabled. Nonzero timer overhead therefore does not demonstrate
Bloom bitset I/O. The migrated fixture directly counts dedicated Bloom range
reads and checks the typed source configuration, with an enabled positive
control to prove the counter can detect reads. Result and pruning assertions
remain.

The snapshot performance fixture originally compared two sequential timing
blocks and required a ratio below 0.95. The serial run measured 1.02. Its source
was unchanged, but Arrow 59 performance parity was not established. The repair
reduces real storage work: completely dead chunks are skipped and surviving
physical windows are narrowed before dictionary/key assembly. Interior gaps
are filtered using original physical document IDs, with exact sparse-row tests
across frozen chunks and an active tail. No dictionary-values cache is retained.

The original less-than-0.95 latency objective remains, measured over exactly
50 paired cold rebuilds with alternating order and fixed live-row sets. Test-only
cast counters additionally require 10,000 versus 1,000 rows per rebuild. No
threshold was widened and a correctness check is not substituted for timing.

The health fixture now invokes the real HTTP router, preserving the 500ms
response bound, healthy response checks, probe progress and existing ingestion
and query correctness assertions. A writer held until the HTTP request returns
verifies healthy zero fallback counts. This deterministic case runs before the
concurrent workload to avoid starving workers that use blocking catalog locks.
HTTP startup also must reject an occupied port with an AddrInUse cause.

## Final repair validation

The final repaired source passed:

- Frontend check for all test and binary targets: exit 0.
- Production/cache-target Clippy with `-D warnings`: exit 0.
- Segment-pruning fixture Clippy with `-D warnings`: exit 0.
- Library: 1,119 passed, 0 failed, 1 ignored. The original snapshot latency
  threshold passed with the fixed 50 paired measurements; no numeric speedup
  is inferred beyond that assertion.
- Six affected integration executables: 63 passed, 0 failed, 1 ignored.
  This includes 13 pruning tests, 21 S3/HTTP tests, 17 decoded-cache tests,
  8 memory-pressure tests, 3 mutable-validity tests and 1 bitmap-order test.
- Final optimized backend and benchmark executable build: exit 0.
- Formatting and staged whitespace checks: exit 0.

All seven affected executables ran once against the final source. The earlier
complete-suite failures remain recorded above; this is targeted verification
of repaired behavior, not a claim that every integration executable was rebuilt
and rerun after the final fixes. The first attempted Bloom positive control also
failed; its logical predicate could be optimized away. The final direct scan
retains an explicit physical predicate and passes the enabled-read control.

Fixture Clippy also checked S3/HTTP tests and exited 0 with 25 warnings from
unchanged source patterns, independently attributed to the FLA-140 test-lint
backlog. No new health-helper warning was deferred and no suppression was added.
This is not a zero-warning claim for all repository tests.

Final executable copies and source hashes are preserved at
`/home/jason/flaredb-bench/fla18-merge-final-repairs/provenance.json`:
backend SHA-256 `8fa1f68e90f4711dc82c58d054eec1eb2c34108cc609a9cde9f023c5bc4f8c15`;
benchmark SHA-256 `117be9fea89460749d67df1fc99e3e88ba8548f867fbee4808d51eb423420765`.
They are distinct from the preserved original NAS measurement executables.
The repository has no pull-request CI workflow. All results here are local;
no hosted CI success or bypass is claimed.

Raw local evidence is preserved under `/home/jason/flaredb-bench/`:
`fla18-merge-validation-commands.json`, `fla18-merge-tests.log`,
`fla18-merge-serial-suite.json`, `fla18-merge-serial-suite.log`,
`fla18-merge-s3-concurrency-rerun.log`, and
`fla18-merge-s3-concurrency-serial.log`.

Final local ledgers: `fla18-final-repairs-validation.json`,
`fla18-final-repairs-clippy-segment-strict.log`,
`fla18-merge-final-library.json` and `fla18-merge-finalnonlib-execution.json`.
