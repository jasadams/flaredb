# Independent pipeline allocation prerequisite review

Reviewer: query/read investigation agent, independent of pipeline author.
Date: 2026-10-11. Reviewed `investigations/pipeline.md` against shared
`CONTRACT.md`, the fetched source baseline
`d91ba4b50afac65dd21767afcbf3c25e80db4963`, and pinned sources. This is design and
source review, not engine/runtime qualification or cryptographic approval.

## Findings and fresh material review

1. **Resolved: JSON duplicate-key compatibility.** Original P4 acceptance called
   for rejected duplicate-key cases despite `src/ingestion/deserialize.rs:42`
   parsing `serde_json::Value` maps; pinned serde_json `value/de.rs` inserts each
   key/value and replaces an earlier identical key. A bounded streaming adapter
   must preserve last-value-wins behavior. Author changed acceptance to explicit
   last-value-wins parity and schema rejection only where existing semantics
   reject. Fresh review confirms the repaired requirement preserves the contract.
2. **Resolved: blocker completion versus acceptance.** P1/P2/P4 described adapter
   blockers but did not uniformly distinguish scoped investigation completion
   from parent cap acceptance. Author added a shared NO-GO rule requiring exact
   allocation reproducer, attempted patch/API limitation and follow-up options;
   affected parents remain unready. Fresh review confirms that a blocker is not
   marketed as an implementation success.

## Source and contract checks

- P3 correctly treats Kafka queue/fetch configuration as policy rather than a
  pre-growth barrier. Pinned librdkafka `rdkafka_conf.c:1408–1460` explicitly
  permits queued overshoot, gradual partition fetch growth and oversized first
  batches. Native response/decompression and final message-reference ownership
  require a patched feasibility harness; Rust recv validation does not protect
  those allocations. The report neither promises unsafe Rust callbacks nor
  assumes native codec internals are covered. Native control/metadata overhead is
  explicitly separate from the 64MiB retained-data fixture grant.
- P2 correctly identifies Parquet PageStoreFactory as completed-page storage,
  not encoder admission. Locked writer API documentation confirms this role.
  The report retains encoder/dictionary/bloom pre-growth hooks, codec workspace,
  old+new capacity overlap and resident close metadata. Preacceptance sizing
  prevents mandatory accepted rows from becoming impossible to seal.
- P1 bounds parts and also addresses response/header/control bodies, multipart
  metadata and complete-XML overlap. Limits applied after transport allocation
  are explicitly insufficient. InMemory correctness tests are not presented as
  proof of a production HTTP backend bound. Cancellation waits for workers and
  payload leases survive retries/final backing owners.
- P4's assembly proof preserves existing layouts and raw-value range semantics,
  asserts index routes and keeps full external builders as parent delivery.
  Parser/transform admission does not claim to resolve native Kafka or mutable
  append allocation. Data-proportional buffers stay in the caller's fixed group.
- Storage IO/builders, local computation and coordination/cancellation remain
  separate. No borrowing, seventh pool, GC escape, silent codec/client switch,
  or user-facing emergency-margin knob is introduced.

## Verdict

**PASS for independently scoped prerequisite specifications after the two
material repairs above.** P1, P2, P3 and the two P4 slices are actionable
implementation/feasibility tasks with explicit evidence requirements. This verdict
authorizes their scoped agent-ready handoffs after coordinator integration; it
does not mark FLA-116/158/159/163 complete or establish runtime memory caps.

Remaining parent gates include executable native/codec/transport preallocation
proof, full bounded-builder integration, durable publication integration,
all-supported-format coverage and FLA-166 concurrent qualification. No build,
allocator experiment or engine test was run by this reviewer. Documentation
whitespace checks passed after fresh review.
