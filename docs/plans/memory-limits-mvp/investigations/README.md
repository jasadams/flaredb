# Allocation gate work queue

Investigation baseline: fetched default branch `origin/main` at
`d91ba4b50afac65dd21767afcbf3c25e80db4963`, in a fresh isolated worktree, with
the existing reviewed design package applied as `c97d5c4`. Applicable instruction
paths and current Trakkt reads are recorded in each report. The invoking checkout,
preserved implementations and PR #117's initial design remain intact.

Three independent source investigations establish concrete adapter/patch seams.
They do not claim executable experiments or complete subsystem memory bounds.
Each prerequisite below has a specified implementation or executable proof scope;
ordinary implementation tests are part of delivering it. A reviewed no-go ends a
feasibility investigation with evidence and a follow-up decision, never marks the
parent implementation complete or weakens its acceptance criteria.

| Ticket / slice | Work | Entry dependency | Parent delivery |
| --- | --- | --- | --- |
| [FLA-167](https://trakkt.app/issues/FLA-167) (S1) | Leased redb page/pin/transaction patch within a derived file ceiling | FLA-156 | FLA-149 |
| [FLA-168](https://trakkt.app/issues/FLA-168) (S2) | Paged allocator/repair feasibility and recovery proof | S1 | FLA-149 |
| [FLA-169](https://trakkt.app/issues/FLA-169) (S3) | Fixed validity codec and dirty/publication seam | Frozen FLA-165 contract; tiny test adapter | FLA-148/160 |
| [FLA-170](https://trakkt.app/issues/FLA-170) (S4) | Bounded REST/metadata fixture and patch | FLA-156 | FLA-164 |
| [FLA-171](https://trakkt.app/issues/FLA-171) (S5) | Streaming Avro manifests and admitted append/OCC | S4 | FLA-164 |
| [FLA-172](https://trakkt.app/issues/FLA-172) (P1) | Sequential object transport with admitted control/part metadata | FLA-156 | FLA-116 |
| [FLA-173](https://trakkt.app/issues/FLA-173) (P2) | Admitted Parquet writer and Arrow frame proof | FLA-156 | FLA-159/163 |
| [FLA-174](https://trakkt.app/issues/FLA-174) (P3) | Native Kafka receive/decompression pre-growth feasibility | Pinned approved rdkafka sources | FLA-158 |
| [FLA-175](https://trakkt.app/issues/FLA-175) (P4a) | Existing-format index assembler parity | FLA-156 | FLA-159/163 |
| [FLA-176](https://trakkt.app/issues/FLA-176) (P4b) | JSON/transform admitted frame adapter | FLA-156 | FLA-158 |
| [FLA-177](https://trakkt.app/issues/FLA-177) (R1) | Bounded read/decode backing-owner proof | FLA-156; pinned readers | FLA-161/162 |
| [FLA-178](https://trakkt.app/issues/FLA-178) (R2a) | Typed query resource contexts and propagation | FLA-156 | FLA-162 |
| [FLA-179](https://trakkt.app/issues/FLA-179) (R2b) | Bounded parser/optimizer proof | FLA-156 | FLA-162 |
| [FLA-180](https://trakkt.app/issues/FLA-180) (R2c) | Five representative operator allocation proofs | R2a | FLA-162 |
| [FLA-181](https://trakkt.app/issues/FLA-181) (R3) | HTTP/Flight output buffering and transport-copy proof | FLA-156 | FLA-162 |

All fifteen tickets are published in the project with `agent-ready`, parent links
and the dependencies above. Readiness describes the scoped task, including its
required executable tests; it does not mean a delivery dependency has landed.

Read the exact handoffs and source findings:

- [Storage: S1–S5](storage.md).
- [Pipeline: P1–P4](pipeline.md).
- [Reads/queries: R1–R3](queries.md).

Start FLA-156/157 and the existing FLA-165 invariant foundation in parallel with
source-independent P3. S3 can use a bounded deterministic fixture against the
frozen publication contract; production adapter integration still follows
FLA-165. S1 and S4 proceed independently once leases exist. S2 follows S1; S5
follows S4. Cache handles, single-flight, typed query contexts and bounded queues
are concrete foundation implementation work, not new architecture questions.

Candidate fixture limits in the reports are test inputs. They are not production
defaults, promised supported limits or permission to reduce current formats,
types, codecs or query semantics silently. Successful experiments supply concrete
reviewed API contracts and capacity tables to parent designs. Full adapters,
ownership integration, durability/index-path tests and coexistence qualification
remain their delivery obligations. Redb's interim file ceiling does not satisfy
the growing-history objective by itself.

Independent cross-review records:

- [Storage gates](../../../review-logs/2026-10-11-memory-storage-gates-review.md).
- [Pipeline gates](../../../review-logs/2026-10-11-memory-pipeline-gates-review.md).
- [Read/query gates](../../../review-logs/2026-10-11-memory-query-gates-review.md).

All three reviews pass for the repaired, scoped prerequisite handoffs. Material
repairs preserve JSON duplicate-key compatibility, pregrant redb completion and
rollback before mutation, and separate representative proof from full operator
coverage. No executable allocation proof or runtime pass is claimed.

Parent readiness is distinct from dependency completion and qualification.
FLA-156/157 and the existing FLA-152 readiness remain unchanged. The complete
parent tickets are not promoted by publishing these narrower prerequisite scopes.
FLA-166's frozen integration matrix runs after component delivery; its runtime
results are not missing specification work.
