# Design baseline and ledger reconciliation

Fetched remote default branch `main` on 2026-10-11; base commit
`d91ba4b50afac65dd21767afcbf3c25e80db4963`. Isolated worktree:
`/home/jason/repos/rust-olap-worktrees/memory-limits-design`; branch
`design/memory-limits-mvp-20261011`. Invoking checkout and unrelated private review
logs are preserved. All delegates use this same worktree and instruction set.

Read applicable `AGENTS.md`, `CLAUDE.md`, `.claude/team.md`,
`.claude/build-test.md`, `docs/CODING_STANDARDS.md`, target Iceberg architecture
and current full Trakkt tickets/project. The target document's historical
"not implemented" source descriptions are directional; actual fetched source
already has M1/M2/M3 and Iceberg integration. Fresh source determines current
behavior. `docs/TESTING.md` manual-only path statements are superseded by the
current mandatory typed query-path tests. No signed review requirement applies.

Ticket guard executed for all 15 active deliveries: 116 and 156–166 clear;
148/149 report preserved local implementation branches/worktrees; 152 reports its
preserved standalone workflow trees and intentionally failing closed PR #116.
Current ticket descriptions expressly return these deliveries to fresh design or
standalone integration, with PR #113 closed/reference-only. This documentation
task is authorized; it does not claim or take over those implementation trees.
No preservation/reclamation tool or implementation reservation is created here.

FLA-143 is actively implemented in its own worktree. Its current approved finite
reader/retained-snapshot specification is an interface dependency, not code assumed
merged. Read its current ticket, not older undecided-lease comments. FLA-150 remains
outside the memory MVP and depends on FLA-143 actual delivery; no physical cleanup.

Inventory inconsistency: project description lists FLA-116/152 as adopted, and
both full ticket records point to the project, but initial filtered `list_issues`
returned 15 rows omitting those two. Design coverage follows the union of project
inventory and full records: 15 active deliveries plus 146 umbrella/147 cancelled.
No duplicates created and no tickets reset merely to match the lean listing.

Source/design verification only: no production changes, engine implementation,
runtime benchmark, allocator-bound proof or executable CI pass is claimed here.
