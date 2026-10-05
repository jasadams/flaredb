# FLA-135 preserved zone-map TopK work

This branch archives the unmerged FLA-135 prototype; it is not ready to merge.
The base is `246df3a` (FLA-18 decoded-column caching), before the shared native
scan and file-lease architecture introduced on main. The original mixed work
is retained on backup branch `backup/workspace-cleanup-20261005`
(commit `d98b03d`).

The preserved changes include the zone-map pruning algorithm, physical optimizer
rule, query-path tests, footer-stat accessor, and registry wiring for native,
streaming, and read-replica scans. Unrelated dependency and cache changes were
excluded because they already exist in the base.

Before merging, rebase onto current main and adapt pruning to `LeaseExec` and
acquired scan snapshots. Validate storage authority keys, row visibility, and
metadata freshness under upsert and compaction; preserve file leases when
rewriting scan plans. Run compilation, lint, and correctness/index-path tests.
No feature completion or validation is claimed by this archival commit.
