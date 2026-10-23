# Batch source startup and consumer groups (FLA-177 / FLA-179)

Base: fetched default `95b58cb1fccc650c3b484e8b5c05e440508ae6ce`.
Task worktree: `fla-177-native-source-registration-20261023`.
Guidance: AGENTS.md, CLAUDE.md, .claude/build-test.md, .claude/team.md,
docs/CODING_STANDARDS.md, docs/MEMORY_BUDGET.md,
docs/plans/2026-10-11-fla-168-ingestion-budget.md and both current tickets.
In-flight checks: FLA-177 with `--self jason/fla-177-native-source-registration-20261023`
and FLA-179 both CLEAR. Shared signing/time-limit overrides remain controlling.

The published loader started the first source while processing its file, finalizing
its intake pool before subsequent files were registered. Fresh multi-table startup
then failed despite having enough configured memory. Persisted-source recovery
already sizes the complete finite pool before starting sources.

The repaired startup stages all table configurations first, then calls that same
existing tracked recovery path exactly once. It includes existing and newly
registered sources in the unchanged schema/partition/budget calculations. Native
interactive single-table configuration still attempts its existing start behavior;
adding a source to a running finalized pool still requires the established explicit
stop/drain lifecycle. This change does not dynamically grow a managed pool.

Startup registration/recovery failures enter the existing task-health registry;
per-source recovery failures enter existing ingestion health. Newly seeded statuses
do not replace Failed with Ready. This preserves serve-during-recovery and the
existing degraded-health contract, without reporting a partial start as healthy.

Optional `ingestionConfig.groupId` must be a nonempty string (whitespace-only,
null and numeric values fail validation). It forwards the existing native
`IngestionConfig.group_id` and uses the existing catalog persistence/recovery.
Omission keeps `rust-olap-<table>` for compatibility. Topic, source offsets and
retention contracts are unchanged. Existing table configuration files retain the
loader's existing policy of syncing index configuration; recovery restores the
persisted ingestion configuration, including its originally selected group.

Ownership remains coordination/configuration only. Storage providers, Arrow local
execution and distributed scheduling interfaces are unchanged. No application
names, alternate persistence protocol, new memory budget or scripted restart is
part of this fix.

Focused source tests cover explicit/default/invalid groups, catalog roundtrip,
invalid-source rejection before table mutation and failure-health preservation.
The existing ignored isolated-Kafka acceptance suite additionally stages three
fresh source files, proves none started early, then expects all three sources and
six partitions registered together and Ready. That test needs an actual container
runtime; default tests alone do not prove it ran.

Validation is pending coordinated maintained-script gates and independent review.
No executable or runtime pass is claimed by this source preparation note.
