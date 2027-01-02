# Merging small files

Approved by Jason 2027-01-02. Replaces open decision 2 of `2026-12-05-back-to-basics-design.md`.
Upsert tables (part 5) get a detailed design first.

## Why

A streaming table saves a file every 500,000 rows or 128 MiB. Files are never combined, so
their number grows for as long as the table lives, and every query that covers a long period
opens all of them and their indexes. Someone running dashboards over months of data should
not see them slow down because the table is old, and should not have to run a maintenance job.

Measured 2027-01-02 on 123 million Arcstream events, seven dashboard queries at once, on a
busy Mac, default 256 MB index cache. Results were identical in each layout.

| Files | Rows per file | All seven queries |
|---|---|---|
| 247 | 500,000 | 46 ms |
| 62 | 2,000,000 | 9 ms |
| 16 | 8,000,000 | 5 ms |

Saving bigger files in the first place is not the answer: unsaved rows are scanned in memory,
so a bigger buffer makes every query slower (47 ms at 2 million rows).

It works when: a table that has been loading for months keeps a few dozen files instead of
hundreds, with no action by the user; loading and queries carry on during a merge; and a merge
stays within its share of `--memory-limit`.

## What the user sees

Merging is automatic. One optional table setting controls the size of a merged file:

```json
"mergeConfig": { "maxFileRows": 5000000, "maxFileBytes": "512MB" }
```

- A merged file stops at **whichever limit comes first**. `maxFileBytes` is the compressed size
  on disk. So a wide table gets fewer rows per file without anyone setting anything: at 54 bytes
  a row (Arcstream) the row limit applies, 5 million rows in about 250 MB; at 1 KB a row the byte
  limit applies, about 500,000 rows.
- Both can be changed on an existing table, and affect later merges only. Files already merged
  are not split.
- Defaults follow other databases: 5 million rows is the default of Pinot's merge task and
  Druid's recommendation; 512 MB is Iceberg's default target file size.
- There is no node-wide setting and no on/off switch.

## Which files are merged

- A file is **full** at 75% of either limit (Iceberg's rule) and is left alone.
- Only neighbouring files are merged, oldest first, so a merged file covers a narrow period and
  queries can still skip it by its min and max. Neighbours are by the table's sorted column where
  it has one, otherwise by commit order.
- A run of neighbours is merged when it would make a full file, or when its total is at least
  five times its largest file. The second rule is ClickHouse's. It stops a large file being
  rewritten each time a few small ones arrive: a row is rewritten once per fivefold growth, so
  about twice for 500,000-row saves, and about four times for 10,000-row saves.
- A full file is skipped and does not end a run: the files on either side of it are neighbours.
  Otherwise small files holding a few late rows would stay between full ones for ever. So a merged
  file can now and then cover a longer period.
- Where memory limits a merge to k files, the factor is the smaller of five and (k + 1) / 2,
  because few files can never total five times the largest.
- One merge runs at a time in the process, after any waiting index build.

Arcstream's 370 files become about 37 full ones plus a handful of recent ones.

## Memory

This is the part that decides the design. Today an index is built with all its rows in memory.
For one 5-million-row Arcstream file that took **2.4 GB**, more than twice the production
container. So no step may hold a whole file:

| Step | How | Measured, 10 files into 5 million rows |
|---|---|---|
| Rows | Read all inputs side by side, a small batch of each, merge by the sorted column, write as we go | 86 MB |
| Star-tree | Merge the small files' own trees; never look at the rows | 104 MB |
| Inverted | Merge the small files' own indexes, one value at a time | not measured |
| Range | One column at a time, streamed from the new file | at most 12 bytes a row, 60 MB (calculated) |

The steps run one after another, so the peak is the largest, not the sum. The measurements are
peak process memory of a throwaway program on real files. The merged star-tree was **identical**
to the one built from all rows: same nodes, same rows, same values.

**Star-tree.** A tree's first rows are its base rows: one per combination of dimension values,
already sorted. Merging trees is a merge of sorted lists. Value IDs are renumbered through a
merged dictionary, and since dictionaries are sorted the order is kept. Equal combinations are
combined with the same code that builds star nodes today. ClickHouse does the same with
projections: when every input has the projection, it merges the projections and does not rebuild
from the rows.

**Inverted.** Each file's index is already sorted by value. Rows move when files are merged by
the sorted column, so the merge keeps a map from old to new row number (4 bytes a row, 20 MB).
Druid merges its indexes this way.

**Wide tables.** Two more bounds are needed, because memory grows with columns as well as rows:

- The Parquet writer holds one row group at a time. Today that is up to 1 million rows whatever
  their width. Merged files end a row group at 64 MB, or 250,000 rows if sooner (250,000 rows cut
  the writer's share from 58 MB to 15 MB and did not make the file larger).
  The writer holds about three times the row group it is writing, so under a small memory limit a
  row group ends sooner, at an eighth of the merge's share (about 22 MB at `--memory-limit 896M`).
  Rows of about 65 bytes reach 250,000 rows first and are not affected.
- Wide rows are read and written in batches of at most 1 MB rather than 1,024 rows.
- Each open input costs about 4 MB at 19 columns. A merge takes fewer inputs when the table is
  wide, never fewer than two. That means more merges, not more memory.

**Limit.** A merge plans to use at most 20% of `--memory-limit` and its memory is counted in the
shared pool. If the pool cannot give it, the merge stops, removes its file and tries again later.
Queries and loading come first.

**Wide tables may go over the share (owner's decision, 2027-01-02).** On a small memory limit a
merge of a wide table may go slightly over the 20% share, because a merge never takes fewer than
two files. Such a merge is charged what it needs, and runs if the shared pool can give it. Saving
is unchanged. Measured on the real server at `--memory-limit 1G` (share 205 MiB), as the rise of
anonymous memory above idle during a merge of default saves. "Held" is with jemalloc returning
freed pages at once, "resident" is with jemalloc as shipped:

| Table | Charged | Held | Resident |
|---|---|---|---|
| Arcstream (19 columns) | 149 MiB | 91–98 MiB | 141–149 MiB |
| 101 mixed columns, about 1 KB a row | 247 MiB | 199–211 MiB | 282 MiB |
| 200 long strings, about 40 KB a row | 276 MiB | 243–258 MiB | 389–421 MiB |

Each open input of the 1 KB table holds about 67 MiB of dictionary pages.

The charge for the 1 KB table fits the share from a limit of about 1,364 MiB, calculated from the
measured charges and the plan's formula (a larger limit gives longer row groups, so the charge
grows too). Measured on either side: at 1300M it is charged 268 MiB against a share of 260, and at
1400M 276 MiB against 280, where it holds 273 MiB.

Smaller row groups cost queries at a very small limit. On one merged file of about 510 MB of the
1 KB table (median ms):

| Query | 64 MB row groups | 1G limit (26 MB) | 256M limit (6 MB) |
|---|---|---|---|
| Filter on the sorted column | 4.4 | 4.6 | 5.3 |
| Filter on a string column | 6.0 | 6.9 | 11.4 |
| Group-by that no index answers | 13.4 | 14.8 | 18.7 |
| Scan of 10 columns | 30.3 | 28.7 | 31.5 |

**One remaining case.** Building a tree's star nodes reads a node's whole row range, 33 MB here.
In a table whose tree hardly shrinks the rows this could be hundreds of MB. A node's children are
each already sorted, so this becomes a streamed merge as well. This is a change to the existing
builder, and it makes ordinary saves lighter too. Not measured.

**Rebuilding an index from rows.** Merging files never does this. It is needed when there is no
usable index to merge: its settings changed, or the local index files are lost. Today it loads the
whole file. Measured on the real server with Arcstream's production settings (`--memory-limit 896M`),
rebuilding one star-tree:

| Rows in the file | Server idle | While rebuilding |
|---|---|---|
| 500,000 | 24 MB | 275 MB |
| 2,000,000 | 14 MB | 978 MB, over the limit |

The rebuild will read the rows **a part at a time, build an index for each part, and merge the
parts** with the code above. A part is the smaller of one of the table's saves (its existing
`maxRowsPerSegment` / `maxSegmentBytes` limits) and the default save limits (500,000 rows or
128 MiB), for rows and bytes each. The defaults cap it because a table with large save limits would
otherwise need memory in proportion to its file: a table that saves 8,000,000 rows at a time has
8,000,000-row files, and each would be a single part. So there is no new setting, wide tables get fewer rows per part, and rebuilding a big file
costs about as much as rebuilding a small one plus the merge, whatever its size. This must ship
**before** any file is merged.

**Saves have the same waste.** Of the 2.4 GB, 1.74 GB is the rows themselves, unpacked: 54 bytes a
row on disk, 348 in memory, because every repeated string is written out in full. The build unpacks
every column, although Arcstream's indexes use 10 of 19. A save does the same to its 500,000 rows,
about 174 MB by the same figures (not measured in a save), and the rows are not counted against
`--memory-limit`. So part 1 covers saves too: load only the columns the indexes use, and count them.

## Swapping the files

1. Pick the files. Write the merged file and its indexes under a new segment id. Nothing sees
   them yet. Loading and queries continue.
2. Commit one Iceberg snapshot that removes the old files and adds the new one.
3. Swap the segments in memory, in one step. Queries already running keep the old files; new
   queries see the new one. No query sees both or neither.

The commit is `RewriteFilesAction` from apache/iceberg-rust PR 3585, which is still open. We take
it unchanged into `vendor/iceberg-rust`, record it in `PATCHES.md`, and drop it when a release has
it. A save that commits during a merge does not conflict: it only adds files. Iceberg retries the
merge's commit on the newer snapshot.

If the process dies before step 2, startup finds an index folder Iceberg does not know and removes
it, as it does today; the unfinished data file is left behind, as it is for a failed save today.
If it dies after step 2, startup loads the new file with its indexes, because the index record is
written before the commit and names the new file.

Only files whose indexes are built and match the table's current settings are merged. Where one is
missing, the background indexer builds it first.

## Startup

Startup rebuilds the table from Iceberg, and today it refuses any history but saves. It must
learn that:

- a snapshot may be a merge, which carries a segment id but no Kafka position;
- old snapshots may be gone. Today a file's identity is the segment id in the snapshot that added
  it, which disappears with the snapshot. Identity will come from the data file's own unique name,
  which Iceberg keeps for as long as the file is live. The segment id in the snapshot remains for
  one purpose: recognising a save that is retried after a crash.
- **the Kafka position must outlive the snapshots.** Each save records its partition's position
  only in its own snapshot. Removing that snapshot would lose the place of a partition that has
  been quiet since. Before removing snapshots, the combined position is written to the table
  property that already exists for this (`flaredb.kafka.offsets`).

## Removing old files

Old files stay for **one day** after a merge. Running queries need minutes (the query timeout);
the rest is for other Iceberg tools reading the table at an older snapshot. Then FlareDB removes
the snapshots older than a day (never the current one), and deletes files no remaining snapshot
uses. iceberg-rust's `expire_snapshots` changes metadata only, so FlareDB deletes the files itself.

Old metadata versions, manifests and manifest lists are deleted as well. Measured: 900 saves of
11 MB of data left 350 MB of old metadata versions.

This also stops the table's metadata growing with every save for ever. The cost is disk: a merge
needs its inputs' space again for a day, and FlareDB tables can no longer be read at a snapshot
older than a day.

If the process dies between removing the snapshots and deleting the files, those files are left
behind, as with Iceberg's own procedure.

## Upsert tables: second part

Upsert tables have the same problem and need more, so they come second, with their own review:

- replaced rows are dropped while merging, and the key store is pointed at the new row numbers;
- a key may be replaced in an old file while the merge runs, and that must be carried over;
- PR 3585 refuses a merge if **any** row of the table was deleted since the merge began. A busy
  upsert table deletes rows at nearly every save, so a merge would often be refused. The last
  step has to hold the table's save lock and account for those deletes itself.

Pinot also has a separate task for this. Until then upsert tables are not merged.

## Order of work

| | Part | Ticket | Done when |
|---|---|---|---|
| 1 | Build indexes in parts, by merging indexes: saves, loads and rebuilds | FLA-284 | The "done when" list of FLA-284 |
| 2 | Vendored commit; startup understands merges and removed snapshots | FLA-285 | A table with merged files and expired snapshots restarts with the same rows and Kafka positions |
| 3 | The merging itself, with `mergeConfig` | FLA-286 | The 247-file test table merges by itself while loading and under queries; results never change; queries still use the indexes; speed matches the table at the top |
| 4 | Removing old snapshots and files | FLA-287 | Disk returns to one copy after a day; a quiet partition keeps its place |
| 5 | Upsert tables | FLA-288 | Designed in detail first |

Parts 1 and 2 touch different code and can run in parallel. Arcstream benefits from part 3 on.

## Cost

Merging 5 million rows took about 40 seconds of one core on a heavily loaded Mac with a partly
optimised build (rows 25 s, star-tree 14 s; inverted index not included). At that rate Arcstream's
backlog of 183 million rows takes under an hour of background work, once, and then about one small
merge a day.

## Considered and not chosen

- **Wait for the upstream release** (the 2026-12-12 decision). Replaced: table growth is now
  a real cost. Jason approved taking the open PR's code on 2027-01-02.
- **Save bigger files.** Slower queries on unsaved rows, and more memory.
- **A bigger index cache only.** Helps (about 600 MB for 370 files), but the need grows with the
  number of files for ever.
- **Let the user run Spark.** An extra system to operate, and our startup refuses the result today.
- **Merge one column at a time** (ClickHouse's vertical merge, for tables of 11 or more columns).
  Lower memory for very wide tables, but it reads inputs many times and is much more code. Taking
  fewer inputs bounds memory too. Revisit if a real table needs it.

## References

Pinot minion merge-rollup and upsert-compact-merge tasks; Druid segment size optimisation and
`DictionaryEncodedColumnMerger`; ClickHouse `MergeTask::prepareProjectionsToMergeAndRebuild`
and merge selection; Iceberg `rewrite_data_files`. Measurement program and data: the
coordinator's `~/arcstream-demo/runs/merge` (`poc.patch`, `mpoc.sh`).
