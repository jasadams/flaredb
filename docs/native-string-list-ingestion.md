# Native string-list ingestion and HTTP results (FLA-178)

The managed native ingestion path now supports one-level `List<Utf8>` columns.
A table field can use `"type": "List(item:Utf8:true)"`; the outer field's
`nullable` flag independently controls NULL lists. Empty lists, NULL lists,
NULL children and escaped/Unicode strings remain distinct. Nested, numeric and
other child types are outside this delivery's declared support.

Managed retained storage uses five admitted buffers: parent offsets and validity,
child string offsets and validity, and UTF-8 payload. Parent chunks retain the
existing fixed 4,096-row boundary. Checked child capacity growth reserves old and
new backing concurrently before publication. Preparation completes all columns
before an allocation-free append; refusal does not advance rows/source offsets.
The boxed list descriptor is admitted before allocation. Primitive scalar storage
remains inline; no growing unmanaged Arrow list builder is used for managed data.

Snapshots/captures preserve recursive child-buffer ownership and account the
actual list layout. Retained child aliases keep backing credit until their final
drop. Capture allocation/build failure preserves retry credit and values. Native
Parquet flush/reload uses the existing persistence path, without a new protocol.

HTTP results encode supported string lists as actual JSON arrays with native
nulls and escaped strings. They do not cast arrays to Arrow display text or ask
clients to parse that display text. Existing scalar result handling is unchanged.
Storage owns buffers/visibility/snapshots; HTTP owns JSON encoding. DataFusion
local execution and distributed coordination boundaries are unchanged.

Published95b58cb failures are retained at
`/home/jason/qa-evidence/arc18-flaredb-native-list-20261023/`: native table startup
rejects List and independent SQL ARRAY HTTP results return display text. Exact
new-code commands/results are under
`/home/jason/qa-evidence/fla178-native-lists-20261023/`. Locked checks, strict
production Clippy, four storage cases and the actual binary HTTP test pass.
The first full suite exposed a byte-unchanged retirement test synchronization
race, fixed separately as FLA-180 without changing collector semantics. Combined
FLA-177/178/179/180 full tests, real Kafka/process-loss recovery and image CI are
still required; source review or a schema render does not establish those passes.
No throughput, RSS cap, arbitrary-list support or production cutover is claimed.
