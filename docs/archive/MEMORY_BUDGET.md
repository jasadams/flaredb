# Shared memory-budget foundation

`memory_config` resolves an immutable startup profile; `memory_budget` accounts
for preadmitted backing credit. They are a public library foundation, not deployed
writer/replica enforcement. Existing query, ingestion, storage and cache paths
have not been converted. Their owning tickets must prove allocation coverage.

Coordination resolves the effective node envelope and role before constructing
handles. Storage providers and local execution operators can independently adopt
those handles without scheduling, network exchange or eviction in the ledger.
Changing the runtime role requires resolving a new profile. Limits never mutate
and one group never automatically borrows another's allowance.

## First subsystem adoption

A consumer registers only its managed group. It supplies a pure role/envelope
default rule (or a fixed default), supported minimum and overrides. The other five
groups can remain unmanaged without numerical defaults. `Disabled` declares a
runtime path absent and allows only zero-byte reservations. `Unmanaged` is an
unconverted path with no handle or cap guarantee; it does not claim zero memory.
Coverage is a declared capability, not proof that every consumer allocation is
instrumented. There is no all-groups activation flag.

```rust
use rust_olap::memory_config::{
    DefaultCap, Group, NodeEnvelope, Registration, RegistrationState,
    ResolveInput, RuntimeRole, ValueSources, resolve_profile,
};
use rust_olap::memory_budget::MemoryBudgets;

# fn example() -> anyhow::Result<()> {
let input = ResolveInput {
    envelope: NodeEnvelope {
        explicit: ValueSources::fixed(512),
        ..NodeEnvelope::default()
    },
    headroom: ValueSources::fixed(128),
    role: RuntimeRole::Writer,
    registrations: [Some(Registration {
        group: Group::Ingestion,
        state: RegistrationState::Managed {
            default: Some(DefaultCap::Fixed(64)), minimum: 32,
        },
    }), None, None, None, None, None],
    overrides: std::array::from_fn(|_| ValueSources::default()),
};
let profile = resolve_profile(&input)?;
let budgets = MemoryBudgets::new(&profile);
let ingestion = budgets.budget(Group::Ingestion).ok_or_else(|| anyhow::anyhow!("not registered"))?;
let backing = ingestion.try_allocate(32)?; // admission precedes allocation
let bytes = backing.bytes_view();
let arrow = backing.arrow_view();
drop(backing); // credit stays with bytes/arrow backing views
assert_eq!(budgets.try_snapshot()?.groups[0].used, 32);
drop(bytes);
drop(arrow);
assert_eq!(budgets.try_snapshot()?.groups[0].used, 0);
# Ok(())
# }
```

The fixture's small sizes and zero headroom in some tests are deterministic library
examples. Production adopters must document finite headroom for runtime stacks,
allocator metadata, ledger metadata, per-allocation owner/control blocks and other
untracked overhead. Consumers must bound simultaneously live allocation counts:
payload credit alone cannot bound total process memory.

## Settings and discovery

Common external names for adopting deliveries are:

| Setting | CLI | Environment |
| --- | --- | --- |
| Envelope | `--memory-envelope` | `FLAREDB_MEMORY_ENVELOPE` |
| Headroom | `--memory-headroom` | `FLAREDB_MEMORY_HEADROOM` |
| Ingestion | `--memory-ingestion` | `FLAREDB_MEMORY_INGESTION` |
| Sealing | `--memory-sealing` | `FLAREDB_MEMORY_SEALING` |
| Storage | `--memory-storage` | `FLAREDB_MEMORY_STORAGE` |
| Cache | `--memory-cache` | `FLAREDB_MEMORY_CACHE` |
| Query | `--memory-query` | `FLAREDB_MEMORY_QUERY` |
| Background | `--memory-background` | `FLAREDB_MEMORY_BACKGROUND` |

These names are an integration contract, not additional flags exposed by this
ticket. Legacy `--memory-limit` is not an alias in the new resolver. Its existing
CLI size parser directly calls the shared checked parser; existing pool-sizing
semantics are unchanged.

Supply `ValueSources` explicitly rather than reading process environment inside
tests. Selection is CLI, then environment, then registered default. A malformed
winning value fails; an unused lower-priority value is not parsed. Each managed
default is computed once before applying its override. Sibling defaults never
rescale. Defaults belong in registrations, not the group's override source.
Overrides of disabled or unmanaged groups fail. Missing managed defaults,
nonpositive/below-minimum caps, checked sum overflow and caps plus headroom over
the envelope all fail. No headroom percentage or subsystem defaults are invented.
`ResolvedProfile::terms` records values and provenance, and `unmanaged` enumerates
uncovered paths. Every resolver error retains all terms resolved before its failure;
a malformed winning input also exposes its raw value, setting and provenance in
`ConfigError::attempted`. Remaining envelope is not a guarantee that unmanaged work fits.

The checked size grammar accepts trimmed nonnegative ASCII integer bytes or a
decimal with case-insensitive binary K/M/G/T: `512M`, `1.5G`, `.5G`. Fractions
truncate to whole bytes. Decimal fractions need a suffix and digits after the dot;
signs, exponents, extra dots and other suffixes fail. Excessive length, checked
arithmetic overflow and conversion beyond `usize` fail. Zero is parsed, then
validated for the individual setting.

`detector::detect_system` discovers ceilings; `detect_linux` accepts an injectable
`ObservationFs`. Reads have explicit byte, entry and hierarchy-depth bounds. Linux
uses actual `/proc/self/cgroup` membership and `/proc/self/mountinfo` mounts,
including escaped paths, v1 memory controller and hybrid setups. It walks the
accessible ancestry and selects the lowest finite limit. The v1 unlimited sentinel
and v2 `max` are reported. Controller absence is distinct from unlimited,
unreadable, malformed or oversized observations. Missing relevant non-root files
fail. Bounded `cgroup.controllers` and parent `cgroup.subtree_control` observations
distinguish genuine nested controller absence from missing relevant files. A
missing control file at the mount root is absence. Membership must lie within the
mount root; a `/` membership does not authorize a non-root bind mount. Non-Linux reports
unsupported/unknown. The caller copies `Detection::host_bytes` and
`cgroup_bytes` into `NodeEnvelope` and retains `observations` for its startup
report; discovery errors must propagate, never become unlimited capacity.

The effective envelope is the minimum of finite cgroup, host and explicit values.
An explicit value cannot raise a known hard ceiling. If every source is unknown,
a finite explicit envelope is required. Hierarchy-scope observations conservatively flag unknown hidden
ancestors for every accessible mount, including a visible `/` root: proc paths
alone do not establish initial cgroup-namespace identity. Those limits are unknown,
not claimed fully discovered. Shared ancestor ceilings are not guaranteed exclusive FlareDB capacity.
This foundation does not inspect RSS, OS OOM events or enforce OS residency.

## Ownership and immediate admission

`Budget::try_reserve` grants credit before the consumer allocates. Reservations
are non-cloneable, Send, and refund through Drop. Zero is a no-op. Checked growth
admits the increment before materializing backing. Shrink releases unused credit;
split and same-ledger/group merge preserve total usage. Misuse errors leave both
owners intact. Exclusive transfer tests destination capacity first and is atomic
relative to snapshots; failure retains source ownership. Shared backing views
cannot transfer, shrink, split or detach their reservation. Obtain exclusive
non-aliased ownership before any fresh handoff, or keep the original owner.

All six groups share one bounded array of atomic counters and a `try_lock`
admission gate. Admissions, transfers and snapshots take that gate; they never
block, spin, enqueue or await it. Capacity errors distinguish overflow, individual
oversize, temporary aggregate saturation, transient contention, disabled access,
misuse and poisoned internal state. Failed operations change neither usage nor
peak. Drops/shrinks use atomic subtraction without the gate and never allocate,
park an async worker or spawn refund tasks. The gate is never held across payload
allocation/destruction, callbacks, I/O or awaits. Contention does not establish
memory exhaustion. Consumers own cancellable retry/defer policy; do not wait
while holding publication locks or credit needed by the work that frees capacity.

`try_snapshot` reports cap, admitted credit, historical peak and coverage for all
six groups. It excludes concurrent admissions/transfers, so it cannot expose a
partially applied handoff. Concurrent releases may lower counters while reads
proceed: snapshots are not globally linearizable with every Drop. Use them for
reporting, never admission. Usage is admitted backing credit, including unused
preallocation, not observed physical RAM or measured RSS.

`Reservation::into_backing` uses `Vec::try_reserve_exact`, initializes bytes and
finalizes an exactly sized boxed slice, wrapped with `Bytes::from_owner` and Arrow
`Buffer::from(Bytes)`. Data drops before its embedded reservation. Every immutable
clone and slice retains full original charge regardless of logical length. Two
allocations have separate owners even with identical content or reused addresses;
there is no pointer registry. Allocation failure refunds credit with distinct
`AllocationFailed`. The standard allocator can still abort the process on some
failures, including control-block allocation or boxed-slice finalization; this
safe adapter does not claim to catch allocator aborts. Allocator rounding and
metadata are headroom, not measured payload bytes.

The immutable views account only for original backing. Converting to mutable
bytes, copying, Arrow materialization or any API creating new backing requires its
own admission. There is no public constructor retroactively claiming existing
buffers. The generic ledger cannot prevent deliberate untracked allocation;
consumer tests prove coverage. Nested/null Arrow decoding and production
operator/storage adapters belong to those consumers.

For replacement, admit old-plus-new simultaneously before constructing the new
backing. At cap 80, old 32 and new 48 can coexist. At cap 79, replacement fails
before allocating. Publishing the replacement does not release the old charge
while an old slice lives. `tests/memory_budget_e2e.rs` proves these ownership rules,
including waiting for an aborted task to terminate before checking refunds.

## Fixed mutable backing

`Reservation::into_mutable_backing` and `Budget::try_allocate_mutable` expose
exclusive fixed-length byte slices backed by aligned `u64` storage. The common
`mutable_backing_capacity` helper reports checked rounded capacity for complete
input feasibility. Mutable allocations admit any required padding before
allocation; their logical length is the requested length, while the ledger
charges the full backing rounded to eight bytes. Failed padding admission or
allocation releases unpublished reservations. `freeze` moves the same aligned
backing and credit into `OwnedBytes` without copying or new admission. Immutable
`into_backing` retains its existing exact-byte contract. Arrow/Bytes child views
pin the full original owner. Safe `bytemuck` slice casts provide byte access;
there is no unsafe allocation bridge.

The ingestion adopter resolves writer allowance to 25% of the effective envelope
with a 64 MiB minimum, disables ingestion on replicas, and defaults headroom to
max(64 MiB, 10% of the envelope). Exact runtime baseline/completion/schema
feasibility is a separate startup check; this policy alone does not promise a
record fits. Native receive/decompression, transient decoder/transform work,
storage PK/validity, query computation, cache, sealing and background work remain
explicitly unmanaged by this allowance.

`try_into_mutable_backing` returns the reservation alongside an allocation error,
so an unpublished capture can restore its completion credit after partial
preallocation failure. `OwnedMutableBytes::into_reservation` destroys exclusive
unpublished backing before returning its credit. These utilities cannot operate
on frozen/aliased backing. Existing `into_mutable_backing` retains refund-on-error
semantics; retaining credit is an explicit caller choice.

## Owner component telemetry

Common admission assigns every reservation a fixed typed `AllocationClass`:
unclassified, mutable input, retained decoded input, capture reservation, frozen
input, snapshot cache, retired input, or runtime overhead. `Budget::with_class`
selects a default for one handle without creating another limit or ledger.
Growth, split, exclusive merge, transfer and failure recovery preserve class
credit. Explicit reclassification moves existing credit between components,
never increases allowance or creates a second charge. Unused capacity counts.

An immutable owner's `AllocationTag` identifies that allocation without consulting
payload addresses. Its handles retain metadata, not backing or credit. Consumers
can mark a logically retired source while Arrow/Bytes child views still own its
backing. Final backing destruction atomically retires the tag and releases its
single charge; a later metadata-handle reclassification is inert. Distinct copied
cache or frozen input has a separate owner and charge. A shared source/cache alias
keeps its source class until that whole source backing retires.

`Budget::try_component_snapshot` samples component counters under the existing
admission gate and reports their sum as group usage, so one diagnostics sample
reconciles without counting aliases twice. Admission and transfer cannot
interleave. Infallible metadata-only `set_class`/`retire` transitions bracket their
atomic updates with common active/epoch counters; an overlapping component
snapshot returns immediate contention rather than exposing a partly moved charge.
Concurrent allocation-free refunds may lower individual values while sampled, as
with existing snapshots. This is reporting, never an admission input. Group
limits/peak remain common ledger values. Guarded `reclassify` also supports explicit
contention reporting; publication/destruction paths use infallible `set_class` or
`retire`, which cannot fail after checkpoint durability. Drop and retirement do
not lock, allocate, park or enqueue. Per-owner tag/control-block metadata is finite
owner overhead in headroom. Native, decoder-internal and neighboring subsystem
allocations receive no invented credit.
