//! Foundation acceptance: this consumer owns actual immutable byte backing;
//! production query/storage/ingestion instrumentation is deliberately separate.
use rust_olap::memory_budget::{AllocationError, CapacityErrorKind, Group, MemoryBudgets};
use rust_olap::memory_config::{
    ConfigErrorKind, Coverage, DefaultCap, NodeEnvelope, Provenance, Registration,
    RegistrationState, ResolveInput, RuntimeRole, ValueSources, resolve_profile,
};
use std::sync::{Arc, Barrier};

fn input(group: Group, limit: usize) -> ResolveInput {
    ResolveInput {
        envelope: NodeEnvelope {
            explicit: ValueSources::fixed(limit),
            ..NodeEnvelope::default()
        },
        headroom: ValueSources::fixed(0),
        role: RuntimeRole::Writer,
        registrations: [
            Some(Registration {
                group,
                state: RegistrationState::Managed {
                    default: Some(DefaultCap::Fixed(limit)),
                    minimum: 1,
                },
            }),
            None,
            None,
            None,
            None,
            None,
        ],
        overrides: std::array::from_fn(|_| ValueSources::default()),
    }
}
fn single(limit: usize) -> MemoryBudgets {
    MemoryBudgets::new(&resolve_profile(&input(Group::Ingestion, limit)).unwrap())
}
fn used(budgets: &MemoryBudgets, group: Group) -> usize {
    budgets.try_snapshot().unwrap().groups[group.index()].used
}
fn six() -> MemoryBudgets {
    let mut settings = input(Group::Ingestion, 64);
    settings.envelope.explicit = ValueSources::fixed(512);
    settings.headroom = ValueSources::fixed(128);
    settings.registrations = std::array::from_fn(|i| {
        Some(Registration {
            group: Group::ALL[i],
            state: RegistrationState::Managed {
                default: Some(DefaultCap::Fixed(64)),
                minimum: 1,
            },
        })
    });
    MemoryBudgets::new(&resolve_profile(&settings).unwrap())
}
#[test]
fn six_independent_caps_and_growth_failures() {
    let budgets = six();
    for group in Group::ALL {
        let budget = budgets.budget(group).unwrap();
        let reservation = budget.try_reserve(64).unwrap();
        let snapshot = budgets.try_snapshot().unwrap();
        assert_eq!(
            budget.try_reserve(1).unwrap_err().kind,
            CapacityErrorKind::Saturated
        );
        assert_eq!(
            budget.try_reserve(65).unwrap_err().kind,
            CapacityErrorKind::Oversized
        );
        assert_eq!(budgets.try_snapshot().unwrap(), snapshot);
        for sibling in Group::ALL {
            assert_eq!(
                used(&budgets, sibling),
                if sibling == group { 64 } else { 0 }
            );
        }
        drop(reservation);
        let mut reservation = budget.try_reserve(40).unwrap();
        let before_growth = budgets.try_snapshot().unwrap();
        assert_eq!(
            reservation.try_grow(25).unwrap_err().kind,
            CapacityErrorKind::Oversized
        );
        assert_eq!(budgets.try_snapshot().unwrap(), before_growth);
        assert_eq!(
            reservation.try_grow(usize::MAX).unwrap_err().kind,
            CapacityErrorKind::Overflow
        );
        assert_eq!(budgets.try_snapshot().unwrap(), before_growth);
        let other = budget.try_reserve(20).unwrap();
        let before = budgets.try_snapshot().unwrap();
        assert_eq!(
            reservation.try_grow(8).unwrap_err().kind,
            CapacityErrorKind::Saturated
        );
        assert_eq!(reservation.bytes(), 40);
        assert_eq!(budgets.try_snapshot().unwrap(), before);
        drop(other);
        drop(reservation);
    }
}
#[test]
fn checked_overflow_without_allocating() {
    let budgets = single(usize::MAX);
    let budget = budgets.budget(Group::Ingestion).unwrap();
    let mut reservation = budget.try_reserve(usize::MAX).unwrap();
    let before = budgets.try_snapshot().unwrap();
    assert_eq!(
        reservation.try_grow(1).unwrap_err().kind,
        CapacityErrorKind::Overflow
    );
    assert_eq!(
        budget.try_reserve(1).unwrap_err().kind,
        CapacityErrorKind::Overflow
    );
    assert_eq!(budgets.try_snapshot().unwrap(), before);
    drop(reservation);
    assert_eq!(used(&budgets, Group::Ingestion), 0);
}
#[test]
fn split_merge_shrink_transfer_preserve_ownership_on_failure() {
    let budgets = six();
    let source = budgets.budget(Group::Ingestion).unwrap();
    let target = budgets.budget(Group::Cache).unwrap();
    let mut original = source.try_reserve(32).unwrap();
    let mut piece = original.split(12).unwrap();
    assert_eq!(original.bytes(), 20);
    assert_eq!(used(&budgets, Group::Ingestion), 32);
    original.merge(&mut piece).unwrap();
    assert_eq!(piece.bytes(), 0);
    original.try_grow(8).unwrap();
    original.shrink(8).unwrap();
    assert_eq!(
        original.split(33).unwrap_err().kind,
        CapacityErrorKind::Misuse
    );
    assert_eq!(
        original.shrink(33).unwrap_err().kind,
        CapacityErrorKind::Misuse
    );
    let mut foreign = single(64)
        .budget(Group::Ingestion)
        .unwrap()
        .try_reserve(1)
        .unwrap();
    assert_eq!(
        original.merge(&mut foreign).unwrap_err().kind,
        CapacityErrorKind::Misuse
    );
    assert_eq!(
        original
            .transfer(&single(64).budget(Group::Ingestion).unwrap())
            .unwrap_err()
            .kind,
        CapacityErrorKind::Misuse
    );
    let mut other_group = target.try_reserve(40).unwrap();
    assert_eq!(
        original.merge(&mut other_group).unwrap_err().kind,
        CapacityErrorKind::Misuse
    );
    let before = budgets.try_snapshot().unwrap();
    assert_eq!(
        original.transfer(&target).unwrap_err().kind,
        CapacityErrorKind::Saturated
    );
    assert_eq!(budgets.try_snapshot().unwrap(), before);
    other_group.shrink(40).unwrap();
    original.try_grow(16).unwrap();
    original.transfer(&target).unwrap();
    original.transfer(&target).unwrap();
    assert_eq!(original.group(), Group::Cache);
    let snapshot = budgets.try_snapshot().unwrap();
    assert_eq!(snapshot.groups[Group::Ingestion.index()].used, 0);
    assert_eq!(snapshot.groups[Group::Ingestion.index()].peak, 48);
    assert_eq!(snapshot.groups[Group::Cache.index()].used, 48);
    assert_eq!(snapshot.groups[Group::Cache.index()].peak, 48);
    drop(original);
    drop(piece);
    assert_eq!(used(&budgets, Group::Cache), 0);
}
#[test]
fn barriers_bound_concurrent_grants() {
    let budgets = Arc::new(single(64));
    let start = Arc::new(Barrier::new(9));
    let held = Arc::new(Barrier::new(9));
    let release = Arc::new(Barrier::new(9));
    let threads: Vec<_> = (0..8)
        .map(|_| {
            let budgets = Arc::clone(&budgets);
            let start = Arc::clone(&start);
            let held = Arc::clone(&held);
            let release = Arc::clone(&release);
            std::thread::spawn(move || {
                start.wait();
                let grant = budgets.budget(Group::Ingestion).unwrap().try_reserve(16);
                held.wait();
                release.wait();
                match grant {
                    Ok(reservation) => {
                        drop(reservation);
                        true
                    }
                    Err(error) => {
                        assert!(matches!(
                            error.kind,
                            CapacityErrorKind::Contended | CapacityErrorKind::Saturated
                        ));
                        false
                    }
                }
            })
        })
        .collect();
    start.wait();
    held.wait();
    let snapshot = budgets.try_snapshot().unwrap();
    assert!(snapshot.groups[0].used <= 64);
    assert_eq!(snapshot.groups[0].used % 16, 0);
    release.wait();
    let grants = threads
        .into_iter()
        .map(|t| usize::from(t.join().unwrap()))
        .sum::<usize>();
    assert!(grants <= 4);
    assert_eq!(snapshot.groups[0].used, grants * 16);
    assert_eq!(used(&budgets, Group::Ingestion), 0);
}
#[test]
fn snapshots_never_observe_partial_transfer() {
    let budgets = Arc::new(six());
    let mut reservation = budgets
        .budget(Group::Ingestion)
        .unwrap()
        .try_reserve(32)
        .unwrap();
    let start = Arc::new(Barrier::new(2));
    let worker_budgets = Arc::clone(&budgets);
    let worker_start = Arc::clone(&start);
    let worker = std::thread::spawn(move || {
        worker_start.wait();
        for i in 0..1000 {
            let group = if i % 2 == 0 {
                Group::Cache
            } else {
                Group::Ingestion
            };
            match reservation.transfer(&worker_budgets.budget(group).unwrap()) {
                Ok(()) => {}
                Err(error) => assert_eq!(error.kind, CapacityErrorKind::Contended),
            }
        }
        reservation
    });
    start.wait();
    for _ in 0..1000 {
        match budgets.try_snapshot() {
            Ok(snapshot) => assert_eq!(snapshot.groups.iter().map(|g| g.used).sum::<usize>(), 32),
            Err(error) => assert_eq!(error.kind, CapacityErrorKind::Contended),
        }
    }
    let reservation = worker.join().unwrap();
    assert_eq!(
        budgets
            .try_snapshot()
            .unwrap()
            .groups
            .iter()
            .map(|g| g.used)
            .sum::<usize>(),
        32
    );
    drop(reservation);
}
#[test]
fn real_backing_views_charge_full_original_allocation() {
    let budgets = single(64);
    let budget = budgets.budget(Group::Ingestion).unwrap();
    let owner = budget.try_allocate(32).unwrap();
    let bytes = owner.bytes_view();
    let slice = bytes.slice(4..8);
    let arrow = owner.arrow_view().slice_with_length(8, 4);
    assert_eq!(arrow.as_slice(), &[0; 4]);
    drop(owner);
    drop(bytes);
    assert_eq!(used(&budgets, Group::Ingestion), 32);
    let second = budget.try_allocate(32).unwrap();
    assert_eq!(used(&budgets, Group::Ingestion), 64);
    drop(slice);
    assert_eq!(used(&budgets, Group::Ingestion), 64);
    drop(arrow);
    assert_eq!(used(&budgets, Group::Ingestion), 32);
    drop(second);
    assert_eq!(used(&budgets, Group::Ingestion), 0);
    assert!(
        matches!(budget.try_allocate(65),Err(AllocationError::Capacity(error)) if error.kind==CapacityErrorKind::Oversized)
    );
    assert_eq!(used(&budgets, Group::Ingestion), 0);
}
#[test]
fn replacement_requires_old_plus_new_live_credit() {
    for limit in [79, 80] {
        let budgets = single(limit);
        let budget = budgets.budget(Group::Ingestion).unwrap();
        let old = budget.try_allocate(32).unwrap();
        let old_slice = old.bytes_view().slice(0..1);
        let replacement = budget.try_allocate(48);
        if limit == 79 {
            assert!(
                matches!(replacement,Err(AllocationError::Capacity(error)) if error.kind==CapacityErrorKind::Saturated)
            );
            assert_eq!(used(&budgets, Group::Ingestion), 32);
        } else {
            let replacement = replacement.unwrap();
            assert_eq!(used(&budgets, Group::Ingestion), 80);
            drop(old);
            assert_eq!(used(&budgets, Group::Ingestion), 80);
            drop(old_slice);
            assert_eq!(used(&budgets, Group::Ingestion), 48);
            drop(replacement);
            assert_eq!(used(&budgets, Group::Ingestion), 0);
        }
    }
}
#[tokio::test]
async fn task_abort_refunds_only_after_last_view_and_termination() {
    let budgets = single(64);
    let owner = budgets
        .budget(Group::Ingestion)
        .unwrap()
        .try_allocate(32)
        .unwrap();
    let view = owner.bytes_view();
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        let _owner = owner;
        ready_tx.send(()).unwrap();
        std::future::pending::<()>().await;
    });
    ready_rx.await.unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(used(&budgets, Group::Ingestion), 32);
    drop(view);
    assert_eq!(used(&budgets, Group::Ingestion), 0);
}
#[test]
fn each_first_consumer_works_without_sibling_defaults() {
    for group in [Group::Ingestion, Group::Cache, Group::Query, Group::Storage] {
        let profile = resolve_profile(&input(group, 64)).unwrap();
        assert_eq!(profile.unmanaged().count(), 5);
        let budgets = MemoryBudgets::new(&profile);
        let backing = budgets.budget(group).unwrap().try_allocate(32).unwrap();
        assert_eq!(used(&budgets, group), 32);
        for sibling in Group::ALL {
            if sibling != group {
                assert!(budgets.budget(sibling).is_none());
                assert_eq!(
                    budgets.try_snapshot().unwrap().groups[sibling.index()].coverage,
                    Coverage::Unmanaged
                );
            }
        }
        drop(backing);
        assert_eq!(used(&budgets, group), 0);
    }
}
#[test]
fn resolver_precedence_minima_coverage_and_overflow() {
    let mut settings = input(Group::Ingestion, 64);
    settings.envelope.explicit = ValueSources::fixed(512);
    settings.overrides[0].environment = Some("48".to_owned());
    settings.overrides[0].cli = Some("32".to_owned());
    let profile = resolve_profile(&settings).unwrap();
    assert_eq!(profile.groups()[0].cap.as_ref().unwrap().bytes, 32);
    assert_eq!(
        profile.groups()[0].cap.as_ref().unwrap().source,
        Provenance::Cli
    );
    settings.overrides[0].cli = None;
    assert_eq!(
        resolve_profile(&settings).unwrap().groups()[0]
            .cap
            .as_ref()
            .unwrap()
            .bytes,
        48
    );
    settings.overrides[0].cli = Some("bad".to_owned());
    assert!(matches!(
        resolve_profile(&settings).unwrap_err().kind,
        ConfigErrorKind::InvalidSize(_)
    ));
    settings.overrides[0] = ValueSources::default();
    settings.overrides[Group::Query.index()].cli = Some("1".to_owned());
    assert_eq!(
        resolve_profile(&settings).unwrap_err().kind,
        ConfigErrorKind::UnsupportedOverride(Group::Query)
    );
    settings.overrides[Group::Query.index()] = ValueSources::default();
    settings.overrides[0].cli = Some("0".to_owned());
    assert_eq!(
        resolve_profile(&settings).unwrap_err().kind,
        ConfigErrorKind::BelowMinimum(Group::Ingestion)
    );
    settings.overrides[0] = ValueSources::default();
    settings.registrations[1] = settings.registrations[0];
    assert_eq!(
        resolve_profile(&settings).unwrap_err().kind,
        ConfigErrorKind::DuplicateRegistration(Group::Ingestion)
    );
    settings.registrations[1] = Some(Registration {
        group: Group::Cache,
        state: RegistrationState::Managed {
            default: Some(DefaultCap::Fixed(100)),
            minimum: 50,
        },
    });
    settings.overrides[0].cli = Some("1".to_owned());
    assert_eq!(
        resolve_profile(&settings).unwrap().groups()[Group::Cache.index()]
            .cap
            .as_ref()
            .unwrap()
            .bytes,
        100
    );
    settings.overrides[Group::Cache.index()].environment = Some("49".to_owned());
    assert_eq!(
        resolve_profile(&settings).unwrap_err().kind,
        ConfigErrorKind::BelowMinimum(Group::Cache)
    );
    let mut settings = input(Group::Ingestion, usize::MAX);
    settings.headroom = ValueSources::fixed(1);
    assert_eq!(
        resolve_profile(&settings).unwrap_err().kind,
        ConfigErrorKind::ArithmeticOverflow
    );
    settings.registrations[0] = Some(Registration {
        group: Group::Ingestion,
        state: RegistrationState::Managed {
            default: None,
            minimum: 1,
        },
    });
    assert_eq!(
        resolve_profile(&settings).unwrap_err().kind,
        ConfigErrorKind::MissingDefault(Group::Ingestion)
    );
}
#[test]
fn disabled_replica_and_unknown_envelope() {
    let mut settings = input(Group::Ingestion, 64);
    settings.role = RuntimeRole::Replica;
    settings.registrations[0] = Some(Registration {
        group: Group::Ingestion,
        state: RegistrationState::Disabled,
    });
    let budgets = MemoryBudgets::new(&resolve_profile(&settings).unwrap());
    let budget = budgets.budget(Group::Ingestion).unwrap();
    assert!(budget.try_reserve(0).is_ok());
    assert_eq!(
        budget.try_reserve(1).unwrap_err().kind,
        CapacityErrorKind::Disabled
    );
    settings.overrides[0].cli = Some("1".to_owned());
    assert_eq!(
        resolve_profile(&settings).unwrap_err().kind,
        ConfigErrorKind::UnsupportedOverride(Group::Ingestion)
    );
    settings.overrides[0] = ValueSources::default();
    settings.envelope = NodeEnvelope::default();
    assert_eq!(
        resolve_profile(&settings).unwrap_err().kind,
        ConfigErrorKind::MissingEnvelope
    );
    settings.envelope.explicit = ValueSources::fixed(1024);
    settings.envelope.cgroup_bytes = Some(512);
    settings.envelope.host_bytes = Some(256);
    assert_eq!(resolve_profile(&settings).unwrap().envelope(), 256);
    settings.envelope.explicit = ValueSources::fixed(128);
    assert_eq!(resolve_profile(&settings).unwrap().envelope(), 128);
    settings.headroom = ValueSources::default();
    assert_eq!(
        resolve_profile(&settings).unwrap_err().kind,
        ConfigErrorKind::MissingHeadroom
    );
}
