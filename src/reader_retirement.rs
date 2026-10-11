//! Durable storage-owned protection for immutable retired roots.
//!
//! Callers serialize observations and deletion with catalog commits. An
//! observation must come from the authoritative current pointer, independently
//! of this journal and of the historical snapshots list.
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};

use crate::read_lifetime::ReaderPolicy;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum RetirementState {
    Prepared,
    Waiting,
    Eligible,
    Deleting,
    Done,
}

/// An immutable root descriptor, recorded before publication removes its root.
///
/// `objects` is a bounded page, not a warehouse inventory. Metadata roots can
/// be enumerated incrementally by the maintenance owner into additional pages.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RetirementRoot {
    pub root_id: String,
    pub table_uuid: String,
    pub authority: String,
    pub identity: String,
    pub policy_id: String,
    pub objects: Vec<String>,
    pub state: RetirementState,
    pub next_object: usize,
    pub retained_bytes: u64,
}

/// A fresh authoritative observation made under the writer maintenance lock.
///
/// Retained refs veto deletion independently; they do not reset a noncurrent
/// root's hold. An unknown policy or uncertain observation always fails closed.
#[derive(Clone, Debug)]
pub struct AuthorityObservation {
    pub table_uuid: String,
    pub authority: String,
    pub policy: Option<ReaderPolicy>,
    pub current: bool,
    pub retained_reference: bool,
    pub active_staging: bool,
}

/// Journal pages live on disk. Maintenance retains at most one bounded page;
/// hold evidence is bound to this opening's incarnation and monotonic origin.
#[derive(Debug)]
pub struct RetirementCatalog {
    directory: PathBuf,
    policy: ReaderPolicy,
    enabled: bool,
    incarnation: String,
    origin: Instant,
}
#[derive(Serialize, Deserialize)]
struct JournalRecord {
    #[serde(flatten)]
    root: RetirementRoot,
    #[serde(default)]
    incarnation: String,
    #[serde(default)]
    hold_ns: Option<u64>,
    #[serde(default)]
    dependencies: Vec<String>,
    #[serde(default)]
    enumeration_open: bool,
    #[serde(default)]
    enumeration_scope: Option<String>,
}
#[derive(Debug, Default)]
pub struct RetirementPageCursor {
    entries: Option<fs::ReadDir>,
}
impl RetirementPageCursor {
    pub const fn is_cycle_complete(&self) -> bool {
        self.entries.is_none()
    }
}
impl RetirementCatalog {
    pub fn open(data_dir: &Path, policy: ReaderPolicy, enabled: bool) -> Result<Self> {
        policy.validate()?;
        let directory = data_dir.join("reader-retirement");
        fs::create_dir_all(&directory).context("create retirement journal")?;
        File::open(data_dir)?.sync_all()?;
        #[cfg(test)]
        let origin = Instant::now()
            .checked_sub(Duration::from_hours(24))
            .context("test monotonic origin unavailable")?;
        #[cfg(not(test))]
        let origin = Instant::now();
        Ok(Self {
            directory,
            policy,
            enabled,
            incarnation: uuid::Uuid::new_v4().to_string(),
            origin,
        })
    }
    fn load(&self, id: &str) -> Result<Option<JournalRecord>> {
        ensure!(
            !id.is_empty()
                && id
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_'),
            "invalid retirement root id"
        );
        let file = match File::open(self.directory.join(format!("{id}.json"))) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let mut record: JournalRecord = serde_json::from_reader(file)?;
        validate_root(&record.root)?;
        if record.incarnation != self.incarnation && record.root.state != RetirementState::Done {
            record.root.state = RetirementState::Prepared;
            record.hold_ns = None;
        }
        record.incarnation.clone_from(&self.incarnation);
        Ok(Some(record))
    }
    /// No root or object inventory is retained between maintenance calls.
    pub const fn resident_descriptor_count(&self) -> usize {
        0
    }
    pub fn get(&self, id: &str) -> Result<Option<RetirementRoot>> {
        Ok(self.load(id)?.map(|record| record.root))
    }
    /// Streaming diagnostics; callers must propagate journal corruption errors.
    pub fn roots(&self) -> impl Iterator<Item = Result<RetirementRoot>> + '_ {
        let (mut entries, mut initial_error) = match fs::read_dir(&self.directory) {
            Ok(entries) => (Some(entries), None),
            Err(error) => (None, Some(error)),
        };
        std::iter::from_fn(move || {
            if let Some(error) = initial_error.take() {
                return Some(Err(error.into()));
            }
            loop {
                let entry = match entries.as_mut()?.next()? {
                    Ok(entry) => entry,
                    Err(error) => return Some(Err(error.into())),
                };
                let path = entry.path();
                if path.extension().is_none_or(|extension| extension != "json") {
                    continue;
                }
                let Some(id) = path.file_stem().and_then(|id| id.to_str()) else {
                    return Some(Err(anyhow::anyhow!("invalid journal filename")));
                };
                return Some(
                    self.get(id)
                        .and_then(|root| root.context("journal root vanished")),
                );
            }
        })
    }
    /// Bound both examined directory entries and resident descriptors. The
    /// cursor resumes after Done pages and wraps only on the following pass.
    pub fn root_page(
        &self,
        cursor: &mut RetirementPageCursor,
        budget: usize,
    ) -> Result<Vec<RetirementRoot>> {
        if cursor.entries.is_none() {
            cursor.entries = Some(fs::read_dir(&self.directory)?);
        }
        let mut page = Vec::with_capacity(budget.min(64));
        for _ in 0..budget.min(64) {
            let Some(entry) = cursor.entries.as_mut().and_then(Iterator::next) else {
                cursor.entries = None;
                break;
            };
            let path = entry?.path();
            if path.extension().is_none_or(|extension| extension != "json") {
                continue;
            }
            let id = path
                .file_stem()
                .and_then(|id| id.to_str())
                .context("invalid journal filename")?;
            if let Some(record) = self.load(id)? {
                if record.root.state == RetirementState::Done {
                    self.remove_dependencies(&record)?;
                } else {
                    page.push(record.root);
                }
            }
        }
        Ok(page)
    }
    /// Must succeed durably before removing the catalog's last root descriptor.
    pub fn prepare(&mut self, root: RetirementRoot) -> Result<()> {
        self.prepare_with_dependencies(root, Vec::new(), false)
    }
    pub fn prepare_with_dependencies(
        &mut self,
        mut root: RetirementRoot,
        dependencies: Vec<String>,
        enumeration_open: bool,
    ) -> Result<()> {
        validate_root(&root)?;
        ensure!(
            root.policy_id == self.policy.policy_id,
            "retirement policy mismatch"
        );
        ensure!(
            dependencies.len() <= 8,
            "retirement dependency page too large"
        );
        if let Some(previous) = self.load(&root.root_id)? {
            ensure!(
                previous.root.table_uuid == root.table_uuid
                    && previous.root.authority == root.authority
                    && previous.root.identity == root.identity
                    && previous.root.objects == root.objects,
                "immutable retirement root reused"
            );
            return Ok(());
        }
        // Durable reverse pins precede the child descriptor. An interrupted
        // prepare leaves conservative evidence, never an unprotected source.
        for dependency in &dependencies {
            let directory = self.dependency_directory(dependency);
            fs::create_dir_all(&directory)?;
            File::open(self.directory.join("dependencies"))?.sync_all()?;
            File::open(&self.directory)?.sync_all()?;
            File::create(directory.join(&root.root_id))?.sync_all()?;
            File::open(&directory)?.sync_all()?;
        }
        root.state = RetirementState::Prepared;
        root.next_object = 0;
        self.persist_record(&JournalRecord {
            root,
            incarnation: self.incarnation.clone(),
            hold_ns: None,
            dependencies,
            enumeration_open,
            enumeration_scope: None,
        })
    }
    fn bind_enumeration_scope(&self, id: &str, scope: &Path) -> Result<()> {
        ensure!(
            scope.parent() == Some(self.directory.as_path())
                && scope.extension().is_some_and(|ext| ext == "scope"),
            "invalid immutable enumeration scope"
        );
        let mut record = self.load(id)?.context("unknown scoped root")?;
        record.enumeration_scope = Some(scope.to_string_lossy().into_owned());
        self.persist_record(&record)
    }
    fn scope_pending(record: &JournalRecord) -> Result<bool> {
        let Some(path) = &record.enumeration_scope else {
            return Ok(false);
        };
        let scope: serde_json::Value = serde_json::from_reader(File::open(path)?)?;
        Ok(scope.get("complete").and_then(serde_json::Value::as_bool) != Some(true))
    }
    pub fn finish_enumeration(&mut self, id: &str) -> Result<()> {
        let mut record = self.load(id)?.context("unknown enumeration root")?;
        record.enumeration_open = false;
        self.persist_record(&record)
    }
    /// Streaming counters do not retain a descriptor inventory.
    pub fn retained_and_eligible_bytes(&self) -> Result<(u64, u64)> {
        self.roots()
            .try_fold((0_u64, 0_u64), |(retained, eligible), root| {
                let root = root?;
                Ok(match root.state {
                    RetirementState::Done => (retained, eligible),
                    RetirementState::Eligible | RetirementState::Deleting => {
                        (retained, eligible.saturating_add(root.retained_bytes))
                    }
                    _ => (retained.saturating_add(root.retained_bytes), eligible),
                })
            })
    }
    fn dependency_directory(&self, object: &str) -> PathBuf {
        use sha2::{Digest as _, Sha256};
        self.directory
            .join("dependencies")
            .join(format!("{:x}", Sha256::digest(object.as_bytes())))
    }
    fn has_dependents(&self, objects: &[String]) -> Result<bool> {
        for object in objects {
            let directory = self.dependency_directory(object);
            match fs::read_dir(directory) {
                Ok(mut entries) => {
                    if let Some(entry) = entries.next() {
                        entry?;
                        return Ok(true);
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(false)
    }
    fn remove_dependencies(&self, record: &JournalRecord) -> Result<()> {
        for dependency in &record.dependencies {
            let directory = self.dependency_directory(dependency);
            match fs::remove_file(directory.join(&record.root.root_id)) {
                Ok(()) => File::open(&directory)?.sync_all()?,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }
    pub fn observe(&self, root_id: &str, observation: &AuthorityObservation) -> Result<bool> {
        self.observe_at(root_id, observation, Instant::now())
    }

    fn expiration_ready(&self, id: &str, observation: &AuthorityObservation) -> Result<bool> {
        self.observe(id, observation)?;
        let record = self.load(id)?.context("unknown snapshot retirement root")?;
        let Some(start) = record.hold_ns else {
            return Ok(false);
        };
        let now = u64::try_from(
            Instant::now()
                .checked_duration_since(self.origin)
                .context("monotonic origin invalid")?
                .as_nanos(),
        )?;
        Ok(record.root.state != RetirementState::Done
            && now.checked_sub(start).is_some_and(|elapsed| {
                Duration::from_nanos(elapsed)
                    >= Duration::from_millis(self.policy.retirement_hold_ms)
            }))
    }
    fn observe_at(
        &self,
        root_id: &str,
        observation: &AuthorityObservation,
        now: Instant,
    ) -> Result<bool> {
        let mut record = self.load(root_id)?.context("unknown retirement root")?;
        let mut root = record.root.clone();
        ensure!(
            !(observation.current && root.next_object > 0),
            "cannot restore a partially deleted retirement root"
        );
        if root.state == RetirementState::Done {
            ensure!(
                !observation.current,
                "cannot restore a deleted retirement root"
            );
            return Ok(false);
        }
        let matching = observation.policy.as_ref().is_some_and(|policy| {
            policy.version == self.policy.version
                && policy.policy_id == self.policy.policy_id
                && policy.max_query_ms == self.policy.max_query_ms
                && policy.retirement_hold_ms == self.policy.retirement_hold_ms
        }) && root.policy_id == self.policy.policy_id
            && observation.authority == root.authority
            && observation.table_uuid == root.table_uuid;
        if !self.enabled || !matching || observation.current || observation.active_staging {
            record.hold_ns = None;
            root.state = RetirementState::Prepared;
        } else {
            let now_ns = u64::try_from(
                now.checked_duration_since(self.origin)
                    .context("monotonic origin invalid")?
                    .as_nanos(),
            )?;
            let start_ns = *record.hold_ns.get_or_insert(now_ns);
            let Some(elapsed_ns) = now_ns.checked_sub(start_ns) else {
                record.hold_ns = None;
                root.state = RetirementState::Prepared;
                record.root = root;
                self.persist_record(&record)?;
                return Ok(false);
            };
            root.state = if Duration::from_nanos(elapsed_ns)
                >= Duration::from_millis(self.policy.retirement_hold_ms)
                && !observation.retained_reference
            {
                RetirementState::Eligible
            } else {
                RetirementState::Waiting
            };
        }
        let eligible = root.state == RetirementState::Eligible;
        record.root = root;
        self.persist_record(&record)?;
        Ok(eligible)
    }

    /// Bounded, resumable deletion. The caller holds catalog serialization for
    /// the entire call and the supplied delete function preserves native leases
    /// and hardlinks. Only success or confirmed absence returns Ok from delete.
    pub fn collect<F>(
        &mut self,
        root_id: &str,
        budget: usize,
        observation: &AuthorityObservation,
        mut delete: F,
    ) -> Result<usize>
    where
        F: FnMut(&str) -> Result<()>,
    {
        let record = self.load(root_id)?.context("unknown retirement root")?;
        let mut guarded = observation.clone();
        if record.enumeration_open
            || Self::scope_pending(&record)?
            || self.has_dependents(&record.root.objects)?
        {
            guarded.retained_reference = true;
        }
        if !self.observe(root_id, &guarded)? {
            return Ok(0);
        }
        let mut record = self.load(root_id)?.context("unknown retirement root")?;
        let mut root = record.root.clone();
        root.state = RetirementState::Deleting;
        record.root = root.clone();
        self.persist_record(&record)?;
        let mut deleted = 0;
        while deleted < budget && root.next_object < root.objects.len() {
            delete(&root.objects[root.next_object])?;
            root.next_object += 1;
            deleted += 1;
            record.root = root.clone();
            self.persist_record(&record)?;
        }
        if root.next_object == root.objects.len() {
            root.state = RetirementState::Done;
            record.root = root;
            record.hold_ns = None;
            self.persist_record(&record)?;
            self.remove_dependencies(&record)?;
        }
        Ok(deleted)
    }

    #[cfg(test)]
    fn set_test_hold(&self, id: &str, age: Duration) -> Result<()> {
        let mut record = self.load(id)?.context("test root missing")?;
        record.hold_ns = Some(u64::try_from(
            (Instant::now() - age)
                .duration_since(self.origin)
                .as_nanos(),
        )?);
        self.persist_record(&record)
    }
    fn persist_record(&self, record: &JournalRecord) -> Result<()> {
        let root = &record.root;
        let destination = self.directory.join(format!("{}.json", root.root_id));
        let temporary = self.directory.join(format!("{}.tmp", root.root_id));
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&temporary)?;
        file.write_all(&serde_json::to_vec(record)?)?;
        file.sync_all()?;
        fs::rename(&temporary, destination)?;
        File::open(&self.directory)?.sync_all()?;
        Ok(())
    }
}

fn validate_root(root: &RetirementRoot) -> Result<()> {
    if root.root_id.is_empty()
        || !root
            .root_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    {
        bail!("invalid retirement root id");
    }
    ensure!(
        !root.table_uuid.is_empty() && !root.authority.is_empty() && !root.identity.is_empty(),
        "incomplete retirement ownership"
    );
    ensure!(
        root.objects.len() <= 1024 && root.next_object <= root.objects.len(),
        "invalid retirement page"
    );
    ensure!(
        root.objects.iter().all(|object| !object.is_empty()),
        "empty retirement object identity"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy() -> ReaderPolicy {
        ReaderPolicy {
            version: 1,
            policy_id: "p1".into(),
            max_query_ms: 10,
            retirement_hold_ms: 1030,
        }
    }
    fn root() -> RetirementRoot {
        RetirementRoot {
            root_id: "root-1".into(),
            table_uuid: "uuid-1".into(),
            authority: "catalog-1".into(),
            identity: "metadata-1".into(),
            policy_id: "p1".into(),
            objects: vec!["a".into(), "b".into()],
            state: RetirementState::Prepared,
            next_object: 0,
            retained_bytes: 12,
        }
    }
    fn observation() -> AuthorityObservation {
        AuthorityObservation {
            table_uuid: "uuid-1".into(),
            authority: "catalog-1".into(),
            policy: Some(policy()),
            current: false,
            retained_reference: false,
            active_staging: false,
        }
    }
    #[test]
    fn authoritative_hold_is_independent_of_retained_snapshot_roots() {
        let directory = tempfile::tempdir().unwrap();
        let mut journal = RetirementCatalog::open(directory.path(), policy(), true).unwrap();
        journal.prepare(root()).unwrap();
        let now = Instant::now();
        let mut observed = observation();
        observed.retained_reference = true;
        assert!(!journal.observe_at("root-1", &observed, now).unwrap());
        assert!(
            !journal
                .observe_at("root-1", &observed, now + Duration::from_millis(1030))
                .unwrap()
        );
        observed.retained_reference = false;
        assert!(
            journal
                .observe_at("root-1", &observed, now + Duration::from_millis(1030))
                .unwrap()
        );
        observed.current = true;
        assert!(
            !journal
                .observe_at("root-1", &observed, now + Duration::from_millis(1031))
                .unwrap()
        );
        observed.current = false;
        assert!(
            !journal
                .observe_at("root-1", &observed, now + Duration::from_millis(1032))
                .unwrap()
        );
        assert!(
            !journal
                .observe_at("root-1", &observed, now + Duration::from_millis(2061))
                .unwrap()
        );
        assert!(
            journal
                .observe_at("root-1", &observed, now + Duration::from_millis(2062))
                .unwrap()
        );
    }
    #[test]
    fn restart_requires_full_hold_and_preserves_partial_delete_progress() {
        let directory = tempfile::tempdir().unwrap();
        let mut journal = RetirementCatalog::open(directory.path(), policy(), true).unwrap();
        journal.prepare(root()).unwrap();
        let observed = observation();
        journal
            .observe_at(
                "root-1",
                &observed,
                Instant::now() - Duration::from_millis(1035),
            )
            .unwrap();
        let mut attempts = Vec::new();
        assert!(
            journal
                .collect("root-1", 2, &observed, |object| {
                    attempts.push(object.to_owned());
                    if object == "b" {
                        bail!("transport error");
                    }
                    Ok(())
                })
                .is_err()
        );
        assert_eq!(attempts, ["a", "b"]);
        assert_eq!(journal.roots().next().unwrap().unwrap().next_object, 1);
        drop(journal);
        let mut replay = RetirementCatalog::open(directory.path(), policy(), true).unwrap();
        assert_eq!(
            replay
                .collect("root-1", 2, &observed, |_| bail!("must not run"))
                .unwrap(),
            0
        );
        replay
            .set_test_hold("root-1", Duration::from_millis(1035))
            .unwrap();
        assert_eq!(
            replay
                .collect("root-1", 1, &observed, |object| {
                    assert_eq!(object, "b");
                    Ok(())
                })
                .unwrap(),
            1
        );
        assert_eq!(
            replay.roots().next().unwrap().unwrap().state,
            RetirementState::Done
        );
    }
    #[test]
    fn thousands_of_disk_roots_keep_resident_state_bounded_and_holds_survive_paging() {
        let directory = tempfile::tempdir().unwrap();
        let mut journal = RetirementCatalog::open(directory.path(), policy(), true).unwrap();
        let now = Instant::now();
        for index in 0..2048 {
            let mut descriptor = root();
            descriptor.root_id = format!("scale-{index}");
            journal.prepare(descriptor).unwrap();
            journal
                .observe_at(&format!("scale-{index}"), &observation(), now)
                .unwrap();
            assert_eq!(journal.resident_descriptor_count(), 0);
        }
        let mut cursor = RetirementPageCursor::default();
        let mut visited = 0;
        loop {
            let page = journal.root_page(&mut cursor, 17).unwrap();
            assert!(page.len() <= 17);
            for descriptor in page {
                assert!(
                    journal
                        .observe_at(
                            &descriptor.root_id,
                            &observation(),
                            now + Duration::from_millis(1030)
                        )
                        .unwrap()
                );
                visited += 1;
            }
            assert_eq!(journal.resident_descriptor_count(), 0);
            if cursor.is_cycle_complete() {
                break;
            }
        }
        assert_eq!(visited, 2048);
        let replay = RetirementCatalog::open(directory.path(), policy(), true).unwrap();
        assert_eq!(replay.resident_descriptor_count(), 0);
        assert!(!replay.observe("scale-2047", &observation()).unwrap());
    }
    #[test]
    fn immutable_sources_remain_until_enumeration_and_dependents_finish() {
        let directory = tempfile::tempdir().unwrap();
        let mut journal = RetirementCatalog::open(directory.path(), policy(), true).unwrap();
        let mut source = root();
        source.objects = vec!["manifest".into()];
        journal
            .prepare_with_dependencies(source, vec![], true)
            .unwrap();
        let mut child = root();
        child.root_id = "child".into();
        child.objects = vec!["data".into()];
        journal
            .prepare_with_dependencies(child, vec!["manifest".into()], false)
            .unwrap();
        journal
            .set_test_hold("root-1", Duration::from_millis(1040))
            .unwrap();
        assert_eq!(
            journal
                .collect("root-1", 1, &observation(), |_| bail!("source must remain"))
                .unwrap(),
            0
        );
        journal.finish_enumeration("root-1").unwrap();
        assert_eq!(
            journal
                .collect("root-1", 1, &observation(), |_| bail!(
                    "dependent must remain"
                ))
                .unwrap(),
            0
        );
        journal
            .set_test_hold("child", Duration::from_millis(1040))
            .unwrap();
        assert_eq!(
            journal
                .collect("child", 1, &observation(), |object| {
                    assert_eq!(object, "data");
                    Ok(())
                })
                .unwrap(),
            1
        );
        assert_eq!(
            journal
                .collect("root-1", 1, &observation(), |object| {
                    assert_eq!(object, "manifest");
                    Ok(())
                })
                .unwrap(),
            1
        );
    }
    #[test]
    fn durable_scope_completion_vetoes_source_until_immutable_replay_finishes() {
        let directory = tempfile::tempdir().unwrap();
        let mut journal = RetirementCatalog::open(directory.path(), policy(), true).unwrap();
        journal.prepare(root()).unwrap();
        let scope = directory.path().join("reader-retirement/source.scope");
        fs::write(&scope, r#"{"complete":false}"#).unwrap();
        journal.bind_enumeration_scope("root-1", &scope).unwrap();
        journal
            .set_test_hold("root-1", Duration::from_millis(1040))
            .unwrap();
        assert_eq!(
            journal
                .collect("root-1", 2, &observation(), |_| bail!(
                    "enumeration source must survive replay"
                ))
                .unwrap(),
            0
        );
        fs::write(&scope, r#"{"complete":true}"#).unwrap();
        assert_eq!(
            journal
                .collect("root-1", 2, &observation(), |_| Ok(()))
                .unwrap(),
            2
        );
    }
    #[test]
    fn inconsistent_authority_and_all_policy_mismatches_discard_elapsed_hold() {
        let directory = tempfile::tempdir().unwrap();
        let mut journal = RetirementCatalog::open(directory.path(), policy(), true).unwrap();
        let mut variants = Vec::new();
        let mut missing = observation();
        missing.policy = None;
        variants.push(("missing", missing));
        for (name, alter) in [("version", 0), ("id", 1), ("maximum", 2), ("hold", 3)] {
            let mut observed = observation();
            let advertised = observed.policy.as_mut().unwrap();
            match alter {
                0 => advertised.version = 99,
                1 => advertised.policy_id = "unknown-policy".into(),
                2 => advertised.max_query_ms += 1,
                _ => advertised.retirement_hold_ms += 1,
            }
            variants.push((name, observed));
        }
        let mut authority = observation();
        authority.authority = "different-authority".into();
        variants.push(("authority", authority));
        let mut owner = observation();
        owner.table_uuid = "different-owner".into();
        variants.push(("owner", owner));
        let mut current = observation();
        current.current = true;
        variants.push(("current", current));
        let now = Instant::now();
        for (name, invalid) in variants {
            let mut descriptor = root();
            descriptor.root_id = name.into();
            journal.prepare(descriptor).unwrap();
            assert!(!journal.observe_at(name, &observation(), now).unwrap());
            assert!(
                !journal
                    .observe_at(name, &invalid, now + Duration::from_secs(2))
                    .unwrap(),
                "{name} must fail closed after an otherwise sufficient hold"
            );
            assert!(
                journal.load(name).unwrap().unwrap().hold_ns.is_none(),
                "{name} cannot donate elapsed time to a valid authority"
            );
            assert!(
                !journal
                    .observe_at(name, &observation(), now + Duration::from_secs(3))
                    .unwrap()
            );
            assert!(
                !journal
                    .observe_at(name, &observation(), now + Duration::from_millis(4029))
                    .unwrap()
            );
            assert!(
                journal
                    .observe_at(name, &observation(), now + Duration::from_millis(4030))
                    .unwrap()
            );
        }
    }
    #[test]
    fn new_policy_rollout_protects_old_descriptors_and_requires_disabled_fresh_hold() {
        let directory = tempfile::tempdir().unwrap();
        let mut previous = RetirementCatalog::open(directory.path(), policy(), true).unwrap();
        previous.prepare(root()).unwrap();
        previous
            .set_test_hold("root-1", Duration::from_secs(10))
            .unwrap();
        drop(previous);
        let new_policy = ReaderPolicy::new("p2".into(), 20, 1060).unwrap();
        let mut disabled =
            RetirementCatalog::open(directory.path(), new_policy.clone(), false).unwrap();
        assert!(
            disabled.prepare(root()).is_err(),
            "a retired p1 root cannot be relabeled as p2"
        );
        let mut advertised = observation();
        advertised.policy = Some(new_policy.clone());
        let now = Instant::now();
        assert!(
            !disabled
                .observe_at("root-1", &advertised, now + Duration::from_secs(20))
                .unwrap()
        );
        let mut fresh = root();
        fresh.root_id = "p2-root".into();
        fresh.policy_id = "p2".into();
        disabled.prepare(fresh).unwrap();
        assert!(
            !disabled
                .observe_at("p2-root", &advertised, now + Duration::from_secs(20))
                .unwrap()
        );
        drop(disabled);
        let enabled = RetirementCatalog::open(directory.path(), new_policy, true).unwrap();
        let now = Instant::now();
        assert!(!enabled.observe_at("root-1", &advertised, now).unwrap());
        assert!(
            !enabled
                .observe_at("root-1", &advertised, now + Duration::from_secs(20))
                .unwrap(),
            "old policy remains incompatible even after new H"
        );
        assert!(!enabled.observe_at("p2-root", &advertised, now).unwrap());
        assert!(
            !enabled
                .observe_at("p2-root", &advertised, now + Duration::from_millis(1059))
                .unwrap()
        );
        assert!(
            enabled
                .observe_at("p2-root", &advertised, now + Duration::from_millis(1060))
                .unwrap()
        );
    }
    #[test]
    fn unknown_policy_staging_and_disabled_collection_protect_objects() {
        let directory = tempfile::tempdir().unwrap();
        let mut journal = RetirementCatalog::open(directory.path(), policy(), false).unwrap();
        journal.prepare(root()).unwrap();
        let mut observed = observation();
        let now = Instant::now();
        assert!(!journal.observe_at("root-1", &observed, now).unwrap());
        journal.enabled = true;
        observed.policy = None;
        assert!(
            !journal
                .observe_at("root-1", &observed, now + Duration::from_secs(3))
                .unwrap()
        );
        observed.policy = Some(policy());
        observed.active_staging = true;
        assert!(
            !journal
                .observe_at("root-1", &observed, now + Duration::from_secs(4))
                .unwrap()
        );
        observed.active_staging = false;
        assert!(
            !journal
                .observe_at("root-1", &observed, now + Duration::from_secs(5))
                .unwrap()
        );
        observed.table_uuid = "recreated-table".into();
        assert!(
            !journal
                .observe_at("root-1", &observed, now + Duration::from_secs(6))
                .unwrap()
        );
    }
}

/// Storage authority implementation. Implementations re-read owned Iceberg
/// current pointers and retained refs and combine them with the native catalog.
///
/// Calls occur while the native writer's catalog write lock is held.
pub trait RetirementAuthority: Send + Sync {
    /// Rebuild ownership inventory before collection, under maintenance.
    fn reconstruct(
        &self,
        _data_dir: &Path,
        _catalog: &crate::catalog::Catalog,
        _budget: usize,
    ) -> Result<usize> {
        Ok(0)
    }
    /// Expire only explicitly H-eligible immutable snapshot scopes. Implementors
    /// retain current/refs/ordinary retention and publish metadata before delete.
    fn expire_eligible(
        &self,
        _root: &RetirementRoot,
        _catalog: &crate::catalog::Catalog,
    ) -> Result<()> {
        Ok(())
    }
    /// Retain the authority's commit serialization through physical deletion.
    fn maintenance_guard(&self) -> Result<Option<Box<dyn Send>>> {
        Ok(None)
    }
    fn observe(
        &self,
        root: &RetirementRoot,
        catalog: &crate::catalog::Catalog,
    ) -> Result<AuthorityObservation>;
}

struct InstalledGate {
    journal: RetirementCatalog,
    observer: std::sync::Arc<dyn RetirementAuthority>,
    cursor: RetirementPageCursor,
}
static GATES: std::sync::OnceLock<std::sync::Mutex<BTreeMap<PathBuf, InstalledGate>>> =
    std::sync::OnceLock::new();

/// Install the writer gate; replicas never call this. Activation replays roots
/// and restarts full holds. No observer means no destructive managed cleanup.
pub fn install_writer_gate(
    data_dir: &Path,
    policy: ReaderPolicy,
    enabled: bool,
    observer: std::sync::Arc<dyn RetirementAuthority>,
) -> Result<()> {
    let journal = RetirementCatalog::open(data_dir, policy, enabled)?;
    crate::owned_recovery::reset_registered_owned_recovery(data_dir)?;
    GATES
        .get_or_init(Default::default)
        .lock()
        .map_err(|error| anyhow::anyhow!("retirement gates poisoned: {error}"))?
        .insert(
            data_dir.to_owned(),
            InstalledGate {
                journal,
                observer,
                cursor: RetirementPageCursor::default(),
            },
        );
    Ok(())
}

pub fn writer_root_exists(data_dir: &Path, id: &str) -> Result<bool> {
    let gates = GATES
        .get_or_init(Default::default)
        .lock()
        .map_err(|error| anyhow::anyhow!("retirement gates poisoned: {error}"))?;
    let Some(gate) = gates.get(data_dir) else {
        return Ok(false);
    };
    let exists = gate.journal.get(id)?.is_some();
    drop(gates);
    Ok(exists)
}
pub fn prepare_writer_root(data_dir: &Path, root: RetirementRoot) -> Result<bool> {
    let mut gates = GATES
        .get_or_init(Default::default)
        .lock()
        .map_err(|error| anyhow::anyhow!("retirement gates poisoned: {error}"))?;
    let Some(gate) = gates.get_mut(data_dir) else {
        return Ok(false);
    };
    gate.journal.prepare(root)?;
    drop(gates);
    Ok(true)
}

/// Journal a bounded ownership page and pin its immutable enumeration sources.
pub fn prepare_writer_root_with_dependencies(
    data_dir: &Path,
    root: RetirementRoot,
    dependencies: Vec<String>,
    enumeration_open: bool,
) -> Result<bool> {
    let mut gates = GATES
        .get_or_init(Default::default)
        .lock()
        .map_err(|error| anyhow::anyhow!("retirement gates poisoned: {error}"))?;
    let Some(gate) = gates.get_mut(data_dir) else {
        return Ok(false);
    };
    gate.journal
        .prepare_with_dependencies(root, dependencies, enumeration_open)?;
    drop(gates);
    Ok(true)
}
pub fn bind_writer_enumeration_scope(data_dir: &Path, id: &str, scope: &Path) -> Result<()> {
    let gates = GATES
        .get_or_init(Default::default)
        .lock()
        .map_err(|error| anyhow::anyhow!("retirement gates poisoned: {error}"))?;
    let result = gates
        .get(data_dir)
        .context("retirement gate missing")?
        .journal
        .bind_enumeration_scope(id, scope);
    drop(gates);
    result
}
pub fn finish_writer_enumeration(data_dir: &Path, id: &str) -> Result<()> {
    let mut gates = GATES
        .get_or_init(Default::default)
        .lock()
        .map_err(|error| anyhow::anyhow!("retirement gates poisoned: {error}"))?;
    let result = gates
        .get_mut(data_dir)
        .context("retirement gate missing")?
        .journal
        .finish_enumeration(id);
    drop(gates);
    result
}

/// Collect a bounded total number of objects under the native commit lock.
/// A fresh reference observation is required for each descriptor page.
pub fn collect_writer_roots<F>(
    data_dir: &Path,
    catalog: &crate::catalog::Catalog,
    budget: usize,
    mut delete: F,
) -> Result<usize>
where
    F: FnMut(&str) -> Result<()>,
{
    catalog.ensure_publication_ready()?;
    let observer = {
        let gates = GATES
            .get_or_init(Default::default)
            .lock()
            .map_err(|error| anyhow::anyhow!("retirement gates poisoned: {error}"))?;
        let Some(gate) = gates.get(data_dir) else {
            return Ok(0);
        };
        let observer = std::sync::Arc::clone(&gate.observer);
        drop(gates);
        observer
    };
    // Commit code can journal while holding owned maintenance; never wait
    // for that lock while retaining the journal registry mutex.
    let _authority_serialization = observer.maintenance_guard()?;
    observer.reconstruct(data_dir, catalog, budget)?;
    let mut gates = GATES
        .get_or_init(Default::default)
        .lock()
        .map_err(|error| anyhow::anyhow!("retirement gates poisoned: {error}"))?;
    let Some(gate) = gates.get_mut(data_dir) else {
        return Ok(0);
    };
    ensure!(
        std::sync::Arc::ptr_eq(&observer, &gate.observer),
        "retirement authority changed during collection"
    );
    let page = gate.journal.root_page(&mut gate.cursor, budget)?;
    let mut deleted = 0;
    for root in page {
        if deleted >= budget {
            break;
        }
        let mut observation = gate.observer.observe(&root, catalog)?;
        if gate.journal.expiration_ready(&root.root_id, &observation)? {
            gate.observer.expire_eligible(&root, catalog)?;
            observation = gate.observer.observe(&root, catalog)?;
        }
        deleted +=
            gate.journal
                .collect(&root.root_id, budget - deleted, &observation, &mut delete)?;
    }
    drop(gates);
    Ok(deleted)
}

/// Native authority, with an optional owned Iceberg reachability authority.
/// Remote roots are protected until an owned authority is explicitly attached.
pub struct NativeRetirementAuthority {
    pub data_dir: PathBuf,
    pub policy: ReaderPolicy,
    pub owned: Option<std::sync::Arc<dyn RetirementAuthority>>,
    /// Explicit native-only deployment: there is no owned shared catalog.
    pub native_remote: bool,
}

impl RetirementAuthority for NativeRetirementAuthority {
    fn reconstruct(
        &self,
        data_dir: &Path,
        catalog: &crate::catalog::Catalog,
        budget: usize,
    ) -> Result<usize> {
        self.owned.as_ref().map_or_else(
            || {
                crate::owned_recovery::reconstruct_registered_native_validity(
                    data_dir,
                    &self.policy,
                    budget,
                )
            },
            |owned| owned.reconstruct(data_dir, catalog, budget),
        )
    }
    fn expire_eligible(
        &self,
        root: &RetirementRoot,
        catalog: &crate::catalog::Catalog,
    ) -> Result<()> {
        if let Some(owned) = &self.owned {
            owned.expire_eligible(root, catalog)?;
        }
        Ok(())
    }
    fn maintenance_guard(&self) -> Result<Option<Box<dyn Send>>> {
        self.owned
            .as_ref()
            .map_or(Ok(None), |owned| owned.maintenance_guard())
    }
    fn observe(
        &self,
        root: &RetirementRoot,
        catalog: &crate::catalog::Catalog,
    ) -> Result<AuthorityObservation> {
        catalog.ensure_publication_ready()?;
        let mut observation = AuthorityObservation {
            table_uuid: root.table_uuid.clone(),
            authority: self.data_dir.to_string_lossy().into_owned(),
            policy: Some(self.policy.clone()),
            current: false,
            retained_reference: false,
            active_staging: false,
        };
        let validity = crate::owned_recovery::validity_binding_for_root(root)?;
        for name in catalog.list_tables() {
            let table = catalog
                .get_table(name)
                .context("native retirement table missing")?;
            if let Some(binding) = &validity
                && name == binding.table
                && table.table_uuid() == binding.native_uuid
                && table
                    .segments()
                    .iter()
                    .any(|segment| segment.id == binding.segment)
            {
                observation.current = true;
            }
            // Independently veto deletion of a reused native path or URL,
            // even if a recreated table has a different UUID.
            for segment in table.segments() {
                let current_directory = self.data_dir.join("tables").join(name).join(&segment.id);
                if root.objects.iter().any(|object| {
                    if object.starts_with("s3://") {
                        segment.parquet_location.as_deref() == Some(object.as_str())
                    } else {
                        current_directory.starts_with(Path::new(object))
                    }
                }) {
                    if table.table_uuid() == root.table_uuid {
                        observation.current = true;
                    } else {
                        observation.retained_reference = true;
                    }
                }
            }
            if table.table_uuid() != root.table_uuid {
                continue;
            }
            observation.policy = table.reader_policy().cloned();
            if root.identity == format!("drop:{}", table.table_uuid()) {
                observation.current = true;
            }
            for segment in table.segments() {
                if segment.parquet_location.as_deref() == Some(root.identity.as_str()) {
                    observation.current = true;
                }
                let segment_dir = self.data_dir.join("tables").join(name).join(&segment.id);
                let source = segment_dir.join("data.parquet");
                if source.try_exists()?
                    && crate::file_lifetime::local_generation(&source)? == root.identity
                {
                    observation.current = true;
                }
                let staging = self
                    .data_dir
                    .join("tables")
                    .join(name)
                    .join(format!("{}.compacting", segment.id))
                    .join("compaction.remote");
                if staging.try_exists()? && fs::read_to_string(staging)? == root.identity {
                    observation.active_staging = true;
                }
            }
        }
        if root.identity.starts_with("s3://")
            || root
                .objects
                .iter()
                .any(|object| object.starts_with("s3://"))
        {
            if let Some(owned) = &self.owned {
                let remote = owned.observe(root, catalog)?;
                observation.current |= remote.current;
                observation.retained_reference |= remote.retained_reference;
                observation.active_staging |= remote.active_staging;
                if remote.policy != observation.policy
                    || remote.table_uuid != root.table_uuid
                    || remote.authority != root.authority
                {
                    observation.policy = None;
                }
            } else if !self.native_remote {
                observation.retained_reference = true;
            }
        }
        Ok(observation)
    }
}

#[cfg(test)]
mod installed_tests {
    use super::*;

    #[test]
    fn installed_native_gate_disables_then_replays_and_reclaims_orphan() {
        let directory = tempfile::tempdir().unwrap();
        let data_dir = directory.path();
        let catalog = crate::catalog::Catalog::load(data_dir).unwrap();
        let source = data_dir.join("tables/t/immutable-generation");
        fs::create_dir_all(&source).unwrap();
        fs::write(source.join("data.parquet"), b"immutable data").unwrap();
        let policy = ReaderPolicy::new("native-test".into(), 10, 1030).unwrap();
        let authority = std::sync::Arc::new(NativeRetirementAuthority {
            data_dir: data_dir.to_owned(),
            policy: policy.clone(),
            owned: None,
            native_remote: false,
        });
        install_writer_gate(data_dir, policy.clone(), false, authority.clone()).unwrap();
        let root = RetirementRoot {
            root_id: "native-orphan".into(),
            table_uuid: "dropped-uuid".into(),
            authority: data_dir.to_string_lossy().into_owned(),
            identity: crate::file_lifetime::local_generation(&source.join("data.parquet")).unwrap(),
            policy_id: policy.policy_id.clone(),
            objects: vec![source.to_string_lossy().into_owned()],
            state: RetirementState::Prepared,
            next_object: 0,
            retained_bytes: 14,
        };
        assert!(prepare_writer_root(data_dir, root).unwrap());
        assert_eq!(
            collect_writer_roots(data_dir, &catalog, 1, |_| bail!(
                "disabled collector dispatched deletion"
            ))
            .unwrap(),
            0
        );
        install_writer_gate(data_dir, policy, true, authority).unwrap();
        assert_eq!(
            collect_writer_roots(data_dir, &catalog, 1, |_| bail!(
                "restart must begin full hold"
            ))
            .unwrap(),
            0
        );
        {
            let mut gates = GATES.get().unwrap().lock().unwrap();
            let gate = gates.get_mut(data_dir).unwrap();
            gate.journal
                .set_test_hold("native-orphan", Duration::from_millis(1040))
                .unwrap();
        }
        let mut deleted = 0;
        // The first bounded pass may only reach the end of the prior disk page.
        // Subsequent passes wrap and must reclaim the eligible descriptor once.
        for _ in 0..3 {
            deleted += collect_writer_roots(data_dir, &catalog, 1, |object| {
                assert_eq!(Path::new(object), source);
                fs::remove_dir_all(object)?;
                Ok(())
            })
            .unwrap();
        }
        assert_eq!(deleted, 1);
        assert!(!source.exists());
    }

    #[test]
    fn installed_gate_expires_only_after_full_hold_and_rechecks_before_delete() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        struct Authority {
            policy: ReaderPolicy,
            location: String,
            expired: AtomicBool,
            calls: AtomicUsize,
        }
        impl RetirementAuthority for Authority {
            fn observe(
                &self,
                root: &RetirementRoot,
                _catalog: &crate::catalog::Catalog,
            ) -> Result<AuthorityObservation> {
                Ok(AuthorityObservation {
                    table_uuid: root.table_uuid.clone(),
                    authority: self.location.clone(),
                    policy: Some(self.policy.clone()),
                    current: false,
                    retained_reference: !self.expired.load(Ordering::SeqCst),
                    active_staging: false,
                })
            }
            fn expire_eligible(
                &self,
                root: &RetirementRoot,
                _catalog: &crate::catalog::Catalog,
            ) -> Result<()> {
                assert_eq!(root.identity, "snapshot-manifest-list");
                self.calls.fetch_add(1, Ordering::SeqCst);
                self.expired.store(true, Ordering::SeqCst);
                Ok(())
            }
        }
        let directory = tempfile::tempdir().unwrap();
        let data_dir = directory.path();
        let policy = ReaderPolicy::new("snapshot-expiry".into(), 10, 1030).unwrap();
        let source = data_dir.join("snapshot-manifest-list");
        fs::write(&source, b"immutable list").unwrap();
        let authority = std::sync::Arc::new(Authority {
            policy: policy.clone(),
            location: data_dir.to_string_lossy().into_owned(),
            expired: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
        });
        install_writer_gate(data_dir, policy.clone(), true, authority.clone()).unwrap();
        prepare_writer_root(
            data_dir,
            RetirementRoot {
                root_id: "snapshot".into(),
                table_uuid: "table".into(),
                authority: data_dir.to_string_lossy().into_owned(),
                identity: "snapshot-manifest-list".into(),
                policy_id: policy.policy_id,
                objects: vec![source.to_string_lossy().into_owned()],
                state: RetirementState::Prepared,
                next_object: 0,
                retained_bytes: 0,
            },
        )
        .unwrap();
        let catalog = crate::catalog::Catalog::load(data_dir).unwrap();
        assert_eq!(
            collect_writer_roots(data_dir, &catalog, 64, |_| bail!(
                "waiting snapshot cannot delete"
            ))
            .unwrap(),
            0
        );
        assert_eq!(authority.calls.load(Ordering::SeqCst), 0);
        {
            let gates = GATES.get().unwrap().lock().unwrap();
            gates
                .get(data_dir)
                .unwrap()
                .journal
                .set_test_hold("snapshot", Duration::from_millis(1040))
                .unwrap();
        }
        // The next pass wraps a finished directory cursor before the root page.
        let mut deleted = 0;
        for _ in 0..3 {
            deleted += collect_writer_roots(data_dir, &catalog, 64, |object| {
                assert!(
                    authority.expired.load(Ordering::SeqCst),
                    "metadata expiration must precede physical removal"
                );
                fs::remove_file(object)?;
                Ok(())
            })
            .unwrap();
        }
        assert_eq!(deleted, 1);
        assert_eq!(authority.calls.load(Ordering::SeqCst), 1);
        assert!(!source.exists());
    }
    #[test]
    fn legacy_native_table_without_advertised_policy_keeps_physical_orphan() {
        let directory = tempfile::tempdir().unwrap();
        let data_dir = directory.path();
        let mut catalog = crate::catalog::Catalog::load(data_dir).unwrap();
        catalog
            .create_table(
                "legacy",
                std::sync::Arc::new(datafusion::arrow::datatypes::Schema::empty()),
            )
            .unwrap();
        let source = data_dir.join("tables/legacy/orphan");
        fs::create_dir_all(&source).unwrap();
        fs::write(source.join("data.parquet"), b"legacy immutable source").unwrap();
        let policy = ReaderPolicy::new("rollout".into(), 10, 1030).unwrap();
        let authority = NativeRetirementAuthority {
            data_dir: data_dir.to_owned(),
            policy: policy.clone(),
            owned: None,
            native_remote: true,
        };
        let root = RetirementRoot {
            root_id: "legacy-root".into(),
            table_uuid: catalog.get_table("legacy").unwrap().table_uuid().to_owned(),
            authority: data_dir.to_string_lossy().into_owned(),
            identity: "unregistered-legacy-generation".into(),
            policy_id: policy.policy_id.clone(),
            objects: vec![source.to_string_lossy().into_owned()],
            state: RetirementState::Prepared,
            next_object: 0,
            retained_bytes: 0,
        };
        let mut journal = RetirementCatalog::open(data_dir, policy.clone(), true).unwrap();
        journal.prepare(root.clone()).unwrap();
        journal
            .set_test_hold("legacy-root", Duration::from_secs(10))
            .unwrap();
        let observed = authority.observe(&root, &catalog).unwrap();
        assert!(
            observed.policy.is_none(),
            "runtime configuration cannot advertise policy for a legacy table"
        );
        assert_eq!(
            journal
                .collect("legacy-root", 1, &observed, |_| bail!(
                    "legacy deletion must never dispatch"
                ))
                .unwrap(),
            0
        );
        assert!(source.exists());
        catalog.set_reader_policy(&policy).unwrap();
        let valid = authority.observe(&root, &catalog).unwrap();
        assert_eq!(valid.policy, Some(policy));
        assert!(
            !journal.observe("legacy-root", &valid).unwrap(),
            "explicit advertisement starts a new full hold"
        );
        assert!(source.exists());
    }
    #[test]
    fn native_authority_never_collects_remote_without_owned_reachability() {
        let directory = tempfile::tempdir().unwrap();
        let catalog = crate::catalog::Catalog::load(directory.path()).unwrap();
        let policy = ReaderPolicy::new("remote-test".into(), 10, 1030).unwrap();
        let authority = NativeRetirementAuthority {
            data_dir: directory.path().to_owned(),
            policy: policy.clone(),
            owned: None,
            native_remote: false,
        };
        let root = RetirementRoot {
            root_id: "remote".into(),
            table_uuid: "uuid".into(),
            authority: directory.path().to_string_lossy().into_owned(),
            identity: "s3://bucket/immutable".into(),
            policy_id: policy.policy_id,
            objects: vec!["s3://bucket/immutable".into()],
            state: RetirementState::Prepared,
            next_object: 0,
            retained_bytes: 1,
        };
        assert!(
            authority
                .observe(&root, &catalog)
                .unwrap()
                .retained_reference
        );
    }
}

/// Streaming native inventory, retained across bounded maintenance passes.
#[derive(Debug, Default)]
pub struct NativeInventoryCursor {
    tables: Option<fs::ReadDir>,
    segments: Option<(String, fs::ReadDir)>,
}

/// Reconstruct orphan descriptors after a lost journal. Unknown ownership and
/// configured ingestion candidates remain protected with actionable warnings.
///
/// Native ingestion writes unpublished directories outside the catalog lock.
/// Compaction backup roots are distinct from ingestion staging and recoverable.
pub fn quarantine_native_inventory(
    data_dir: &Path,
    catalog: &crate::catalog::Catalog,
    cursor: &mut NativeInventoryCursor,
    budget: usize,
) -> Result<usize> {
    if cursor.tables.is_none() {
        let tables = data_dir.join("tables");
        if !tables.try_exists()? {
            return Ok(0);
        }
        cursor.tables = Some(fs::read_dir(tables)?);
    }
    let mut recorded = 0;
    for _ in 0..budget {
        let candidate = if let Some((name, entries)) = &mut cursor.segments {
            entries
                .next()
                .map(|entry| entry.map(|entry| (name.clone(), entry.path())))
        } else {
            None
        };
        let Some(candidate) = candidate else {
            cursor.segments = None;
            let table_entry = cursor.tables.as_mut().and_then(Iterator::next);
            let Some(table_entry) = table_entry else {
                cursor.tables = None;
                break;
            };
            let table_entry = table_entry?;
            if !table_entry.file_type()?.is_dir() {
                continue;
            }
            let name = table_entry
                .file_name()
                .into_string()
                .map_err(|_| anyhow::anyhow!("native inventory table name is not UTF-8"))?;
            if catalog.get_table(&name).is_none() {
                tracing::error!(
                    "retirement: unknown ownership for {}; preserve files and restore catalog/journal from backup",
                    table_entry.path().display()
                );
                continue;
            }
            cursor.segments = Some((name, fs::read_dir(table_entry.path())?));
            continue;
        };
        let (table_name, path) = candidate?;
        let table = catalog
            .get_table(&table_name)
            .context("native inventory table disappeared")?;
        if prepare_native_inventory_candidate(data_dir, table, &path)? {
            recorded += 1;
        }
    }
    Ok(recorded)
}

fn prepare_native_inventory_candidate(
    data_dir: &Path,
    table: &crate::catalog::TableMetadata,
    path: &Path,
) -> Result<bool> {
    use sha2::{Digest as _, Sha256};
    if !path.is_dir() {
        return Ok(false);
    }
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .context("native inventory segment name is not UTF-8")?;
    let backup = path.extension().is_some_and(|extension| extension == "old");
    if path.extension().is_some_and(|extension| {
        matches!(
            extension.to_str(),
            Some("compacting" | "staging" | "tmp" | "sealing")
        )
    }) {
        return Ok(false);
    }
    if table.segments().iter().any(|segment| segment.id == name) {
        return Ok(false);
    }
    if !backup && table.ingestion_config().is_some() {
        tracing::warn!(
            "retirement: protect unpublished ingestion directory {}; stop/drain ingestion and reconcile committed ownership before orphan GC",
            path.display()
        );
        return Ok(false);
    }
    let Some(policy) = table.reader_policy() else {
        tracing::warn!(
            "retirement: missing policy protects orphan {}",
            path.display()
        );
        return Ok(false);
    };
    let source = path.join("data.parquet");
    let marker = path.join("compaction.remote");
    let remote = if marker.try_exists()? {
        Some(fs::read_to_string(marker)?)
    } else {
        None
    };
    let identity = if let Some(remote) = &remote {
        remote.clone()
    } else if source.try_exists()? {
        crate::file_lifetime::local_generation(&source)?
    } else {
        path.to_string_lossy().into_owned()
    };
    let mut objects = vec![path.to_string_lossy().into_owned()];
    if let Some(remote) = remote {
        objects.push(remote);
    }
    let root = RetirementRoot {
        root_id: format!(
            "{:x}",
            Sha256::digest(
                format!("{}:{identity}:{}", table.table_uuid(), path.display()).as_bytes()
            )
        ),
        table_uuid: table.table_uuid().to_owned(),
        authority: data_dir.to_string_lossy().into_owned(),
        identity,
        policy_id: policy.policy_id.clone(),
        objects,
        state: RetirementState::Prepared,
        next_object: 0,
        retained_bytes: if source.try_exists()? {
            fs::metadata(source)?.len()
        } else {
            0
        },
    };
    ensure!(
        prepare_writer_root(data_dir, root)?,
        "orphan inventory retirement gate is not installed"
    );
    Ok(true)
}

#[cfg(test)]
mod inventory_tests {
    use super::*;
    #[test]
    fn lost_journal_inventory_rebuilds_orphans_and_excludes_staging() {
        let temporary = tempfile::tempdir().unwrap();
        let data_dir = temporary.path();
        let policy = ReaderPolicy::new("inventory-test".into(), 10, 1030).unwrap();
        let mut catalog = crate::catalog::Catalog::load(data_dir).unwrap();
        catalog
            .create_table(
                "t",
                std::sync::Arc::new(datafusion::arrow::datatypes::Schema::empty()),
            )
            .unwrap();
        catalog.set_reader_policy(&policy).unwrap();
        let table_dir = data_dir.join("tables/t");
        for name in ["orphan", "old-generation.old", "active.compacting"] {
            let directory = table_dir.join(name);
            fs::create_dir_all(&directory).unwrap();
            fs::write(directory.join("data.parquet"), b"immutable bytes").unwrap();
        }
        let authority = std::sync::Arc::new(NativeRetirementAuthority {
            data_dir: data_dir.to_owned(),
            policy: policy.clone(),
            owned: None,
            native_remote: true,
        });
        install_writer_gate(data_dir, policy.clone(), true, authority.clone()).unwrap();
        let mut cursor = NativeInventoryCursor::default();
        for _ in 0..12 {
            quarantine_native_inventory(data_dir, &catalog, &mut cursor, 1).unwrap();
        }
        assert_eq!(
            GATES
                .get()
                .unwrap()
                .lock()
                .unwrap()
                .get(data_dir)
                .unwrap()
                .journal
                .roots()
                .count(),
            2
        );
        install_writer_gate(data_dir, policy, true, authority).unwrap();
        assert_eq!(
            collect_writer_roots(data_dir, &catalog, 10, |_| bail!(
                "restart must not reclaim immediately"
            ))
            .unwrap(),
            0
        );
        {
            let mut gates = GATES.get().unwrap().lock().unwrap();
            let gate = gates.get_mut(data_dir).unwrap();
            for root in gate.journal.roots() {
                let root = root.unwrap();
                gate.journal
                    .set_test_hold(&root.root_id, Duration::from_millis(1040))
                    .unwrap();
            }
        }
        assert_eq!(
            collect_writer_roots(data_dir, &catalog, 10, |object| {
                fs::remove_dir_all(object)?;
                Ok(())
            })
            .unwrap(),
            2
        );
        assert!(!table_dir.join("orphan").exists());
        assert!(!table_dir.join("old-generation.old").exists());
        assert!(table_dir.join("active.compacting/data.parquet").exists());
    }
}

impl std::fmt::Debug for NativeRetirementAuthority {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeRetirementAuthority")
            .field("data_dir", &self.data_dir)
            .field("policy", &self.policy)
            .field("native_remote", &self.native_remote)
            .finish_non_exhaustive()
    }
}
