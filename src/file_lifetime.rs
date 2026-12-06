//! Query-scoped ownership of immutable storage files.
//!
//! Local leases keep a hardlink to the selected file generation outside the
//! table directory. Operators reopen that path after decoded-cache eviction;
//! retention, DROP, and compaction may retire the original without changing
//! the query's data. Leases retain filesystem blocks, never decoded columns.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, OnceLock, Weak};

use anyhow::{Context, Result};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::{PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_plan::filter_pushdown::{FilterDescription, FilterPushdownPhase};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sort_pushdown::SortOrderPushdownResult;
use datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};
use futures::TryStreamExt;
use sha2::{Digest, Sha256};

#[derive(Default)]
struct Leases {
    local: HashMap<PathBuf, LocalState>,
    remote: HashMap<String, RemoteState>,
    roots: HashSet<PathBuf>,
}

struct LocalState {
    lease: Weak<FileLease>,
    owner: uuid::Uuid,
    cleaning: Option<Arc<CleanupGate>>,
}

#[derive(Default)]
struct CleanupGate {
    completed: Mutex<Option<std::result::Result<(), Arc<str>>>>,
    ready: Condvar,
}

impl CleanupGate {
    fn wait(&self) -> Result<()> {
        let mut completed = self
            .completed
            .lock()
            .map_err(|error| anyhow::anyhow!("lease cleanup gate poisoned: {error}"))?;
        while completed.is_none() {
            completed = self
                .ready
                .wait(completed)
                .map_err(|error| anyhow::anyhow!("lease cleanup gate poisoned: {error}"))?;
        }
        let result = completed
            .as_ref()
            .context("lease cleanup completion missing")?
            .clone();
        drop(completed);
        result.map_err(|error| anyhow::anyhow!("immutable file cleanup failed: {error}"))
    }

    fn finish(&self, result: std::result::Result<(), Arc<str>>) {
        match self.completed.lock() {
            Ok(mut completed) => {
                *completed = Some(result);
                drop(completed);
                self.ready.notify_all();
            }
            Err(error) => tracing::error!("lease cleanup gate poisoned: {error}"),
        }
    }
}

enum LocalAcquisition {
    Ready(Arc<FileLease>),
    Cleaning(Arc<CleanupGate>),
}

#[derive(Default)]
struct RemoteState {
    lease: Weak<FileLease>,
    managed: HashMap<uuid::Uuid, Weak<FileLease>>,
    owner: uuid::Uuid,
    retired: bool,
}

fn registry() -> &'static Mutex<Leases> {
    static REGISTRY: OnceLock<Mutex<Leases>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(Leases::default()))
}

/// An immutable local generation or a remote object awaiting retirement.
#[derive(Debug)]
pub struct FileLease {
    identity: LeaseIdentity,
    lifetime: Option<Arc<crate::read_lifetime::ReadLifetime>>,
    owner: uuid::Uuid,
}

#[derive(Debug)]
enum LeaseIdentity {
    Local {
        path: PathBuf,
        source: PathBuf,
        generation: String,
    },
    Remote(String),
}

impl FileLease {
    /// Original local generation selected when the lease was acquired.
    #[must_use]
    pub fn generation(&self) -> Option<&str> {
        match &self.identity {
            LeaseIdentity::Local { generation, .. } => Some(generation),
            LeaseIdentity::Remote(_) => None,
        }
    }

    /// The immutable local path consumed by file readers.
    #[must_use]
    pub fn path(&self) -> Option<&Path> {
        match &self.identity {
            LeaseIdentity::Local { path, .. } => Some(path),
            LeaseIdentity::Remote(_) => None,
        }
    }
}

enum CleanupLocation {
    Local(PathBuf),
    Remote(String),
}

struct RetiredLease {
    location: CleanupLocation,
    owner: uuid::Uuid,
}

enum CleanupWork {
    Retire(RetiredLease),
    #[cfg(test)]
    Barrier(std::sync::mpsc::Sender<()>),
}

/// A storage worker owns registry retirement and filesystem unlinking. Stream
/// completion/cancellation only enqueues a small identity message, avoiding
/// blocking a Tokio worker on the global mutation lock or filesystem cleanup.
fn cleanup_worker() -> Result<&'static std::sync::mpsc::Sender<CleanupWork>> {
    static WORKER: OnceLock<std::result::Result<std::sync::mpsc::Sender<CleanupWork>, Arc<str>>> =
        OnceLock::new();
    WORKER
        .get_or_init(|| {
            let (sender, receiver) = std::sync::mpsc::channel();
            std::thread::Builder::new()
                .name("file-lease-cleanup".to_owned())
                .spawn(move || {
                    for work in receiver {
                        match work {
                            CleanupWork::Retire(retired) => cleanup_retired_lease(retired),
                            #[cfg(test)]
                            CleanupWork::Barrier(completed) => {
                                if let Err(error) = completed.send(()) {
                                    tracing::error!(
                                        "file lease cleanup barrier receiver disconnected: {error}"
                                    );
                                }
                            }
                        }
                    }
                })
                .map(|_| sender)
                .map_err(|error| Arc::<str>::from(error.to_string()))
        })
        .as_ref()
        .map_err(|error| anyhow::anyhow!("start file lease cleanup worker: {error}"))
}

impl Drop for FileLease {
    fn drop(&mut self) {
        let location = match &self.identity {
            LeaseIdentity::Local { path, .. } => CleanupLocation::Local(path.clone()),
            LeaseIdentity::Remote(location) => CleanupLocation::Remote(location.clone()),
        };
        let work = CleanupWork::Retire(RetiredLease {
            location,
            owner: self.owner,
        });
        match cleanup_worker() {
            Ok(worker) => {
                if let Err(error) = worker.send(work) {
                    tracing::error!("file lease cleanup worker disconnected: {error}");
                }
            }
            Err(error) => tracing::error!("file lease cleanup unavailable: {error:#}"),
        }
    }
}

fn cleanup_retired_lease(retired: RetiredLease) {
    match retired.location {
        CleanupLocation::Remote(location) => {
            let mut leases = match registry().lock() {
                Ok(leases) => leases,
                Err(error) => {
                    tracing::error!("file lease registry poisoned during cleanup: {error}");
                    return;
                }
            };
            if let Some(state) = leases.remote.get_mut(&location) {
                state.managed.remove(&retired.owner);
                if state.owner == retired.owner {
                    state.lease = Weak::new();
                }
                state.managed.retain(|_, lease| lease.strong_count() != 0);
                if !state.retired && state.lease.strong_count() == 0 && state.managed.is_empty() {
                    leases.remote.remove(&location);
                }
            }
            drop(leases);
        }
        CleanupLocation::Local(path) => {
            retire_local_with(&path, retired.owner, || std::fs::remove_file(&path));
        }
    }
}

// Bound immediate retries so a persistent NAS failure cannot monopolize the
// storage worker. Failed owner records remain available for reacquisition and
// namespace reclamation; a new owner always cancels the preceding retirement.
fn retire_local_with(
    path: &Path,
    owner: uuid::Uuid,
    mut unlink: impl FnMut() -> std::io::Result<()>,
) {
    for _ in 0..3 {
        if !cleanup_local_lease(path, owner, &mut unlink) {
            return;
        }
    }
    tracing::error!(
        "immutable file cleanup exhausted three attempts; owner retained: {}",
        path.display()
    );
}

fn cleanup_local_lease(
    path: &Path,
    owner: uuid::Uuid,
    unlink: impl FnOnce() -> std::io::Result<()>,
) -> bool {
    let gate = {
        let mut leases = match registry().lock() {
            Ok(leases) => leases,
            Err(error) => {
                tracing::error!("file lease registry poisoned during cleanup: {error}");
                return false;
            }
        };
        let Some(state) = leases.local.get_mut(path) else {
            return false;
        };
        // A queued old owner must never unlink a reacquired stable alias. Once
        // cleaning starts, only this generation waits; unrelated storage proceeds.
        if state.owner != owner || state.cleaning.is_some() {
            return false;
        }
        let gate = Arc::new(CleanupGate::default());
        state.cleaning = Some(gate.clone());
        drop(leases);
        gate
    };
    // NAS unlink may stall. No registry or publication barrier is held here.
    let result = match unlink() {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => {
            tracing::error!(
                "failed to release immutable file {}: {error}",
                path.display()
            );
            Err(Arc::<str>::from(error.to_string()))
        }
    };
    match registry().lock() {
        Ok(mut leases) => {
            if leases
                .local
                .get(path)
                .is_some_and(|state| state.owner == owner)
            {
                if result.is_ok() {
                    leases.local.remove(path);
                } else if let Some(state) = leases.local.get_mut(path) {
                    // Keep the expired owner token for bounded worker retries.
                    // Clearing its gate lets acquisitions take a new owner;
                    // subsequent old cleanup will then reject the new token.
                    state.cleaning = None;
                }
            }
            drop(leases);
        }
        Err(error) => tracing::error!("file lease registry poisoned during cleanup: {error}"),
    }
    let retry = result.is_err();
    gate.finish(result);
    retry
}

/// Acquire a stable hardlink before planning or reading a native file.
///
/// Native files under `tables/` use a sibling `.flaredb-scan-leases` directory.
/// Standalone files use their parent directory, keeping links on the source
/// filesystem. Each process owns a separate namespace. On Linux, acquisition
/// reclaims namespaces whose owning process has exited; other platforms retain
/// crash orphans until an operator removes them.
///
/// # Errors
/// Returns an error if the source cannot be resolved or linked, or its immutable
/// generation changes during acquisition.
pub fn acquire_local(path: &Path) -> Result<Arc<FileLease>> {
    acquire_local_snapshot(path, |_| Ok(())).map(|(lease, ())| lease)
}

/// Acquire a file generation and its associated visibility/index snapshot
/// atomically with respect to local retirement and replacement.
///
/// Run this synchronous callback on a blocking worker; it may read sidecars but
/// must not call another registry-locking lease function.
///
/// # Errors
/// Propagates lease acquisition and snapshot callback failures.
pub fn acquire_local_snapshot<T>(
    path: &Path,
    snapshot: impl FnOnce(&FileLease) -> Result<T>,
) -> Result<(Arc<FileLease>, T)> {
    loop {
        // Declaring ownership before the guard keeps callback error/unwind
        // release after unlocking the publication barrier.
        let acquired;
        let mut leases = registry()
            .lock()
            .map_err(|error| anyhow::anyhow!("file lease registry poisoned: {error}"))?;
        acquired = acquire_local_locked(&mut leases, path)?;
        match acquired {
            LocalAcquisition::Ready(lease) => {
                let result = snapshot(&lease);
                drop(leases);
                return result.map(|snapshot| (lease, snapshot));
            }
            LocalAcquisition::Cleaning(gate) => {
                drop(leases);
                // This synchronous API runs on a blocking storage worker. Retry
                // source identity and sidecars together after cleanup completes.
                gate.wait()?;
            }
        }
    }
}

/// Atomically pin all local generations and capture their visibility under the
/// storage publication barrier.
///
/// Callers hold their catalog read lock first.
/// The callback must not acquire another storage lease or catalog lock.
pub fn acquire_local_snapshots<T>(
    paths: &[PathBuf],
    snapshot: impl FnOnce(&[Arc<FileLease>]) -> Result<T>,
) -> Result<(Vec<Arc<FileLease>>, T)> {
    let mut snapshot = Some(snapshot);
    loop {
        let mut acquired = Vec::new();
        let mut leases = registry()
            .lock()
            .map_err(|e| anyhow::anyhow!("lease registry poisoned: {e}"))?;
        let mut cleaning = None;
        let mut error = None;
        for path in paths {
            match acquire_local_locked(&mut leases, path) {
                Ok(LocalAcquisition::Ready(lease)) => acquired.push(lease),
                Ok(LocalAcquisition::Cleaning(gate)) => {
                    cleaning = Some(gate);
                    break;
                }
                Err(e) => {
                    error = Some(e);
                    break;
                }
            }
        }
        if let Some(error) = error {
            drop(leases);
            drop(acquired);
            return Err(error);
        }
        if let Some(gate) = cleaning {
            drop(leases);
            drop(acquired);
            gate.wait()?;
            continue;
        }
        let result = snapshot.take().expect("snapshot callback used once")(&acquired);
        drop(leases);
        return result.map(|value| (acquired, value));
    }
}

fn acquire_local_locked(leases: &mut Leases, path: &Path) -> Result<LocalAcquisition> {
    // Initialization happens on acquisition's blocking storage worker, never
    // as an unexpected thread creation when an async stream is dropped.
    cleanup_worker()?;
    let source = std::fs::canonicalize(path)
        .with_context(|| format!("resolve immutable file {}", path.display()))?;
    let metadata = std::fs::metadata(&source)?;
    let generation = generation_identity(&source, &metadata)?;
    let root = source
        .ancestors()
        .find(|ancestor| ancestor.file_name().is_some_and(|name| name == "tables"))
        .and_then(Path::parent)
        .or_else(|| source.parent())
        .context("immutable file has no parent directory")?
        .join(".flaredb-scan-leases");
    std::fs::create_dir_all(&root)?;
    if leases.roots.insert(root.clone()) {
        #[cfg(target_os = "linux")]
        if let Err(error) = clean_exited_namespaces(&root) {
            leases.roots.remove(&root);
            return Err(error);
        }
    }
    let namespace = root.join(process_namespace());
    std::fs::create_dir_all(&namespace)?;
    let leased_path = namespace.join(format!("{generation}.parquet"));
    if let Some(state) = leases.local.get(&leased_path) {
        if let Some(gate) = &state.cleaning {
            return Ok(LocalAcquisition::Cleaning(gate.clone()));
        }
        if let Some(lease) = state.lease.upgrade() {
            return Ok(LocalAcquisition::Ready(lease));
        }
    }
    match std::fs::hard_link(&source, &leased_path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(error) => {
            return Err(error)
                .with_context(|| format!("lease immutable file {}", source.display()));
        }
    }
    let linked = std::fs::metadata(&leased_path)?;
    if generation_identity(&source, &linked)? != generation {
        std::fs::remove_file(&leased_path)?;
        anyhow::bail!(
            "immutable file changed while acquiring lease: {}",
            source.display()
        );
    }
    let lease = Arc::new(FileLease {
        lifetime: None,
        owner: uuid::Uuid::new_v4(),
        identity: LeaseIdentity::Local {
            path: leased_path.clone(),
            source,
            generation,
        },
    });
    leases.local.insert(
        leased_path,
        LocalState {
            lease: Arc::downgrade(&lease),
            owner: lease.owner,
            cleaning: None,
        },
    );
    Ok(LocalAcquisition::Ready(lease))
}

fn process_namespace() -> &'static str {
    static NAMESPACE: OnceLock<String> = OnceLock::new();
    NAMESPACE.get_or_init(|| format!("{}_{}", std::process::id(), uuid::Uuid::new_v4()))
}

/// Reclaim the lease namespaces of processes that have exited.
///
/// Linux only: `/proc` is what proves a process is gone. Returns a `Result`
/// so the Linux caller can fail the acquisition that first saw the shared
/// lease root, exactly as before; the Linux body is that caller's whole
/// implementation, so gating the function mirrors the body it wraps.
#[cfg(target_os = "linux")]
fn clean_exited_namespaces(root: &Path) -> Result<()> {
    for entry in std::fs::read_dir(root)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some((pid, instance)) = name.to_str().and_then(|name| name.split_once('_')) else {
            continue;
        };
        let Ok(pid) = pid.parse::<u32>() else {
            continue;
        };
        if uuid::Uuid::parse_str(instance).is_err() || !entry.file_type()?.is_dir() {
            continue;
        }
        // A live process owns its namespace even when every current lease has
        // completed. Never let one server retire another server's hardlinks.
        if Path::new("/proc").join(pid.to_string()).try_exists()? {
            continue;
        }
        std::fs::remove_dir_all(entry.path()).with_context(|| {
            format!(
                "reclaim exited-process file leases in {}",
                entry.path().display()
            )
        })?;
    }
    Ok(())
}

/// Capture a source's immutable generation when constructing its storage view.
///
/// A provider checks this against its eventual lease to reject stale file/row
/// visibility pairings after compaction replacement.
///
/// # Errors
/// Returns an error if the source cannot be resolved.
pub fn local_generation(path: &Path) -> Result<String> {
    let source = std::fs::canonicalize(path)
        .with_context(|| format!("resolve immutable file generation {}", path.display()))?;
    generation_identity(&source, &std::fs::metadata(&source)?)
}

fn generation_identity(source: &Path, metadata: &std::fs::Metadata) -> Result<String> {
    let mut hash = Sha256::new();
    hash.update(source.as_os_str().as_encoded_bytes());
    hash.update(metadata.len().to_le_bytes());
    hash.update(format!("{:?}", metadata.modified()?));
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        hash.update(metadata.dev().to_le_bytes());
        hash.update(metadata.ino().to_le_bytes());
    }
    Ok(format!("{:x}", hash.finalize()))
}

/// Original storage location used to invalidate decoded-cache generations.
/// The reader and cache key still use the immutable hardlink path.
///
/// # Errors
/// Returns an error if the registry is poisoned.
pub fn original_location(path: &Path) -> Result<Option<PathBuf>> {
    let leases = registry()
        .lock()
        .map_err(|error| anyhow::anyhow!("file lease registry poisoned: {error}"))?;
    let lease = leases
        .local
        .get(path)
        .and_then(|state| state.lease.upgrade());
    drop(leases);
    Ok(lease.and_then(|lease| match &lease.identity {
        LeaseIdentity::Local { source, .. } => Some(source.clone()),
        LeaseIdentity::Remote(_) => None,
    }))
}

/// Serialize local retirement/replacement with generation acquisition.
///
/// # Errors
/// Propagates registry poisoning and filesystem mutation failures.
pub fn with_local_mutation<T>(mutation: impl FnOnce() -> Result<T>) -> Result<T> {
    let _guard = registry()
        .lock()
        .map_err(|error| anyhow::anyhow!("file lease registry poisoned: {error}"))?;
    mutation()
}

/// Acquire ownership of a versioned remote object before scan planning.
///
/// # Errors
/// Fails if physical retirement has already started, or the registry is poisoned.
pub fn acquire_remote(location: &str) -> Result<Arc<FileLease>> {
    let mut leases = registry()
        .lock()
        .map_err(|error| anyhow::anyhow!("file lease registry poisoned: {error}"))?;
    let result = acquire_remote_locked(&mut leases, location);
    drop(leases);
    result
}

/// Bind a remote object lease to a snapshot of local visibility and index state
/// atomically with respect to storage replacement.
///
/// Run the callback on a blocking worker. It must not call another lease API
/// that locks the registry. Async remote metadata loading happens separately
/// while holding the returned lease.
///
/// # Errors
/// Propagates lease acquisition and snapshot callback failures.
pub fn acquire_remote_snapshot<T>(
    location: &str,
    snapshot: impl FnOnce(&FileLease) -> Result<T>,
) -> Result<(Arc<FileLease>, T)> {
    let lease;
    let mut leases = registry()
        .lock()
        .map_err(|error| anyhow::anyhow!("file lease registry poisoned: {error}"))?;
    lease = acquire_remote_locked(&mut leases, location)?;
    let result = snapshot(&lease);
    drop(leases);
    result.map(|snapshot| (lease, snapshot))
}

fn acquire_remote_locked(leases: &mut Leases, location: &str) -> Result<Arc<FileLease>> {
    cleanup_worker()?;
    let state = leases.remote.entry(location.to_owned()).or_default();
    anyhow::ensure!(!state.retired, "immutable object has retired: {location}");
    if let Some(lease) = state.lease.upgrade() {
        return Ok(lease);
    }
    let lease = Arc::new(FileLease {
        lifetime: None,
        owner: uuid::Uuid::new_v4(),
        identity: LeaseIdentity::Remote(location.to_owned()),
    });
    state.lease = Arc::downgrade(&lease);
    state.owner = lease.owner;
    Ok(lease)
}

/// Acquire an additional process-local lease bound to the execution entry's
/// original token.
///
/// This API never creates or extends a lifetime. Storage reads
/// and output publication still require that same token at every guarded seam.
pub fn acquire_remote_managed(
    location: &str,
    lifetime: &Arc<crate::read_lifetime::ReadLifetime>,
) -> Result<Arc<FileLease>> {
    lifetime.check()?;
    anyhow::ensure!(
        lifetime.is_managed(),
        "managed remote lease requires a bounded lifetime"
    );
    let lease;
    {
        let mut leases = registry()
            .lock()
            .map_err(|error| anyhow::anyhow!("file lease registry poisoned: {error}"))?;
        lease = acquire_remote_managed_locked(&mut leases, location, lifetime)?;
    }
    lifetime.check()?;
    Ok(lease)
}

/// Capture visibility atomically with managed acquisition.
///
/// Callers hold the native catalog lock first. Callback failures after expiry normalize to the
/// original typed lifetime error, and never refresh admission.
pub fn acquire_remote_snapshot_managed<T>(
    location: &str,
    lifetime: &Arc<crate::read_lifetime::ReadLifetime>,
    snapshot: impl FnOnce(&FileLease) -> Result<T>,
) -> Result<(Arc<FileLease>, T)> {
    lifetime.check()?;
    anyhow::ensure!(
        lifetime.is_managed(),
        "managed remote lease requires a bounded lifetime"
    );
    let lease;
    let result;
    {
        let mut leases = registry()
            .lock()
            .map_err(|error| anyhow::anyhow!("file lease registry poisoned: {error}"))?;
        lease = acquire_remote_managed_locked(&mut leases, location, lifetime)?;
        result = snapshot(&lease);
    }
    lifetime.check()?;
    result.map(|value| (lease, value))
}

fn acquire_remote_managed_locked(
    leases: &mut Leases,
    location: &str,
    lifetime: &Arc<crate::read_lifetime::ReadLifetime>,
) -> Result<Arc<FileLease>> {
    lifetime.check()?;
    cleanup_worker()?;
    let state = leases.remote.entry(location.to_owned()).or_default();
    anyhow::ensure!(!state.retired, "immutable object has retired: {location}");
    state.managed.retain(|_, lease| lease.strong_count() != 0);
    let lease = Arc::new(FileLease {
        identity: LeaseIdentity::Remote(location.to_owned()),
        owner: uuid::Uuid::new_v4(),
        lifetime: Some(Arc::clone(lifetime)),
    });
    state.managed.insert(lease.owner, Arc::downgrade(&lease));
    Ok(lease)
}

/// Canonical physical S3 endpoint namespace, independent of access credentials.
///
/// Ordinary AWS service endpoint aliases share a namespace within their AWS
/// partition. Custom endpoints retain scheme, host, nondefault port and base
/// path. Endpoint userinfo, query and fragment are unsupported: rejecting them
/// avoids merging namespaces selected by unrecognized routing parameters.
///
/// # Errors
/// Returns an error for missing endpoints, unsupported schemes or URL forms.
pub fn remote_store_authority(endpoint: &str) -> Result<String> {
    if endpoint == "memory://" {
        return Ok("memory://".to_owned());
    }
    let url = url::Url::parse(endpoint).context("invalid remote storage endpoint URL")?;
    anyhow::ensure!(
        url.host_str().is_some(),
        "remote storage endpoint requires a host"
    );
    anyhow::ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none(),
        "unsupported remote storage endpoint URL form"
    );
    if matches!(url.scheme(), "http" | "https")
        && url.port().is_none()
        && matches!(url.path(), "" | "/")
        && let Some(partition) = aws_s3_partition(url.host_str().unwrap_or_default())
    {
        return Ok(format!("aws:s3:{partition}"));
    }
    Ok(url.as_str().trim_end_matches('/').to_owned())
}

/// Physical authority for native storage, including its process-local memory store.
///
/// The object-store cache retains the in-memory store `Arc`, so its allocation
/// identity stays stable while leases and retirement queues can reference it.
/// HTTP endpoints continue to ignore authentication credentials.
///
/// # Errors
/// Returns an error when the endpoint or configured storage cannot be resolved.
pub fn remote_store_config_authority(
    config: &crate::object_storage::ObjectStorageConfig,
) -> Result<String> {
    if config.endpoint == crate::object_storage::IN_MEMORY_ENDPOINT {
        let store = crate::object_storage::build_object_store(config)?;
        let pointer = Arc::as_ptr(&store).cast::<()>();
        let mut digest = Sha256::new();
        digest.update(format!("{pointer:p}").as_bytes());
        return Ok(format!("native-memory:{:x}", digest.finalize()));
    }
    remote_store_authority(&config.endpoint)
}

fn aws_s3_partition(host: &str) -> Option<&'static str> {
    let (service, china) = host.strip_suffix(".amazonaws.com.cn").map_or_else(
        || {
            host.strip_suffix(".amazonaws.com")
                .map(|service| (service, false))
        },
        |service| Some((service, true)),
    )?;
    if matches!(service, "s3" | "s3-accelerate" | "s3-accelerate.dualstack") {
        return Some(if china { "aws-cn" } else { "aws" });
    }
    let region = [
        "s3-fips.dualstack.",
        "s3.dualstack.",
        "s3-fips.",
        "s3.",
        "s3-",
    ]
    .into_iter()
    .find_map(|prefix| service.strip_prefix(prefix))?;
    let pieces: Vec<_> = region.split('-').collect();
    let gov = region.starts_with("us-gov-");
    if pieces.len() != if gov { 4 } else { 3 }
        || pieces.first().is_none_or(|piece| piece.len() != 2)
        || pieces.last().is_none_or(|piece| {
            piece.is_empty() || !piece.bytes().all(|byte| byte.is_ascii_digit())
        })
        || pieces[..pieces.len() - 1]
            .iter()
            .any(|piece| piece.is_empty() || !piece.bytes().all(|byte| byte.is_ascii_lowercase()))
    {
        return None;
    }
    Some(if china {
        "aws-cn"
    } else if gov {
        "aws-us-gov"
    } else {
        "aws"
    })
}

/// Opaque registry key binding an immutable object URL to its physical store.
/// The original URL remains the object-store deletion and cache identity.
#[must_use]
pub fn scoped_remote_key(authority: &str, location: &str) -> String {
    let mut digest = Sha256::new();
    digest.update(authority.len().to_le_bytes());
    digest.update(authority.as_bytes());
    digest.update(location.len().to_le_bytes());
    digest.update(location.as_bytes());
    format!("remote-scoped:{:x}", digest.finalize())
}

/// Atomically prohibit new acquisitions if no query owns this remote object.
/// Retirement queues retry later when this returns `false`.
///
/// # Errors
/// Returns an error if the registry is poisoned.
pub fn try_retire_remote(location: &str) -> Result<bool> {
    let mut leases = registry()
        .lock()
        .map_err(|error| anyhow::anyhow!("file lease registry poisoned: {error}"))?;
    let state = leases.remote.entry(location.to_owned()).or_default();
    if state.lease.strong_count() != 0 {
        return Ok(false);
    }
    // Managed owners carry the original non-extendable execution token.
    // Retained physical-plan Arcs and late CPU tasks cannot prolong protection.
    state.managed.retain(|_, owner| {
        owner.upgrade().is_some_and(|lease| {
            lease
                .lifetime
                .as_ref()
                .is_none_or(|lifetime| lifetime.check().is_ok())
        })
    });
    if !state.managed.is_empty() {
        return Ok(false);
    }
    state.retired = true;
    drop(leases);
    Ok(true)
}

/// Release a retirement marker after object deletion has finished.
///
/// Readers already selected after retirement must still validate object-store
/// identity; an absent object fails during scan planning. The marker exists to
/// prevent acquisitions racing the deletion, rather than accumulating a
/// permanent in-memory catalog of every retired object.
///
/// # Errors
/// Returns an error if the registry is poisoned or retirement was not started.
pub fn finish_remote_retirement(location: &str) -> Result<()> {
    let mut leases = registry()
        .lock()
        .map_err(|error| anyhow::anyhow!("file lease registry poisoned: {error}"))?;
    anyhow::ensure!(
        leases
            .remote
            .get(location)
            .is_some_and(|state| state.retired),
        "remote retirement was not started: {location}"
    );
    leases.remote.remove(location);
    drop(leases);
    Ok(())
}

/// Worker-local plan ownership; storage controls the files' actual lifetime.
#[derive(Debug)]
pub struct LeaseExec {
    inner: Arc<dyn ExecutionPlan>,
    leases: Vec<Arc<FileLease>>,
}

impl LeaseExec {
    #[must_use]
    pub fn wrap(
        inner: Arc<dyn ExecutionPlan>,
        leases: Vec<Arc<FileLease>>,
    ) -> Arc<dyn ExecutionPlan> {
        if leases.is_empty() {
            return inner;
        }
        Arc::new(Self { inner, leases })
    }
}

impl DisplayAs for LeaseExec {
    fn fmt_as(&self, _format: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "LeaseExec: files={}", self.leases.len())
    }
}

impl ExecutionPlan for LeaseExec {
    fn name(&self) -> &'static str {
        "LeaseExec"
    }
    fn apply_expressions(
        &self,
        _visit: &mut dyn FnMut(
            &Arc<dyn PhysicalExpr>,
        ) -> datafusion::common::Result<TreeNodeRecursion>,
    ) -> datafusion::common::Result<TreeNodeRecursion> {
        // Expressions belong to the child, which normal plan traversal visits.
        Ok(TreeNodeRecursion::Continue)
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.inner.properties()
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.inner]
    }
    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(datafusion::common::DataFusionError::Internal(
                "LeaseExec requires one child".into(),
            ));
        }
        let inner = children.remove(0);
        Ok(Self::wrap(inner, self.leases.clone()))
    }
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion::common::Result<SendableRecordBatchStream> {
        let stream = self.inner.execute(partition, context)?;
        let schema = stream.schema();
        let leased = futures::stream::try_unfold(
            (stream, self.leases.clone()),
            |(mut stream, leases)| async move {
                Ok(stream
                    .try_next()
                    .await?
                    .map(|batch| (batch, (stream, leases))))
            },
        );
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, leased)))
    }
    fn partition_statistics(
        &self,
        partition: Option<usize>,
    ) -> datafusion::common::Result<Arc<datafusion::common::Statistics>> {
        StatisticsContext::new().compute(
            self.inner.as_ref(),
            &StatisticsArgs::new().with_partition(partition),
        )
    }
    fn statistics_from_inputs(
        &self,
        inputs: &[Arc<datafusion::common::Statistics>],
        _args: &StatisticsArgs,
    ) -> datafusion::common::Result<Arc<datafusion::common::Statistics>> {
        inputs.first().cloned().ok_or_else(|| {
            datafusion::common::DataFusionError::Internal(
                "LeaseExec requires child statistics".into(),
            )
        })
    }
    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }
    fn metrics(&self) -> Option<datafusion::physical_plan::metrics::MetricsSet> {
        self.inner.metrics()
    }
    fn cardinality_effect(&self) -> datafusion::physical_plan::execution_plan::CardinalityEffect {
        datafusion::physical_plan::execution_plan::CardinalityEffect::Equal
    }
    fn with_new_state(
        &self,
        state: Arc<dyn std::any::Any + Send + Sync>,
    ) -> Option<Arc<dyn ExecutionPlan>> {
        self.inner
            .with_new_state(state)
            .map(|inner| Self::wrap(inner, self.leases.clone()))
    }
    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }
    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }
    fn supports_limit_pushdown(&self) -> bool {
        true
    }
    fn fetch(&self) -> Option<usize> {
        self.inner.fetch()
    }
    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        self.inner
            .with_fetch(limit)
            .map(|inner| Self::wrap(inner, self.leases.clone()))
    }
    fn with_preserve_order(&self, preserve: bool) -> Option<Arc<dyn ExecutionPlan>> {
        self.inner
            .with_preserve_order(preserve)
            .map(|inner| Self::wrap(inner, self.leases.clone()))
    }
    fn repartitioned(
        &self,
        partitions: usize,
        config: &ConfigOptions,
    ) -> datafusion::common::Result<Option<Arc<dyn ExecutionPlan>>> {
        Ok(self
            .inner
            .repartitioned(partitions, config)?
            .map(|inner| Self::wrap(inner, self.leases.clone())))
    }
    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> datafusion::common::Result<Option<Arc<dyn ExecutionPlan>>> {
        Ok(self
            .inner
            .try_swapping_with_projection(projection)?
            .map(|inner| Self::wrap(inner, self.leases.clone())))
    }
    fn gather_filters_for_pushdown(
        &self,
        _phase: FilterPushdownPhase,
        filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> datafusion::common::Result<FilterDescription> {
        FilterDescription::from_children(filters, &self.children())
    }
    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
    ) -> datafusion::common::Result<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        Ok(self
            .inner
            .try_pushdown_sort(order)?
            .map(|inner| Self::wrap(inner, self.leases.clone())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::physical_plan::empty::EmptyExec;
    use futures::StreamExt;

    fn wait_for_cleanup() {
        let (completed, receiver) = std::sync::mpsc::channel();
        cleanup_worker()
            .expect("cleanup worker")
            .send(CleanupWork::Barrier(completed))
            .expect("queue completion barrier");
        receiver.recv().expect("storage cleanup completed");
    }

    fn source_fixture() -> (tempfile::TempDir, PathBuf) {
        let root = tempfile::tempdir().expect("temporary root");
        let source = root.path().join("tables/events/segment/data.parquet");
        std::fs::create_dir_all(source.parent().expect("parent")).expect("segment directory");
        std::fs::write(&source, b"original immutable generation").expect("source file");
        (root, source)
    }

    #[test]
    fn retention_and_drop_preserve_file_until_final_lease_release() {
        for remove_table in [false, true] {
            let (root, source) = source_fixture();
            let lease = acquire_local(&source).expect("lease");
            let second = acquire_local(&source).expect("shared lease");
            assert!(Arc::ptr_eq(&lease, &second));
            let path = lease.path().expect("local lease").to_path_buf();
            let retired = if remove_table {
                root.path().join("tables/events")
            } else {
                source.parent().expect("segment").to_path_buf()
            };
            std::fs::remove_dir_all(retired).expect("retire directory");
            assert_eq!(
                std::fs::read(&path).expect("resume read"),
                b"original immutable generation"
            );
            drop(lease);
            assert!(path.exists(), "other query still owns file");
            drop(second);
            wait_for_cleanup();
            assert!(!path.exists(), "last query releases file blocks");
        }
    }

    #[test]
    fn queued_cleanup_cannot_unlink_reacquired_generation_or_block_stream_drop() {
        let (_root, source) = source_fixture();
        let lease = acquire_local(&source).expect("first query");
        let path = lease.path().expect("local lease").to_path_buf();
        let mut leases = registry().lock().expect("storage mutation barrier");
        // EOF/cancellation can run while a storage mutation owns the barrier.
        // Drop must only enqueue, rather than wait for this same mutex.
        drop(lease);
        let LocalAcquisition::Ready(reopened) =
            acquire_local_locked(&mut leases, &source).expect("reopen before queued cleanup")
        else {
            panic!("worker cannot begin cleanup while registry is held");
        };
        drop(leases);
        wait_for_cleanup();
        assert!(
            path.exists(),
            "preceding query cleanup cannot delete the new owner alias"
        );
        assert_eq!(
            std::fs::read(&path).expect("reopened immutable generation"),
            b"original immutable generation"
        );
        drop(reopened);
        wait_for_cleanup();
        assert!(
            !path.exists(),
            "final current owner releases the generation"
        );
    }

    #[test]
    fn slow_unlink_waits_only_for_same_generation_and_wakes_on_error() {
        for fail_unlink in [false, true] {
            let (_root, source) = source_fixture();
            let (_other_root, other_source) = source_fixture();
            let lease = acquire_local(&source).expect("first query");
            let alias = lease.path().expect("alias").to_path_buf();
            let owner = lease.owner;
            let (started, started_rx) = std::sync::mpsc::channel();
            let (release, release_rx) = std::sync::mpsc::channel();
            let cleanup_alias = alias.clone();
            let cleanup = std::thread::spawn(move || {
                cleanup_local_lease(&cleanup_alias, owner, || {
                    started.send(()).expect("announce stalled NAS unlink");
                    release_rx.recv().expect("resume unlink");
                    if fail_unlink {
                        Err(std::io::Error::new(
                            std::io::ErrorKind::PermissionDenied,
                            "injected unlink failure",
                        ))
                    } else {
                        std::fs::remove_file(&cleanup_alias)
                    }
                });
            });
            started_rx
                .recv()
                .expect("cleanup marked generation cleaning");
            // Query cancellation while NAS cleanup is stalled only queues work.
            drop(lease);
            wait_for_cleanup();
            let gate = {
                let mut leases = registry().lock().expect("registry remains available");
                let LocalAcquisition::Cleaning(gate) = acquire_local_locked(&mut leases, &source)
                    .expect("same generation reports cleanup gate")
                else {
                    panic!("same generation must not reuse alias during unlink");
                };
                gate
            };
            let independent = acquire_local(&other_source)
                .expect("unrelated generation can acquire during NAS unlink");
            assert!(independent.path().expect("independent alias").exists());
            with_local_mutation(|| Ok(())).expect("publication barrier remains available");
            let waiting_source = source.clone();
            let waiter = std::thread::spawn(move || {
                gate.wait()?;
                acquire_local_snapshot(&waiting_source, |lease| {
                    std::fs::read(lease.path().expect("local alias")).map_err(Into::into)
                })
            });
            release.send(()).expect("release stalled unlink");
            cleanup.join().expect("storage cleanup exits");
            let reacquired = waiter.join().expect("same-generation waiter exits");
            if fail_unlink {
                assert!(
                    reacquired.is_err(),
                    "cleanup failure wakes and fails waiter"
                );
                assert!(alias.exists(), "failed unlink keeps filesystem blocks");
                let retry =
                    acquire_local(&source).expect("later acquisition retries failed cleanup");
                assert_eq!(retry.path(), Some(alias.as_path()));
                drop(retry);
            } else {
                let (reopened, contents) =
                    reacquired.expect("retry full generation and snapshot after unlink");
                assert_eq!(
                    reopened.path(),
                    Some(alias.as_path()),
                    "stable cache alias survives sequential queries"
                );
                assert_eq!(contents, b"original immutable generation");
                drop(reopened);
            }
            drop(independent);
            wait_for_cleanup();
            assert!(!alias.exists(), "final current owner releases alias");
        }
    }

    #[test]
    fn failed_unlink_owner_is_retained_and_transient_failure_recovers_without_reacquisition() {
        let (_root, source) = source_fixture();
        let lease = acquire_local(&source).expect("query lease");
        let path = lease.path().expect("alias").to_path_buf();
        let mut attempts = 0;
        retire_local_with(&path, lease.owner, || {
            attempts += 1;
            if attempts == 1 {
                let leases = registry()
                    .lock()
                    .expect("registry available during failed unlink");
                assert_eq!(
                    leases.local.get(&path).expect("owner token retained").owner,
                    lease.owner
                );
                drop(leases);
                Err(std::io::Error::new(
                    std::io::ErrorKind::Interrupted,
                    "transient NAS failure",
                ))
            } else {
                std::fs::remove_file(&path)
            }
        });
        assert_eq!(
            attempts, 2,
            "storage worker retries transient unlink failure"
        );
        assert!(!path.exists(), "retry frees blocks without a new query");
        assert!(
            !registry()
                .lock()
                .expect("registry")
                .local
                .contains_key(&path)
        );
        drop(lease);
        wait_for_cleanup();

        let lease = acquire_local(&source).expect("second generation owner");
        let path = lease.path().expect("alias").to_path_buf();
        let mut attempts = 0;
        retire_local_with(&path, lease.owner, || {
            attempts += 1;
            Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "persistent NAS failure",
            ))
        });
        assert_eq!(attempts, 3, "persistent failure has bounded worker cost");
        let mut leases = registry().lock().expect("registry");
        let state = leases
            .local
            .get(&path)
            .expect("failed retirement still has owner record");
        assert_eq!(state.owner, lease.owner);
        assert!(
            state.cleaning.is_none(),
            "waiters are released after failure"
        );
        // Simulate a retired lease rather than a still-running query before
        // reacquisition; cancellation remains nonblocking under the barrier.
        drop(lease);
        let LocalAcquisition::Ready(reopened) = acquire_local_locked(&mut leases, &source)
            .expect("reacquire alias after persistent failure")
        else {
            panic!("failed cleanup must release its generation gate");
        };
        drop(leases);
        drop(reopened);
        wait_for_cleanup();
        assert!(!path.exists());
    }

    #[test]
    fn generation_cache_identity_is_stable_after_release_and_tracks_original_location() {
        let (_root, source) = source_fixture();
        let generation = local_generation(&source).expect("storage view generation");
        let lease = acquire_local(&source).expect("first query");
        assert_eq!(lease.generation(), Some(generation.as_str()));
        let path = lease.path().expect("local lease").to_path_buf();
        assert_eq!(
            original_location(&path).expect("cache invalidation location"),
            Some(source.clone())
        );
        drop(lease);
        wait_for_cleanup();
        assert!(!path.exists());
        let lease = acquire_local(&source).expect("subsequent query");
        assert_eq!(
            lease.path(),
            Some(path.as_path()),
            "cache key survives between queries of unchanged storage"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn acquisition_reclaims_exited_process_and_preserves_live_peer_namespace() {
        let (root, source) = source_fixture();
        let leases = root.path().join(".flaredb-scan-leases");
        let exited = leases.join(format!("{}_{}", u32::MAX, uuid::Uuid::new_v4()));
        let live = leases.join(format!("{}_{}", std::process::id(), uuid::Uuid::new_v4()));
        for directory in [&exited, &live] {
            std::fs::create_dir_all(directory).expect("peer namespace");
            std::fs::hard_link(&source, directory.join("data.parquet")).expect("peer snapshot");
        }
        let _lease = acquire_local(&source).expect("query lease");
        assert!(!exited.exists(), "crash-retained disk blocks are reclaimed");
        assert!(
            live.join("data.parquet").exists(),
            "live peers keep their own snapshots"
        );
    }

    #[test]
    fn compaction_replacement_keeps_generations_separate() {
        let (_root, source) = source_fixture();
        let original = acquire_local(&source).expect("original lease");
        let old_path = original.path().expect("local lease").to_path_buf();
        let segment = source.parent().expect("segment");
        let backup = segment.with_extension("old");
        with_local_mutation(|| {
            std::fs::rename(segment, &backup)?;
            std::fs::create_dir_all(segment)?;
            std::fs::write(&source, b"replacement")?;
            Ok(())
        })
        .expect("replace generation");
        std::fs::remove_dir_all(backup).expect("retire original");
        let replacement = acquire_local(&source).expect("replacement lease");
        assert_ne!(original.path(), replacement.path());
        assert_eq!(
            std::fs::read(&old_path).expect("old generation"),
            b"original immutable generation"
        );
        assert_eq!(
            std::fs::read(replacement.path().expect("local lease")).expect("new generation"),
            b"replacement"
        );
    }

    #[test]
    fn remote_authority_normalizes_endpoints_without_merging_custom_namespaces() {
        assert_eq!(
            remote_store_authority("https://STORE.example:443/").unwrap(),
            remote_store_authority("https://store.example").unwrap()
        );
        assert_eq!(
            remote_store_authority("http://STORE.example:80/namespace/").unwrap(),
            remote_store_authority("http://store.example/namespace").unwrap()
        );
        assert_ne!(
            remote_store_authority("https://store.example:9443").unwrap(),
            remote_store_authority("https://store.example").unwrap()
        );
        assert_ne!(
            remote_store_authority("https://store.example/first").unwrap(),
            remote_store_authority("https://store.example/second").unwrap()
        );
        for endpoint in [
            "https://s3.amazonaws.com",
            "https://s3.us-west-2.amazonaws.com/",
            "https://s3.dualstack.eu-west-1.amazonaws.com",
            "https://s3-fips.us-east-1.amazonaws.com",
            "https://s3-us-east-1.amazonaws.com",
            "https://s3-accelerate.amazonaws.com",
        ] {
            assert_eq!(remote_store_authority(endpoint).unwrap(), "aws:s3:aws");
        }
        assert_eq!(
            remote_store_authority("https://s3.cn-north-1.amazonaws.com.cn").unwrap(),
            "aws:s3:aws-cn"
        );
        assert_eq!(
            remote_store_authority("https://s3.us-gov-west-1.amazonaws.com").unwrap(),
            "aws:s3:aws-us-gov"
        );
        assert_ne!(
            remote_store_authority("https://bucket.s3.us-west-2.amazonaws.com").unwrap(),
            "aws:s3:aws"
        );
    }

    #[test]
    fn unsupported_remote_endpoint_forms_fail_without_echoing_credentials() {
        for endpoint in [
            "",
            "https://user:never-print@store.example/",
            "https://store.example/?routing=never-print",
            "https://store.example/#never-print",
        ] {
            let error = remote_store_authority(endpoint).expect_err("unsupported endpoint form");
            assert!(!format!("{error:#}").contains("never-print"));
        }
    }

    #[test]
    fn native_memory_authority_tracks_actual_store_instance() {
        let original = crate::object_storage::ObjectStorageConfig {
            endpoint: crate::object_storage::IN_MEMORY_ENDPOINT.to_owned(),
            bucket: format!("authority-{}", uuid::Uuid::new_v4()),
            access_key_id: "original".to_owned(),
            secret_access_key: "secret".to_owned(),
            region: "us-east-1".to_owned(),
            allow_http: true,
        };
        let same = original.clone();
        let mut separate = original.clone();
        separate.access_key_id = "different".to_owned();
        let original_store = crate::object_storage::build_object_store(&original).unwrap();
        let same_store = crate::object_storage::build_object_store(&same).unwrap();
        let separate_store = crate::object_storage::build_object_store(&separate).unwrap();
        assert!(Arc::ptr_eq(&original_store, &same_store));
        assert!(!Arc::ptr_eq(&original_store, &separate_store));
        let original_authority = remote_store_config_authority(&original).unwrap();
        assert_eq!(
            original_authority,
            remote_store_config_authority(&same).unwrap()
        );
        let separate_authority = remote_store_config_authority(&separate).unwrap();
        assert_ne!(original_authority, separate_authority);
        let location = format!("s3://{}/file.parquet", original.bucket);
        let original_key = scoped_remote_key(&original_authority, &location);
        let separate_key = scoped_remote_key(&separate_authority, &location);
        let lease = acquire_remote(&original_key).unwrap();
        assert!(!try_retire_remote(&original_key).unwrap());
        assert!(try_retire_remote(&separate_key).unwrap());
        finish_remote_retirement(&separate_key).unwrap();
        drop(lease);
        assert!(try_retire_remote(&original_key).unwrap());
        finish_remote_retirement(&original_key).unwrap();
    }

    #[test]
    fn scoped_remote_retirement_isolates_endpoints_and_joins_credential_rotation() {
        let first = crate::object_storage::ObjectStorageConfig {
            endpoint: "https://STORE.example:443/".to_owned(),
            bucket: "shared".to_owned(),
            access_key_id: "first-credential".to_owned(),
            secret_access_key: "first-secret".to_owned(),
            region: "us-east-1".to_owned(),
            allow_http: false,
        };
        let mut rotated = first.clone();
        rotated.endpoint = "https://store.example".to_owned();
        rotated.access_key_id = "different-credential".to_owned();
        rotated.secret_access_key = "different-secret".to_owned();
        let location = format!("s3://shared/{}", uuid::Uuid::new_v4());
        let first_key =
            scoped_remote_key(&remote_store_config_authority(&first).unwrap(), &location);
        let rotated_key =
            scoped_remote_key(&remote_store_config_authority(&rotated).unwrap(), &location);
        assert_eq!(
            first_key, rotated_key,
            "credentials do not select physical storage"
        );
        let unrelated_key = scoped_remote_key(
            &remote_store_authority("https://other.example").unwrap(),
            &location,
        );
        let original = acquire_remote(&first_key).unwrap();
        let rotated = acquire_remote(&rotated_key).unwrap();
        assert!(Arc::ptr_eq(&original, &rotated));
        assert!(!try_retire_remote(&rotated_key).unwrap());
        assert!(
            try_retire_remote(&unrelated_key).unwrap(),
            "another endpoint has independent retirement"
        );
        finish_remote_retirement(&unrelated_key).unwrap();
        drop(rotated);
        assert!(!try_retire_remote(&first_key).unwrap());
        drop(original);
        assert!(try_retire_remote(&first_key).unwrap());
        finish_remote_retirement(&first_key).unwrap();
    }

    #[derive(Debug)]
    struct LeaseClock(std::sync::atomic::AtomicU64);
    impl crate::read_lifetime::ReaderClock for LeaseClock {
        fn now_ns(&self) -> std::result::Result<u64, crate::read_lifetime::ReadLifetimeError> {
            Ok(self.0.load(std::sync::atomic::Ordering::SeqCst))
        }
    }

    #[test]
    fn expired_plan_arcs_do_not_pin_managed_remote_objects_but_other_owners_do() {
        use crate::read_lifetime::ReadLifetime;
        use std::sync::atomic::Ordering;
        let key = format!("managed-expiry-{}", uuid::Uuid::new_v4());
        let clock = Arc::new(LeaseClock(std::sync::atomic::AtomicU64::new(0)));
        let first =
            ReadLifetime::with_clock(std::time::Duration::from_millis(10), clock.clone()).unwrap();
        let second =
            ReadLifetime::with_clock(std::time::Duration::from_millis(20), clock.clone()).unwrap();
        let first_lease = acquire_remote_managed(&key, &first).unwrap();
        let second_lease = acquire_remote_managed(&key, &second).unwrap();
        let schema = Arc::new(Schema::empty());
        let retained_expired_plan =
            LeaseExec::wrap(Arc::new(EmptyExec::new(schema)), vec![first_lease]);
        let unmanaged = acquire_remote(&key).unwrap();
        clock.0.store(10_000_000, Ordering::SeqCst);
        assert!(
            !try_retire_remote(&key).unwrap(),
            "unmanaged and second query still protect the object"
        );
        drop(unmanaged);
        wait_for_cleanup();
        assert!(
            !try_retire_remote(&key).unwrap(),
            "another original unexpired token still protects its shared key"
        );
        clock.0.store(20_000_000, Ordering::SeqCst);
        assert!(
            try_retire_remote(&key).unwrap(),
            "expired plan and lease Arcs cannot veto reclamation"
        );
        assert!(Arc::strong_count(&retained_expired_plan) > 0);
        assert!(Arc::strong_count(&second_lease) > 0);
        assert!(acquire_remote_managed(&key, &first).is_err());
        finish_remote_retirement(&key).unwrap();
        drop(second_lease);
        drop(retained_expired_plan);
    }

    #[test]
    fn managed_snapshot_normalizes_late_callback_errors_and_rejects_unbounded_tokens() {
        use crate::read_lifetime::{ReadLifetime, ReadLifetimeError};
        use std::sync::atomic::Ordering;
        let key = format!("managed-callback-{}", uuid::Uuid::new_v4());
        assert!(acquire_remote_managed(&key, &ReadLifetime::unmanaged()).is_err());
        let clock = Arc::new(LeaseClock(std::sync::atomic::AtomicU64::new(0)));
        let lifetime =
            ReadLifetime::with_clock(std::time::Duration::from_millis(10), clock.clone()).unwrap();
        let result: Result<(Arc<FileLease>, ())> =
            acquire_remote_snapshot_managed(&key, &lifetime, |_| {
                clock.0.store(10_000_000, Ordering::SeqCst);
                anyhow::bail!("late missing file must not surface as corruption")
            });
        let error = result.unwrap_err();
        assert_eq!(
            error.downcast_ref::<ReadLifetimeError>(),
            Some(&ReadLifetimeError::DeadlineExceeded)
        );
        assert!(try_retire_remote(&key).unwrap());
        finish_remote_retirement(&key).unwrap();
    }

    #[test]
    fn remote_retirement_waits_for_all_queries_and_rejects_new_acquisitions() {
        let location = format!("s3://test/{}", uuid::Uuid::new_v4());
        let lease = acquire_remote(&location).expect("remote lease");
        let another = acquire_remote(&location).expect("second query");
        assert!(!try_retire_remote(&location).expect("retirement check"));
        drop(lease);
        assert!(!try_retire_remote(&location).expect("retirement check"));
        drop(another);
        assert!(try_retire_remote(&location).expect("retire unused object"));
        assert!(
            acquire_remote(&location).is_err(),
            "deletion races cannot acquire an object"
        );
        finish_remote_retirement(&location).expect("release completed retirement marker");
    }

    #[tokio::test]
    async fn stream_owns_lease_after_plan_drop_and_releases_at_completion() {
        let (_root, source) = source_fixture();
        let lease = acquire_local(&source).expect("lease");
        let path = lease.path().expect("local lease").to_path_buf();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let plan = LeaseExec::wrap(Arc::new(EmptyExec::new(schema)), vec![lease]);
        let mut stream = plan
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute");
        drop(plan);
        std::fs::remove_file(source).expect("retire source");
        assert!(
            path.exists(),
            "unpolled stream owns the immutable generation"
        );
        assert!(stream.next().await.is_none());
        tokio::task::spawn_blocking(wait_for_cleanup)
            .await
            .expect("await storage cleanup");
        assert!(
            !path.exists(),
            "completion releases lease even while stream exists"
        );
    }

    #[test]
    fn optimizer_fetch_rewrite_preserves_file_ownership() {
        let (_root, source) = source_fixture();
        let lease = acquire_local(&source).expect("query lease");
        let path = lease.path().expect("local lease").to_path_buf();
        let source: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::new(Schema::empty())));
        let inner = Arc::new(
            datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec::new(source),
        );
        let plan = LeaseExec::wrap(inner, vec![lease]);
        let rewritten = plan.with_fetch(Some(5)).expect("fetch pushed into child");
        assert_eq!(rewritten.fetch(), Some(5));
        assert!(rewritten.supports_limit_pushdown());
        assert_eq!(rewritten.maintains_input_order(), vec![true]);
        drop(plan);
        assert!(path.exists(), "rewritten optimizer plan owns generation");
        drop(rewritten);
        wait_for_cleanup();
        assert!(!path.exists());
    }

    #[test]
    fn atomic_snapshot_pairs_old_sidecars_with_old_file_during_replacement() {
        let (_root, source) = source_fixture();
        let sidecar = source.with_file_name("valid_docs.bitmap");
        std::fs::write(&sidecar, b"old visibility").expect("old visibility");
        let replacement_source = source.clone();
        let replacement_sidecar = sidecar.clone();
        let (attempted_tx, attempted_rx) = std::sync::mpsc::channel();
        let (completed_tx, completed_rx) = std::sync::mpsc::channel();
        let (lease, (visibility, mutator)) = acquire_local_snapshot(&source, |lease| {
            let mutator = std::thread::spawn(move || {
                attempted_tx.send(()).expect("mutation starting");
                with_local_mutation(|| {
                    let segment = replacement_source.parent().expect("segment");
                    let backup = segment.with_extension("old");
                    std::fs::rename(segment, &backup)?;
                    std::fs::create_dir_all(segment)?;
                    std::fs::write(&replacement_source, b"replacement")?;
                    std::fs::write(&replacement_sidecar, b"new visibility")?;
                    std::fs::remove_dir_all(backup)?;
                    Ok(())
                })
                .expect("replace storage generation");
                completed_tx.send(()).expect("mutation completed");
            });
            attempted_rx
                .recv()
                .expect("mutation attempts registry lock");
            assert!(
                matches!(
                    completed_rx.try_recv(),
                    Err(std::sync::mpsc::TryRecvError::Empty)
                ),
                "replacement cannot cross snapshot callback"
            );
            assert_eq!(
                std::fs::read(lease.path().expect("lease path"))?,
                b"original immutable generation"
            );
            Ok((std::fs::read(&sidecar)?, mutator))
        })
        .expect("atomic file and index snapshot");
        mutator.join().expect("replacement thread");
        assert_eq!(visibility, b"old visibility");
        assert_eq!(
            std::fs::read(sidecar).expect("new visibility"),
            b"new visibility"
        );
        assert_eq!(
            std::fs::read(lease.path().expect("leased generation")).expect("resume scan"),
            b"original immutable generation"
        );
    }

    #[test]
    fn remote_snapshot_captures_sidecars_before_replacement() {
        let (_root, source) = source_fixture();
        let sidecar = source.with_file_name("valid_docs.bitmap");
        std::fs::write(&sidecar, b"old visibility").expect("old visibility");
        let replacement_sidecar = sidecar.clone();
        let location = format!("s3://test/{}", uuid::Uuid::new_v4());
        let (attempted_tx, attempted_rx) = std::sync::mpsc::channel();
        let (completed_tx, completed_rx) = std::sync::mpsc::channel();
        let (lease, (visibility, mutator)) = acquire_remote_snapshot(&location, |lease| {
            assert!(lease.path().is_none());
            let mutator = std::thread::spawn(move || {
                attempted_tx.send(()).expect("replacement starting");
                with_local_mutation(|| {
                    std::fs::write(replacement_sidecar, b"new visibility")?;
                    Ok(())
                })
                .expect("replace index generation");
                completed_tx.send(()).expect("replacement completed");
            });
            attempted_rx.recv().expect("replacement attempts barrier");
            assert!(
                matches!(
                    completed_rx.try_recv(),
                    Err(std::sync::mpsc::TryRecvError::Empty)
                ),
                "index replacement cannot cross remote snapshot callback"
            );
            Ok((std::fs::read(&sidecar)?, mutator))
        })
        .expect("atomic remote and index snapshot");
        mutator.join().expect("replacement thread");
        assert_eq!(visibility, b"old visibility");
        assert_eq!(
            std::fs::read(sidecar).expect("new visibility"),
            b"new visibility"
        );
        assert!(!try_retire_remote(&location).expect("active remote snapshot"));
        drop(lease);
        assert!(try_retire_remote(&location).expect("retire finished snapshot"));
        finish_remote_retirement(&location).expect("finish retirement");
    }

    #[test]
    fn remote_snapshot_callback_error_unlocks_and_releases_ownership() {
        let location = format!("s3://test/{}", uuid::Uuid::new_v4());
        let result: Result<(Arc<FileLease>, ())> =
            acquire_remote_snapshot(&location, |_| anyhow::bail!("snapshot rejected"));
        assert!(result.is_err());
        assert!(try_retire_remote(&location).expect("failed callback releases ownership"));
        finish_remote_retirement(&location).expect("finish retirement");
    }

    #[test]
    fn snapshot_error_releases_file_after_unlocking_registry() {
        let (_root, source) = source_fixture();
        let mut path = None;
        let result = acquire_local_snapshot(&source, |lease| {
            path = lease.path().map(Path::to_path_buf);
            anyhow::bail!("snapshot rejected")
        });
        let result: Result<(Arc<FileLease>, ())> = result;
        assert!(result.is_err());
        wait_for_cleanup();
        assert!(
            !path.expect("snapshot attempted").exists(),
            "callback failure releases the acquired generation"
        );
        let _lease = acquire_local(&source).expect("registry remains available");
    }

    #[test]
    fn cancelling_unpolled_stream_releases_lease() {
        let (_root, source) = source_fixture();
        let lease = acquire_local(&source).expect("lease");
        let path = lease.path().expect("local lease").to_path_buf();
        let plan = LeaseExec::wrap(
            Arc::new(EmptyExec::new(Arc::new(Schema::empty()))),
            vec![lease],
        );
        let stream = plan
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute");
        drop(plan);
        assert!(path.exists());
        drop(stream);
        wait_for_cleanup();
        assert!(!path.exists());
    }
}
