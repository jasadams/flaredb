// SPDX-License-Identifier: Apache-2.0
//! Explicit, non-renewable execution deadlines and advertised reclamation policy.
use anyhow::{Context as _, ensure};
use datafusion::{
    common::{DataFusionError, Result as DfResult, tree_node::TreeNodeRecursion},
    execution::TaskContext,
    physical_expr::PhysicalExpr,
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, RecordBatchStream,
        SendableRecordBatchStream,
    },
};
use futures::Stream;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    fmt,
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU8, AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

const PREFIX: &str = "flaredb.reader-lifetime.";

/// The identity `reader-v1-<max>-<hold>` is what servers before FLA-241 wrote,
/// when the policy still carried a retirement hold. The hold has no meaning any
/// more, so a table that still advertises it is the same policy: it is read (and
/// written) in the current `reader-v1-<max>` form. The stored property is left
/// untouched, because reader-lifetime properties are only written when a table is
/// created. Any other identity, including one whose `<max>` differs from the
/// policy's `max-query-ms`, is kept verbatim and so still fails a policy match.
fn normalize_policy_id(policy_id: String, max_query_ms: u64) -> String {
    let normalized = (|| {
        let rest = policy_id.strip_prefix("reader-v1-")?;
        let mut parts = rest.split('-');
        let (Some(max), Some(hold), None) = (parts.next(), parts.next(), parts.next()) else {
            return None;
        };
        let (Ok(max_ms), Ok(hold_ms)) = (max.parse::<u64>(), hold.parse::<u64>()) else {
            return None;
        };
        // Only the exact identity the old constructor wrote is the same policy: a
        // different maximum, a leading zero or any other spelling stays unmatched
        // (and so still fails the policy check).
        (max_ms == max_query_ms && max_ms.to_string() == max && hold_ms.to_string() == hold)
            .then(|| format!("reader-v1-{max_ms}"))
    })();
    normalized.unwrap_or(policy_id)
}

/// Immutable policy shared by every reader and collector for a table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReaderPolicy {
    pub version: u32,
    pub policy_id: String,
    pub max_query_ms: u64,
}
impl ReaderPolicy {
    pub fn new(policy_id: String, max_query_ms: u64) -> anyhow::Result<Self> {
        let policy = Self {
            version: 1,
            policy_id: normalize_policy_id(policy_id, max_query_ms),
            max_query_ms,
        };
        policy.validate()?;
        Ok(policy)
    }
    pub fn production_defaults(policy_id: String) -> anyhow::Result<Self> {
        Self::new(policy_id, 30_000)
    }
    pub fn validate(&self) -> anyhow::Result<()> {
        ensure!(
            self.version == 1,
            "unsupported reader lifetime policy version"
        );
        ensure!(
            !self.policy_id.trim().is_empty(),
            "reader lifetime policy id is empty"
        );
        ensure!(
            self.max_query_ms > 0,
            "reader maximum lifetime must be positive"
        );
        Ok(())
    }
    pub fn validate_timeout(&self, timeout: Duration) -> anyhow::Result<()> {
        self.validate()?;
        ensure!(
            !timeout.is_zero() && timeout <= Duration::from_millis(self.max_query_ms),
            "query timeout must be positive and no greater than advertised Q"
        );
        Ok(())
    }
    pub fn to_properties(&self) -> HashMap<String, String> {
        [
            ("version", self.version.to_string()),
            ("policy-id", self.policy_id.clone()),
            ("max-query-ms", self.max_query_ms.to_string()),
        ]
        .into_iter()
        .map(|(key, value)| (format!("{PREFIX}{key}"), value))
        .collect()
    }
    pub fn from_properties(properties: &HashMap<String, String>) -> anyhow::Result<Self> {
        let get = |key: &str| {
            properties
                .get(&format!("{PREFIX}{key}"))
                .with_context(|| format!("missing reader lifetime property {key}"))
        };
        let max_query_ms = get("max-query-ms")?.parse()?;
        let policy = Self {
            version: get("version")?.parse()?,
            policy_id: normalize_policy_id(get("policy-id")?.clone(), max_query_ms),
            max_query_ms,
        };
        policy.validate()?;
        Ok(policy)
    }
}

/// Matchable terminal errors; storage errors arriving after expiry are discarded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadLifetimeError {
    DeadlineExceeded,
    Cancelled,
    ClockInvalid,
    UnsupportedClock,
    MissingLifetime,
    InvalidTimeout,
}
impl fmt::Display for ReadLifetimeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "reader lifetime: {}",
            match self {
                Self::DeadlineExceeded => "deadline exceeded",
                Self::Cancelled => "cancelled",
                Self::ClockInvalid => "clock reset or failed",
                Self::UnsupportedClock => "suspend-aware clock unavailable",
                Self::MissingLifetime => "explicit lifetime required",
                Self::InvalidTimeout => "invalid finite timeout",
            }
        )
    }
}
impl std::error::Error for ReadLifetimeError {}
impl From<ReadLifetimeError> for DataFusionError {
    fn from(error: ReadLifetimeError) -> Self {
        Self::External(Box::new(error))
    }
}
/// A suspend-aware, monotonic elapsed clock. Identity/reset failure returns an error.
pub trait ReaderClock: fmt::Debug + Send + Sync {
    fn now_ns(&self) -> Result<u64, ReadLifetimeError>;
}
#[derive(Debug)]
pub struct BoottimeClock;
impl ReaderClock for BoottimeClock {
    fn now_ns(&self) -> Result<u64, ReadLifetimeError> {
        // Linux: CLOCK_BOOTTIME keeps counting while the system is suspended.
        // macOS: CLOCK_MONOTONIC keeps counting while the system sleeps (Apple's
        // clock_gettime(3): it "will continue to increment while the system is
        // asleep"); the clock that pauses is CLOCK_UPTIME_RAW, which is not used.
        // rustix's Apple `ClockId::Monotonic` is `libc::CLOCK_MONOTONIC`.
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            #[cfg(target_os = "linux")]
            let id = rustix::time::ClockId::Boottime;
            #[cfg(target_os = "macos")]
            let id = rustix::time::ClockId::Monotonic;
            let time = rustix::time::clock_gettime(id);
            u64::try_from(time.tv_sec)
                .ok()
                .and_then(|seconds| seconds.checked_mul(1_000_000_000))
                .and_then(|seconds| {
                    u64::try_from(time.tv_nsec)
                        .ok()
                        .and_then(|nanos| seconds.checked_add(nanos))
                })
                .ok_or(ReadLifetimeError::ClockInvalid)
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            Err(ReadLifetimeError::UnsupportedClock)
        }
    }
}
/// Query-owned token. Cloning the Arc never changes its absolute deadline.
#[derive(Debug)]
pub struct ReadLifetime {
    clock: Arc<dyn ReaderClock>,
    deadline_ns: Option<u64>,
    admitted_timeout: Option<Duration>,
    last_ns: AtomicU64,
    state: AtomicU8,
    notify: Arc<tokio::sync::Notify>,
}
impl ReadLifetime {
    /// Original duration, never refreshed by planning or physical-plan reuse.
    pub const fn admitted_timeout(&self) -> Option<Duration> {
        self.admitted_timeout
    }
    pub fn validate_policy(&self, policy: &ReaderPolicy) -> anyhow::Result<()> {
        let timeout = self
            .admitted_timeout
            .ok_or_else(|| anyhow::anyhow!("managed storage requires a finite reader lifetime"))?;
        policy.validate_timeout(timeout)?;
        self.check()?;
        Ok(())
    }
    pub fn new(timeout: Duration) -> Result<Arc<Self>, ReadLifetimeError> {
        Self::with_clock(timeout, Arc::new(BoottimeClock))
    }
    pub fn with_clock(
        timeout: Duration,
        clock: Arc<dyn ReaderClock>,
    ) -> Result<Arc<Self>, ReadLifetimeError> {
        let nanos =
            u64::try_from(timeout.as_nanos()).map_err(|_| ReadLifetimeError::InvalidTimeout)?;
        if nanos == 0 {
            return Err(ReadLifetimeError::InvalidTimeout);
        }
        let start = clock.now_ns()?;
        let deadline_ns = start
            .checked_add(nanos)
            .ok_or(ReadLifetimeError::InvalidTimeout)?;
        Ok(Arc::new(Self {
            clock,
            deadline_ns: Some(deadline_ns),
            admitted_timeout: Some(timeout),
            last_ns: AtomicU64::new(start),
            state: AtomicU8::new(0),
            notify: Arc::new(tokio::sync::Notify::new()),
        }))
    }
    /// Explicit standalone mode, allowed only for storage outside managed GC.
    pub fn unmanaged() -> Arc<Self> {
        Arc::new(Self {
            clock: Arc::new(BoottimeClock),
            deadline_ns: None,
            admitted_timeout: None,
            last_ns: AtomicU64::new(0),
            state: AtomicU8::new(0),
            notify: Arc::new(tokio::sync::Notify::new()),
        })
    }
    pub const fn is_managed(&self) -> bool {
        self.deadline_ns.is_some()
    }
    fn fail(&self, state: u8) -> ReadLifetimeError {
        let _ = self
            .state
            .compare_exchange(0, state, Ordering::SeqCst, Ordering::SeqCst);
        self.notify.notify_waiters();
        self.error()
    }
    fn error(&self) -> ReadLifetimeError {
        match self.state.load(Ordering::SeqCst) {
            2 => ReadLifetimeError::Cancelled,
            3 => ReadLifetimeError::ClockInvalid,
            _ => ReadLifetimeError::DeadlineExceeded,
        }
    }
    pub fn cancel(&self) {
        self.fail(2);
    }
    pub fn check(&self) -> Result<(), ReadLifetimeError> {
        self.remaining().map(|_| ())
    }
    pub fn remaining(&self) -> Result<Option<Duration>, ReadLifetimeError> {
        if self.state.load(Ordering::SeqCst) != 0 {
            return Err(self.error());
        }
        let Some(deadline) = self.deadline_ns else {
            return Ok(None);
        };
        let mut now = self.clock.now_ns().map_err(|_| self.fail(3))?;
        // Re-sample after concurrent checks before declaring a backwards clock.
        let previous = self.last_ns.fetch_max(now, Ordering::SeqCst);
        if now < previous {
            now = self.clock.now_ns().map_err(|_| self.fail(3))?;
            if now < previous {
                return Err(self.fail(3));
            }
            self.last_ns.fetch_max(now, Ordering::SeqCst);
        }
        if now >= deadline {
            return Err(self.fail(1));
        }
        if self.state.load(Ordering::SeqCst) != 0 {
            return Err(self.error());
        }
        Ok(Some(Duration::from_nanos(deadline - now)))
    }
    pub fn from_task_context(context: &TaskContext) -> Result<Arc<Self>, ReadLifetimeError> {
        context
            .session_config()
            .get_extension::<Self>()
            .ok_or(ReadLifetimeError::MissingLifetime)
    }
    pub async fn run<F: Future>(&self, future: F) -> Result<F::Output, ReadLifetimeError> {
        tokio::pin!(future);
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let remaining = self.remaining()?;
            match remaining {
                Some(duration) => {
                    tokio::select! { biased; () = &mut notified => {}, () = tokio::time::sleep(duration) => {}, output = &mut future => { self.check()?; return Ok(output); } }
                }
                None => {
                    tokio::select! { biased; () = &mut notified => {}, output = &mut future => { self.check()?; return Ok(output); } }
                }
            }
        }
    }
}

/// Local execution boundary retaining the original explicit query token.
#[derive(Debug)]
pub struct LifetimeExec {
    inner: Arc<dyn ExecutionPlan>,
    lifetime: Arc<ReadLifetime>,
}
impl LifetimeExec {
    pub fn new(inner: Arc<dyn ExecutionPlan>, lifetime: Arc<ReadLifetime>) -> Self {
        Self { inner, lifetime }
    }
}
impl DisplayAs for LifetimeExec {
    fn fmt_as(&self, _format: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "LifetimeExec")
    }
}
impl ExecutionPlan for LifetimeExec {
    fn name(&self) -> &'static str {
        "LifetimeExec"
    }
    fn apply_expressions(
        &self,
        _visit: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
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
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(DataFusionError::Internal(
                "LifetimeExec requires one child".into(),
            ));
        }
        Ok(Arc::new(Self::new(
            children.remove(0),
            Arc::clone(&self.lifetime),
        )))
    }
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        self.lifetime.check()?;
        let config = context
            .session_config()
            .clone()
            .with_extension(Arc::clone(&self.lifetime));
        let context = Arc::new(TaskContext::new(
            context.task_id(),
            context.session_id(),
            config,
            context.scalar_functions().clone(),
            context.higher_order_functions().clone(),
            context.aggregate_functions().clone(),
            context.window_functions().clone(),
            context.runtime_env(),
        ));
        let result = self.inner.execute(partition, context);
        self.lifetime.check()?;
        Ok(Box::pin(LifetimeStream {
            inner: result?,
            lifetime: Arc::clone(&self.lifetime),
            wake: None,
            cancelled: Box::pin(Arc::clone(&self.lifetime.notify).notified_owned()),
            done: false,
        }))
    }
}
struct LifetimeStream {
    inner: SendableRecordBatchStream,
    lifetime: Arc<ReadLifetime>,
    wake: Option<Pin<Box<tokio::time::Sleep>>>,
    cancelled: Pin<Box<tokio::sync::futures::OwnedNotified>>,
    done: bool,
}
impl Stream for LifetimeStream {
    type Item = DfResult<datafusion::arrow::record_batch::RecordBatch>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.done {
            return Poll::Ready(None);
        }
        self.cancelled.as_mut().enable();
        let _ = self.cancelled.as_mut().poll(cx);
        let remaining = match self.lifetime.remaining() {
            Ok(value) => value,
            Err(error) => {
                self.done = true;
                return Poll::Ready(Some(Err(error.into())));
            }
        };
        if let Some(duration) = remaining {
            if self.wake.is_none() {
                self.wake = Some(Box::pin(tokio::time::sleep(duration)));
            }
            if let Some(wake) = self.wake.as_mut()
                && wake.as_mut().poll(cx).is_ready()
            {
                wake.as_mut().reset(tokio::time::Instant::now() + duration);
                let _ = wake.as_mut().poll(cx);
            }
        }
        let result = self.inner.as_mut().poll_next(cx);
        if let Err(error) = self.lifetime.check() {
            self.done = true;
            return Poll::Ready(Some(Err(error.into())));
        }
        if matches!(result, Poll::Ready(None)) {
            self.done = true;
        }
        result
    }
}
impl RecordBatchStream for LifetimeStream {
    fn schema(&self) -> datafusion::arrow::datatypes::SchemaRef {
        self.inner.schema()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[derive(Debug, Default)]
    struct Clock(AtomicU64);
    impl ReaderClock for Clock {
        fn now_ns(&self) -> Result<u64, ReadLifetimeError> {
            Ok(self.0.load(Ordering::SeqCst))
        }
    }
    #[test]
    fn policy_roundtrip_and_checked_limits() {
        let policy = ReaderPolicy::production_defaults("test".into()).unwrap();
        assert_eq!(
            ReaderPolicy::from_properties(&policy.to_properties()).unwrap(),
            policy
        );
        assert!(ReaderPolicy::new("test".into(), 0).is_err());
        assert!(ReaderPolicy::new("test".into(), 30_000).is_ok());
        assert!(ReaderPolicy::from_properties(&HashMap::new()).is_err());
        assert!(policy.validate_timeout(Duration::from_secs(31)).is_err());
    }

    /// FLA-241 removed the retirement hold from the policy identity. A table
    /// created by an older server must still load: `reader-v1-<max>-<hold>` and
    /// `reader-v1-<max>` are the same policy. Nothing else is rewritten.
    #[test]
    fn legacy_policy_identity_is_the_same_policy() {
        let current = ReaderPolicy::production_defaults("reader-v1-30000".into()).unwrap();
        let read_policy = |policy_id: &str| {
            let mut properties = current.to_properties();
            properties.insert(format!("{PREFIX}policy-id"), policy_id.to_owned());
            // The old server also wrote the hold; it is ignored, not required.
            properties.insert(format!("{PREFIX}retirement-hold-ms"), "3600000".to_owned());
            ReaderPolicy::from_properties(&properties).unwrap()
        };

        assert_eq!(read_policy("reader-v1-30000-3600000"), current);
        assert_eq!(
            ReaderPolicy::new("reader-v1-30000-3600000".into(), 30_000).unwrap(),
            current,
            "the constructor writes the current identity"
        );
        assert_ne!(read_policy("reader-v1-20000-3600000"), current);
        assert_ne!(read_policy("reader-v1-30000-not-a-hold"), current);
        assert_ne!(read_policy("reader-v1-30000-3600000-extra"), current);
        assert_ne!(read_policy("reader-v1-030000-3600000"), current);
        assert_ne!(read_policy("reader-v1-30000-03600000"), current);
    }
    #[test]
    fn deadline_is_absolute_and_permanent() {
        let clock = Arc::new(Clock::default());
        let lifetime = ReadLifetime::with_clock(Duration::from_nanos(100), clock.clone()).unwrap();
        clock.0.store(99, Ordering::SeqCst);
        assert_eq!(lifetime.remaining().unwrap(), Some(Duration::from_nanos(1)));
        clock.0.store(100, Ordering::SeqCst);
        assert_eq!(lifetime.check(), Err(ReadLifetimeError::DeadlineExceeded));
        clock.0.store(0, Ordering::SeqCst);
        assert_eq!(lifetime.check(), Err(ReadLifetimeError::DeadlineExceeded));
    }
    #[test]
    fn clock_reset_and_cancel_fail_permanently() {
        let clock = Arc::new(Clock(AtomicU64::new(50)));
        let lifetime = ReadLifetime::with_clock(Duration::from_nanos(100), clock.clone()).unwrap();
        clock.0.store(49, Ordering::SeqCst);
        assert_eq!(lifetime.check(), Err(ReadLifetimeError::ClockInvalid));
        let lifetime = ReadLifetime::unmanaged();
        lifetime.cancel();
        assert_eq!(lifetime.check(), Err(ReadLifetimeError::Cancelled));
    }
    #[tokio::test]
    async fn late_success_and_late_storage_error_are_discarded() {
        let clock = Arc::new(Clock::default());
        let lifetime = ReadLifetime::with_clock(Duration::from_nanos(100), clock.clone()).unwrap();
        let result = lifetime
            .run(async {
                clock.0.store(100, Ordering::SeqCst);
                Err::<(), _>("missing file")
            })
            .await;
        assert_eq!(result, Err(ReadLifetimeError::DeadlineExceeded));
    }
    #[tokio::test]
    async fn cancellation_wakes_pending_operation() {
        let lifetime = ReadLifetime::new(Duration::from_secs(30)).unwrap();
        let pending = Arc::clone(&lifetime);
        let task = tokio::spawn(async move { pending.run(std::future::pending::<()>()).await });
        tokio::task::yield_now().await;
        lifetime.cancel();
        assert_eq!(task.await.unwrap(), Err(ReadLifetimeError::Cancelled));
    }
    #[tokio::test]
    async fn stream_cannot_report_successful_eof_after_suspend() {
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        use futures::StreamExt;
        let clock = Arc::new(Clock::default());
        let lifetime = ReadLifetime::with_clock(Duration::from_nanos(100), clock.clone()).unwrap();
        let source = futures::stream::poll_fn(move |_| {
            clock.0.store(100, Ordering::SeqCst);
            Poll::Ready(None::<DfResult<datafusion::arrow::record_batch::RecordBatch>>)
        });
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::empty());
        let mut stream = LifetimeStream {
            inner: Box::pin(RecordBatchStreamAdapter::new(schema, source)),
            cancelled: Box::pin(Arc::clone(&lifetime.notify).notified_owned()),
            lifetime,
            wake: None,
            done: false,
        };
        let error = stream.next().await.unwrap().unwrap_err();
        match error {
            DataFusionError::External(error) => assert_eq!(
                error.downcast_ref::<ReadLifetimeError>(),
                Some(&ReadLifetimeError::DeadlineExceeded)
            ),
            error => panic!("unexpected error: {error}"),
        }
        assert!(stream.next().await.is_none());
    }
    #[tokio::test]
    async fn pending_stream_wakes_at_deadline() {
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        use futures::StreamExt;
        let lifetime = ReadLifetime::new(Duration::from_millis(20)).unwrap();
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::empty());
        let mut stream = LifetimeStream {
            inner: Box::pin(RecordBatchStreamAdapter::new(
                schema,
                futures::stream::pending::<DfResult<datafusion::arrow::record_batch::RecordBatch>>(
                ),
            )),
            cancelled: Box::pin(Arc::clone(&lifetime.notify).notified_owned()),
            lifetime,
            wake: None,
            done: false,
        };
        let result = tokio::time::timeout(Duration::from_secs(1), stream.next())
            .await
            .unwrap();
        match result.unwrap().unwrap_err() {
            DataFusionError::External(error) => assert_eq!(
                error.downcast_ref::<ReadLifetimeError>(),
                Some(&ReadLifetimeError::DeadlineExceeded)
            ),
            error => panic!("unexpected error: {error}"),
        }
    }
    #[test]
    fn physical_plan_reuse_keeps_original_deadline() {
        let clock = Arc::new(Clock::default());
        let lifetime = ReadLifetime::with_clock(Duration::from_nanos(100), clock.clone()).unwrap();
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::empty());
        let child: Arc<dyn ExecutionPlan> =
            Arc::new(datafusion::physical_plan::empty::EmptyExec::new(schema));
        let plan = Arc::new(LifetimeExec::new(Arc::clone(&child), lifetime));
        let rewritten = plan
            .replace_children(
                vec![child],
                datafusion::physical_plan::ReplaceChildrenOptions::new(
                    datafusion::physical_plan::ChildrenPropertiesMode::Keep,
                ),
            )
            .unwrap();
        clock.0.store(100, Ordering::SeqCst);
        let error = rewritten
            .execute(0, Arc::new(TaskContext::default()))
            .err()
            .unwrap();
        match error {
            DataFusionError::External(error) => assert_eq!(
                error.downcast_ref::<ReadLifetimeError>(),
                Some(&ReadLifetimeError::DeadlineExceeded)
            ),
            error => panic!("unexpected error: {error}"),
        }
    }
    #[tokio::test]
    async fn blocking_work_finishes_but_cannot_publish_late_output() {
        let clock = Arc::new(Clock::default());
        let lifetime = ReadLifetime::with_clock(Duration::from_nanos(100), clock.clone()).unwrap();
        let work = tokio::task::spawn_blocking(move || {
            clock.0.store(100, Ordering::SeqCst);
            42
        });
        assert!(matches!(
            lifetime.run(work).await,
            Err(ReadLifetimeError::DeadlineExceeded)
        ));
    }
    #[test]
    fn task_context_requires_and_preserves_explicit_token() {
        let lifetime = ReadLifetime::unmanaged();
        let missing = TaskContext::default();
        assert!(matches!(
            ReadLifetime::from_task_context(&missing),
            Err(ReadLifetimeError::MissingLifetime)
        ));
        let config = missing
            .session_config()
            .clone()
            .with_extension(Arc::clone(&lifetime));
        let context = missing.with_session_config(config);
        assert!(Arc::ptr_eq(
            &ReadLifetime::from_task_context(&context).unwrap(),
            &lifetime
        ));
    }
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn production_boottime_clock_is_available() {
        assert!(BoottimeClock.now_ns().unwrap() > 0);
    }
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn production_boottime_clock_never_goes_backwards() {
        let first = BoottimeClock.now_ns().unwrap();
        let second = BoottimeClock.now_ns().unwrap();
        assert!(second >= first);
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    #[test]
    fn production_boottime_clock_is_unsupported_off_linux_and_macos() {
        assert_eq!(
            BoottimeClock.now_ns(),
            Err(ReadLifetimeError::UnsupportedClock)
        );
    }
}
