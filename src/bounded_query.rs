//! One bounded-query task shape for every entry point.
//!
//! A query runs on the one session, but its task is separate: a CPU-bound
//! operator can poll without an await point for a long time, so a timeout
//! wrapped directly around the future would never be polled while it runs.
//! Dropping the guard aborts the task (a disconnected HTTP or Flight client);
//! the task drops its future, and so its `DataFusion` stream, at its next yield.
//!
//! Entry points accept the same statement kinds the pre-FLA-243 nested session
//! did: SQL queries only. Base rejected DDL and DML while executing them
//! against its admission catalog, and its `SET` mutated a session that was
//! thrown away; this denies all three at planning with a clear message.

use std::time::Duration;

use datafusion::execution::context::SQLOptions;
use tokio::task::{JoinError, JoinHandle};

/// An abort-on-drop query task. The guard is `Drop`ped when the request future
/// is dropped (client disconnect); a completed task ignores the abort.
#[derive(Debug)]
pub struct QueryTask<T> {
    handle: JoinHandle<T>,
}

impl<T> QueryTask<T> {
    #[must_use]
    pub const fn new(handle: JoinHandle<T>) -> Self {
        Self { handle }
    }

    /// Abort the task, e.g. when its budget expires.
    pub fn abort(&self) {
        self.handle.abort();
    }

    /// Mutable access for waiting on the task.
    pub const fn handle_mut(&mut self) -> &mut JoinHandle<T> {
        &mut self.handle
    }
}

impl<T> Drop for QueryTask<T> {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

/// A completed task or one that hit its budget.
#[derive(Debug)]
pub enum BoundedTask<T> {
    Completed(T),
    TimedOut,
}

/// Wait for `task` under `budget`.
///
/// On expiry the task is aborted and the caller returns immediately: the
/// response must not wait for a CPU-bound operator to reach a yield point, and
/// the abort is delivered at its next poll.
pub async fn await_bounded<T>(
    task: &mut QueryTask<T>,
    budget: Duration,
) -> BoundedTask<Result<T, JoinError>> {
    tokio::time::timeout(budget, task.handle_mut())
        .await
        .map_or_else(
            |_| {
                task.abort();
                BoundedTask::TimedOut
            },
            BoundedTask::Completed,
        )
}

/// The SQL statement kinds every entry point accepts: read-only queries only.
#[must_use]
pub fn read_only_sql_options() -> SQLOptions {
    SQLOptions::new()
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_statements(false)
}
