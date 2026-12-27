//! One bounded-query task shape for every entry point.
//!
//! A query runs on the one session, but its task is separate: a CPU-bound
//! operator can poll without an await point for a long time, so a timeout
//! wrapped directly around the future would never be polled while it runs.
//! Dropping the guard aborts the task (a disconnected HTTP or Flight client);
//! the task drops its future, and so its `DataFusion` stream, at its next yield.
//!
//! Entry points reject DDL and DML at planning. Session statements that base
//! accepted as a no-op success (`SET`, `RESET`, `START TRANSACTION`, `COMMIT`,
//! `ROLLBACK`) are planned but never executed on the shared session: they
//! return an empty success result, so they cannot mutate server state.
//! `PREPARE`, `EXECUTE` and `DEALLOCATE` are rejected: base returned success
//! but they have no use across requests and cannot be run without mutating.

use std::time::Duration;

use datafusion::dataframe::DataFrame;
use datafusion::error::DataFusionError;
use datafusion::execution::context::SQLOptions;
use datafusion::logical_expr::{LogicalPlan, Statement};
use datafusion::prelude::SessionContext;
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

/// The SQL policies every entry point applies: query and session statements
/// only. `COPY` is a DML plan in `DataFusion` and stays rejected.
#[must_use]
pub fn query_sql_options() -> SQLOptions {
    SQLOptions::new()
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_statements(true)
}

/// One planned statement at an entry point.
#[derive(Debug)]
pub enum EntryQuery {
    /// A query plan that may be planned and executed normally.
    Query(DataFrame),
    /// A session statement base accepted with no lasting effect. The caller
    /// returns an empty success result without executing it.
    NoopStatement,
}

/// Plan `sql` against the shared session and apply the entry-point policy.
///
/// The session statement is classified **before** `execute_logical_plan`, so
/// `PREPARE`, `EXECUTE` and `DEALLOCATE` (which execute at planning time in
/// `DataFusion`) can never mutate the shared session either.
pub async fn plan_entry_query(
    ctx: &SessionContext,
    sql: &str,
) -> Result<EntryQuery, DataFusionError> {
    let plan = ctx.state().create_logical_plan(sql).await?;
    query_sql_options().verify_plan(&plan)?;
    match plan {
        LogicalPlan::Statement(
            Statement::SetVariable(_)
            | Statement::ResetVariable(_)
            | Statement::TransactionStart(_)
            | Statement::TransactionEnd(_),
        ) => Ok(EntryQuery::NoopStatement),
        LogicalPlan::Statement(statement) => Err(DataFusionError::Plan(format!(
            "statement '{}' is not supported by this entry point",
            statement.name()
        ))),
        plan => Ok(EntryQuery::Query(ctx.execute_logical_plan(plan).await?)),
    }
}
