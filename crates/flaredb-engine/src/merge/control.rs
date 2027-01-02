//! Stopping a merge: a DROP waits for its table's, shutdown for any. The removal
//! of old history (`crate::expiry`) runs in the same slot and stops the same way.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio_util::sync::CancellationToken;

/// The one merge that may be running, and who wants it not to.
#[derive(Debug, Default)]
pub struct MergeControl {
    /// Held by the merge that is running.
    running: Arc<tokio::sync::Mutex<()>>,
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    /// Tables no merge may start on, with how many want that.
    blocked: HashMap<String, u32>,
    current: Option<(String, CancellationToken)>,
    /// Tables with a merge whose commit was cancelled before its outcome was
    /// known: only reading the table from Iceberg again tells whether it
    /// landed.
    unresolved: HashSet<String>,
    shutting_down: bool,
}

/// The right to run a merge.
#[derive(Debug)]
pub struct Running {
    control: Arc<MergeControl>,
    table: String,
    /// Cancelled when the merge has to end.
    pub cancel: CancellationToken,
    _slot: tokio::sync::OwnedMutexGuard<()>,
}

impl Running {
    /// The merge ends without knowing whether its commit landed.
    pub(crate) fn leave_unresolved(&self) {
        self.control.state().unresolved.insert(self.table.clone());
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.control.state().current = None;
    }
}

/// No merge of a table starts while this is held.
#[derive(Debug)]
pub struct Blocked {
    control: Arc<MergeControl>,
    table: String,
}

impl Drop for Blocked {
    fn drop(&mut self) {
        let mut state = self.control.state();
        if let Some(count) = state.blocked.get_mut(&self.table) {
            *count -= 1;
            if *count == 0 {
                state.blocked.remove(&self.table);
            }
        }
    }
}

impl MergeControl {
    fn state(&self) -> MutexGuard<'_, State> {
        // Every change is a single insert or removal, so a panic elsewhere
        // cannot leave the state half made.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Start a merge of `table`, unless none may run on it.
    pub(crate) async fn begin(self: &Arc<Self>, table: &str) -> Option<Running> {
        let running = Arc::clone(&self.running).lock_owned().await;
        let cancel = CancellationToken::new();
        {
            let mut state = self.state();
            if state.shutting_down
                || state.blocked.contains_key(table)
                || state.unresolved.contains(table)
            {
                return None;
            }
            state.current = Some((table.to_owned(), cancel.clone()));
        }
        Some(Running {
            control: Arc::clone(self),
            table: table.to_owned(),
            cancel,
            _slot: running,
        })
    }

    /// Whether a merge is running.
    pub(crate) fn is_running(&self) -> bool {
        self.running.try_lock().is_err()
    }

    /// Cancel a merge of `table`, wait for it to end, and let none start while
    /// the returned value is held.
    pub(crate) async fn block(self: &Arc<Self>, table: &str) -> Blocked {
        let merging = {
            let mut state = self.state();
            *state.blocked.entry(table.to_owned()).or_default() += 1;
            state
                .current
                .as_ref()
                .filter(|(of, _)| of == table)
                .inspect(|(_, cancel)| cancel.cancel())
                .is_some()
        };
        let blocked = Blocked {
            control: Arc::clone(self),
            table: table.to_owned(),
        };
        if merging {
            drop(self.running.lock().await);
        }
        blocked
    }

    /// Cancel the running merge, wait for it to end, and start no other.
    pub(crate) async fn shut_down(&self) {
        {
            let mut state = self.state();
            state.shutting_down = true;
            if let Some((_, cancel)) = &state.current {
                cancel.cancel();
            }
        }
        drop(self.running.lock().await);
    }

    /// Call off the running merge without waiting for it.
    #[cfg(test)]
    pub(super) fn cancel_current(&self) {
        if let Some((_, cancel)) = &self.state().current {
            cancel.cancel();
        }
    }

    pub(crate) fn is_unresolved(&self, table: &str) -> bool {
        self.state().unresolved.contains(table)
    }

    /// `table` was read from Iceberg again, or is gone.
    pub(crate) fn resolved(&self, table: &str) {
        self.state().unresolved.remove(table);
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn blocking_a_table_cancels_its_merge_and_waits_for_it() {
        let control = Arc::new(MergeControl::default());
        let running = control.begin("a").await.unwrap();
        let cancel = running.cancel.clone();
        // Another table's merge is not waited for.
        drop(control.block("b").await);
        assert!(!cancel.is_cancelled());

        let blocking = {
            let control = Arc::clone(&control);
            tokio::spawn(async move { control.block("a").await })
        };
        cancel.cancelled().await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!blocking.is_finished(), "the merge has not ended");
        drop(running);
        let blocked = blocking.await.unwrap();
        assert!(control.begin("a").await.is_none());
        drop(blocked);
        assert!(control.begin("a").await.is_some());
    }

    #[tokio::test]
    async fn no_merge_starts_while_unresolved_or_after_shutdown() {
        let control = Arc::new(MergeControl::default());
        control.begin("a").await.unwrap().leave_unresolved();
        assert!(control.is_unresolved("a"));
        assert!(control.begin("a").await.is_none());
        control.resolved("a");
        assert!(control.begin("a").await.is_some());
        control.shut_down().await;
        assert!(control.begin("a").await.is_none());
    }
}
