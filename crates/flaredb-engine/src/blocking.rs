//! Running blocking work from async code.

/// Run blocking work (fjall reads and writes, which can sleep on a write stall)
/// without parking a tokio worker thread.
///
/// On a multi-threaded runtime the worker hands its queue to another thread
/// first, as `tokio::task::block_in_place` does. A current-thread runtime has no
/// other worker to keep running, so the work simply runs.
pub fn in_place<R>(work: impl FnOnce() -> R) -> R {
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(work)
        }
        _ => work(),
    }
}
