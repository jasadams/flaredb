//! Bounded receive probes. This fixed runtime control metadata is unmanaged
//! headroom, not retained input backing. No allocation occurs per probe/record.
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

const MAIN_PROBES: usize = 8;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Probe<T> {
    Ready(T),
    Retry,
    Empty,
}

#[derive(Default)]
struct Signal(AtomicBool);

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

pub(super) struct ReceiverProbe {
    signal: Arc<Signal>,
    waker: Waker,
}

impl ReceiverProbe {
    pub(super) fn new() -> Self {
        let signal = Arc::new(Signal::default());
        let waker = Waker::from(Arc::clone(&signal));
        Self { signal, waker }
    }

    pub(super) fn poll<F: Future>(&self, future: F) -> Probe<F::Output> {
        // A stale/concurrent wake is conservatively Retry. Never clear after
        // polling: librdkafka's consumed-control-event path self-wakes Pending.
        self.signal.0.store(false, Ordering::Release);
        let mut future = std::pin::pin!(future);
        let result = future.as_mut().poll(&mut Context::from_waker(&self.waker));
        match result {
            Poll::Ready(value) => Probe::Ready(value),
            Poll::Pending if self.signal.0.load(Ordering::Acquire) => Probe::Retry,
            Poll::Pending => Probe::Empty,
        }
        // Dropping the future unregisters its stream slot before another probe.
    }
}

/// Only Empty permits split delivery. Exhausting controls never opens the gate.
pub(super) fn main_probe<T>(mut poll: impl FnMut() -> Probe<T>) -> Probe<T> {
    for _ in 0..MAIN_PROBES {
        match poll() {
            Probe::Retry => {}
            result => return result,
        }
    }
    Probe::Retry
}

pub(super) async fn finish_sweep(processed_data: bool) {
    if processed_data {
        tokio::task::yield_now().await;
    } else {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;

    #[test]
    fn distinguishes_empty_control_and_data() {
        let receiver = ReceiverProbe::new();
        assert_eq!(receiver.poll(std::future::pending::<()>()), Probe::Empty);
        assert_eq!(
            receiver.poll(std::future::poll_fn(|cx| {
                cx.waker().wake_by_ref();
                Poll::<()>::Pending
            })),
            Probe::Retry
        );
        assert_eq!(receiver.poll(std::future::ready(7)), Probe::Ready(7));
        // Previous wake must not permanently spin an actually empty source.
        assert_eq!(receiver.poll(std::future::pending::<()>()), Probe::Empty);
    }

    #[test]
    fn control_budget_defers_split_without_losing_older_main_data() {
        let mut events = VecDeque::from(vec![Probe::Retry; MAIN_PROBES + 3]);
        events.push_back(Probe::Ready(Ok::<_, ()>(41)));
        events.push_back(Probe::Ready(Err(())));
        events.push_back(Probe::Ready(Ok(42)));
        events.push_back(Probe::Empty);
        let mut poll = || events.pop_front().unwrap();
        assert_eq!(main_probe(&mut poll), Probe::Retry);
        assert_eq!(main_probe(&mut poll), Probe::Ready(Ok(41)));
        assert_eq!(main_probe(&mut poll), Probe::Ready(Err(())));
        assert_eq!(main_probe(&mut poll), Probe::Ready(Ok(42)));
        assert_eq!(main_probe(&mut poll), Probe::Empty);
    }

    #[test]
    fn idle_contexts_add_no_per_queue_wait_to_ready_work() {
        let receiver = ReceiverProbe::new();
        // The production receive primitive must return synchronously for every
        // idle queue, so only finish_sweep can impose an idle timer.
        for idle_count in [0, 2, 8] {
            let mut delivered = Vec::new();
            for _ in 0..idle_count {
                assert_eq!(
                    main_probe(|| receiver.poll(std::future::pending::<u8>())),
                    Probe::Empty
                );
                assert_eq!(receiver.poll(std::future::pending::<u8>()), Probe::Empty);
            }
            if let Probe::Ready(value) = receiver.poll(std::future::ready(9)) {
                delivered.push(value);
            }
            assert_eq!(delivered, [9]);
        }
    }

    #[test]
    fn retained_waker_is_conservative_during_poll() {
        let receiver = ReceiverProbe::new();
        let old_waker = receiver.waker.clone();
        assert_eq!(
            receiver.poll(std::future::poll_fn(move |_| {
                old_waker.wake_by_ref();
                Poll::<()>::Pending
            })),
            Probe::Retry
        );
    }

    #[tokio::test]
    async fn busy_sweep_cooperates_and_idle_sweep_waits() {
        let mut busy = std::pin::pin!(finish_sweep(true));
        let receiver = ReceiverProbe::new();
        // Tokio may defer the yield waker through its runtime; unlike the
        // native control-event self-wake, either Pending classification is legal.
        // Still require one suspension followed by immediate completion.
        assert!(matches!(
            receiver.poll(busy.as_mut()),
            Probe::Empty | Probe::Retry
        ));
        assert_eq!(receiver.poll(busy.as_mut()), Probe::Ready(()));
        let mut idle = std::pin::pin!(finish_sweep(false));
        assert!(matches!(
            receiver.poll(idle.as_mut()),
            Probe::Empty | Probe::Retry
        ));
        idle.await;
    }
}
