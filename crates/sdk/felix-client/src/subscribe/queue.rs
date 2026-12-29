//! What a client does when it cannot keep up with its own subscription.
//!
//! The queues between the read loop and the application are bounded, and
//! what happens when one fills is the application's choice
//! ([`crate::ClientSubQueuePolicy`]). Getting it wrong is quiet: the events
//! simply are not there.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use tokio::sync::{Notify, mpsc};

use crate::config::ClientSubQueuePolicy;

/// What became of an item offered to a queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Enqueued {
    Queued,
    /// The queue was full under `DropOld`, so the oldest queued item was
    /// evicted and the arriving item took its place.
    Evicted,
    /// The queue was full under `DropNew`, so the arriving item was dropped.
    Dropped,
    /// The receiver is gone and the subscription is over.
    Closed,
}

/// Bounded sender for one stage of the subscription pipeline.
///
/// `Block` and `DropNew` use a tokio `mpsc` channel directly. `DropOld` uses a
/// ring buffer so an arriving item can evict the oldest droppable item when
/// full.
pub(super) enum QueueSender<T> {
    Mpsc(mpsc::Sender<T>),
    Ring(Arc<RingState<T>>),
}

/// Bounded receiver paired with [`QueueSender`].
pub(super) enum QueueReceiver<T> {
    Mpsc(mpsc::Receiver<T>),
    Ring(Arc<RingState<T>>),
}

pub(super) struct RingState<T> {
    capacity: usize,
    inner: Mutex<RingInner<T>>,
    notify_rx: Notify,
    notify_tx: Notify,
}

struct RingInner<T> {
    /// `(item, droppable)`: items queued via `Block` (control frames, history,
    /// terminal errors) are marked non-droppable so `DropOld` never evicts them.
    buf: VecDeque<(T, bool)>,
    tx_closed: bool,
    rx_closed: bool,
}

pub(super) fn channel<T>(
    capacity: usize,
    policy: ClientSubQueuePolicy,
) -> (QueueSender<T>, QueueReceiver<T>) {
    let capacity = capacity.max(1);
    match policy {
        ClientSubQueuePolicy::Block | ClientSubQueuePolicy::DropNew => {
            let (tx, rx) = mpsc::channel(capacity);
            (QueueSender::Mpsc(tx), QueueReceiver::Mpsc(rx))
        }
        ClientSubQueuePolicy::DropOld => {
            let state = Arc::new(RingState {
                capacity,
                inner: Mutex::new(RingInner {
                    buf: VecDeque::with_capacity(capacity),
                    tx_closed: false,
                    rx_closed: false,
                }),
                notify_rx: Notify::new(),
                notify_tx: Notify::new(),
            });
            (
                QueueSender::Ring(Arc::clone(&state)),
                QueueReceiver::Ring(state),
            )
        }
    }
}

impl<T> QueueSender<T> {
    /// Queue a non-droppable item (control frame, history record, or terminal
    /// error), waiting for room if the queue is full.
    pub(super) async fn send_blocking(&self, item: T) -> bool {
        match self {
            Self::Mpsc(tx) => tx.send(item).await.is_ok(),
            Self::Ring(state) => send_ring_blocking(state, item, false).await.is_some(),
        }
    }

    fn len(&self, capacity: usize) -> usize {
        match self {
            Self::Mpsc(tx) => capacity.saturating_sub(tx.capacity()),
            Self::Ring(state) => state
                .inner
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .buf
                .len(),
        }
    }
}

impl<T> Drop for QueueSender<T> {
    fn drop(&mut self) {
        if let Self::Ring(state) = self {
            state
                .inner
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .tx_closed = true;
            state.notify_rx.notify_waiters();
        }
    }
}

impl<T> QueueReceiver<T> {
    pub(super) async fn recv(&mut self) -> Option<T> {
        match self {
            Self::Mpsc(rx) => rx.recv().await,
            Self::Ring(state) => loop {
                let notified = state.notify_rx.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                {
                    let mut inner = state.inner.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some((item, _)) = inner.buf.pop_front() {
                        drop(inner);
                        state.notify_tx.notify_one();
                        return Some(item);
                    }
                    if inner.tx_closed {
                        return None;
                    }
                }
                notified.await;
            },
        }
    }

    #[cfg(test)]
    pub(super) fn try_recv(&mut self) -> Result<T, ()> {
        match self {
            Self::Mpsc(rx) => rx.try_recv().map_err(|_| ()),
            Self::Ring(state) => {
                let mut inner = state.inner.lock().unwrap_or_else(|e| e.into_inner());
                let item = inner.buf.pop_front().map(|(item, _)| item);
                drop(inner);
                if let Some(item) = item {
                    state.notify_tx.notify_one();
                    Ok(item)
                } else {
                    Err(())
                }
            }
        }
    }

    pub(super) fn len(&self, capacity: usize) -> usize {
        match self {
            Self::Mpsc(rx) => capacity.saturating_sub(rx.capacity()),
            Self::Ring(state) => state
                .inner
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .buf
                .len(),
        }
    }
}

impl<T> Drop for QueueReceiver<T> {
    fn drop(&mut self) {
        if let Self::Ring(state) = self {
            let mut inner = state.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.rx_closed = true;
            inner.buf.clear();
            drop(inner);
            state.notify_tx.notify_waiters();
        }
    }
}

async fn send_ring_blocking<T>(state: &RingState<T>, item: T, droppable: bool) -> Option<usize> {
    let mut item = Some(item);
    loop {
        let notified = state.notify_tx.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        {
            let mut inner = state.inner.lock().unwrap_or_else(|e| e.into_inner());
            if inner.rx_closed {
                return None;
            }
            if inner.buf.len() < state.capacity {
                inner
                    .buf
                    .push_back((item.take().expect("item present"), droppable));
                let len = inner.buf.len();
                drop(inner);
                state.notify_rx.notify_one();
                return Some(len);
            }
        }
        notified.await;
    }
}

async fn send_ring_drop_old<T>(state: &RingState<T>, item: T) -> Enqueued {
    let mut item = Some(item);
    loop {
        let notified = state.notify_tx.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        {
            let mut inner = state.inner.lock().unwrap_or_else(|e| e.into_inner());
            if inner.rx_closed {
                return Enqueued::Closed;
            }
            if inner.buf.len() < state.capacity {
                inner
                    .buf
                    .push_back((item.take().expect("item present"), true));
                drop(inner);
                state.notify_rx.notify_one();
                return Enqueued::Queued;
            }
            if inner.buf.front().is_some_and(|(_, droppable)| *droppable) {
                inner.buf.pop_front();
                inner
                    .buf
                    .push_back((item.take().expect("item present"), true));
                drop(inner);
                state.notify_rx.notify_one();
                return Enqueued::Evicted;
            }
        }
        // The oldest item is non-droppable (history or control frame), so wait
        // for the receiver to consume it rather than evicting it.
        notified.await;
    }
}

/// Queue `item` under `policy`, counting the outcome on the named metrics.
pub(super) async fn enqueue_with_policy<T>(
    tx: &QueueSender<T>,
    item: T,
    policy: ClientSubQueuePolicy,
    queue_capacity: usize,
    enqueued_metric: &'static str,
    dropped_metric: &'static str,
) -> Enqueued {
    let outcome = match policy {
        ClientSubQueuePolicy::Block => {
            if !tx.send_blocking(item).await {
                return Enqueued::Closed;
            }
            metrics::counter!(enqueued_metric).increment(1);
            Enqueued::Queued
        }
        ClientSubQueuePolicy::DropNew => match tx {
            QueueSender::Mpsc(tx) => match tx.try_send(item) {
                Ok(()) => {
                    metrics::counter!(enqueued_metric).increment(1);
                    Enqueued::Queued
                }
                Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                    metrics::counter!(dropped_metric).increment(1);
                    Enqueued::Dropped
                }
                Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => return Enqueued::Closed,
            },
            QueueSender::Ring(state) => {
                let mut inner = state.inner.lock().unwrap_or_else(|e| e.into_inner());
                if inner.rx_closed {
                    return Enqueued::Closed;
                }
                if inner.buf.len() < state.capacity {
                    inner.buf.push_back((item, true));
                    drop(inner);
                    state.notify_rx.notify_one();
                    metrics::counter!(enqueued_metric).increment(1);
                    Enqueued::Queued
                } else {
                    drop(inner);
                    metrics::counter!(dropped_metric).increment(1);
                    Enqueued::Dropped
                }
            }
        },
        ClientSubQueuePolicy::DropOld => match tx {
            QueueSender::Ring(state) => match send_ring_drop_old(state, item).await {
                Enqueued::Queued => {
                    metrics::counter!(enqueued_metric).increment(1);
                    Enqueued::Queued
                }
                Enqueued::Evicted => {
                    metrics::counter!(dropped_metric).increment(1);
                    metrics::counter!(enqueued_metric).increment(1);
                    Enqueued::Evicted
                }
                Enqueued::Closed => return Enqueued::Closed,
                Enqueued::Dropped => unreachable!(),
            },
            QueueSender::Mpsc(tx) => match tx.try_send(item) {
                Ok(()) => {
                    metrics::counter!(enqueued_metric).increment(1);
                    Enqueued::Queued
                }
                Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                    metrics::counter!(dropped_metric).increment(1);
                    Enqueued::Dropped
                }
                Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => return Enqueued::Closed,
            },
        },
    };
    metrics::gauge!("felix_client_sub_queue_len").set(tx.len(queue_capacity) as f64);
    outcome
}
