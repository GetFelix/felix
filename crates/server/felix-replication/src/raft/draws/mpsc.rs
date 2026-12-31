//! Bounded MPSC channels for openraft whose buffers allocate lazily and
//! shrink after bursts.
//!
//! `tokio::sync::mpsc::channel` eagerly allocates a 32-slot block per channel
//! regardless of use. Each Raft member creates several bounded channels (API,
//! snapshot install, notify, state machine, read, loaded), most of which are
//! empty when idle (#3548). [`ShardMpsc`] starts with zero heap buffer
//! capacity and shrinks back down once drained after a burst.

use std::collections::VecDeque;
use std::future::Future;
use std::ops::RangeInclusive;
use std::pin::Pin;
use std::sync::{Arc, Weak};
use std::task::{Context, Poll, Waker};

use openraft::rt::{
    Mpsc, MpscReceiver, MpscSender, MpscWeakSender, OptionalSend, SendError, TryRecvError,
};
use parking_lot::Mutex;

/// Maximum buffer capacity accepted, matching `TokioMpsc`.
const MAX_CAPACITY: usize = tokio::sync::Semaphore::MAX_PERMITS;

/// When an emptied queue exceeds this capacity, shrink it down to
/// [`IDLE_CAPACITY`] so idle members do not retain burst allocations.
const SHRINK_ABOVE: usize = 8;
const IDLE_CAPACITY: usize = 4;

/// Lazy-allocating bounded MPSC channel implementation for openraft.
pub(crate) struct ShardMpsc;

struct State<T> {
    queue: VecDeque<T>,
    senders: usize,
    rx_alive: bool,
    recv_waker: Option<Waker>,
    next_waiter_id: u64,
    send_waiters: VecDeque<(u64, Waker)>,
}

impl<T> State<T> {
    fn new() -> Self {
        Self {
            queue: VecDeque::new(),
            senders: 1,
            rx_alive: true,
            recv_waker: None,
            next_waiter_id: 0,
            send_waiters: VecDeque::new(),
        }
    }

    fn shrink_queue_if_idle(&mut self) {
        if self.queue.is_empty() && self.queue.capacity() > SHRINK_ABOVE {
            self.queue.shrink_to(IDLE_CAPACITY);
        }
    }

    fn shrink_waiters_if_idle(&mut self) {
        if self.send_waiters.is_empty() && self.send_waiters.capacity() > SHRINK_ABOVE {
            self.send_waiters.shrink_to(IDLE_CAPACITY);
        }
    }
}

struct Channel<T> {
    cap: usize,
    state: Mutex<State<T>>,
}

/// Sender half of [`ShardMpsc`].
pub(crate) struct ShardMpscSender<T> {
    channel: Arc<Channel<T>>,
}

/// Weak sender half of [`ShardMpsc`] that does not keep the channel open.
pub(crate) struct ShardMpscWeakSender<T> {
    channel: Weak<Channel<T>>,
}

/// Receiver half of [`ShardMpsc`].
pub(crate) struct ShardMpscReceiver<T> {
    channel: Arc<Channel<T>>,
}

impl<T> Clone for ShardMpscSender<T> {
    fn clone(&self) -> Self {
        self.channel.state.lock().senders += 1;
        Self {
            channel: Arc::clone(&self.channel),
        }
    }
}

impl<T> Drop for ShardMpscSender<T> {
    fn drop(&mut self) {
        let recv_waker = {
            let mut state = self.channel.state.lock();
            state.senders -= 1;
            if state.senders == 0 {
                state.send_waiters.shrink_to_fit();
                state.recv_waker.take()
            } else {
                None
            }
        };
        if let Some(waker) = recv_waker {
            waker.wake();
        }
    }
}

impl<T> Clone for ShardMpscWeakSender<T> {
    fn clone(&self) -> Self {
        Self {
            channel: Weak::clone(&self.channel),
        }
    }
}

impl<T> Drop for ShardMpscReceiver<T> {
    fn drop(&mut self) {
        let waiters: Vec<Waker> = {
            let mut state = self.channel.state.lock();
            state.rx_alive = false;
            state.queue.clear();
            state.queue.shrink_to_fit();
            state.recv_waker = None;
            let waiters = state.send_waiters.drain(..).map(|(_, w)| w).collect();
            state.send_waiters.shrink_to_fit();
            waiters
        };
        for waker in waiters {
            waker.wake();
        }
    }
}

#[cfg(test)]
impl<T> ShardMpscReceiver<T> {
    pub(crate) fn queue_capacity(&self) -> usize {
        self.channel.state.lock().queue.capacity()
    }
}

impl Mpsc for ShardMpsc {
    type Sender<T: OptionalSend> = ShardMpscSender<T>;
    type Receiver<T: OptionalSend> = ShardMpscReceiver<T>;
    type WeakSender<T: OptionalSend> = ShardMpscWeakSender<T>;

    fn channel<T: OptionalSend>(buffer: usize) -> (Self::Sender<T>, Self::Receiver<T>) {
        assert!(
            (1..=MAX_CAPACITY).contains(&buffer),
            "channel buffer size {buffer} out of range 1..={MAX_CAPACITY}"
        );
        let channel = Arc::new(Channel {
            cap: buffer,
            state: Mutex::new(State::new()),
        });
        (
            ShardMpscSender {
                channel: Arc::clone(&channel),
            },
            ShardMpscReceiver { channel },
        )
    }

    fn buffer_size_range() -> RangeInclusive<usize> {
        1..=MAX_CAPACITY
    }
}

/// Future returned by [`ShardMpscSender::send`].
pub(crate) struct SendFut<T> {
    channel: Arc<Channel<T>>,
    msg: Option<T>,
    waiter_id: Option<u64>,
}

impl<T> Unpin for SendFut<T> {}

impl<T> Drop for SendFut<T> {
    fn drop(&mut self) {
        let Some(id) = self.waiter_id.take() else {
            return;
        };
        let next = {
            let mut state = self.channel.state.lock();
            if let Some(pos) = state.send_waiters.iter().position(|(wid, _)| *wid == id) {
                state.send_waiters.remove(pos);
            }
            // Hand the wakeup baton on if a slot is open (for example, recv
            // popped this waiter and woke us just before we were cancelled).
            let next = if state.rx_alive && state.queue.len() < self.channel.cap {
                state.send_waiters.pop_front().map(|(_, w)| w)
            } else {
                None
            };
            state.shrink_waiters_if_idle();
            next
        };
        if let Some(waker) = next {
            waker.wake();
        }
    }
}

impl<T: OptionalSend> Future for SendFut<T> {
    type Output = Result<(), SendError<T>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let (result, recv_waker) = {
            let mut state = this.channel.state.lock();
            if !state.rx_alive {
                if let Some(id) = this.waiter_id.take()
                    && let Some(pos) = state.send_waiters.iter().position(|(wid, _)| *wid == id)
                {
                    state.send_waiters.remove(pos);
                    state.shrink_waiters_if_idle();
                }
                let msg = this.msg.take().expect("SendFut polled after completion");
                return Poll::Ready(Err(SendError(msg)));
            }
            if state.queue.len() < this.channel.cap {
                if let Some(id) = this.waiter_id.take()
                    && let Some(pos) = state.send_waiters.iter().position(|(wid, _)| *wid == id)
                {
                    state.send_waiters.remove(pos);
                    state.shrink_waiters_if_idle();
                }
                let msg = this.msg.take().expect("SendFut polled after completion");
                state.queue.push_back(msg);
                (Ok(()), state.recv_waker.take())
            } else {
                match this.waiter_id {
                    Some(id) => {
                        if let Some((_, existing)) =
                            state.send_waiters.iter_mut().find(|(wid, _)| *wid == id)
                        {
                            if !existing.will_wake(cx.waker()) {
                                *existing = cx.waker().clone();
                            }
                        } else {
                            // Another sender took the slot after we were popped.
                            state.send_waiters.push_back((id, cx.waker().clone()));
                        }
                    }
                    None => {
                        let id = state.next_waiter_id;
                        state.next_waiter_id = state.next_waiter_id.wrapping_add(1);
                        this.waiter_id = Some(id);
                        state.send_waiters.push_back((id, cx.waker().clone()));
                    }
                }
                return Poll::Pending;
            }
        };
        if let Some(waker) = recv_waker {
            waker.wake();
        }
        Poll::Ready(result)
    }
}

/// Future returned by [`ShardMpscReceiver::recv`].
pub(crate) struct RecvFut<'a, T> {
    channel: &'a Arc<Channel<T>>,
}

impl<T: OptionalSend> Future for RecvFut<'_, T> {
    type Output = Option<T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let (item, send_waker) = {
            let mut state = self.channel.state.lock();
            if let Some(item) = state.queue.pop_front() {
                state.shrink_queue_if_idle();
                let waker = if state.rx_alive {
                    let waker = state.send_waiters.pop_front().map(|(_, w)| w);
                    state.shrink_waiters_if_idle();
                    waker
                } else {
                    None
                };
                (Some(item), waker)
            } else if state.senders == 0 {
                return Poll::Ready(None);
            } else {
                match &mut state.recv_waker {
                    Some(existing) if existing.will_wake(cx.waker()) => {}
                    slot => *slot = Some(cx.waker().clone()),
                }
                return Poll::Pending;
            }
        };
        if let Some(waker) = send_waker {
            waker.wake();
        }
        Poll::Ready(item)
    }
}

impl<T: OptionalSend> MpscSender<ShardMpsc, T> for ShardMpscSender<T> {
    #[inline]
    fn send(&self, msg: T) -> impl Future<Output = Result<(), SendError<T>>> + OptionalSend {
        SendFut {
            channel: Arc::clone(&self.channel),
            msg: Some(msg),
            waiter_id: None,
        }
    }

    #[inline]
    fn downgrade(&self) -> <ShardMpsc as Mpsc>::WeakSender<T> {
        ShardMpscWeakSender {
            channel: Arc::downgrade(&self.channel),
        }
    }
}

impl<T: OptionalSend> MpscReceiver<T> for ShardMpscReceiver<T> {
    #[inline]
    fn recv(&mut self) -> impl Future<Output = Option<T>> + OptionalSend {
        RecvFut {
            channel: &self.channel,
        }
    }

    #[inline]
    fn try_recv(&mut self) -> Result<T, TryRecvError> {
        let (item, send_waker) = {
            let mut state = self.channel.state.lock();
            if let Some(item) = state.queue.pop_front() {
                state.shrink_queue_if_idle();
                let waker = if state.rx_alive {
                    let waker = state.send_waiters.pop_front().map(|(_, w)| w);
                    state.shrink_waiters_if_idle();
                    waker
                } else {
                    None
                };
                (Ok(item), waker)
            } else if state.senders == 0 {
                (Err(TryRecvError::Disconnected), None)
            } else {
                (Err(TryRecvError::Empty), None)
            }
        };
        if let Some(waker) = send_waker {
            waker.wake();
        }
        item
    }
}

impl<T: OptionalSend> MpscWeakSender<ShardMpsc, T> for ShardMpscWeakSender<T> {
    #[inline]
    fn upgrade(&self) -> Option<<ShardMpsc as Mpsc>::Sender<T>> {
        let channel = self.channel.upgrade()?;
        let mut state = channel.state.lock();
        if state.senders == 0 {
            return None;
        }
        state.senders += 1;
        drop(state);
        Some(ShardMpscSender { channel })
    }
}
