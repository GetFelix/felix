//! Authenticated streams kept open between requests.
//!
//! A group request has a stream to itself until it is answered. Opening one
//! costs an `auth` exchange, so an answered stream waits here, with the QUIC
//! connection it is on, for the next request made with the same credentials.
//!
//! An idle stream still holds stream credit, which subscriptions on the
//! connection need too. The number kept is bounded over every identity, each
//! one closes after a minute, and all of them close when a new stream finds no
//! credit.

use std::collections::VecDeque;
use std::pin::pin;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Waker};
use std::time::Duration;

use felix_transport::QuicConnection;
use quinn::{RecvStream, SendStream};
use tokio::time::Instant;

use super::{Credentials, Negotiated};
use crate::auth::now_secs;

/// Most idle streams one connection keeps, over every identity on it.
const MAX_IDLE: usize = 64;

/// How long a stream may wait for its next request.
const IDLE_FOR: Duration = Duration::from_secs(60);

/// A stream whose token expires within this many seconds is not used again.
/// The broker ends it at the expiry, perhaps with a request on it.
const EXPIRY_MARGIN_SECS: i64 = 30;

/// The idle streams of one QUIC connection.
pub(crate) struct IdleStreams {
    held: Mutex<Held>,
    idle_for: Duration,
}

impl IdleStreams {
    pub(super) fn new() -> Arc<Self> {
        Self::closing_after(IDLE_FOR)
    }

    fn closing_after(idle_for: Duration) -> Arc<Self> {
        Arc::new(Self {
            held: Mutex::new(Held::default()),
            idle_for,
        })
    }

    /// The most recently used stream opened with `credentials` and `token`
    /// that is still good. Streams found not to be are closed on the way.
    ///
    /// Good means the broker has sent nothing on it: it sends nothing unasked,
    /// so anything there is the stream's end or the error that ended it, which
    /// the next request would take for its own answer.
    pub(super) fn take(
        &self,
        connection: &QuicConnection,
        credentials: &Arc<Credentials>,
        token: &str,
    ) -> Option<IdleStream> {
        // Dropped after the lock: closing a stream takes the connection's.
        let mut closed = Vec::new();
        let mut held = self.held.lock().expect("idle streams");
        let mut index = held.streams.len();
        while index > 0 {
            index -= 1;
            if !Arc::ptr_eq(&held.streams[index].credentials, credentials) {
                continue;
            }
            let mut stream = held.streams.remove(index).expect("index is in range");
            if connection.close_reason().is_none()
                && stream.token == token
                && !stream.expires_soon()
                && stream.is_quiet()
            {
                drop(held);
                return Some(stream);
            }
            closed.push(stream);
        }
        drop(held);
        None
    }

    /// Keep a stream whose request was answered. Closes it instead if its
    /// token is about to expire or something waits for the connection's
    /// credit, and closes the longest idle one if there are now too many.
    pub(super) fn keep(self: &Arc<Self>, mut stream: IdleStream) {
        if stream.expires_soon() {
            return;
        }
        stream.since = Instant::now();
        let _closed = {
            let mut held = self.held.lock().expect("idle streams");
            if held.waiting > 0 {
                Some(stream)
            } else {
                held.streams.push_back(stream);
                if !held.sweeping {
                    held.sweeping = true;
                    tokio::spawn(sweep(Arc::downgrade(self), self.idle_for));
                }
                (held.streams.len() > MAX_IDLE)
                    .then(|| held.streams.pop_front())
                    .flatten()
            }
        };
    }

    /// Close every idle stream. Their credit comes back once the broker has
    /// closed its side.
    pub(super) fn close_all(&self) {
        let _closed = std::mem::take(&mut self.held.lock().expect("idle streams").streams);
    }

    /// Close every idle stream and keep none until the guard drops, for a
    /// caller waiting for the connection's credit.
    pub(super) fn give_way(self: &Arc<Self>) -> GivingWay {
        let _closed = {
            let mut held = self.held.lock().expect("idle streams");
            held.waiting += 1;
            std::mem::take(&mut held.streams)
        };
        GivingWay(Arc::clone(self))
    }

    /// Close the streams opened with `credentials`.
    pub(super) fn close_for(&self, credentials: &Arc<Credentials>) {
        let _closed: VecDeque<IdleStream> = {
            let mut held = self.held.lock().expect("idle streams");
            let (closed, kept) = std::mem::take(&mut held.streams)
                .into_iter()
                .partition(|stream| Arc::ptr_eq(&stream.credentials, credentials));
            held.streams = kept;
            closed
        };
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.held.lock().expect("idle streams").streams.len()
    }
}

#[derive(Default)]
struct Held {
    /// Longest idle first.
    streams: VecDeque<IdleStream>,
    /// Callers waiting for the connection's credit.
    waiting: usize,
    /// A task is closing streams as they reach `idle_for`.
    sweeping: bool,
}

/// A stream between requests. Dropping it closes it.
pub(super) struct IdleStream {
    pub(super) send: SendStream,
    pub(super) recv: RecvStream,
    pub(super) negotiated: Negotiated,
    /// The token the broker accepted on it.
    pub(super) token: String,
    /// The token's `exp`, if it has one.
    pub(super) expires_at: Option<i64>,
    pub(super) credentials: Arc<Credentials>,
    /// When its last request was answered.
    pub(super) since: Instant,
}

impl IdleStream {
    fn expires_soon(&self) -> bool {
        self.expires_at
            .is_some_and(|exp| exp.saturating_sub(now_secs()) <= EXPIRY_MARGIN_SECS)
    }

    /// Whether the receive side has nothing to say: no data, end or error.
    /// One poll takes nothing from a stream that has nothing.
    fn is_quiet(&mut self) -> bool {
        pin!(self.recv.read_chunk(1, true))
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    }
}

/// While held, the connection's answered streams close instead of waiting for
/// another request.
pub(super) struct GivingWay(Arc<IdleStreams>);

impl Drop for GivingWay {
    fn drop(&mut self) {
        self.0.held.lock().expect("idle streams").waiting -= 1;
    }
}

/// Close streams as they reach `idle_for`, until none are left.
async fn sweep(idle: Weak<IdleStreams>, idle_for: Duration) {
    loop {
        let next = {
            let Some(idle) = idle.upgrade() else { return };
            let mut closed = Vec::new();
            let mut held = idle.held.lock().expect("idle streams");
            while held
                .streams
                .front()
                .is_some_and(|stream| stream.since.elapsed() >= idle_for)
            {
                closed.extend(held.streams.pop_front());
            }
            let next = held.streams.front().map(|stream| stream.since + idle_for);
            // Under the lock, so a stream kept after this starts a new sweep.
            held.sweeping = next.is_some();
            drop(held);
            next
        };
        match next {
            Some(at) => tokio::time::sleep_until(at).await,
            None => return,
        }
    }
}

#[cfg(test)]
mod tests;
