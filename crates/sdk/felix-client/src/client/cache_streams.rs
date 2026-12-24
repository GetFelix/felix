//! The streams under the cache workers: opening one, and opening another in
//! its place for as long as the connection lives.

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use anyhow::Result;
use felix_transport::QuicConnection;
use tokio::sync::{Notify, mpsc, watch};
use tokio::time::Instant;
use tracing::debug;

use super::connect::note_connection;
use super::discovery::bounded_by;
use crate::cache::{
    CacheRequest, CacheWorker, Ended, StreamState, hand_back_during, hand_back_queued,
    run_cache_worker_with_limit,
};
use crate::cluster::ReconnectPolicy;
use crate::config::{CACHE_WORKER_QUEUE_DEPTH, ClientRuntimeConfig};
use crate::connection::{Credentials, NodeConnections, OpenedStream};

/// The ceiling of the first wait between two tries at a stream.
const REOPEN_BACKOFF: Duration = Duration::from_millis(200);

/// The longest wait between two tries.
const REOPEN_MAX_BACKOFF: Duration = Duration::from_secs(5);

/// The same after an authentication failure, which seldom clears by itself.
/// Every try can cost a call to the token provider. A request does not wait it
/// out: it has the worker try early.
const REOPEN_AUTH_MAX_BACKOFF: Duration = Duration::from_secs(30);

/// The least time between a failed try and one a request asked for. A provider
/// that fails at once would otherwise be called as fast as requests arrive.
const NUDGE_GAP: Duration = Duration::from_millis(200);

/// Open one cache stream as `credentials` and start the worker that owns it.
pub(super) async fn open_cache_worker(
    node: &Arc<NodeConnections>,
    credentials: &Arc<Credentials>,
    counts: &Arc<Vec<AtomicUsize>>,
    worker_connections: &mut Vec<QuicConnection>,
    runtime_config: ClientRuntimeConfig,
) -> Result<CacheWorker> {
    let mut opened = open_stream(node, credentials, runtime_config).await?;
    let conn_index = opened.lease.slot();
    debug!(conn_index, "client cache stream authenticated");
    // The one `is_usable` watches. A later stream may be on another connection
    // of the set, but the client is finished when this one goes.
    let home = opened.lease.connection().clone();
    note_connection(worker_connections, &home);
    let (tx, mut rx) = mpsc::channel(CACHE_WORKER_QUEUE_DEPTH);
    let (state, stream) = watch::channel(StreamState::Open);
    let try_now = Arc::new(Notify::new());
    let nudged = Arc::clone(&try_now);
    let counts = Arc::clone(counts);
    let node = Arc::clone(node);
    let credentials = Arc::clone(credentials);
    let max_frame_bytes = runtime_config.max_frame_bytes;
    tokio::spawn(async move {
        loop {
            let renewal = opened.renewal(max_frame_bytes);
            let OpenedStream {
                send, recv, lease, ..
            } = opened;
            let ended = run_cache_worker_with_limit(
                conn_index,
                send,
                recv,
                &mut rx,
                &counts,
                max_frame_bytes,
                Some(renewal),
            )
            .await;
            // Before the next open, which would not count its place as free.
            drop(lease);
            if matches!(ended, Ended::Finished) {
                break;
            }
            let reopened = reopen(
                || open_stream(&node, &credentials, runtime_config),
                home.closed(),
                &state,
                &nudged,
                &mut rx,
                &counts,
                conn_index,
            );
            match reopened.await {
                Some(next) => opened = next,
                None => break,
            }
            state.send_replace(StreamState::Open);
        }
        state.send_replace(StreamState::Stopped);
        hand_back_queued(rx).await;
    });
    Ok(CacheWorker {
        tx,
        conn_index,
        stream,
        try_now,
    })
}

/// One stream, within the connect timeout. The token comes first and outside
/// it, as in `Connection::open_event_stream_bounded`.
async fn open_stream(
    node: &Arc<NodeConnections>,
    credentials: &Arc<Credentials>,
    runtime_config: ClientRuntimeConfig,
) -> Result<OpenedStream> {
    credentials.fetch().await?;
    let open = pin!(node.open_as(credentials));
    bounded_by(runtime_config.connect_timeout, "open a cache stream", open).await
}

/// Call `open` until it succeeds, with a backoff between tries that `try_now`
/// cuts short to [`NUDGE_GAP`], saying in `state` how it goes and handing back
/// every request that reaches the worker meanwhile. `None` once `lost` resolves or nothing can send a request.
async fn reopen<T, Fut>(
    open: impl Fn() -> Fut,
    lost: impl Future,
    state: &watch::Sender<StreamState>,
    try_now: &Notify,
    rx: &mut mpsc::Receiver<CacheRequest>,
    counts: &[AtomicUsize],
    conn_index: usize,
) -> Option<T>
where
    Fut: Future<Output = Result<T>>,
{
    state.send_replace(StreamState::Reopening);
    let tries = async {
        let mut failed = 0;
        loop {
            let err = match open().await {
                Ok(opened) => return opened,
                Err(err) => err,
            };
            debug!(conn_index, error = %format!("{err:#}"), "could not replace a cache stream");
            let wait = reopen_delay(failed, &err);
            failed += 1;
            state.send_replace(StreamState::Down(Arc::new(err)));
            let failed_at = Instant::now();
            if tokio::time::timeout(wait, try_now.notified()).await.is_ok() {
                // Said before the gap, so other requests wait for this try
                // and don't ask another worker for one.
                state.send_replace(StreamState::Reopening);
                tokio::time::sleep_until(failed_at + NUDGE_GAP).await;
            }
        }
    };
    let tries = async {
        tokio::select! {
            biased;
            _ = lost => None,
            opened = tries => Some(opened),
        }
    };
    hand_back_during(rx, counts, conn_index, tries).await?
}

/// The wait after `failed` earlier failures and then `err`, with full jitter,
/// since every worker of a client can lose its stream at once.
fn reopen_delay(failed: usize, err: &anyhow::Error) -> Duration {
    let max_backoff = if err.is::<crate::AuthError>() {
        REOPEN_AUTH_MAX_BACKOFF
    } else {
        REOPEN_MAX_BACKOFF
    };
    let pace = ReconnectPolicy {
        backoff: REOPEN_BACKOFF,
        max_backoff,
        ..ReconnectPolicy::default()
    };
    pace.delay_before(failed)
}

#[cfg(test)]
mod tests;
