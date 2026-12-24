//! The cache worker: one task that owns one bi-directional stream and runs
//! one request/response round trip at a time on it.
//!
//! Strictly sequential exchanges keep each response next to its request, so
//! matching them is just a request-id check. Callers reach a worker through a
//! bounded queue, which is what pushes back when it falls behind.
//!
//! A worker outlives its stream. When the stream ends it opens another, trying
//! again after a backoff for as long as the connection lives, and hands back
//! what reaches it meanwhile, so no request waits on a stream that is not there.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::{Context, Result};
use bytes::{Bytes, BytesMut};
use felix_wire::{Frame, Message};
use quinn::{RecvStream, SendStream};
use tokio::sync::{Notify, mpsc, watch};
use tracing::debug;

use super::{CacheConditionResult, LeaseToken, LeaseWrite, VersionedValue};
use crate::answer::{self, Reply};
use crate::connection::Renewal;
use crate::frame_io::{
    read_frame_cache_timed_into_with_limit, refusal_after_failed_write, write_frame_parts,
};
#[cfg(feature = "telemetry")]
use crate::timings;

pub(crate) struct CacheWorker {
    pub(crate) tx: mpsc::Sender<CacheRequest>,
    pub(crate) conn_index: usize,
    pub(crate) stream: watch::Receiver<StreamState>,
    /// Has a worker that is waiting between two tries at a stream try now.
    pub(crate) try_now: Arc<Notify>,
}

/// Whether a worker has a stream to send requests on.
#[derive(Debug, Clone)]
pub(crate) enum StreamState {
    Open,
    /// The stream ended, and the first try at another is still going.
    Reopening,
    /// That try failed, for this reason. The worker keeps trying.
    Down(Arc<anyhow::Error>),
    /// The connection is gone, and the worker with it.
    Stopped,
}

pub(crate) enum CacheRequest {
    Put {
        request_id: u64,
        message: Message,
        response: Reply<()>,
    },
    /// A request answered with `CacheValue`: a read, or a delete reporting what
    /// it removed. One variant because the exchange is identical — only the
    /// message sent differs, and the worker does not need to know which.
    Get {
        request_id: u64,
        message: Message,
        response: Reply<Option<Bytes>>,
    },
    /// A request answered with `CounterValue`: an add reporting the sum it
    /// produced, or a read of the current one. Same exchange, different
    /// answer shape.
    Counter {
        request_id: u64,
        message: Message,
        response: Reply<Option<i64>>,
    },
    /// A get that wants the value's version too.
    Versioned {
        request_id: u64,
        message: Message,
        response: Reply<Option<VersionedValue>>,
    },
    /// A conditional put or delete, answered with `CacheConditionResult`
    /// and, for a put that asked, a lease token.
    Conditional {
        request_id: u64,
        message: Message,
        response: Reply<LeaseWrite>,
    },
}

/// Why a worker stopped using its stream.
#[derive(Debug)]
pub(crate) enum Ended {
    /// Nothing can send it another request.
    Finished,
    /// The broker would not read a frame over its limit. The connection is
    /// fine, so another stream on it can take the next request.
    FrameRefused,
    /// The stream failed.
    Failed,
}

impl CacheRequest {
    pub(crate) fn into_message(self) -> Message {
        match self {
            Self::Put { message, .. }
            | Self::Get { message, .. }
            | Self::Counter { message, .. }
            | Self::Versioned { message, .. }
            | Self::Conditional { message, .. } => message,
        }
    }

    /// Give a request that was never written back to its caller, which can
    /// hand it to another worker.
    fn hand_back(self) {
        fn unsent<T>(message: Message, response: Reply<T>) {
            drop(response.send(Err(Unsent(Box::new(message)).into())));
        }
        match self {
            Self::Put {
                message, response, ..
            } => unsent(message, response),
            Self::Get {
                message, response, ..
            } => unsent(message, response),
            Self::Counter {
                message, response, ..
            } => unsent(message, response),
            Self::Versioned {
                message, response, ..
            } => unsent(message, response),
            Self::Conditional {
                message, response, ..
            } => unsent(message, response),
        }
    }
}

/// A request handed back unwritten, with its message.
#[derive(Debug)]
pub(crate) struct Unsent(pub(crate) Box<Message>);

impl std::fmt::Display for Unsent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the cache stream ended before the request was sent")
    }
}

impl std::error::Error for Unsent {}

pub(crate) async fn run_cache_worker_with_limit(
    conn_index: usize,
    mut send: SendStream,
    mut recv: RecvStream,
    rx: &mut mpsc::Receiver<CacheRequest>,
    cache_conn_counts: &[AtomicUsize],
    max_frame_bytes: usize,
    mut renewal: Option<Renewal>,
) -> Ended {
    // Single writer for a cache stream; handles sequential request/response pairs.
    let sample = crate::telemetry::t_should_sample();
    #[cfg(not(feature = "telemetry"))]
    let _ = sample;
    #[cfg(feature = "telemetry")]
    if sample {
        let open_ns = 0;
        timings::record_cache_open_stream_ns(open_ns);
    }
    let mut frame_scratch = BytesMut::with_capacity(64 * 1024);
    debug!(conn_index, "cache worker started");
    let mut ended = Ended::Finished;
    while let Some(request) = rx.recv().await {
        debug!(conn_index, "cache worker received request");
        // Requests run one at a time, so nothing is in flight to settle first.
        if let Some(renewal) = renewal.as_mut()
            && renewal.due()
            && let Some(fresh) = renewal.newer_token().await
        {
            renewal.move_to(fresh, &mut send, &mut recv).await;
        }
        let result = handle_cache_request(
            &mut send,
            &mut recv,
            request,
            &mut frame_scratch,
            max_frame_bytes,
        )
        .await;

        count_done(cache_conn_counts, conn_index);
        if let Err(why) = result {
            debug!(conn_index, ?why, "cache worker request failed");
            ended = why;
            break;
        }
    }
    let _ = send.finish();
    debug!(conn_index, "cache worker exited");
    ended
}

/// Wait for `work`, handing back every request that arrives meanwhile. `None`
/// means nothing can send another request.
pub(crate) async fn hand_back_during<T>(
    rx: &mut mpsc::Receiver<CacheRequest>,
    cache_conn_counts: &[AtomicUsize],
    conn_index: usize,
    work: impl Future<Output = T>,
) -> Option<T> {
    tokio::pin!(work);
    loop {
        tokio::select! {
            biased;
            done = &mut work => return Some(done),
            request = rx.recv() => {
                request?.hand_back();
                count_done(cache_conn_counts, conn_index);
            }
        }
    }
}

/// Hand back what is still queued for a worker that has stopped.
pub(crate) async fn hand_back_queued(mut rx: mpsc::Receiver<CacheRequest>) {
    rx.close();
    while let Some(request) = rx.recv().await {
        request.hand_back();
    }
}

/// Lower the connection's in-flight gauge, saturating at 0.
fn count_done(cache_conn_counts: &[AtomicUsize], conn_index: usize) {
    let counter = &cache_conn_counts[conn_index];
    let lowered = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        current.checked_sub(1)
    });
    if let Ok(before) = lowered {
        t_gauge!("felix_client_cache_conn_ops", "conn" => conn_index.to_string())
            .set((before - 1) as f64);
        #[cfg(not(feature = "telemetry"))]
        let _ = before;
    }
}

/// Whether `message` may change something on the broker.
pub(crate) fn is_write(message: &Message) -> bool {
    !matches!(
        message,
        Message::CacheGet { .. } | Message::CounterGet { .. }
    )
}

/// Write a request. An error means the broker does not have all of it and so
/// cannot have applied it: the broker's refusal when it sent one, which it does
/// before it stops reading a frame over its limit, else the write's own error.
async fn send_request(
    send: &mut SendStream,
    recv: &mut RecvStream,
    frame: &Frame,
    scratch: &mut BytesMut,
    max_frame_bytes: usize,
    refused_as: &'static str,
) -> Result<()> {
    let Err(failed) = write_frame_parts(send, frame).await else {
        return Ok(());
    };
    match refusal_after_failed_write(recv, scratch, max_frame_bytes).await {
        Some(Message::Error {
            message,
            code,
            retry,
            detail,
        }) => Err(crate::error::refused(
            refused_as, message, code, retry, detail,
        )),
        _ => Err(failed),
    }
}

/// What a failure after the request went out means. A coded refusal says what
/// happened to it; nothing else does, so a write is then in doubt.
fn after_send(err: anyhow::Error, write: bool) -> anyhow::Error {
    if write && !err.is::<crate::error::BrokerError>() {
        answer::lost(format!("{err:#}"))
    } else {
        err
    }
}

async fn handle_cache_request(
    send: &mut SendStream,
    recv: &mut RecvStream,
    request: CacheRequest,
    frame_scratch: &mut BytesMut,
    max_frame_bytes: usize,
) -> Result<(), Ended> {
    let sample = crate::telemetry::t_should_sample();
    match request {
        CacheRequest::Put {
            request_id,
            message,
            response,
        } => {
            let result = cache_round_trip(
                send,
                recv,
                message,
                sample,
                request_id,
                frame_scratch,
                max_frame_bytes,
            )
            .await;
            match result {
                Ok(_) => {
                    let _ = response.send(Ok(()));
                    Ok(())
                }
                Err(err) => {
                    let stream = stream_outcome(&err);
                    let _ = response.send(Err(err));
                    stream
                }
            }
        }
        CacheRequest::Get {
            request_id,
            message,
            response,
        } => {
            let result = cache_round_trip(
                send,
                recv,
                message,
                sample,
                request_id,
                frame_scratch,
                max_frame_bytes,
            )
            .await;
            match result {
                Ok((value, _)) => {
                    let _ = response.send(Ok(value));
                    Ok(())
                }
                Err(err) => {
                    let stream = stream_outcome(&err);
                    let _ = response.send(Err(err));
                    stream
                }
            }
        }
        CacheRequest::Versioned {
            request_id,
            message,
            response,
        } => {
            let result = cache_round_trip(
                send,
                recv,
                message,
                sample,
                request_id,
                frame_scratch,
                max_frame_bytes,
            )
            .await;
            let stream = result.as_ref().err().map_or(Ok(()), stream_outcome);
            let _ = response.send(result.and_then(|(value, version)| match (value, version) {
                (Some(value), Some(version)) => Ok(Some(VersionedValue { value, version })),
                (None, _) => Ok(None),
                // Every cache store keeps versions, so a read answered without
                // one is a malformed frame.
                (Some(_), None) => Err(anyhow::anyhow!(
                    "malformed cache answer: a value without a version"
                )),
            }));
            stream
        }
        CacheRequest::Conditional {
            request_id,
            message,
            response,
        } => {
            match conditional_round_trip(
                send,
                recv,
                message,
                sample,
                request_id,
                frame_scratch,
                max_frame_bytes,
            )
            .await
            {
                Ok(answer) => {
                    let _ = response.send(Ok(answer));
                    Ok(())
                }
                Err(err) => {
                    let stream = stream_outcome(&err);
                    let _ = response.send(Err(err));
                    stream
                }
            }
        }
        CacheRequest::Counter {
            request_id,
            message,
            response,
        } => {
            let result = counter_round_trip(
                send,
                recv,
                message,
                sample,
                request_id,
                frame_scratch,
                max_frame_bytes,
            )
            .await;
            match result {
                Ok(value) => {
                    let _ = response.send(Ok(value));
                    Ok(())
                }
                Err(err) => {
                    let stream = stream_outcome(&err);
                    let _ = response.send(Err(err));
                    stream
                }
            }
        }
    }
}

/// Whether the stream can take the next request after `err`.
///
/// A refusal the broker sent back is a whole answer, so the stream is still in
/// step and the worker keeps going, unless it refused to read the frame.
/// Anything else may have left half a frame on it, so the worker stops.
fn stream_outcome(err: &anyhow::Error) -> Result<(), Ended> {
    match err.downcast_ref::<crate::error::BrokerError>() {
        Some(refusal) if refusal.ended_stream() => Err(Ended::FrameRefused),
        Some(_) => Ok(()),
        None => Err(Ended::Failed),
    }
}

async fn cache_round_trip(
    send: &mut SendStream,
    recv: &mut RecvStream,
    message: Message,
    sample: bool,
    request_id: u64,
    frame_scratch: &mut BytesMut,
    max_frame_bytes: usize,
) -> Result<(Option<Bytes>, Option<u64>)> {
    // Encode -> write -> read -> decode in one stream round trip.
    let encode_start = crate::telemetry::t_now_if(sample);
    #[cfg(not(feature = "telemetry"))]
    let _ = encode_start;
    let write = is_write(&message);
    let frame = message.encode().context("encode message")?;
    #[cfg(feature = "telemetry")]
    if let Some(start) = encode_start {
        let encode_ns = start.elapsed().as_nanos() as u64;
        timings::record_cache_encode_ns(encode_ns);
    }
    let write_start = crate::telemetry::t_now_if(sample);
    #[cfg(not(feature = "telemetry"))]
    let _ = write_start;
    send_request(
        send,
        recv,
        &frame,
        frame_scratch,
        max_frame_bytes,
        "cache error",
    )
    .await?;
    #[cfg(feature = "telemetry")]
    if let Some(start) = write_start {
        let write_ns = start.elapsed().as_nanos() as u64;
        timings::record_cache_write_ns(write_ns);
    }
    let answer: Result<(Option<Bytes>, Option<u64>)> = async {
        let frame = match read_frame_cache_timed_into_with_limit(
            recv,
            sample,
            frame_scratch,
            max_frame_bytes,
        )
        .await?
        {
            Some(frame) => frame,
            None => return Err(anyhow::anyhow!("cache response closed")),
        };
        let decode_start = crate::telemetry::t_now_if(sample);
        #[cfg(not(feature = "telemetry"))]
        let _ = decode_start;
        let response = Message::decode(frame).context("decode message")?;
        #[cfg(feature = "telemetry")]
        if let Some(start) = decode_start {
            let decode_ns = start.elapsed().as_nanos() as u64;
            timings::record_cache_decode_ns(decode_ns);
        }
        match response {
            Message::CacheOk {
                request_id: resp_id,
            } => {
                if resp_id != request_id {
                    return Err(anyhow::anyhow!("cache put request id mismatch"));
                }
                Ok((None, None))
            }
            Message::Ok => Err(anyhow::anyhow!(
                "cache response missing request id (protocol violation)"
            )),
            Message::CacheValue {
                value,
                request_id: resp_id,
                version,
                ..
            } => {
                if let Some(resp_id) = resp_id
                    && resp_id != request_id
                {
                    return Err(anyhow::anyhow!("cache get request id mismatch"));
                }
                Ok((value, version))
            }
            Message::Error {
                message,
                code,
                retry,
                detail,
            } => Err(crate::error::refused(
                "cache error",
                message,
                code,
                retry,
                detail,
            )),
            other => Err(anyhow::anyhow!("cache response unexpected: {other:?}")),
        }
    }
    .await;
    answer.map_err(|err| after_send(err, write))
}

/// The counter exchange: identical plumbing, a `CounterValue` answer.
async fn counter_round_trip(
    send: &mut SendStream,
    recv: &mut RecvStream,
    message: Message,
    sample: bool,
    request_id: u64,
    frame_scratch: &mut BytesMut,
    max_frame_bytes: usize,
) -> Result<Option<i64>> {
    let write = is_write(&message);
    let frame = message.encode().context("encode message")?;
    send_request(
        send,
        recv,
        &frame,
        frame_scratch,
        max_frame_bytes,
        "counter error",
    )
    .await?;
    let answer: Result<Option<i64>> = async {
        let frame = match read_frame_cache_timed_into_with_limit(
            recv,
            sample,
            frame_scratch,
            max_frame_bytes,
        )
        .await?
        {
            Some(frame) => frame,
            None => return Err(anyhow::anyhow!("counter response closed")),
        };
        match Message::decode(frame).context("decode message")? {
            Message::CounterValue {
                value,
                request_id: resp_id,
            } => {
                if resp_id != request_id {
                    return Err(anyhow::anyhow!("counter request id mismatch"));
                }
                Ok(value)
            }
            Message::Error {
                message,
                code,
                retry,
                detail,
            } => Err(crate::error::refused(
                "counter error",
                message,
                code,
                retry,
                detail,
            )),
            other => Err(anyhow::anyhow!("counter response unexpected: {other:?}")),
        }
    }
    .await;
    answer.map_err(|err| after_send(err, write))
}

/// The conditional-write exchange: a `CacheConditionResult` answer.
async fn conditional_round_trip(
    send: &mut SendStream,
    recv: &mut RecvStream,
    message: Message,
    sample: bool,
    request_id: u64,
    frame_scratch: &mut BytesMut,
    max_frame_bytes: usize,
) -> Result<LeaseWrite> {
    let write = is_write(&message);
    let frame = message.encode().context("encode message")?;
    send_request(
        send,
        recv,
        &frame,
        frame_scratch,
        max_frame_bytes,
        "cache error",
    )
    .await?;
    let answer: Result<LeaseWrite> = async {
        let frame = match read_frame_cache_timed_into_with_limit(
            recv,
            sample,
            frame_scratch,
            max_frame_bytes,
        )
        .await?
        {
            Some(frame) => frame,
            None => return Err(anyhow::anyhow!("cache response closed")),
        };
        match Message::decode(frame).context("decode message")? {
            Message::CacheConditionResult {
                applied,
                version,
                request_id: resp_id,
                lease_token,
                lease_refused,
            } => {
                if resp_id != request_id {
                    return Err(anyhow::anyhow!("cache condition request id mismatch"));
                }
                Ok(LeaseWrite {
                    result: CacheConditionResult { applied, version },
                    token: lease_token.map(|lease| LeaseToken {
                        token: lease.token,
                        expires_at: lease.expires_at,
                    }),
                    token_refused: lease_refused,
                })
            }
            Message::Error {
                message,
                code,
                retry,
                detail,
            } => Err(crate::error::refused(
                "cache error",
                message,
                code,
                retry,
                detail,
            )),
            other => Err(anyhow::anyhow!("cache response unexpected: {other:?}")),
        }
    }
    .await;
    answer.map_err(|err| after_send(err, write))
}
