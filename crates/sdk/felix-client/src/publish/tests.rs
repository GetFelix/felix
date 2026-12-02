//! Tests for publishing, grouped by what they pin: the admission budget,
//! stream routing, per-shard streams, the public API, which encoding goes on
//! the wire, the writer task, how it fails, and the broker's acks.

mod ack;
mod admission;
mod api;
mod encoding;
mod headers;
mod named_shard;
mod routing;
mod shard_streams;
mod stub_broker;
mod widths;
mod writer;
mod writer_failures;

use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};

use super::Acked;
use super::routing::PublishSharding;
use super::writer::{PublishRequest, PublishWorker};
use super::{Publisher, PublisherInner};

pub(super) fn test_publish_permit() -> OwnedSemaphorePermit {
    Arc::new(Semaphore::new(1))
        .try_acquire_owned()
        .expect("test publish permit")
}

/// A worker whose "writer" acknowledges everything at once, until `Finish`.
pub(super) fn fake_worker() -> PublishWorker {
    let (tx, mut rx) = mpsc::channel::<PublishRequest>(8);
    let handle = tokio::spawn(async move {
        while let Some(request) = rx.recv().await {
            match request {
                PublishRequest::BinaryBytes { response, .. } => {
                    let _ = response.send(Ok(Acked::default()));
                }
                PublishRequest::Finish { response } => {
                    let _ = response.send(Ok(Acked::default()));
                    break;
                }
            }
        }
        Ok(())
    });
    PublishWorker {
        tx,
        handle: tokio::sync::Mutex::new(Some(handle)),
        request_counter: AtomicU64::new(1),
        server_flags: felix_wire::KNOWN_FLAGS,
        publish_window: 0,
        takes_width: true,
        takes_record_headers: false,
        takes_named_shard: true,
    }
}

pub(super) fn make_publisher(sharding: PublishSharding, workers: usize) -> Publisher {
    let publish_workers = (0..workers).map(|_| fake_worker()).collect();
    Publisher {
        inner: Arc::new(PublisherInner::new(Arc::new(publish_workers), sharding)),
    }
}

/// A one-record binary publish, the plain request for tests of the writer's
/// failure handling, ordering and windows.
pub(super) fn binary_request(
    ack: felix_wire::AckMode,
    request_id: Option<u64>,
    permit: OwnedSemaphorePermit,
    response: tokio::sync::oneshot::Sender<crate::publish::AckOutcome>,
) -> PublishRequest {
    binary_request_to("s", ack, request_id, permit, response)
}

/// [`binary_request`] to a named stream.
pub(super) fn binary_request_to(
    stream: &str,
    ack: felix_wire::AckMode,
    request_id: Option<u64>,
    permit: OwnedSemaphorePermit,
    response: tokio::sync::oneshot::Sender<crate::publish::AckOutcome>,
) -> PublishRequest {
    let bytes = felix_wire::binary::encode_publish_batch_bytes_with_headers(
        request_id.map(|id| (id, ack)),
        None,
        None,
        None,
        "t1",
        "ns",
        stream,
        &[b"x".as_slice()],
        &[None],
    )
    .expect("encode test publish");
    PublishRequest::BinaryBytes {
        bytes,
        item_count: 1,
        sample: false,
        declaration: None,
        ack,
        request_id,
        _permit: permit,
        response,
    }
}

/// The request id of an acked binary publish frame.
pub(super) fn acked_request_id(frame: &felix_wire::Frame) -> anyhow::Result<u64> {
    Ok(felix_wire::binary::decode_acked_publish_batch(frame)?.request_id)
}
