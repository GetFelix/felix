//! A batch that names its shard goes out as a binary frame carrying the
//! shard, on that shard's writer, and only to a broker that answered the
//! extension.

use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use bytes::Bytes;
use felix_wire::AckMode;
use tokio::sync::mpsc;

use crate::publish::writer::{PublishRequest, PublishWorker};
use crate::publish::{Acked, OpenWorker, Publisher, PublisherInner};

/// What a writer was handed: which writer (0 is the pool's), and the frame.
type Sent = (usize, Bytes);

/// A writer that answers everything at once and reports its frames.
fn worker(id: usize, takes_named_shard: bool, sent: mpsc::UnboundedSender<Sent>) -> PublishWorker {
    let (tx, mut rx) = mpsc::channel::<PublishRequest>(8);
    let handle = tokio::spawn(async move {
        while let Some(request) = rx.recv().await {
            match request {
                PublishRequest::BinaryBytes {
                    bytes, response, ..
                } => {
                    let _ = sent.send((id, bytes));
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
        takes_width: false,
        takes_record_headers: false,
        takes_named_shard,
    }
}

fn publisher(takes_named_shard: bool) -> (Publisher, mpsc::UnboundedReceiver<Sent>) {
    let (sent, received) = mpsc::unbounded_channel();
    let opener: OpenWorker = {
        let sent = sent.clone();
        Arc::new(move || {
            let sent = sent.clone();
            Box::pin(async move { Ok(worker(1, takes_named_shard, sent)) })
        })
    };
    let pool = Arc::new(vec![worker(0, takes_named_shard, sent)]);
    let publisher = Publisher {
        inner: Arc::new(PublisherInner::with_shard_streams(pool, 4, opener)),
    };
    (publisher, received)
}

/// **A named shard is one binary frame carrying the shard**, acked or not, on
/// the shard's own writer.
#[tokio::test]
async fn a_named_shard_goes_out_as_one_binary_frame_on_its_writer() {
    for ack in [AckMode::None, AckMode::PerBatch] {
        let (publisher, mut received) = publisher(true);
        publisher
            .publish_batch_on_shard("t", "ns", "s", 3, vec![b"a".to_vec(), b"b".to_vec()], ack)
            .await
            .expect("publish");

        let (writer, bytes) = received.try_recv().expect("one frame sent");
        assert!(received.try_recv().is_err(), "more than one frame sent");
        assert_eq!(writer, 1, "not the shard's writer ({ack:?})");
        let frame = felix_wire::Frame::decode(bytes).expect("frame");
        assert_ne!(frame.header.flags & felix_wire::FLAG_EXTENDED, 0);
        // The extension word leads the payload.
        let word = u32::from_be_bytes(frame.payload[..4].try_into().expect("word"));
        assert_eq!(word, felix_wire::EXT_PUBLISH_SHARD);
        let batch = if ack == AckMode::None {
            felix_wire::binary::decode_publish_batch(&frame).expect("batch")
        } else {
            felix_wire::binary::decode_acked_publish_batch(&frame)
                .expect("acked batch")
                .batch
        };
        assert_eq!(batch.shard, Some(3));
        assert_eq!(batch.payloads, [b"a".as_slice(), b"b".as_slice()]);
    }
}

/// **A broker that did not answer the extension is sent nothing**: it would
/// refuse the frame and close the stream.
#[tokio::test]
async fn a_named_shard_is_refused_by_a_broker_without_the_extension() {
    let (publisher, mut received) = publisher(false);
    let err = publisher
        .publish_batch_on_shard("t", "ns", "s", 3, vec![b"a".to_vec()], AckMode::PerBatch)
        .await
        .expect_err("refused");
    assert!(
        err.to_string().contains("does not accept a named shard"),
        "{err:#}"
    );
    assert!(received.try_recv().is_err(), "a frame was sent");
}
