use std::sync::Arc;
use std::sync::atomic::AtomicU64;

#[cfg(feature = "telemetry")]
use anyhow::{Context, Result};
use felix_wire::AckMode;
use tokio::sync::mpsc;

#[cfg(feature = "telemetry")]
use crate::publish::PublishAdmission;
use crate::publish::writer::{PublishRequest, PublishWorker};
use crate::publish::{Acked, PublishSharding, Publisher, PublisherInner};

#[tokio::test]
async fn unacked_publish_goes_out_as_a_binary_frame() {
    let (tx, mut rx) = mpsc::channel::<PublishRequest>(2);
    let publisher = Publisher {
        cutoff: None,
        inner: Arc::new(PublisherInner::new(
            Arc::new(vec![PublishWorker {
                tx,
                handle: tokio::sync::Mutex::new(None),
                request_counter: AtomicU64::new(1),
                server_flags: felix_wire::KNOWN_FLAGS,
                publish_window: 0,
                takes_record_headers: false,
            }]),
            PublishSharding::RoundRobin,
        )),
    };

    let binary_publish = tokio::spawn({
        let publisher = publisher.clone();
        async move {
            publisher
                .publish("t", "ns", "s", b"binary".to_vec(), AckMode::None)
                .await
        }
    });
    let request = rx.recv().await.expect("binary request");
    match request {
        PublishRequest::BinaryBytes {
            bytes,
            item_count,
            response,
            ..
        } => {
            let frame = felix_wire::Frame::decode(bytes).expect("binary frame");
            let batch = felix_wire::binary::decode_publish_batch(&frame).expect("binary batch");
            assert_eq!(item_count, 1);
            assert_eq!(batch.payloads.len(), 1);
            assert_eq!(batch.payloads[0], b"binary".as_slice());
            let _ = response.send(Ok(Acked::default()));
        }
        _ => panic!("unacked publish should use binary encoding"),
    }
    binary_publish
        .await
        .expect("binary task")
        .expect("binary publish");
}

#[tokio::test]
#[cfg(feature = "telemetry")]
async fn publish_batch_binary_appends_bench_ts_when_enabled() -> Result<()> {
    let (tx, mut rx) = mpsc::channel::<PublishRequest>(1);
    let handle = tokio::spawn(async move {
        if let Some(PublishRequest::BinaryBytes {
            bytes, response, ..
        }) = rx.recv().await
        {
            let frame = felix_wire::Frame::decode(bytes).context("decode frame")?;
            let decoded =
                felix_wire::binary::decode_publish_batch(&frame).context("decode publish batch")?;
            assert_eq!(decoded.payloads.len(), 1);
            assert!(decoded.payloads[0].len() > 1);
            let _ = response.send(Ok(Acked::default()));
        }
        Ok(())
    });

    let publisher = Publisher {
        cutoff: None,
        inner: Arc::new({
            let mut inner = PublisherInner::with_admission(
                Arc::new(vec![PublishWorker {
                    tx,
                    handle: tokio::sync::Mutex::new(Some(handle)),
                    request_counter: AtomicU64::new(1),
                    server_flags: felix_wire::KNOWN_FLAGS,
                    publish_window: 0,
                    takes_record_headers: false,
                }]),
                PublishSharding::RoundRobin,
                Arc::new(PublishAdmission::new(
                    crate::config::DEFAULT_PUBLISH_INFLIGHT_BYTES,
                )),
                ahash::RandomState::new(),
            );
            inner.bench_embed_ts = true;
            inner
        }),
    };
    publisher
        .publish_batch_binary("t", "ns", "s", &[b"x".to_vec()])
        .await
        .expect("publish batch binary");
    publisher.finish().await.expect("finish");
    Ok(())
}

/// Without a bench timestamp the publisher borrows the caller's records
/// (#3857); the client-level copy is pinned in `cluster::tests::batch_copies`.
#[tokio::test]
async fn stamped_borrows_records_without_a_bench_timestamp() {
    let publisher = super::make_publisher(PublishSharding::RoundRobin, 1);
    let payloads = vec![vec![1u8; 1024]; 64];
    match publisher.stamped(&payloads) {
        std::borrow::Cow::Borrowed(borrowed) => assert!(std::ptr::eq(borrowed, &payloads[..])),
        std::borrow::Cow::Owned(_) => panic!("records were copied without a bench timestamp"),
    }
}
