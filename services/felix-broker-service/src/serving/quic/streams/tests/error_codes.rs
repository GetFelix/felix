//! Every client is told the code and retry class of a failure.

use felix_wire::{ErrorCode, RetryClass};

use super::*;

fn auth_offering(fixture: &AuthFixture) -> Message {
    felix_wire::baseline_auth(&fixture.tenant_id, &fixture.token)
}

fn publish(request_id: u64) -> Frame {
    binary_acked_publish_frame(request_id, "t1", "default", "updates", b"payload")
}

/// A failed binary ack as the writer would encode it.
#[derive(Debug)]
struct Refusal {
    code: Option<ErrorCode>,
    retry: Option<RetryClass>,
    message: String,
}

fn refusals(outgoing: Vec<Outgoing>) -> Vec<Refusal> {
    outgoing
        .into_iter()
        .filter_map(|outgoing| match outgoing {
            Outgoing::PublishAck {
                code,
                error: Some(message),
                ..
            } => Some(Refusal {
                code: code.as_ref().map(|(code, _)| code.clone()),
                retry: code.map(|(_, retry)| retry),
                message,
            }),
            _ => None,
        })
        .collect()
}

/// Run the frames and return the failed acks as the writer would send them.
async fn publish_errors(broker: Arc<Broker>, auth: &AuthFixture) -> Result<Vec<Refusal>> {
    let frames = vec![
        Ok(Some(frame_from_message(auth_offering(auth)))),
        Ok(Some(publish(7))),
    ];
    let (_, outgoing) = run_control_loop_with_frames(
        broker,
        Arc::clone(&auth.auth),
        frames,
        BrokerConfig::default(),
    )
    .await?;
    Ok(refusals(outgoing))
}

fn code_of(refusal: &Refusal) -> (Option<ErrorCode>, Option<RetryClass>) {
    (refusal.code.clone(), refusal.retry)
}

#[tokio::test]
async fn a_client_is_told_forbidden() -> Result<()> {
    let broker = Arc::new(Broker::new(EphemeralCache::new().into()));
    let auth = auth_fixture("t1", vec![]);
    let errors = publish_errors(broker, &auth).await?;
    assert_eq!(errors.len(), 1);
    assert_eq!(
        code_of(&errors[0]),
        (Some(ErrorCode::Forbidden), Some(RetryClass::Fatal))
    );
    Ok(())
}

#[tokio::test]
async fn a_client_is_told_not_found() -> Result<()> {
    let broker = Arc::new(Broker::new(EphemeralCache::new().into()));
    let auth = auth_fixture("t1", default_perms());
    let errors = publish_errors(broker, &auth).await?;
    assert_eq!(errors.len(), 1);
    assert_eq!(
        code_of(&errors[0]),
        (Some(ErrorCode::NotFound), Some(RetryClass::RetryAfter))
    );
    assert!(errors[0].message.starts_with("stream not found"));
    Ok(())
}

/// A stream the broker does not know is `not_found` to a client that
/// declared a width for it, not `stale_width`: a deleted stream has to read
/// as gone, so the client waits for it rather than asking a width it lacks.
#[tokio::test]
async fn a_declared_batch_to_an_unknown_stream_is_not_found() -> Result<()> {
    let broker = Arc::new(Broker::new(EphemeralCache::new().into()));
    let auth = auth_fixture("t1", default_perms());
    let frames = vec![
        Ok(Some(frame_from_message(auth_offering(&auth)))),
        Ok(Some(frame_from_message(Message::PublishWidth {
            tenant_id: "t1".to_string(),
            namespace: "default".to_string(),
            stream: "updates".to_string(),
            shards: 4,
            routing: None,
        }))),
        Ok(Some(Frame::decode(
            felix_wire::binary::encode_acked_publish_batch_bytes_keyed(
                1,
                felix_wire::AckMode::PerBatch,
                Some(b"customer-7"),
                "t1",
                "default",
                "updates",
                &[b"payload".to_vec()],
            )?,
        )?)),
    ];
    let (_, outgoing) = run_control_loop_with_frames(
        broker,
        Arc::clone(&auth.auth),
        frames,
        BrokerConfig::default(),
    )
    .await?;
    let errors = refusals(outgoing);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(code_of(&errors[0]).0, Some(ErrorCode::NotFound));
    Ok(())
}
