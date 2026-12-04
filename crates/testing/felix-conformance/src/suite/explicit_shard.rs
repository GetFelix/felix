//! Writes that name their shard instead of hashing a key.
//!
//! The scenarios are the `explicit_shard.*` entries in `scenarios.toml`. The
//! suite's broker is a single node, so every stream has one shard: shard 0 is
//! in range and anything above it is not.

use anyhow::{Result, anyhow, bail};
use bytes::Bytes;
use felix_broker_service::serving::quic;
use felix_wire::{AckMode, EXT_PUBLISH_SHARD, ErrorCode, Message, StateChange, binary};

use super::MAX_TEST_FRAME_BYTES;
use super::commit::COMMIT_STREAM;
use super::fixture::AuthFixture;
use super::frames::read_frame;

pub(crate) async fn run_explicit_shard(
    connection: &felix_transport::QuicConnection,
    auth: &AuthFixture,
) -> Result<()> {
    println!("Running explicit shard checks...");
    let (mut send, mut recv) = connection.open_bi().await?;
    let mut scratch = quic::FrameScratch::new();
    let mut offer = felix_wire::baseline_auth(auth.tenant_id.clone(), auth.token.clone());
    if let Message::Auth {
        client_flags: Some(flags),
        client_flags_ext,
        ..
    } = &mut offer
    {
        (*flags, *client_flags_ext) = felix_wire::offer_flags(*flags, EXT_PUBLISH_SHARD);
    }
    quic::write_message(&mut send, offer).await?;
    // explicit_shard.negotiated
    match quic::read_message_limited(&mut recv, MAX_TEST_FRAME_BYTES, &mut scratch).await? {
        Some(Message::AuthOk {
            server_features_hi: Some(hi),
            server_flags_ext: Some(ext),
            ..
        }) if felix_wire::supports_feature(hi, felix_wire::FEATURE_EXPLICIT_SHARD)
            && ext & EXT_PUBLISH_SHARD != 0 => {}
        other => bail!(
            "auth_ok did not advertise FEATURE_EXPLICIT_SHARD and EXT_PUBLISH_SHARD: {other:?}"
        ),
    }

    // explicit_shard.commit_lands_on_the_named_shard
    quic::write_message(
        &mut send,
        Message::Commit {
            tenant_id: auth.tenant_id.clone(),
            namespace: "default".to_string(),
            stream: COMMIT_STREAM.to_string(),
            entity_key: Bytes::from_static(b"district-7"),
            event: Bytes::from_static(b"tick"),
            changes: vec![StateChange::Put {
                key: "district-7".to_string(),
                value: Bytes::from_static(b"tick"),
            }],
            request_id: 1,
            expected_offset: None,
            shard: Some(0),
        },
    )
    .await?;
    let offset =
        match quic::read_message_limited(&mut recv, MAX_TEST_FRAME_BYTES, &mut scratch).await? {
            Some(Message::CommitOk {
                request_id: 1,
                offset,
            }) => offset,
            other => bail!("a commit to shard 0 was not answered with commit_ok: {other:?}"),
        };
    quic::write_message(
        &mut send,
        Message::StateGet {
            tenant_id: auth.tenant_id.clone(),
            namespace: "default".to_string(),
            stream: COMMIT_STREAM.to_string(),
            entity_key: Bytes::new(),
            key: "district-7".to_string(),
            request_id: 2,
            shard: Some(0),
        },
    )
    .await?;
    match quic::read_message_limited(&mut recv, MAX_TEST_FRAME_BYTES, &mut scratch).await? {
        Some(Message::StateValue {
            value: Some(value),
            version: Some(version),
            request_id: 2,
            ..
        }) if value == "tick" && version == offset => {}
        other => bail!("state_get on shard 0 did not return the commit at {offset}: {other:?}"),
    }

    // explicit_shard.out_of_range_is_refused
    send.write_all(&binary::encode_publish_batch_bytes_with_headers(
        Some((3, AckMode::PerBatch)),
        None,
        Some(1),
        None,
        &auth.tenant_id,
        "default",
        COMMIT_STREAM,
        &[b"lost".to_vec()],
        &[None],
    )?)
    .await?;
    let ack = read_frame(&mut recv)
        .await?
        .ok_or_else(|| anyhow!("the stream ended before the publish ack"))?;
    match binary::decode_publish_ack(&ack)? {
        binary::PublishAck {
            request_id: 3,
            code: Some((ErrorCode::InvalidRequest, _)),
            ..
        } => {}
        other => bail!("a publish to shard 1 of a one-shard stream was not refused: {other:?}"),
    }
    quic::write_message(
        &mut send,
        Message::Commit {
            tenant_id: auth.tenant_id.clone(),
            namespace: "default".to_string(),
            stream: COMMIT_STREAM.to_string(),
            entity_key: Bytes::from_static(b"district-7"),
            event: Bytes::from_static(b"lost"),
            changes: Vec::new(),
            request_id: 4,
            expected_offset: Some(offset + 1),
            shard: Some(1),
        },
    )
    .await?;
    match quic::read_message_limited(&mut recv, MAX_TEST_FRAME_BYTES, &mut scratch).await? {
        Some(Message::Error {
            code: Some(ErrorCode::InvalidRequest),
            ..
        }) => {}
        other => bail!("a commit to shard 1 of a one-shard stream was not refused: {other:?}"),
    }
    // Nothing the refusals sent was written: the shard's next offset is still
    // the one after the commit.
    quic::write_message(
        &mut send,
        Message::PublishIf {
            tenant_id: auth.tenant_id.clone(),
            namespace: "default".to_string(),
            stream: COMMIT_STREAM.to_string(),
            payloads: vec![b"next".to_vec()],
            key: None,
            shard: Some(0),
            expected_offset: offset + 1,
            request_id: 5,
        },
    )
    .await?;
    match quic::read_message_limited(&mut recv, MAX_TEST_FRAME_BYTES, &mut scratch).await? {
        Some(Message::PublishOk {
            request_id: 5,
            offset: Some(at),
        }) if at == offset + 1 => {}
        other => bail!("a refused write was written after all: {other:?}"),
    }
    send.finish()?;
    Ok(())
}
