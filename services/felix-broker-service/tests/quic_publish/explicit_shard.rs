//! A write that names its shard lands on that shard, whatever its key would
//! hash to; a shard the stream does not have is refused; and a client that
//! never asked for the feature sees the broker it always did.

use super::shard_streams::TwoShards;
use super::*;
use felix_wire::Frame;

const TENANT: &str = "t1";
const NAMESPACE: &str = "default";
const STREAM: &str = "orders";

async fn payloads_on(fixture: &TwoShards, shard: u32) -> Result<Vec<String>> {
    Ok(fixture
        .broker
        .read_durable(TENANT, NAMESPACE, STREAM, shard, 0, 16 << 20)
        .await?
        .iter()
        .map(|record| String::from_utf8_lossy(&record.payload).into_owned())
        .collect())
}

/// **A named shard is where the record lands.** Through a `Connection`, a
/// `Client` and a conditional publish, each to the shard named.
#[tokio::test]
#[serial]
async fn a_publish_to_a_named_shard_lands_there() -> Result<()> {
    let fixture = TwoShards::start().await?;
    let client = Connection::connect(fixture.addr, "localhost", fixture.client_config()?).await?;
    let publisher = client.publisher().await?;
    let first = publisher
        .publish_batch_on_shard(
            TENANT,
            NAMESPACE,
            STREAM,
            1,
            vec![b"one".to_vec(), b"two".to_vec()],
            AckMode::PerBatch,
        )
        .await?;
    publisher
        .publish_on_shard(
            TENANT,
            NAMESPACE,
            STREAM,
            0,
            b"zero".to_vec(),
            AckMode::PerMessage,
        )
        .await?;
    // The conditional publish counts the shard's own tail: where its log
    // opened, and two records.
    let tail = fixture.bases[1] + 2;
    let written = client
        .publish_if_on_shard(TENANT, NAMESPACE, STREAM, 1, vec![b"three".to_vec()], tail)
        .await?;
    assert_eq!(
        written,
        felix_client::ConditionalWrite::Written { offset: tail }
    );
    let stale = client
        .publish_if_on_shard(TENANT, NAMESPACE, STREAM, 1, vec![b"late".to_vec()], tail)
        .await?;
    assert_eq!(
        stale,
        felix_client::ConditionalWrite::Refused { tail: tail + 1 }
    );

    let cluster =
        felix_client::Client::connect(&[fixture.addr], "localhost", fixture.client_config()?)
            .await?;
    cluster
        .publish_on_shard(
            TENANT,
            NAMESPACE,
            STREAM,
            1,
            b"four".to_vec(),
            AckMode::PerMessage,
        )
        .await?;

    assert_eq!(first, Some(fixture.bases[1]));
    assert_eq!(
        payloads_on(&fixture, 1).await?,
        ["one", "two", "three", "four"]
    );
    assert_eq!(payloads_on(&fixture, 0).await?, ["zero"]);
    Ok(())
}

/// **A shard the stream does not have is refused**, with `invalid_request`,
/// and nothing is written to any shard.
#[tokio::test]
#[serial]
async fn a_shard_out_of_range_is_refused() -> Result<()> {
    let fixture = TwoShards::start().await?;
    let client = Connection::connect(fixture.addr, "localhost", fixture.client_config()?).await?;
    let publisher = client.publisher().await?;
    let invalid = |err: anyhow::Error| {
        err.downcast_ref::<felix_client::BrokerError>()
            .map(|err| err.code.clone())
    };
    let refused = publisher
        .publish_on_shard(
            TENANT,
            NAMESPACE,
            STREAM,
            2,
            b"lost".to_vec(),
            AckMode::PerMessage,
        )
        .await
        .expect_err("shard 2 of a two-shard stream");
    assert_eq!(
        invalid(refused),
        Some(felix_wire::ErrorCode::InvalidRequest)
    );
    let refused = client
        .publish_if_on_shard(TENANT, NAMESPACE, STREAM, 7, vec![b"lost".to_vec()], 0)
        .await
        .expect_err("shard 7 of a two-shard stream");
    assert_eq!(
        invalid(refused),
        Some(felix_wire::ErrorCode::InvalidRequest)
    );
    assert!(payloads_on(&fixture, 0).await?.is_empty());
    assert!(payloads_on(&fixture, 1).await?.is_empty());
    Ok(())
}

/// **A keyed publish with no shard routes by the key's hash.** A raw
/// idempotent producer naming shards keeps one sequence per named shard.
#[tokio::test]
#[serial]
async fn a_keyed_publish_routes_by_hash_and_sequences_follow_the_named_shard() -> Result<()> {
    let fixture = TwoShards::start().await?;
    let quic = QuicClient::bind(
        "0.0.0.0:0".parse()?,
        build_quinn_client_config(fixture.cert.clone())?,
        TransportConfig::default(),
    )?;
    let connection = quic.connect(fixture.addr, "localhost").await?;
    let (mut send, mut recv) = connection.open_bi().await?;
    let mut scratch = felix_broker_service::serving::quic::FrameScratch::new();
    let mut exchange = async |bytes: bytes::Bytes| -> Result<Option<Frame>> {
        send.write_all(&bytes).await?;
        felix_broker_service::serving::quic::read_frame_limited_into(
            &mut recv,
            1 << 20,
            &mut scratch,
        )
        .await
    };
    let message = |bytes: Option<Frame>| -> Result<Option<Message>> {
        bytes.map(Message::decode).transpose().map_err(Into::into)
    };

    let auth =
        felix_wire::baseline_auth(fixture.auth.tenant_id.clone(), fixture.auth.token.clone());
    match message(exchange(auth.encode()?.encode()).await?)? {
        Some(Message::AuthOk { .. }) => {}
        other => anyhow::bail!("expected an AuthOk, got {other:?}"),
    }

    // Keyed, with no shard: routed by hash.
    let keyed = felix_wire::binary::encode_acked_publish_batch_bytes_keyed(
        1,
        AckMode::PerBatch,
        Some(&fixture.key_for(1, 0)),
        TENANT,
        NAMESPACE,
        STREAM,
        &[b"hashed".to_vec()],
    )?;
    let ack = felix_wire::binary::decode_publish_ack(
        &exchange(keyed)
            .await?
            .context("no ack for the keyed publish")?,
    )?;
    anyhow::ensure!(
        ack.request_id == 1 && ack.error.is_none(),
        "keyed publish: {ack:?}"
    );

    let producer_id =
        match message(exchange(Message::ProducerInit { request_id: 2 }.encode()?.encode()).await?)?
        {
            Some(Message::ProducerInitOk { producer_id, .. }) => producer_id,
            other => anyhow::bail!("producer_init: {other:?}"),
        };
    // Sequence 0 on each named shard: each shard numbers its own batches, so
    // neither is a duplicate of the other. The key would hash to shard 1.
    for (request_id, shard) in [(3, 0), (4, 1)] {
        let answer = Message::PublishIdempotent {
            tenant_id: TENANT.to_string(),
            namespace: NAMESPACE.to_string(),
            stream: STREAM.to_string(),
            payloads: vec![format!("idempotent-{shard}").into_bytes()],
            key: Some(fixture.key_for(1, 0)),
            shard: Some(shard),
            request_id,
            producer_id,
            sequence: 0,
        };
        let answer = message(exchange(answer.encode()?.encode()).await?)?;
        anyhow::ensure!(
            matches!(answer, Some(Message::PublishOk { request_id: id, .. }) if id == request_id),
            "idempotent publish to shard {shard}: {answer:?}"
        );
    }

    assert_eq!(payloads_on(&fixture, 0).await?, ["idempotent-0"]);
    assert_eq!(payloads_on(&fixture, 1).await?, ["hashed", "idempotent-1"]);
    Ok(())
}
