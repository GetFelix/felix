//! `stream_shards_view` says what an ack means.

use super::*;

/// The `stream_shards_view` a baseline client gets.
async fn view_for() -> Result<Message> {
    let broker = Arc::new(Broker::new(EphemeralCache::new().into()));
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "default").await?;
    broker
        .register_stream("t1", "default", "updates", Default::default())
        .await?;
    let auth = auth_fixture("t1", default_perms());
    let frames = vec![
        Ok(Some(frame_from_message(auth_message(&auth)))),
        Ok(Some(frame_from_message(Message::StreamShards {
            tenant_id: "t1".to_string(),
            namespace: "default".to_string(),
            stream: "updates".to_string(),
            request_id: 5,
        }))),
    ];
    let (_, messages) = run_control_loop_with_frames(
        broker,
        Arc::clone(&auth.auth),
        frames,
        BrokerConfig::default(),
    )
    .await?;
    messages
        .into_iter()
        .find_map(|message| match message {
            Outgoing::Message(message @ Message::StreamShardsView { .. }) => Some(message),
            _ => None,
        })
        .ok_or_else(|| anyhow::anyhow!("no stream_shards_view"))
}

/// A client hears what an ack means for an in-memory stream, which is
/// nothing durable.
#[tokio::test]
async fn a_client_hears_ack_durability() -> Result<()> {
    let Message::StreamShardsView { ack_durability, .. } = view_for().await? else {
        unreachable!()
    };
    let said = ack_durability.expect("every client hears it");
    assert_eq!(said.copies, felix_wire::AckCopies::Leader);
    assert_eq!(said.fsync, None, "an in-memory stream has no log to sync");
    Ok(())
}

/// **A replicated Raft `Quorum` stream reports `copies: quorum` (#4004).**
/// A single-replica Raft `Quorum` stream still reports `copies: leader`.
#[tokio::test]
async fn a_replicated_raft_quorum_stream_reports_quorum_copies() -> Result<()> {
    use crate::shards::raft::tests as fixture;
    use crate::shards::routing::EngineShards;

    for (consistency, replicas, expected) in [
        (
            felix_broker::ConsistencyLevel::Quorum,
            vec!["broker-b".to_string(), "broker-c".to_string()],
            felix_wire::AckCopies::Quorum,
        ),
        (
            felix_broker::ConsistencyLevel::Quorum,
            Vec::new(),
            felix_wire::AckCopies::Leader,
        ),
        (
            felix_broker::ConsistencyLevel::Leader,
            vec!["broker-b".to_string(), "broker-c".to_string()],
            felix_wire::AckCopies::Leader,
        ),
    ] {
        let root = tempfile::tempdir().expect("tempdir");
        let rf = (replicas.len() + 1) as u32;
        let broker = fixture::broker_at(
            root.path(),
            rf,
            fixture::INCARNATION,
            consistency,
            felix_storage::log::FsyncMode::OnCommit,
        )
        .await;
        let shards = fixture::shards(&broker);
        let orders = fixture::key("orders", 0);
        let mut assigned = fixture::assigned(orders.clone(), fixture::INCARNATION);
        assigned.replicas = replicas;
        let mut fed = felix_common::random::HashMap::default();
        fed.insert(orders.clone(), assigned);
        let taken = shards.take(&mut fed).await;

        let ingress = fixture::ingress(&shards);
        let table = felix_router::RoutingTable::default().with_placed_elsewhere(
            taken
                .iter()
                .map(|(k, r)| (crate::shards::routing::to_router_key(k), *r)),
        );
        ingress.publish(table, &Default::default());

        let engine = crate::shards::routing::StreamEngine::new(Some(ingress));
        engine.set_raft(Arc::clone(&shards));
        let publish_ctx = crate::serving::quic::handlers::publish::build_publish_context(
            Arc::clone(&broker),
            &BrokerConfig::default(),
            crate::serving::quic::ClusterContext {
                engine: Arc::new(engine),
                ..crate::serving::quic::ClusterContext::default()
            },
        );

        let auth = auth_fixture("t1", default_perms());
        let frames = vec![
            Ok(Some(frame_from_message(auth_message(&auth)))),
            Ok(Some(frame_from_message(Message::StreamShards {
                tenant_id: "t1".to_string(),
                namespace: "ns".to_string(),
                stream: "orders".to_string(),
                request_id: 7,
            }))),
        ];
        let (_, messages) = run_control_loop_on(
            Arc::clone(&broker),
            Arc::clone(&auth.auth),
            frames,
            BrokerConfig::default(),
            publish_ctx,
        )
        .await?;
        let view = messages
            .into_iter()
            .find_map(|message| match message {
                Outgoing::Message(message @ Message::StreamShardsView { .. }) => Some(message),
                _ => None,
            })
            .expect("stream_shards_view");
        let Message::StreamShardsView { ack_durability, .. } = view else {
            unreachable!()
        };
        let said = ack_durability.expect("ack durability");
        assert_eq!(said.copies, expected);
        EngineShards::shutdown(&*shards).await;
    }
    Ok(())
}
