//! The protocol suite: an in-process broker, checked twice — once with frames
//! built by hand over raw QUIC, once through `felix-client`.

mod ack_offset;
mod checks;
mod commit;
mod explicit_shard;
mod faults;
mod fixture;
mod frames;
mod raft;
mod raw;
mod sdk;
mod shard_move;
mod token;

use std::sync::Arc;

use anyhow::{Context, Result};
use felix_broker::{Broker, CacheMetadata, DurableStorage};
use felix_storage::log::LogConfig;
use felix_transport::{QuicClient, QuicServer, TransportConfig};

use ack_offset::run_ack_offsets;
use commit::{COMMIT_STREAM, run_client_commit, run_commit};
use explicit_shard::run_explicit_shard;
use faults::run_link_faults;
use fixture::{
    build_auth_fixture, build_client_config, build_quinn_client_config, build_server_config,
};
use raw::{run_cache, run_pubsub};
use sdk::{RANGE_STREAM, run_client_cache, run_client_pubsub, run_client_range};
use shard_move::{DELETED_STREAM, MOVED_STREAM, run_shard_move, run_stream_deleted};
use token::run_client_token;

pub(crate) const MAX_TEST_FRAME_BYTES: usize = 64 * 1024;

pub(crate) async fn run_protocol_suite() -> Result<()> {
    println!("== Felix Conformance Runner ==");
    let auth = build_auth_fixture()?;
    // Durable storage for the fault scenarios, which need offsets to resume
    // from and to check for gaps.
    let storage_dir = tempfile::tempdir().context("create a storage directory")?;
    let storage = DurableStorage::open(storage_dir.path().join("streams"), LogConfig::default())?;
    // Counters for the cache fault scenario, which adds to one.
    let counters = felix_storage::CounterStore::open(
        storage_dir.path().join("counters"),
        LogConfig::default(),
    )?;
    let broker = Arc::new(
        Broker::new(raft::log_cache(storage_dir.path())?)
            .with_durable_storage(storage)
            .with_counters(Arc::new(counters)),
    );
    let groups = raft::Groups::start(&broker)?;
    broker.register_tenant("t1").await?;
    broker.register_namespace("t1", "default").await?;
    broker
        .register_cache(
            "t1",
            "default",
            "primary",
            CacheMetadata {
                replication_factor: Some(1),
                ..CacheMetadata::default()
            },
        )
        .await?;
    broker
        .register_stream("t1", "default", "conformance", Default::default())
        .await?;
    broker
        .register_stream("t1", "default", MOVED_STREAM, Default::default())
        .await?;
    broker
        .register_stream("t1", "default", DELETED_STREAM, Default::default())
        .await?;
    broker
        .register_stream(
            "t1",
            "default",
            COMMIT_STREAM,
            felix_broker::StreamMetadata {
                durable: true,
                replication_factor: Some(1),
                ..Default::default()
            },
        )
        .await?;
    broker
        .register_stream(
            "t1",
            "default",
            RANGE_STREAM,
            felix_broker::StreamMetadata {
                durable: true,
                replication_factor: Some(1),
                ..Default::default()
            },
        )
        .await?;
    let (server_config, cert) = build_server_config().context("build server config")?;
    let server = Arc::new(QuicServer::bind(
        "127.0.0.1:0".parse()?,
        server_config,
        TransportConfig::default(),
    )?);
    let addr = server.local_addr()?;
    let config = felix_broker_service::config::BrokerConfig::from_env()?;
    let ack_on_commit = config.ack_on_commit;
    let server_task = groups.serve(
        Arc::clone(&server),
        Arc::clone(&broker),
        config,
        Arc::clone(&auth.broker_auth),
    );

    let client = QuicClient::bind(
        "0.0.0.0:0".parse()?,
        build_quinn_client_config(cert.clone())?,
        TransportConfig::default(),
    )?;
    let connection = client.connect(addr, "localhost").await?;

    raft::await_leaders(
        addr,
        cert.clone(),
        &auth,
        Some("primary"),
        &[COMMIT_STREAM, RANGE_STREAM],
    )
    .await?;
    run_pubsub(&connection, &auth).await?;
    run_cache(&connection, &auth).await?;
    run_client_pubsub(addr, cert.clone(), &auth).await?;
    run_client_range(addr, cert.clone(), &auth).await?;
    run_client_cache(addr, cert.clone(), &auth).await?;
    run_client_token(addr, cert.clone(), &auth).await?;
    run_commit(&connection, &auth).await?;
    run_client_commit(addr, cert.clone(), &auth).await?;
    run_explicit_shard(&connection, &auth).await?;
    run_ack_offsets(&connection, &auth, ack_on_commit).await?;
    run_shard_move(&connection, &auth, &broker).await?;
    run_stream_deleted(&connection, &auth, &broker).await?;
    run_link_faults(&broker, addr, build_client_config(cert, &auth)?).await?;

    drop(connection);
    server_task.abort();
    println!("Conformance checks passed.");
    Ok(())
}

#[cfg(test)]
mod tests;
