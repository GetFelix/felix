use std::time::Duration;

use anyhow::Context;
use felix_transport::{QuicClient, QuicServer, TransportConfig};
use rustls::RootCertStore;
use rustls::pki_types::PrivatePkcs8KeyDer;

use super::*;
use crate::config::BrokerConfig;
use crate::serving::quic::ClusterContext;
use crate::serving::quic::handlers::publish::{AckTimeoutState, build_publish_context};
use crate::test_support::leader::{self, Leader};

/// A connected pair; the handler is given the server side.
async fn connection() -> Result<(
    QuicClient,
    felix_transport::QuicConnection,
    felix_transport::QuicConnection,
)> {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()])?;
    let cert_der = cert.cert.der().clone();
    let key_der = PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der());
    let server_config =
        quinn::ServerConfig::with_single_cert(vec![cert_der.clone()], key_der.into())?;
    let server = QuicServer::bind(
        "127.0.0.1:0".parse()?,
        server_config,
        TransportConfig::default(),
    )?;
    let addr = server.local_addr()?;
    let accept = tokio::spawn(async move { server.accept().await });
    let mut roots = RootCertStore::empty();
    roots.add(cert_der)?;
    let client_config = quinn::ClientConfig::with_root_certificates(Arc::new(roots))?;
    let client = QuicClient::bind(
        "0.0.0.0:0".parse()?,
        client_config,
        TransportConfig::default(),
    )?;
    let client_conn = client.connect(addr, "localhost").await?;
    Ok((client, client_conn, accept.await??))
}

/// **An ending between admission and registration still reaches the watch.**
/// The routing check and the registration are separate steps, and a lapse
/// on another thread can end the shard's watches between them. The
/// check made once the watch is registered is what catches that one.
#[tokio::test]
async fn a_watch_registered_after_its_shard_stopped_serving_is_let_go() {
    use super::super::redirect::stopped_serving;

    let key = leader::stream_key(leader::EPHEMERAL);
    let lapsed = Leader::start().await;
    let lease = lapsed.hold_lease();
    assert!(stopped_serving(Some(&lapsed.ingress), &key).is_none());
    lease.surrender();
    assert!(stopped_serving(Some(&lapsed.ingress), &key).is_some());
}

mod raft;

#[test]
fn a_watch_skip_goes_only_to_a_client_that_offered_it() {
    assert_eq!(
        cache_skip(false, 5, SkipReason::Removed),
        (0, None),
        "a client without the flag gets the frame it always got"
    );
    assert_eq!(
        cache_skip(true, 5, SkipReason::Removed),
        (5, Some(SkipReason::Removed))
    );
    assert_eq!(cache_skip(true, 0, SkipReason::Removed), (0, None));
}
