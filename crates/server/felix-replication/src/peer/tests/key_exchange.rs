//! Hybrid post-quantum key exchange on peer links.
//!
//! A broker that encrypts at rest sends entries and snapshots to its peers
//! decoded, so a classical key exchange recorded today would expose what the
//! disk keeps sealed once it can be broken. With
//! `hybrid_key_exchange_only` set, a peer link agrees on a hybrid group or
//! does not come up.

use super::*;

fn hybrid() -> PeerTransportConfig {
    PeerTransportConfig {
        hybrid_key_exchange_only: true,
        ..config()
    }
}

/// A provider offering only classical groups: what a hybrid-only endpoint
/// must not settle for.
fn classical() -> Arc<rustls::crypto::CryptoProvider> {
    let mut provider = rustls::crypto::aws_lc_rs::default_provider();
    provider.kx_groups = vec![
        rustls::crypto::aws_lc_rs::kx_group::X25519,
        rustls::crypto::aws_lc_rs::kx_group::SECP384R1,
    ];
    Arc::new(provider)
}

#[test]
fn hybrid_only_offers_no_classical_group() {
    let provider = crate::peer::tls::endpoint_provider(true);
    assert!(!provider.kx_groups.is_empty());
    for group in &provider.kx_groups {
        assert!(
            format!("{:?}", group.name()).contains("MLKEM"),
            "{:?} is not a hybrid group",
            group.name(),
        );
    }
    // The first is the one every default rustls client offers first, so a
    // peer still on the default list agrees on it without a retry.
    assert_eq!(
        provider.kx_groups[0].name(),
        rustls::crypto::aws_lc_rs::default_provider().kx_groups[0].name(),
    );
}

/// The case that matters: a hybrid-only listener refuses a client that can
/// only do a classical exchange, rather than falling back to it.
#[tokio::test]
async fn a_hybrid_only_listener_refuses_a_classical_client() {
    use felix_transport::{QuicClient, TransportConfig};

    let listener = Listener::start_on(PEER, Arc::new(CountingHandler::default()), hybrid()).await;

    let client = QuicClient::bind(
        "127.0.0.1:0".parse().expect("addr"),
        crate::peer::tls::client_config_using(None, classical()).expect("client config"),
        TransportConfig::default(),
    )
    .expect("bind");
    assert!(
        client
            .connect(listener.addr, "felix-internal")
            .await
            .is_err(),
        "a classical key exchange reached a hybrid-only listener",
    );

    listener.stop().await;
}

/// A broker that turned encryption on still talks to one that has not: the
/// default list offers a hybrid group first.
#[tokio::test]
async fn hybrid_only_and_default_peers_reach_each_other() {
    let hybrid_listener =
        Listener::start_on(PEER, Arc::new(CountingHandler::default()), hybrid()).await;
    let default_pool = pool(config());
    default_pool
        .request(PEER, hybrid_listener.addr, forward())
        .await
        .expect("a default peer must reach a hybrid-only listener");
    default_pool.shutdown().await;
    hybrid_listener.stop().await;

    let default_listener = Listener::start(PEER, Arc::new(CountingHandler::default())).await;
    let hybrid_pool = pool(hybrid());
    hybrid_pool
        .request(PEER, default_listener.addr, forward())
        .await
        .expect("a hybrid-only peer must reach a default listener");
    hybrid_pool.shutdown().await;
    default_listener.stop().await;
}
