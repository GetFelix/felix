//! A member dialling a peer accepts only the certificate of the member it
//! meant to reach, and never reuses a connection checked against one member
//! for another.

use std::time::Duration;

use rustls::client::danger::ServerCertVerifier;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};

use super::super::{MemberServerVerifier, PeerClients, PeerSecurity};
use super::rotation::{CLUSTER, Ca, ca, issue, issue_with, member_security, serve};

/// Members `ids`, each with its certificate files in its own directory.
fn members(ca: &Ca, ids: &[u64]) -> Vec<(tempfile::TempDir, PeerSecurity)> {
    ids.iter()
        .map(|id| {
            let dir = tempfile::tempdir().expect("dir");
            issue(ca, dir.path(), *id);
            let security = member_security(ca, dir.path());
            (dir, security)
        })
        .collect()
}

/// What `client`'s verifier, dialling `member`, says of `cert`.
fn dial(client: &PeerSecurity, member: u64, cert: &CertificateDer<'_>) -> Result<(), String> {
    let live = client
        .tls
        .as_ref()
        .expect("tls")
        .live(CLUSTER)
        .expect("live");
    let verifier = MemberServerVerifier {
        live,
        cluster_id: CLUSTER.to_string(),
        member,
    };
    verifier
        .verify_server_cert(
            cert,
            &[],
            &ServerName::try_from("localhost").expect("name"),
            &[],
            UnixTime::now(),
        )
        .map(|_| ())
        .map_err(|err| err.to_string())
}

/// A certificate from `ca`, written nowhere a member reads, with `edit`
/// applied.
fn stray(
    ca: &Ca,
    id: u64,
    edit: impl FnOnce(&mut rcgen::CertificateParams),
) -> CertificateDer<'static> {
    issue_with(ca, tempfile::tempdir().expect("dir").path(), id, edit)
}

fn without_member_sans(params: &mut rcgen::CertificateParams) {
    params
        .subject_alt_names
        .retain(|san| !matches!(san, rcgen::SanType::URI(_)));
}

#[test]
fn the_verifier_accepts_only_the_member_it_dials() {
    let ca = ca();
    let nodes = members(&ca, &[1]);
    let client = &nodes[0].1;
    let two = stray(&ca, 2, |_| {});

    dial(client, 2, &two).expect("member 2 answering as member 2");
    let refused = dial(client, 3, &two).expect_err("member 2 answering for member 3");
    assert!(
        refused.contains("issued to raft member 2") && refused.contains("to member 3"),
        "{refused}"
    );

    let nobody = stray(&ca, 2, without_member_sans);
    let refused = dial(client, 2, &nobody).expect_err("a certificate naming no member");
    assert!(refused.contains("names no member"), "{refused}");

    let elsewhere = stray(&ca, 2, |params| {
        without_member_sans(params);
        params.subject_alt_names.push(rcgen::SanType::URI(
            "felix:principal:raft-member:other-cluster:2"
                .try_into()
                .expect("uri"),
        ));
    });
    let refused = dial(client, 2, &elsewhere).expect_err("member 2 of another cluster");
    assert!(refused.contains("names no member"), "{refused}");
}

async fn get(client: &reqwest::Client, port: u16) -> Result<reqwest::StatusCode, String> {
    client
        .get(format!("https://localhost:{port}/who"))
        .send()
        .await
        .map(|response| response.status())
        .map_err(|err| {
            let mut chain = format!("{err}");
            let mut source = std::error::Error::source(&err);
            while let Some(inner) = source {
                chain.push_str(&format!(": {inner}"));
                source = inner.source();
            }
            chain
        })
}

/// The address dialled as member 3 is answered by member 2, which holds a
/// valid certificate of its own. The handshake fails, and the right member
/// at its own address is reached.
#[tokio::test]
async fn a_member_answering_at_another_members_address_is_refused() {
    let ca = ca();
    let nodes = members(&ca, &[1, 2]);
    let (client, server) = (&nodes[0].1, &nodes[1].1);
    let port = serve(server).await;
    let timeout = Duration::from_secs(5);

    let to_three = client.client_to(3, timeout).expect("client");
    let refused = get(&to_three, port)
        .await
        .expect_err("member 2 answered for 3");
    assert!(
        refused.contains("issued to raft member 2, but this connection is to member 3"),
        "{refused}"
    );

    let to_two = client.client_to(2, timeout).expect("client");
    assert_eq!(get(&to_two, port).await, Ok(reqwest::StatusCode::OK));
}

/// A connection opened to member 2 stays pooled, but it is never handed to a
/// request for member 5 at the same address: that request makes its own
/// handshake, and fails it.
#[tokio::test]
async fn a_pooled_connection_to_one_member_is_never_used_for_another() {
    let ca = ca();
    let nodes = members(&ca, &[1, 2]);
    let (client, server) = (&nodes[0].1, &nodes[1].1);
    let port = serve(server).await;
    let clients = PeerClients::new(client, Duration::from_secs(5)).expect("clients");

    let two = clients.to(2).expect("client");
    assert_eq!(get(&two, port).await, Ok(reqwest::StatusCode::OK));
    let five = clients.to(5).expect("client");
    let refused = get(&five, port)
        .await
        .expect_err("reused member 2's connection");
    assert!(refused.contains("to member 5"), "{refused}");
    assert_eq!(
        get(&clients.to(2).expect("client"), port).await,
        Ok(reqwest::StatusCode::OK)
    );
}
