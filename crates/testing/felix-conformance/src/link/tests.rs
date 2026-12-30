use super::*;

/// An upstream that echoes every datagram back to whoever sent it.
async fn echo() -> SocketAddr {
    let socket = UdpSocket::bind("127.0.0.1:0").await.expect("bind echo");
    let addr = socket.local_addr().expect("echo addr");
    tokio::spawn(async move {
        let mut buf = vec![0u8; MAX_DATAGRAM];
        while let Ok((len, from)) = socket.recv_from(&mut buf).await {
            let _ = socket.send_to(&buf[..len], from).await;
        }
    });
    addr
}

async fn client() -> UdpSocket {
    UdpSocket::bind("127.0.0.1:0").await.expect("bind client")
}

/// Send `payload` through the interposer and wait up to `wait` for the echo.
async fn round_trip(socket: &UdpSocket, to: SocketAddr, payload: &[u8], wait: Duration) -> bool {
    socket.send_to(payload, to).await.expect("send");
    let mut buf = vec![0u8; MAX_DATAGRAM];
    let deadline = Instant::now() + wait;
    loop {
        match tokio::time::timeout_at(deadline, socket.recv_from(&mut buf)).await {
            Ok(Ok((len, _))) if &buf[..len] == payload => return true,
            // An echo of something sent earlier, released late.
            Ok(Ok(_)) => continue,
            _ => return false,
        }
    }
}

const QUICK: Duration = Duration::from_millis(300);

#[tokio::test]
async fn forwards_both_ways_when_healthy() {
    let link = Interposer::start(echo().await).await.expect("start");
    let socket = client().await;
    assert!(round_trip(&socket, link.addr(), b"hello", QUICK).await);
}

#[tokio::test]
async fn a_drop_discards_until_it_heals() {
    let link = Interposer::start(echo().await).await.expect("start");
    let socket = client().await;
    assert!(round_trip(&socket, link.addr(), b"before", QUICK).await);

    link.inject(LinkFault::Drop, Duration::from_secs(60));
    assert!(!round_trip(&socket, link.addr(), b"during", QUICK).await);
    // A new flow does not get through a drop either.
    assert!(!round_trip(&client().await, link.addr(), b"fresh", QUICK).await);

    link.heal();
    assert!(round_trip(&socket, link.addr(), b"after", QUICK).await);
}

#[tokio::test]
async fn a_drop_heals_on_its_own_after_the_hold() {
    let link = Interposer::start(echo().await).await.expect("start");
    let socket = client().await;
    link.inject(LinkFault::Drop, Duration::from_millis(200));
    assert!(!round_trip(&socket, link.addr(), b"during", Duration::from_millis(100)).await);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(round_trip(&socket, link.addr(), b"after", QUICK).await);
}

#[tokio::test]
async fn a_stall_delivers_late_and_in_order() {
    let link = Interposer::start(echo().await).await.expect("start");
    let socket = client().await;
    assert!(round_trip(&socket, link.addr(), b"warm", QUICK).await);

    let hold = Duration::from_millis(400);
    link.inject(LinkFault::Stall, hold);
    let sent = Instant::now();
    for index in 0u8..5 {
        socket.send_to(&[index], link.addr()).await.expect("send");
    }
    let mut buf = vec![0u8; MAX_DATAGRAM];
    for index in 0u8..5 {
        let (len, _) = tokio::time::timeout(Duration::from_secs(5), socket.recv_from(&mut buf))
            .await
            .expect("stalled datagram never arrived")
            .expect("recv");
        assert_eq!(&buf[..len], &[index], "a stall reordered datagrams");
    }
    assert!(
        sent.elapsed() >= hold,
        "a stall let a datagram through early"
    );
}

#[tokio::test]
async fn a_reset_kills_open_flows_and_lets_new_ones_through() {
    let link = Interposer::start(echo().await).await.expect("start");
    let old = client().await;
    assert!(round_trip(&old, link.addr(), b"before", QUICK).await);

    link.inject(LinkFault::Reset, Duration::ZERO);
    assert!(!round_trip(&old, link.addr(), b"after", QUICK).await);
    // Healing ends drops and stalls, not a reset.
    link.heal();
    assert!(!round_trip(&old, link.addr(), b"healed", QUICK).await);

    let fresh = client().await;
    assert!(round_trip(&fresh, link.addr(), b"fresh", QUICK).await);
}

/// A QUIC v1 Initial header with `dcid`, padded to look like a real packet.
fn initial(dcid: &[u8]) -> Vec<u8> {
    let mut packet = vec![0xc0, 0, 0, 0, 1, dcid.len() as u8];
    packet.extend_from_slice(dcid);
    packet.extend_from_slice(b"payload");
    packet
}

#[tokio::test]
async fn a_new_initial_on_a_reset_source_port_gets_through() {
    let link = Interposer::start(echo().await).await.expect("start");
    let socket = client().await;
    let first = initial(b"old-dcid");
    assert!(round_trip(&socket, link.addr(), &first, QUICK).await);

    link.inject(LinkFault::Reset, Duration::ZERO);
    // The killed connection stays dead, including a retransmitted Initial and
    // anything that is not an Initial.
    assert!(!round_trip(&socket, link.addr(), &first, QUICK).await);
    assert!(!round_trip(&socket, link.addr(), b"short header", QUICK).await);

    // A new connection on the same port starts a fresh flow.
    let second = initial(b"new-dcid");
    assert!(round_trip(&socket, link.addr(), &second, QUICK).await);
    assert!(round_trip(&socket, link.addr(), b"short header", QUICK).await);
}

#[tokio::test]
async fn a_new_flow_still_obeys_an_active_drop() {
    let link = Interposer::start(echo().await).await.expect("start");
    let socket = client().await;
    assert!(round_trip(&socket, link.addr(), &initial(b"one"), QUICK).await);
    link.inject(LinkFault::Reset, Duration::ZERO);
    link.inject(LinkFault::Drop, Duration::from_secs(60));
    // The fresh flow is still subject to the drop.
    assert!(!round_trip(&socket, link.addr(), &initial(b"two"), QUICK).await);
}

/// An upstream that answers any datagram with a long-header packet whose
/// source connection ID is `scid`.
async fn server_with_scid(scid: &'static [u8]) -> SocketAddr {
    let socket = UdpSocket::bind("127.0.0.1:0").await.expect("bind server");
    let addr = socket.local_addr().expect("server addr");
    tokio::spawn(async move {
        let mut buf = vec![0u8; MAX_DATAGRAM];
        while let Ok((_, from)) = socket.recv_from(&mut buf).await {
            let mut reply = vec![0xc0, 0, 0, 0, 1, 0, scid.len() as u8];
            reply.extend_from_slice(scid);
            let _ = socket.send_to(&reply, from).await;
        }
    });
    addr
}

#[tokio::test]
async fn an_initial_addressed_to_the_server_connection_id_does_not_revive_a_killed_flow() {
    let link = Interposer::start(server_with_scid(b"server-cid").await)
        .await
        .expect("start");
    let socket = client().await;
    let mut buf = vec![0u8; MAX_DATAGRAM];
    socket
        .send_to(&initial(b"first"), link.addr())
        .await
        .expect("send");
    tokio::time::timeout(QUICK, socket.recv_from(&mut buf))
        .await
        .expect("reply")
        .expect("recv");

    link.inject(LinkFault::Reset, Duration::ZERO);
    // A later Initial of the same handshake is addressed to the server's ID.
    socket
        .send_to(&initial(b"server-cid"), link.addr())
        .await
        .expect("send");
    assert!(
        tokio::time::timeout(QUICK, socket.recv_from(&mut buf))
            .await
            .is_err(),
        "the dead connection was revived"
    );

    // A genuinely new connection still gets through.
    socket
        .send_to(&initial(b"brand-new"), link.addr())
        .await
        .expect("send");
    tokio::time::timeout(QUICK, socket.recv_from(&mut buf))
        .await
        .expect("reply")
        .expect("recv");
}

/// An upstream that answers every datagram with the port it came from, which
/// is the flow's upstream socket.
async fn port_reporter() -> SocketAddr {
    let socket = UdpSocket::bind("127.0.0.1:0").await.expect("bind upstream");
    let addr = socket.local_addr().expect("upstream addr");
    tokio::spawn(async move {
        let mut buf = vec![0u8; MAX_DATAGRAM];
        while let Ok((_, from)) = socket.recv_from(&mut buf).await {
            let _ = socket.send_to(&from.port().to_be_bytes(), from).await;
        }
    });
    addr
}

/// The upstream port of the flow `socket` is on.
async fn flow_port(socket: &UdpSocket, to: SocketAddr) -> u16 {
    socket.send_to(b"which", to).await.expect("send");
    let mut buf = [0u8; 2];
    tokio::time::timeout(QUICK, socket.recv_from(&mut buf))
        .await
        .expect("an answer")
        .expect("recv");
    u16::from_be_bytes(buf)
}

#[tokio::test]
async fn a_flow_the_client_went_quiet_on_is_closed() {
    let idle = Duration::from_millis(200);
    let link = Interposer::start_with_idle(port_reporter().await, idle)
        .await
        .expect("start");
    let socket = client().await;
    let first = flow_port(&socket, link.addr()).await;

    tokio::time::sleep(idle * 3).await;
    // The old socket is closed, so its port can be bound again.
    std::net::UdpSocket::bind(("127.0.0.1", first)).expect("the idle flow's port is free");
    // The same client is served again, on a new flow.
    assert_ne!(flow_port(&socket, link.addr()).await, first);
}

#[tokio::test]
async fn a_flow_in_use_outlives_the_idle_window() {
    let idle = Duration::from_millis(300);
    let link = Interposer::start_with_idle(port_reporter().await, idle)
        .await
        .expect("start");
    let socket = client().await;
    let first = flow_port(&socket, link.addr()).await;
    for _ in 0..8 {
        tokio::time::sleep(idle / 3).await;
        assert_eq!(flow_port(&socket, link.addr()).await, first);
    }
}

#[tokio::test]
async fn a_reset_flow_stays_dead_while_its_client_keeps_sending() {
    let idle = Duration::from_millis(300);
    let link = Interposer::start_with_idle(echo().await, idle)
        .await
        .expect("start");
    let socket = client().await;
    assert!(round_trip(&socket, link.addr(), b"before", QUICK).await);

    link.inject(LinkFault::Reset, Duration::ZERO);
    for _ in 0..8 {
        assert!(!round_trip(&socket, link.addr(), b"after", idle / 3).await);
    }
}

#[tokio::test]
async fn a_swept_reset_flow_stays_dead_until_a_new_initial() {
    let idle = Duration::from_millis(80);
    let link = Interposer::start_with_idle(server_with_scid(b"srv-cid").await, idle)
        .await
        .expect("start");
    let socket = client().await;
    let mut buf = vec![0u8; MAX_DATAGRAM];

    socket
        .send_to(&initial(b"old-cid"), link.addr())
        .await
        .expect("send initial");
    tokio::time::timeout(QUICK, socket.recv_from(&mut buf))
        .await
        .expect("initial reply")
        .expect("recv");

    // Reset the flow, then let it go idle long enough to be swept.
    link.inject(LinkFault::Reset, Duration::ZERO);
    tokio::time::sleep(Duration::from_millis(200)).await;

    for dead in [
        b"short".as_slice(),
        &initial(b"old-cid"),
        &initial(b"srv-cid"),
    ] {
        socket.send_to(dead, link.addr()).await.expect("send dead");
        assert!(
            tokio::time::timeout(Duration::from_millis(120), socket.recv_from(&mut buf))
                .await
                .is_err(),
            "swept reset flow was revived by {dead:?}"
        );
    }

    // A brand-new Initial on the same source port opens a fresh flow.
    socket
        .send_to(&initial(b"fresh-cid"), link.addr())
        .await
        .expect("send fresh");
    tokio::time::timeout(QUICK, socket.recv_from(&mut buf))
        .await
        .expect("fresh reply")
        .expect("recv");
}

#[tokio::test]
async fn a_stalled_datagram_is_not_sent_after_its_flow_is_dropped() {
    let upstream = UdpSocket::bind("127.0.0.1:0").await.expect("bind upstream");
    let upstream_addr = upstream.local_addr().expect("upstream addr");
    let idle = Duration::from_millis(80);
    let link = Interposer::start_with_idle(upstream_addr, idle)
        .await
        .expect("start");
    let socket = client().await;

    link.inject(LinkFault::Stall, Duration::from_millis(300));
    socket
        .send_to(b"delayed", link.addr())
        .await
        .expect("send stalled");

    let mut buf = vec![0u8; MAX_DATAGRAM];
    let received =
        tokio::time::timeout(Duration::from_millis(450), upstream.recv_from(&mut buf)).await;
    assert!(
        received.is_err(),
        "stalled datagram escaped after its flow was swept"
    );
}
