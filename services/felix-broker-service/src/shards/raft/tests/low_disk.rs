//! A low disk on a replicated shard: only its leader refuses.

use felix_broker::DiskRoom;

use super::*;

/// **A follower with a low disk appends what its leader sends.** One that
/// refused an entry the leader took would diverge from it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_with_a_low_disk_still_appends() {
    let (_net, members, leader) = trio().await;
    let orders = key("orders", 0);
    let term = members[leader].shards.leading(&orders).expect("term");
    for (at, member) in members.iter().enumerate() {
        if at != leader {
            let guard = member.broker.storage_guard();
            guard.set_disk_room(DiskRoom::HalfGone);
        }
    }
    let offset = members[leader].publish(term, b"r0").await;
    for member in &members {
        until("the record is committed on the member", || {
            member.bound() > offset
        })
        .await;
        let read = member
            .broker
            .read_durable("t1", "ns", "orders", 0, offset, 1 << 20)
            .await
            .expect("read");
        assert_eq!(&read[0].payload[..], b"r0", "{}", member.name);
    }
    stop(&members).await;
}
