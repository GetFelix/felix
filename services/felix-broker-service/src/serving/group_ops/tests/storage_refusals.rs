//! What a consumer group may still do when the disk is low or its tenant is
//! full.

use felix_broker::{ClaimsSetting, DiskRoom};

use super::*;

const MIB: u64 = 1024 * 1024;

/// More than any test writes, since a group's own entries take offsets too.
const MAX: usize = 100;

impl OnRaft {
    async fn poll_group(&self, group: &str) -> Result<Vec<GroupRecord>, ClientError> {
        poll(
            &self.broker,
            &self.publish_ctx,
            "t1",
            "ns",
            "orders",
            0,
            group,
            MAX,
            Duration::ZERO,
            None,
            None,
            ClaimsSetting::Leader,
        )
        .await
    }

    async fn extend(&self, record: &GroupRecord) -> Result<(), ClientError> {
        extend(
            &self.broker,
            &self.publish_ctx,
            "t1",
            "ns",
            "orders",
            0,
            GROUP,
            record.offset,
            record.attempts,
            Duration::from_secs(60),
        )
        .await
    }

    async fn dead_letter(&self, offset: u64, redrive: bool) -> Result<(), ClientError> {
        manage_dead_letter(
            &self.broker,
            &self.publish_ctx,
            "t1",
            "ns",
            "orders",
            0,
            GROUP,
            offset,
            redrive,
        )
        .await
    }

    async fn seek(&self, group: &str, if_new: bool) -> Result<(), ClientError> {
        seek(
            &self.broker,
            &self.publish_ctx,
            "t1",
            "ns",
            "orders",
            0,
            group,
            felix_wire::StartPosition::Earliest,
            if_new,
            ClaimsSetting::Leader,
        )
        .await
        .map(drop)
    }

    async fn configure(&self, claims: ClaimsSetting) -> Result<(), ClientError> {
        configure(
            &self.broker,
            &self.publish_ctx,
            "t1",
            "ns",
            "orders",
            0,
            GROUP,
            claims,
        )
        .await
        .map(drop)
    }

    async fn delete_group(&self, group: &str) -> Result<bool, ClientError> {
        delete(
            &self.broker,
            &self.publish_ctx,
            "t1",
            "ns",
            "orders",
            0,
            group,
        )
        .await
    }

    /// The seek, redrive, configure and create of a full tenant or a low
    /// disk: each refused for `reason`, and nothing written.
    async fn repositions_are_refused(&self, dead: u64, reason: &str) {
        let before = self.proposals();
        for (what, answered) in [
            ("seek", self.seek(GROUP, false).await),
            ("create", self.seek("created", true).await),
            ("redrive", self.dead_letter(dead, true).await),
            ("configure", self.configure(ClaimsSetting::Durable).await),
        ] {
            assert_reason(what, answered, reason);
        }
        assert_eq!(self.proposals(), before, "a refused request was proposed");
    }

    /// The poll, discard and delete of a tenant whose allowance is spent, or
    /// of any tenant with half of the reserve gone.
    async fn consuming_is_refused(&self, dead: u64, reason: &str) {
        let before = self.proposals();
        for (what, answered) in [
            ("poll", self.poll_group(GROUP).await.map(drop)),
            (
                "poll of a new group",
                self.poll_group("new").await.map(drop),
            ),
            ("discard", self.dead_letter(dead, false).await),
            ("delete", self.delete_group(GROUP).await.map(drop)),
        ] {
            assert_reason(what, answered, reason);
        }
        assert_eq!(self.proposals(), before, "a refused request was proposed");
    }

    fn proposals(&self) -> u64 {
        let raft = self.shards.shard_for(&self.orders).expect("a member here");
        raft.proposals()
    }
}

fn assert_reason(what: &str, answered: Result<(), ClientError>, reason: &str) {
    let refused = answered.expect_err(what);
    let detail = refused.detail().expect("a detail");
    assert_eq!(detail.reason.as_deref(), Some(reason), "{what}");
    assert_eq!(
        refused.retry(),
        felix_wire::RetryClass::RetryAfter,
        "{what}"
    );
}

/// `count` records, all handed out, the first of them dead-lettered.
async fn claimed(raft: &OnRaft, count: u64) -> Vec<GroupRecord> {
    for producer in 1..=count {
        raft.write(producer, b"record").await;
    }
    let claimed = raft.poll(MAX).await;
    assert_eq!(claimed.len() as u64, count);
    raft.settle(claimed[0].offset, Settle::DeadLetter)
        .await
        .expect("dead letter");
    claimed
}

/// **A low disk leaves consumers able to finish what the shard holds.** Only
/// a request that moves a group, and so could write without end, is refused.
#[tokio::test]
async fn a_low_disk_refuses_a_seek_but_not_a_poll_an_ack_or_a_delete() {
    let raft = OnRaft::start(SETTINGS).await;
    let held = claimed(&raft, 4).await;
    raft.broker.storage_guard().set_disk_room(DiskRoom::Low);

    raft.repositions_are_refused(held[0].offset, "disk_low")
        .await;
    let polled = raft.poll_group("new").await.expect("poll of a new group");
    assert_eq!(polled.len(), 4);
    raft.extend(&held[1]).await.expect("extend");
    raft.settle(held[1].offset, Settle::Ack { attempts: None })
        .await
        .expect("ack");
    raft.dead_letter(held[0].offset, false)
        .await
        .expect("discard");
    assert!(raft.delete_group("new").await.expect("delete"));
    raft.shutdown().await;
}

/// **With half of the reserve gone no new claim is handed out, and each one
/// already out can still be settled.**
#[tokio::test]
async fn half_the_reserve_gone_refuses_a_poll_before_it_claims_anything() {
    let raft = OnRaft::start(SETTINGS).await;
    let held = claimed(&raft, 4).await;
    let owed = raft.write(9, b"owed").await;
    let guard = raft.broker.storage_guard();
    guard.set_disk_room(DiskRoom::HalfGone);

    raft.repositions_are_refused(held[0].offset, "disk_low")
        .await;
    raft.consuming_is_refused(held[0].offset, "disk_low").await;
    settle_the_rest(&raft, &held).await;

    guard.set_disk_room(DiskRoom::Enough);
    let polled = raft.poll(MAX).await;
    assert_eq!(offsets(&polled), [owed], "the refused poll claimed it");
    assert_eq!(polled[0].attempts, 1);
    raft.shutdown().await;
}

/// **A create or a configure that changes nothing is not refused.** A consumer
/// makes both on every start, so a refusal would keep a restarted one from the
/// records it may still poll.
#[tokio::test]
async fn a_create_that_changes_nothing_passes_at_either_level() {
    let raft = OnRaft::start(SETTINGS).await;
    raft.write(1, b"record").await;
    raft.seek("made", true).await.expect("create");
    raft.configure(ClaimsSetting::Leader).await.expect("set");
    // Only this leader's tracker knows a group that polled and wrote nothing.
    assert_eq!(raft.poll_group("polled").await.expect("poll").len(), 1);

    let guard = raft.broker.storage_guard();
    for room in [DiskRoom::Low, DiskRoom::HalfGone] {
        guard.set_disk_room(room);
        let before = raft.proposals();
        for group in ["made", "polled"] {
            raft.seek(group, true).await.expect(group);
        }
        raft.configure(ClaimsSetting::Leader).await.expect("same");
        for (what, answered) in [
            ("create", raft.seek("new", true).await),
            ("seek", raft.seek("made", false).await),
            ("configure", raft.configure(ClaimsSetting::Durable).await),
        ] {
            assert_reason(what, answered, "disk_low");
        }
        assert_eq!(raft.proposals(), before, "{room:?}: something was proposed");
    }
    raft.shutdown().await;
}

/// **A full tenant polls until its allowance is spent, and settles after.**
/// The meter counts what the broker writes for its groups, not what a test
/// says it wrote.
#[tokio::test]
async fn a_full_tenant_polls_until_its_allowance_is_spent() {
    let raft = OnRaft::start(SETTINGS).await;
    let held = claimed(&raft, 4).await;
    let owed = raft.write(9, b"owed").await;
    let guard = raft.broker.storage_guard();
    // One sixteenth of the limit, 1 MiB.
    guard.judge_full("t1", None, 16 * MIB, 16 * MIB, true);

    raft.repositions_are_refused(held[0].offset, "storage_quota")
        .await;
    guard.wrote_group_bytes("t1", "ns", || MIB - 1);
    raft.poll_group("last").await.expect("within the allowance");
    raft.consuming_is_refused(held[0].offset, "storage_quota")
        .await;
    settle_the_rest(&raft, &held).await;

    // A trim gives the tenant back what its groups wrote, still full.
    guard.freed_bytes("t1", "ns", MIB);
    assert_eq!(offsets(&raft.poll(MAX).await), [owed]);
    raft.shutdown().await;
}

/// **Only a tenant with a shard here is counted as refused.** Each one counted
/// can take a metric label from a small shared set, so made-up names must not.
#[tokio::test]
async fn a_tenant_with_no_shard_here_is_not_counted_as_refused() {
    let raft = OnRaft::start(SETTINGS).await;
    let guard = raft.broker.storage_guard();
    let refused = Arc::new(std::sync::Mutex::new(Vec::new()));
    guard.observe_refusals({
        let refused = Arc::clone(&refused);
        move |tenant, _| refused.lock().unwrap().push(tenant.to_owned())
    });
    guard.set_disk_room(DiskRoom::HalfGone);

    for tenant in ["made-up", "t1"] {
        delete(
            &raft.broker,
            &raft.publish_ctx,
            tenant,
            "ns",
            "orders",
            0,
            GROUP,
        )
        .await
        .expect_err(tenant);
    }
    assert_eq!(*refused.lock().unwrap(), ["t1"]);
    raft.shutdown().await;
}

/// **A poll that was waiting when the disk ran low still answers.** Only its
/// arrival is checked: refusing a later step would fail it halfway.
#[tokio::test]
async fn a_poll_already_waiting_is_not_refused() {
    let raft = OnRaft::start(SETTINGS).await;
    let waiting = raft.waiting_poll(Duration::from_millis(20));
    let guard = raft.broker.storage_guard();
    tokio::time::sleep(Duration::from_millis(100)).await;
    guard.set_disk_room(DiskRoom::HalfGone);
    // Long enough to look again several times.
    tokio::time::sleep(Duration::from_millis(100)).await;
    guard.set_disk_room(DiskRoom::Enough);
    let offset = raft.write(1, b"record").await;
    assert_eq!(answered(waiting, "a record landed").await, [offset]);
    raft.shutdown().await;
}

/// An ack, an extension, a nack and a dead letter of claims already out.
async fn settle_the_rest(raft: &OnRaft, held: &[GroupRecord]) {
    raft.extend(&held[1]).await.expect("extend");
    raft.settle(held[1].offset, Settle::Ack { attempts: None })
        .await
        .expect("ack");
    let nack = Settle::Nack {
        delay: Duration::from_secs(60),
        attempts: None,
    };
    raft.settle(held[2].offset, nack).await.expect("nack");
    raft.settle(held[3].offset, Settle::DeadLetter)
        .await
        .expect("dead letter");
}

fn offsets(records: &[GroupRecord]) -> Vec<u64> {
    records.iter().map(|record| record.offset).collect()
}
