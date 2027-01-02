use std::sync::Arc;

use felix_broker::DiskRoom;
use felix_wire::{ErrorCode, RetryClass};

use super::*;
use crate::shards::raft::RaftShards;
use crate::shards::raft::tests::{self as fixture, INCARNATION, key, plain};
use crate::shards::routing::EngineShards;

/// This broker leading `orders`, alone in its group.
struct Leading {
    broker: Arc<Broker>,
    shards: Arc<RaftShards>,
    engine: StreamEngine,
    orders: ShardKey,
    handle: StreamHandle,
    term: u64,
    _root: tempfile::TempDir,
}

impl Leading {
    async fn start() -> Self {
        let root = tempfile::tempdir().expect("tempdir");
        let broker = fixture::broker(root.path()).await;
        broker.allow_raft_head_trims_when(|| true);
        let shards = fixture::batched_shards(&broker);
        let orders = key("orders", 0);
        let assigned = fixture::assigned(orders.clone(), INCARNATION);
        fixture::take_formed(&shards, assigned).await;
        fixture::until("the term is served", || shards.leading(&orders).is_some()).await;
        let handle = broker
            .resolve_stream_handle("t1", "ns", "orders", 0)
            .await
            .expect("handle");
        Self {
            engine: fixture::engine(&shards),
            term: shards.leading(&orders).expect("a term"),
            broker,
            shards,
            orders,
            handle,
            _root: root,
        }
    }

    fn at(&self, term: u64) -> WriteAt<'_> {
        WriteAt {
            broker: &self.broker,
            handle: &self.handle,
            term,
            timeout: Duration::from_secs(10),
        }
    }

    /// Write at the term served and wait for the answer.
    async fn write(&self, write: ShardWrite) -> Result<Written, WriteFailure> {
        let proposed = self.engine.write(&self.orders, self.at(self.term), write)?;
        proposed.complete().await
    }

    async fn idempotent(&self, sequence: u64, payloads: &[&'static str]) -> ShardWrite {
        ShardWrite::Idempotent {
            turn: self.broker.producer_turn(&self.handle, 5).await,
            sequence,
            reuse: SequenceReuse::Refuse,
            payloads: bytes(payloads),
            attribution: Attribution::default(),
        }
    }

    async fn records(&self, first_sequence: u64, payloads: &[&'static str]) -> ShardWrite {
        ShardWrite::IdempotentRecords {
            turn: self.broker.producer_turn(&self.handle, 6).await,
            first_sequence,
            reuse: SequenceReuse::Refuse,
            payloads: bytes(payloads),
            attribution: Attribution::default(),
        }
    }

    /// One write of each kind, each of which the group would take at the
    /// term it leads.
    async fn every_kind(&self) -> Vec<(&'static str, ShardWrite)> {
        vec![
            ("plain", plain(&[b"a"])),
            ("empty", plain(&[])),
            ("idempotent", self.idempotent(0, &["a"]).await),
            ("records", self.records(0, &["a"]).await),
            ("conditional", conditional(&["a"], self.tail().await)),
            ("commit", commit(None)),
        ]
    }

    async fn tail(&self) -> u64 {
        let log = self.handle.log().expect("a log");
        log.tail_offset().await.expect("tail")
    }

    fn proposals(&self) -> u64 {
        let raft = self.shards.shard_for(&self.orders).expect("a member here");
        raft.proposals()
    }

    async fn stop(self) {
        EngineShards::shutdown(&*self.shards).await;
    }
}

fn bytes(payloads: &[&'static str]) -> Vec<Bytes> {
    payloads
        .iter()
        .map(|p| Bytes::from_static(p.as_bytes()))
        .collect()
}

fn conditional(payloads: &[&'static str], expected: u64) -> ShardWrite {
    ShardWrite::Conditional {
        payloads: bytes(payloads),
        attribution: Attribution::default(),
        expected,
    }
}

fn commit(expected: Option<u64>) -> ShardWrite {
    ShardWrite::Commit {
        event: Bytes::from_static(b"event"),
        ops: vec![StateOp::Put {
            key: "k".to_string(),
            value: Bytes::from_static(b"v"),
        }],
        publisher: None,
        expected,
    }
}

fn head_trim(before: u64, expected: u64) -> HeadTrim {
    HeadTrim {
        before,
        expected,
        headers: Bytes::from_static(b"holder"),
    }
}

/// **No kind of write is proposed at a term this broker does not serve, or to
/// a shard whose group is not here.** Each is refused as not leading, which a
/// client and a forwarding broker both retry.
#[tokio::test]
async fn every_kind_is_refused_at_a_term_not_served() {
    let leading = Leading::start().await;
    let (before, tail) = (leading.proposals(), leading.tail().await);
    let elsewhere = key("orders", 1);
    for (shard, term) in [
        (&leading.orders, leading.term + 1),
        (&elsewhere, leading.term),
    ] {
        for (kind, write) in leading.every_kind().await {
            let refused = leading.engine.write(shard, leading.at(term), write).err();
            assert!(
                matches!(refused, Some(WriteFailure::NotLeading(NotLeading { term: at })) if at == term),
                "{kind} to {shard:?}: {refused:?}"
            );
        }
        let trim = head_trim(tail, tail);
        let refused = leading.engine.trim(shard, leading.at(term), trim).await;
        assert!(
            matches!(refused, Err(WriteFailure::NotLeading(_))),
            "a trim of {shard:?}: {refused:?}"
        );
    }
    assert_eq!(leading.proposals(), before, "something was proposed");
    assert_eq!(leading.tail().await, tail, "something was written");
    leading.stop().await;
}

/// **Each kind of write lands once where its answer says.** An idempotent
/// batch sent again is answered with where it landed first, and a conditional
/// write off the shard's next offset is refused with that offset.
#[tokio::test]
async fn each_kind_is_answered_with_where_it_landed() {
    let leading = Leading::start().await;
    let once = |first, last| Written {
        offsets: Some((first, last)),
        duplicate: false,
    };

    let start = leading.tail().await;
    let written = leading.write(plain(&[b"a", b"b"])).await.expect("plain");
    assert_eq!(written, once(start, start + 1));

    let nothing = leading.write(plain(&[])).await.expect("empty");
    assert_eq!((nothing.first(), nothing.duplicate), (None, false));

    let batch = once(start + 2, start + 3);
    for duplicate in [false, true] {
        let write = leading.idempotent(0, &["c", "d"]).await;
        let written = leading.write(write).await.expect("idempotent");
        assert_eq!(written, Written { duplicate, ..batch });
    }

    let records = leading.records(0, &["e", "f"]).await;
    let written = leading.write(records).await.expect("records");
    assert_eq!(written, once(start + 4, start + 5));

    let next = start + 6;
    let off = leading.write(conditional(&["g"], next + 9)).await;
    assert!(
        matches!(
            off,
            Err(WriteFailure::Engine(CommitError::OffsetMismatch { tail })) if tail == next
        ),
        "{off:?}"
    );
    let written = leading.write(conditional(&["g"], next)).await;
    assert_eq!(written.expect("conditional"), once(next, next));

    let trim = head_trim(start + 1, next + 1);
    let at = leading.at(leading.term);
    let trimmed = leading.engine.trim(&leading.orders, at, trim).await;
    assert_eq!(trimmed.expect("trim").oldest, start + 1);

    let next = leading.tail().await;
    let written = leading.write(commit(Some(next))).await.expect("commit");
    assert_eq!(written, once(next, next));
    leading.stop().await;
}

/// **A `Leader` publish is answered on the lease, and a `Quorum` one where the
/// stream's fsync mode puts its promise.**
#[test]
fn a_plain_publish_is_answered_as_its_stream_asks() {
    use ConsistencyLevel::{Leader, Quorum};
    for (consistency, ack, answer) in [
        (Leader, AckAt::Written, AnswerAt::Lease),
        (Leader, AckAt::Flushed, AnswerAt::Lease),
        (Quorum, AckAt::Written, AnswerAt::Majority),
        (Quorum, AckAt::Flushed, AnswerAt::Commit),
    ] {
        assert_eq!(
            answer_at(consistency, ack),
            answer,
            "{consistency:?} {ack:?}"
        );
    }
}

/// **What each failure is answered with**: to a client as code and retry
/// class, and to a broker that forwarded the write without a producer's
/// sequence and with one. A size refusal wrote nothing and is not reported as
/// an unknown outcome.
#[test]
fn each_failure_has_one_answer_per_protocol() {
    use ErrorCode as Client;
    use RetryClass::{Fatal, OutcomeUnknown, Retry};

    let (what, detail) = ("batch", "a newer leader");
    let timeout = Duration::from_secs(1);
    let engine = WriteFailure::Engine;
    let broker = WriteFailure::Broker;
    let feature = "raft_record_headers";
    let table = [
        (
            WriteFailure::NotLeading(NotLeading { term: 2 }),
            (Client::ShardUnavailable, Retry),
            (PeerCode::Unavailable, PeerCode::Unavailable),
        ),
        (
            broker(BrokerError::RecordHeadersNotEnabled { feature }),
            (Client::FeatureNotEnabled, Fatal),
            (PeerCode::UnsupportedKind, PeerCode::UnsupportedKind),
        ),
        (
            broker(BrokerError::ProposalsStalled { waited: timeout }),
            (Client::ShardUnavailable, Retry),
            (PeerCode::Unavailable, PeerCode::Unavailable),
        ),
        (
            broker(BrokerError::SequenceGap { expected: 3 }),
            (Client::InvalidRequest, Fatal),
            (PeerCode::Unavailable, PeerCode::StorageFailed),
        ),
        (
            broker(BrokerError::NotOnEngineStream { what }),
            (Client::InvalidRequest, Fatal),
            (PeerCode::Unavailable, PeerCode::StorageFailed),
        ),
        (
            engine(CommitError::TimedOut { what, timeout }),
            (Client::QuorumTimeout, OutcomeUnknown),
            (PeerCode::StorageFailed, PeerCode::StorageFailed),
        ),
        (
            engine(CommitError::LeadershipLost { what, detail }),
            (Client::LeadershipLost, OutcomeUnknown),
            (PeerCode::StorageFailed, PeerCode::LeadershipLost),
        ),
        (
            engine(CommitError::NotAppended { what, detail }),
            (Client::ShardUnavailable, Retry),
            (PeerCode::Unavailable, PeerCode::Unavailable),
        ),
        (
            engine(CommitError::TooLarge { bytes: 3, max: 2 }),
            (Client::InvalidRequest, Fatal),
            (PeerCode::TooLarge, PeerCode::TooLarge),
        ),
        (
            engine(CommitError::TooManyRecords { records: 3, max: 2 }),
            (Client::InvalidRequest, Fatal),
            (PeerCode::TooLarge, PeerCode::TooLarge),
        ),
    ];
    for (failed, client, (plain, sequenced)) in table {
        let named = format!("{failed:?}");
        for storage_codes in [false, true] {
            assert_eq!(failed.peer_code(false, storage_codes), plain, "{named}");
            assert_eq!(failed.peer_code(true, storage_codes), sequenced, "{named}");
        }
        let text = failed.to_string();
        let answered = failed.client_error();
        assert_eq!(
            (answered.code().clone(), answered.retry()),
            client,
            "{named}"
        );
        assert_eq!(answered.message(), text, "{named}");
    }
}

/// **A stalled trim is answered with the trim timeout at the offset it was
/// proposed at**, not the quorum timeout its engine reports.
#[test]
fn a_trim_that_does_not_commit_in_time_is_a_trim_timeout() {
    let stalled = TrimFailed::Engine(CommitError::TimedOut {
        what: "trim",
        timeout: Duration::from_secs(30),
    });
    let failed = trim_failed(stalled, 7);
    assert!(
        matches!(
            failed,
            WriteFailure::Broker(BrokerError::TrimTimedOut { offset: 7 })
        ),
        "{failed:?}"
    );
    assert_eq!(failed.client_error().code(), &ErrorCode::Unacknowledged);
}

/// **A low disk refuses every kind of write before it has any effect**: no
/// proposal, no offset and no sequence. A batch the log already holds is
/// still answered, and a trim still passes, on the client's path and on
/// retention's, a refused commit included, which would otherwise block it.
#[tokio::test]
async fn a_low_disk_refuses_every_write_but_a_trim() {
    let leading = Leading::start().await;
    let written = leading.write(plain(&[b"a", b"b", b"c"])).await;
    let (first, last) = written.expect("written").offsets.expect("offsets");
    let held = leading.idempotent(0, &["held"]).await;
    let held = leading.write(held).await.expect("written");
    let guard = leading.broker.storage_guard();
    guard.set_disk_room(DiskRoom::Low);

    let (before, tail) = (leading.proposals(), leading.tail().await);
    let mut kinds = leading.every_kind().await;
    kinds.retain(|(kind, _)| !matches!(*kind, "empty" | "idempotent"));
    kinds.push(("idempotent", leading.idempotent(1, &["next"]).await));
    kinds.push(("commit at an offset", commit(Some(tail))));
    for (kind, write) in kinds {
        let refused = leading.write(write).await;
        assert!(
            matches!(
                refused,
                Err(WriteFailure::Broker(BrokerError::StorageRefused {
                    limit: StorageLimit::Disk
                }))
            ),
            "{kind}: {refused:?}"
        );
    }
    assert_eq!(leading.proposals(), before, "something was proposed");
    assert_eq!(leading.tail().await, tail, "something took an offset");

    let again = leading.idempotent(0, &["held"]).await;
    let again = leading.write(again).await.expect("the log holds it");
    assert_eq!((again.offsets, again.duplicate), (held.offsets, true));

    let trim = head_trim(first + 1, tail);
    let at = leading.at(leading.term);
    let trimmed = leading.engine.trim(&leading.orders, at, trim).await;
    assert_eq!(trimmed.expect("a client's trim").oldest, first + 1);
    let raft = leading.shards.shard_for(&leading.orders).expect("a member");
    let trimmed = raft
        .trim_below(
            &leading.broker,
            &leading.handle,
            Some(leading.term),
            last,
            Bytes::from_static(b"retention"),
            AckAt::Written,
            Duration::from_secs(10),
        )
        .await
        .expect("proposed")
        .complete()
        .await;
    assert_eq!(trimmed.expect("retention's trim").oldest, last);

    guard.set_disk_room(DiskRoom::Enough);
    let next = leading.idempotent(1, &["another batch"]).await;
    let next = leading.write(next).await.expect("the sequence was free");
    assert!(!next.duplicate);
    leading.stop().await;
}

/// **A peer is told why only once it can decode it.** Before the fleet has
/// finalized `storage_refusals` the refusal is `Unavailable`, which it sends
/// again; after, a code it does not.
#[test]
fn a_storage_refusal_has_a_code_of_its_own_once_the_fleet_knows_it() {
    use StorageLimit::{Disk, Namespace, Tenant};
    for (limit, code, client, reason) in [
        (
            Tenant,
            PeerCode::StorageQuota,
            ErrorCode::LimitExceeded,
            "storage_quota",
        ),
        (
            Namespace,
            PeerCode::StorageQuota,
            ErrorCode::LimitExceeded,
            "namespace_storage_quota",
        ),
        (Disk, PeerCode::DiskLow, ErrorCode::Overloaded, "disk_low"),
    ] {
        let refused = WriteFailure::Broker(BrokerError::StorageRefused { limit });
        for sequenced in [false, true] {
            assert_eq!(refused.peer_code(sequenced, false), PeerCode::Unavailable);
            assert_eq!(refused.peer_code(sequenced, true), code);
        }
        assert!(!code.is_retryable());
        let answered = refused.client_error();
        assert_eq!(answered.code(), &client);
        assert_eq!(answered.retry(), RetryClass::RetryAfter);
        let detail = answered.detail().expect("a detail");
        assert_eq!(detail.reason.as_deref(), Some(reason));
        assert_eq!(detail.retry_after_ms, Some(30_000));
    }
}

/// **Stream storage quota cost equals exact log growth (state updates included),
/// a refused publish leaves its sequence usable and the estimate unchanged, a
/// `Held` duplicate is still answered, and a full tenant can read, trim, and
/// write again.**
#[tokio::test]
async fn storage_quota_exact_cost_matches_log_growth_and_refusal_keeps_sequence_and_held_answers() {
    use felix_broker::{
        LocalShardSample, MIN_SHARD_STORAGE_BYTES, ShardAnswerInput, ShardQuotaKey,
        StorageAnswerInput, TenantAnswerInput, encoded_stream_entry_bytes,
    };

    let leading = Leading::start().await;
    let log = leading.handle.log().expect("durable frame log");
    let raw_bytes = || log.raw_log_bytes().expect("raw frame log bytes");

    // 1. Plain single record.
    let before = raw_bytes();
    let payloads = vec![Bytes::from_static(b"hello-world")];
    let expected_cost =
        encoded_stream_entry_bytes(&payloads, &Attribution::default(), None, false, false);
    leading
        .write(plain(&[b"hello-world"]))
        .await
        .expect("plain write");
    assert_eq!(
        raw_bytes() - before,
        expected_cost,
        "plain publish cost must equal exact frame log growth"
    );

    // 2. Multi-record batch.
    let before = raw_bytes();
    let batch = vec![Bytes::from_static(b"one"), Bytes::from_static(b"two-three")];
    let expected_cost =
        encoded_stream_entry_bytes(&batch, &Attribution::default(), None, false, false);
    leading
        .write(plain(&[b"one", b"two-three"]))
        .await
        .expect("batch write");
    assert_eq!(
        raw_bytes() - before,
        expected_cost,
        "batch publish cost must equal exact frame log growth"
    );

    // 3. Idempotent publish (+16-byte producer tag).
    let before = raw_bytes();
    let idem_payloads = vec![Bytes::from_static(b"held-seq-0")];
    let expected_cost =
        encoded_stream_entry_bytes(&idem_payloads, &Attribution::default(), None, true, false);
    let held = leading
        .write(leading.idempotent(0, &["held-seq-0"]).await)
        .await
        .expect("idempotent write");
    assert_eq!(
        raw_bytes() - before,
        expected_cost,
        "idempotent publish cost must equal exact frame log growth (including 16B producer tag)"
    );

    // 4. Atomic commit (event + StateOp::Put + StateOp::Delete).
    let before = raw_bytes();
    let ops = vec![
        felix_broker::StateOp::Put {
            key: "acct:1".to_string(),
            value: Bytes::from_static(b"balance=42"),
        },
        felix_broker::StateOp::Delete {
            key: "acct:old".to_string(),
        },
    ];
    let event = Bytes::from_static(b"transferred");
    let expected_cost = encoded_stream_entry_bytes(
        std::slice::from_ref(&event),
        &Attribution::default(),
        Some(&ops),
        false,
        false,
    );
    leading
        .write(ShardWrite::Commit {
            event,
            ops,
            publisher: None,
            expected: None,
        })
        .await
        .expect("commit write");
    assert_eq!(
        raw_bytes() - before,
        expected_cost,
        "atomic commit cost must equal exact frame log growth (state updates included)"
    );

    // 5. Enforce a quota right at the current 1 MiB counted size.
    let guard = leading.broker.storage_guard();
    let qkey = ShardQuotaKey::new("t1", "ns", "orders", false, 0);
    let now = std::time::Instant::now();
    guard.apply_storage_answer(
        StorageAnswerInput {
            control_plane_term: 1,
            full: true,
            tenants: vec![TenantAnswerInput {
                tenant_id: "t1".into(),
                limit_bytes: Some(MIN_SHARD_STORAGE_BYTES),
                used_bytes: MIN_SHARD_STORAGE_BYTES,
                settled: true,
            }],
            namespaces: vec![],
            shards: vec![ShardAnswerInput {
                key: qkey.clone(),
                incarnation: INCARNATION,
                bytes: MIN_SHARD_STORAGE_BYTES,
                replicas: 1,
            }],
        },
        vec![LocalShardSample {
            key: qkey.clone(),
            incarnation: Some(INCARNATION),
            counted_bytes: MIN_SHARD_STORAGE_BYTES,
            leading: true,
            replicas: 1,
        }],
        now,
    );
    assert_eq!(guard.tenant_estimate("t1"), Some(MIN_SHARD_STORAGE_BYTES));

    // A new idempotent batch at seq 1 is refused with Tenant quota, leaves
    // estimate unchanged, and takes no sequence.
    let tail_before = leading.tail().await;
    let refused = leading
        .write(leading.idempotent(1, &["refused-batch"]).await)
        .await;
    assert!(
        matches!(
            refused,
            Err(WriteFailure::Broker(BrokerError::StorageRefused {
                limit: StorageLimit::Tenant
            }))
        ),
        "expected tenant quota refusal, got {refused:?}"
    );
    assert_eq!(guard.tenant_estimate("t1"), Some(MIN_SHARD_STORAGE_BYTES));
    assert_eq!(leading.tail().await, tail_before);

    // A `Held` duplicate (seq 0) is STILL answered while at the limit.
    let dup = leading
        .write(leading.idempotent(0, &["held-seq-0"]).await)
        .await
        .expect("held duplicate must still be answered at quota limit");
    assert_eq!((dup.offsets, dup.duplicate), (held.offsets, true));

    // Raising the limit (or freeing space) lets a DIFFERENT batch reuse seq 1.
    guard.apply_storage_answer(
        StorageAnswerInput {
            control_plane_term: 1,
            full: true,
            tenants: vec![TenantAnswerInput {
                tenant_id: "t1".into(),
                limit_bytes: Some(2 * MIN_SHARD_STORAGE_BYTES),
                used_bytes: MIN_SHARD_STORAGE_BYTES,
                settled: true,
            }],
            namespaces: vec![],
            shards: vec![ShardAnswerInput {
                key: qkey.clone(),
                incarnation: INCARNATION,
                bytes: MIN_SHARD_STORAGE_BYTES,
                replicas: 1,
            }],
        },
        vec![LocalShardSample {
            key: qkey,
            incarnation: Some(INCARNATION),
            counted_bytes: MIN_SHARD_STORAGE_BYTES,
            leading: true,
            replicas: 1,
        }],
        std::time::Instant::now(),
    );
    let reused = leading
        .write(
            leading
                .idempotent(1, &["different-batch-after-refusal"])
                .await,
        )
        .await
        .expect("refused sequence must remain usable for a different batch");
    assert!(!reused.duplicate);

    leading.stop().await;
}
