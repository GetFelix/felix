//! The retry rules, tested against an owner that answers on command.
//!
//! The question every case here asks is the one at the top of this module:
//! *could the owner already have applied this batch?* A real cluster produces
//! the "yes" answers rarely and never on demand, which is exactly why they are
//! driven from a script rather than from a peer.
use std::sync::Mutex;

use felix_wire::internal::{
    ErrorCode, ForwardPublishError, ForwardPublishOk, HelloOk, NotLeader, PeerCapabilities,
};

use super::*;

/// An owner that answers from a script and records what it was asked.
struct ScriptedOwner {
    answers: Mutex<std::collections::VecDeque<std::result::Result<InternalMessage, PeerError>>>,
    asked: Mutex<Vec<(String, u64)>>,
    kinds: Mutex<Vec<felix_wire::internal::Kind>>,
    /// The incarnation each request named.
    incarnations: Mutex<Vec<Option<u64>>>,
    /// The client chain each request carried.
    chains: Mutex<Vec<Option<Vec<Bytes>>>>,
    /// What the owner offered in its handshake.
    offered: Option<PeerCapabilities>,
    /// Whether a handshake to learn its capabilities fails.
    unreachable: bool,
}

impl ScriptedOwner {
    fn new(
        answers: impl IntoIterator<Item = std::result::Result<InternalMessage, PeerError>>,
    ) -> Self {
        Self {
            answers: Mutex::new(answers.into_iter().collect()),
            asked: Mutex::new(Vec::new()),
            kinds: Mutex::new(Vec::new()),
            incarnations: Mutex::new(Vec::new()),
            chains: Mutex::new(Vec::new()),
            offered: Some(PeerCapabilities::BASELINE),
            unreachable: false,
        }
    }

    /// The same owner, offering `offered` too.
    fn offering(mut self, offered: PeerCapabilities) -> Self {
        self.offered = Some(
            self.offered
                .unwrap_or(PeerCapabilities::NONE)
                .union(offered),
        );
        self
    }

    /// The client chain each request carried, in order.
    fn chains(&self) -> Vec<Option<Vec<Bytes>>> {
        self.chains.lock().expect("lock").clone()
    }

    /// The frame kind of each request, in order.
    fn kinds(&self) -> Vec<felix_wire::internal::Kind> {
        self.kinds.lock().expect("lock").clone()
    }

    /// Who was asked, and at which generation.
    fn asked(&self) -> Vec<(String, u64)> {
        self.asked.lock().expect("lock").clone()
    }

    fn attempts(&self) -> usize {
        self.asked.lock().expect("lock").len()
    }
}

impl PeerRequester for ScriptedOwner {
    async fn request(
        &self,
        node_id: &str,
        _addr: SocketAddr,
        message: InternalMessage,
    ) -> std::result::Result<InternalMessage, PeerError> {
        self.kinds.lock().expect("lock").push(message.kind());
        let message = match message {
            InternalMessage::ClientCertified(certified) => {
                self.chains
                    .lock()
                    .expect("lock")
                    .push(Some(certified.client_chain));
                *certified.message
            }
            message => {
                self.chains.lock().expect("lock").push(None);
                message
            }
        };
        let (generation, incarnation) = match &message {
            InternalMessage::ForwardPublish(publish) => {
                (publish.shard.generation, publish.shard.incarnation)
            }
            InternalMessage::ForwardCacheOp(op) | InternalMessage::LeaseForwardCacheOp(op) => {
                (op.shard.generation, op.shard.incarnation)
            }
            other => panic!("forwarding sent a {:?}", other.kind()),
        };
        self.incarnations.lock().expect("lock").push(incarnation);
        self.asked
            .lock()
            .expect("lock")
            .push((node_id.to_string(), generation));
        self.answers
            .lock()
            .expect("lock")
            .pop_front()
            .unwrap_or(Err(PeerError::Unavailable {
                node_id: node_id.to_string(),
                detail: "the script ran out".to_string(),
            }))
    }

    fn recorded_capabilities(&self, _node_id: &str) -> Option<PeerCapabilities> {
        self.offered
    }

    async fn capabilities(
        &self,
        node_id: &str,
        _addr: SocketAddr,
    ) -> std::result::Result<PeerCapabilities, PeerError> {
        if self.unreachable {
            return Err(PeerError::Handshake {
                node_id: node_id.to_string(),
                detail: "refused".to_string(),
            });
        }
        Ok(PeerCapabilities::NONE)
    }
}

fn target() -> ForwardTarget {
    ForwardTarget {
        node_id: "broker-b".to_string(),
        advertise_addr: "10.0.0.4:7002".parse().expect("addr"),
        generation: 4,
        incarnation: 0,
    }
}

fn key() -> ForwardKey {
    ForwardKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "orders".to_string(),
        shard: 0,
    }
}

fn accepted(first: u64, last: u64) -> InternalMessage {
    InternalMessage::ForwardPublishOk(ForwardPublishOk {
        correlation_id: 0,
        first_offset: first,
        last_offset: last,
    })
}

fn moved_to(node_id: &str, addr: &str, generation: u64) -> InternalMessage {
    InternalMessage::NotLeader(NotLeader {
        correlation_id: 0,
        node_id: node_id.to_string(),
        advertise_addr: addr.to_string(),
        generation,
    })
}

fn refused(code: ErrorCode) -> InternalMessage {
    InternalMessage::ForwardPublishError(ForwardPublishError {
        correlation_id: 0,
        code,
        detail: "not now".to_string(),
    })
}

async fn forward(owner: &ScriptedOwner) -> std::result::Result<Option<(u64, u64)>, ForwardError> {
    forward_publish(
        owner,
        &target(),
        &key(),
        AckMode::OnCommit,
        "token",
        vec![Bytes::from_static(b"an order")],
        None,
        None,
        // Generous: the cases here are about what the owner answered, not about
        // running out of time. `a_forward_answers_within_its_budget` is where
        // the budget itself is under test.
        Duration::from_secs(30),
    )
    .await
}

/// The ordinary path: the owner accepts, and the offsets it assigned come back.
#[tokio::test]
async fn an_accepted_batch_returns_the_owners_offsets() {
    let owner = ScriptedOwner::new([Ok(accepted(10, 12))]);

    assert_eq!(forward(&owner).await.expect("accepted"), Some((10, 12)));
    assert_eq!(owner.attempts(), 1, "an accepted batch was sent twice");
    assert_eq!(owner.asked(), vec![("broker-b".to_string(), 4)]);
}

/// An owner with no log for the stream answers with an empty range, and that
/// is passed on as no offset rather than as a batch at some offset.
#[tokio::test]
async fn a_batch_to_a_stream_without_a_log_returns_no_offsets() {
    let owner = ScriptedOwner::new([Ok(InternalMessage::ForwardPublishOk(
        ForwardPublishOk::new(0, None),
    ))]);

    assert_eq!(forward(&owner).await.expect("accepted"), None);
}

/// A redirect is followed, at the generation the new owner named — the refusal
/// itself is the evidence nothing was applied, so re-sending is a repair.
#[tokio::test]
async fn a_redirect_is_followed_to_the_new_owner() {
    let owner = ScriptedOwner::new([
        Ok(moved_to("broker-c", "10.0.0.5:7002", 5)),
        Ok(accepted(1, 1)),
    ]);

    assert_eq!(forward(&owner).await.expect("accepted"), Some((1, 1)));
    assert_eq!(
        owner.asked(),
        vec![("broker-b".to_string(), 4), ("broker-c".to_string(), 5)],
    );
}

/// **A same-generation redirect to a broker not yet tried is followed.** On a
/// freshly formed cluster every shard is at generation 0, and a forwarder whose
/// routing snapshot has not converged points at the wrong owner *there*. The
/// correct owner's redirect is also at generation 0, so refusing it for "not
/// advancing" would make that transient misroute fatal instead of
/// self-correcting — the flake behind #297's sharded-subscribe test.
#[tokio::test]
async fn a_same_generation_redirect_to_a_new_owner_is_followed() {
    let owner = ScriptedOwner::new([
        Ok(moved_to("broker-c", "10.0.0.5:7002", 4)),
        Ok(accepted(1, 1)),
    ]);

    assert_eq!(forward(&owner).await.expect("accepted"), Some((1, 1)));
    assert_eq!(
        owner.asked(),
        vec![("broker-b".to_string(), 4), ("broker-c".to_string(), 4)],
        "the correction was followed at the same generation",
    );
}

/// **A redirect back to a (node, generation) already tried is a loop, and is
/// refused.** Two brokers that disagree would otherwise bounce the batch
/// between them until the attempt budget ran out; the loop is cut the moment it
/// closes rather than after three wasted round trips.
#[tokio::test]
async fn a_redirect_that_loops_back_to_a_tried_owner_is_refused() {
    let owner = ScriptedOwner::new([
        // broker-b (the start) → broker-c at the same generation: followed.
        Ok(moved_to("broker-c", "10.0.0.5:7002", 4)),
        // broker-c → back to broker-b at that same generation: the loop closes.
        Ok(moved_to("broker-b", "10.0.0.4:7002", 4)),
    ]);

    let err = forward(&owner).await.expect_err("should be refused");
    assert!(matches!(err, ForwardError::Refused { .. }), "{err}");
    assert!(err.to_string().contains("loop"), "{err}");
    assert_eq!(owner.attempts(), 2, "refused as soon as the loop closed");
}

/// A redirect to an address that does not parse is a dead end, not something to
/// keep trying.
#[tokio::test]
async fn a_redirect_to_an_unusable_address_is_refused() {
    let owner = ScriptedOwner::new([Ok(moved_to("broker-c", "not-an-address", 5))]);

    let err = forward(&owner).await.expect_err("should be refused");
    assert!(matches!(err, ForwardError::Refused { .. }), "{err}");
    assert!(err.to_string().contains("broker-c"), "{err}");
}

/// A refusal the owner can recover from is retried, within the budget.
#[tokio::test]
async fn a_retryable_refusal_is_retried() {
    let owner = ScriptedOwner::new([Ok(refused(ErrorCode::Unavailable)), Ok(accepted(3, 3))]);

    assert_eq!(forward(&owner).await.expect("accepted"), Some((3, 3)));
    assert_eq!(owner.attempts(), 2);
}

/// **A storage failure is never retried.** The owner accepted the batch and
/// then failed to write it, so it knows about the batch; sending it again is a
/// second write, not a repair.
#[tokio::test]
async fn a_write_that_failed_on_the_owner_is_not_retried() {
    let owner = ScriptedOwner::new([Ok(refused(ErrorCode::StorageFailed))]);

    let err = forward(&owner).await.expect_err("should be refused");
    assert!(matches!(err, ForwardError::Refused { .. }), "{err}");
    assert_eq!(owner.attempts(), 1, "a failed write was sent again");
}

/// **A lost answer is never retried, for any stream.** The batch may be on the
/// owner's disk and this broker cannot tell, so it says so rather than risking
/// a duplicate the client cannot see.
#[tokio::test]
async fn a_lost_answer_is_reported_as_indeterminate_rather_than_retried() {
    for lost in [
        PeerError::Disconnected {
            node_id: "broker-b".to_string(),
        },
        PeerError::Timeout {
            node_id: "broker-b".to_string(),
            timeout: Duration::from_secs(5),
        },
        // This broker shut down after the batch was sent.
        PeerError::Abandoned {
            node_id: "broker-b".to_string(),
        },
    ] {
        let owner = ScriptedOwner::new([Err(lost)]);

        let err = forward(&owner).await.expect_err("should be indeterminate");
        assert!(
            matches!(err, ForwardError::Indeterminate { .. }),
            "a batch that may have landed was reported as {err}",
        );
        assert_eq!(
            owner.attempts(),
            1,
            "a batch that may have landed was resent"
        );
    }
}

/// Nothing was sent, so the batch can go again.
#[tokio::test]
async fn a_request_that_was_never_sent_is_retried() {
    let owner = ScriptedOwner::new([
        Err(PeerError::Unavailable {
            node_id: "broker-b".to_string(),
            detail: "in backoff".to_string(),
        }),
        Ok(accepted(9, 9)),
    ]);

    assert_eq!(forward(&owner).await.expect("accepted"), Some((9, 9)));
    assert_eq!(owner.attempts(), 2);
}

/// A handshake refusal is a configuration problem, not a transient one. It ends
/// the forward rather than consuming the budget.
#[tokio::test]
async fn a_refused_handshake_ends_the_forward() {
    let owner = ScriptedOwner::new([Err(PeerError::Handshake {
        node_id: "broker-b".to_string(),
        detail: "unknown peer".to_string(),
    })]);

    let err = forward(&owner).await.expect_err("should be refused");
    assert!(matches!(err, ForwardError::Refused { .. }), "{err}");
    assert_eq!(owner.attempts(), 1);
}

/// **A batch no frame can carry is refused for good.** It was not sent, but
/// no owner could be sent it, so the client is not told to try again.
#[tokio::test]
async fn a_batch_too_large_for_a_frame_is_a_final_refusal() {
    let too_large = || PeerError::TooLarge {
        node_id: "broker-b".to_string(),
    };
    let owner = ScriptedOwner::new([Err(too_large())]);
    let err = forward(&owner).await.expect_err("refused");
    assert_eq!(owner.attempts(), 1);
    assert_eq!(told(err), felix_wire::RetryClass::Fatal);

    for request in cache_writes() {
        let owner = ScriptedOwner::new([Err(too_large())]);
        let err = forward_cache_request(&owner, &target(), &key(), "k", "token", &request)
            .await
            .expect_err("refused");
        assert_eq!(owner.attempts(), 1, "{request:?}");
        assert_eq!(told(err), felix_wire::RetryClass::Fatal, "{request:?}");
    }
}

/// **Retries are bounded.** A shard being reassigned faster than a publish can
/// complete fails explicitly rather than chasing ownership around the cluster.
#[tokio::test]
async fn retries_are_bounded_rather_than_chasing_ownership() {
    let owner = ScriptedOwner::new((0..10).map(|_| Ok(refused(ErrorCode::Unavailable))));

    let err = forward(&owner).await.expect_err("should give up");
    assert!(matches!(err, ForwardError::Refused { .. }), "{err}");
    assert_eq!(owner.attempts(), MAX_ATTEMPTS as usize);
    assert!(err.to_string().contains("orders"), "{err}");
}

/// An answer that is not part of this exchange is read neither as success
/// nor as a refusal: nothing else in the protocol answers a forwarded publish,
/// so it says nothing about whether the batch was written.
#[tokio::test]
async fn an_unexpected_answer_is_indeterminate() {
    let owner = ScriptedOwner::new([Ok(InternalMessage::HelloOk(HelloOk {
        correlation_id: 0,
        node_id: "broker-b".to_string(),
        capabilities: None,
        identity: None,
        incarnation: None,
        raft_layouts: None,
        raft_control: None,
    }))]);

    let err = forward(&owner).await.expect_err("not served");
    assert!(matches!(err, ForwardError::Indeterminate { .. }), "{err}");
    assert_eq!(owner.attempts(), 1);
}

/// The retry class a client is told for a forwarded cache error.
fn told(err: ForwardError) -> felix_wire::RetryClass {
    crate::serving::quic::client_error::ClientError::from_anyhow(&err.into()).retry()
}

fn cache_writes() -> [CacheRequest; 3] {
    [
        CacheRequest::CounterAdd { delta: 1 },
        CacheRequest::PutIf {
            value: Bytes::from_static(b"v"),
            ttl_ms: 0,
            condition: felix_storage::CacheCondition::Version(3),
        },
        CacheRequest::Delete,
    ]
}

/// **A cache write the owner answered in a shape it does not answer a cache
/// op with, or did not answer, is reported as unknown and never sent
/// again.** The owner may have written it, so a client told to retry would
/// count an add twice or be refused by its own conditional write.
#[tokio::test]
async fn an_unreadable_or_lost_answer_to_a_cache_write_is_not_retryable() {
    let answers = || -> [std::result::Result<InternalMessage, PeerError>; 5] {
        [
            Ok(refused(ErrorCode::StorageFailed)),
            Ok(refused(ErrorCode::LeadershipLost)),
            Ok(accepted(0, 0)),
            Err(PeerError::Disconnected {
                node_id: "broker-b".to_string(),
            }),
            // This broker shut down after the write was sent.
            Err(PeerError::Abandoned {
                node_id: "broker-b".to_string(),
            }),
        ]
    };
    for request in cache_writes() {
        for answer in answers() {
            let shown = format!("{request:?} answered {answer:?}");
            let owner = ScriptedOwner::new([answer]);
            let err = forward_cache_request(&owner, &target(), &key(), "k", "token", &request)
                .await
                .expect_err("not served");
            assert_eq!(owner.attempts(), 1, "{shown} was sent again");
            assert_eq!(told(err), felix_wire::RetryClass::OutcomeUnknown, "{shown}");
        }
    }
}

/// **A forwarded write too large for the owner's log is answered as the same
/// write sent to the owner directly**: invalid, and not sent again.
#[tokio::test]
async fn a_forwarded_cache_write_too_large_is_answered_as_a_direct_one() {
    use crate::serving::quic::client_error::ClientError;
    use felix_wire::internal::ForwardCacheError;
    let too_large = felix_replication::engine::CommitError::TooLarge { bytes: 2, max: 1 };
    let direct = ClientError::from_anyhow(&too_large.into());
    for request in cache_writes() {
        let owner =
            ScriptedOwner::new([Ok(InternalMessage::ForwardCacheError(ForwardCacheError {
                correlation_id: 0,
                code: ErrorCode::TooLarge,
                detail: "d".to_string(),
            }))]);
        let err = forward_cache_request(&owner, &target(), &key(), "k", "token", &request)
            .await
            .expect_err("refused");
        assert_eq!(owner.attempts(), 1, "{request:?} was sent again");
        let forwarded = ClientError::from_anyhow(&err.into());
        assert_eq!(
            (forwarded.code(), forwarded.retry()),
            (direct.code(), direct.retry()),
            "{request:?}"
        );
    }
}

/// A pool error returned before the frame left this broker leaves the write
/// unapplied, so it is sent again.
#[tokio::test]
async fn a_cache_write_the_pool_never_sent_is_sent_again() {
    use felix_wire::internal::ForwardCacheOk;
    let not_sent = || -> [PeerError; 3] {
        [
            PeerError::ShuttingDown,
            PeerError::Unavailable {
                node_id: "broker-b".to_string(),
                detail: "in backoff".to_string(),
            },
            PeerError::Handshake {
                node_id: "broker-b".to_string(),
                detail: "refused".to_string(),
            },
        ]
    };
    for request in cache_writes() {
        for err in not_sent() {
            let shown = format!("{request:?} failed with {err:?}");
            let owner = ScriptedOwner::new([
                Err(err),
                Ok(InternalMessage::ForwardCacheOk(ForwardCacheOk {
                    correlation_id: 0,
                    value: None,
                    outcome: None,
                })),
            ]);
            forward_cache_request(&owner, &target(), &key(), "k", "token", &request)
                .await
                .unwrap_or_else(|err| panic!("{shown}: {err}"));
            assert_eq!(owner.attempts(), 2, "{shown}");
        }
    }
}

/// **An owner's in-doubt answer to a cache write reaches the client as
/// unknown**, and one it refused before writing as retryable, so the fix
/// for the first costs no availability.
#[tokio::test]
async fn a_cache_write_is_retryable_only_when_refused_before_it_was_written() {
    use felix_wire::internal::{ForwardCacheError, ForwardCacheOk};
    let cache_error = |code| {
        Ok(InternalMessage::ForwardCacheError(ForwardCacheError {
            correlation_id: 0,
            code,
            detail: "d".to_string(),
        }))
    };
    for request in cache_writes() {
        for code in [ErrorCode::StorageFailed, ErrorCode::LeadershipLost] {
            let owner = ScriptedOwner::new([cache_error(code)]);
            let err = forward_cache_request(&owner, &target(), &key(), "k", "token", &request)
                .await
                .expect_err("not served");
            assert_eq!(owner.attempts(), 1, "{request:?} {code:?} was sent again");
            assert_eq!(told(err), felix_wire::RetryClass::OutcomeUnknown);
        }

        let owner = ScriptedOwner::new([
            cache_error(ErrorCode::Unavailable),
            Ok(InternalMessage::ForwardCacheOk(ForwardCacheOk {
                correlation_id: 0,
                value: None,
                outcome: None,
            })),
        ]);
        forward_cache_request(&owner, &target(), &key(), "k", "token", &request)
            .await
            .expect("a refusal before the write is sent again");
        assert_eq!(owner.attempts(), 2);

        let owner = ScriptedOwner::new(
            std::iter::repeat_with(|| cache_error(ErrorCode::Unavailable))
                .take(MAX_ATTEMPTS as usize),
        );
        let err = forward_cache_request(&owner, &target(), &key(), "k", "token", &request)
            .await
            .expect_err("never served");
        assert_eq!(told(err), felix_wire::RetryClass::Retry, "{request:?}");
    }
}

/// The pause between attempts grows, and stays small: the client is waiting,
/// and the attempt budget is the real bound.
#[test]
fn the_pause_between_attempts_grows_but_stays_short() {
    assert!(retry_delay(0) < retry_delay(1));
    assert!(retry_delay(1) < retry_delay(2));
    assert!(
        retry_delay(u32::MAX) <= Duration::from_millis(100),
        "the backoff outgrew the request the client is waiting on",
    );
}

/// An owner that never answers, which is what a killed broker's peers see: the
/// connection looks open because nothing was left to tear it down.
struct SilentOwner {
    asked: Mutex<usize>,
}

impl PeerRequester for SilentOwner {
    async fn request(
        &self,
        _node_id: &str,
        _addr: SocketAddr,
        _message: InternalMessage,
    ) -> std::result::Result<InternalMessage, PeerError> {
        *self.asked.lock().expect("lock") += 1;
        std::future::pending().await
    }
}

/// A forward that outlasts its budget answers anyway.
///
/// This is what a publish through a broker whose routing view still names a
/// dead owner runs into. The peer stack's own budget — up to `MAX_ATTEMPTS`
/// requests, each able to dial first — is far longer than the ack waiter's, so
/// without a bound here the waiter gives up first and the client is told
/// "publish commit timeout": an answer that says nothing about why and that a
/// client cannot act on, in place of one that does.
#[tokio::test]
async fn a_forward_answers_within_its_budget() {
    let owner = SilentOwner {
        asked: Mutex::new(0),
    };
    let budget = Duration::from_millis(150);

    let started = std::time::Instant::now();
    let err = forward_publish(
        &owner,
        &target(),
        &key(),
        AckMode::OnCommit,
        "token",
        vec![Bytes::from_static(b"an order")],
        None,
        None,
        budget,
    )
    .await
    .expect_err("a silent owner cannot have accepted anything");
    let took = started.elapsed();

    assert!(
        took < budget * 4,
        "the forward ran for {took:?} against a {budget:?} budget, so the ack \
         waiter answers first and the client never sees this error",
    );
    // Indeterminate, not refused: the request went out, and this broker cannot
    // tell whether the owner applied it before going quiet. Calling it a
    // refusal would invite a re-send that duplicates the record.
    assert!(
        matches!(err, ForwardError::Indeterminate { .. }),
        "a batch that was sent and never answered was reported as {err}",
    );
    assert_eq!(
        *owner.asked.lock().expect("lock"),
        1,
        "the budget was spent re-sending a batch that may already have landed",
    );
}

/// A budget already spent is refused rather than sent.
///
/// The distinction matters: nothing has gone out, so this is the one
/// budget-exhausted outcome a caller may safely act on by trying elsewhere.
#[tokio::test]
async fn a_spent_budget_sends_nothing() {
    let owner = ScriptedOwner::new([Ok(accepted(1, 1))]);

    let err = forward_publish(
        &owner,
        &target(),
        &key(),
        AckMode::OnCommit,
        "token",
        vec![Bytes::from_static(b"an order")],
        None,
        None,
        Duration::ZERO,
    )
    .await
    .expect_err("a spent budget cannot accept anything");

    assert!(matches!(err, ForwardError::Refused { .. }), "{err}");
    assert_eq!(
        owner.attempts(),
        0,
        "a batch went out on a budget that was already spent",
    );
}

/// **A forward carries the publisher's credential, on the kind an owner
/// checks it on.** An owner that refuses that kind as unsupported is refused,
/// never resent the batch on a kind that carries no credential.
#[tokio::test]
async fn an_owner_that_refuses_the_credentialed_kind_is_not_sent_a_credentialless_one() {
    use felix_wire::internal::Kind;

    let owner = ScriptedOwner::new([Ok(refused(ErrorCode::UnsupportedKind)), Ok(accepted(1, 1))]);
    forward(&owner)
        .await
        .expect_err("the unsupported kind is a refusal");
    assert_eq!(owner.kinds(), vec![Kind::AuthorizedForwardPublish]);
}

/// A conditional write sent to an owner that predates the conditional kind is
/// refused, never resent as a plain put that would apply unconditionally. A
/// versioned read falls back to a plain one, and answers without a version.
#[tokio::test]
async fn an_owner_that_predates_conditions_refuses_the_write_and_serves_the_read() {
    use felix_wire::internal::{ForwardCacheOk, Kind};

    let put_if = CacheRequest::PutIf {
        value: Bytes::from_static(b"v"),
        ttl_ms: 0,
        condition: felix_storage::CacheCondition::Absent,
    };
    let owner = ScriptedOwner::new([Ok(refused(ErrorCode::UnsupportedKind))]);
    let err = forward_cache_request(&owner, &target(), &key(), "k", "token", &put_if)
        .await
        .expect_err("refused");
    assert!(err.to_string().contains("conditional"), "{err}");
    assert_eq!(owner.kinds(), vec![Kind::ConditionalForwardCacheOp]);

    let owner = ScriptedOwner::new([
        Ok(refused(ErrorCode::UnsupportedKind)),
        Ok(InternalMessage::ForwardCacheOk(ForwardCacheOk {
            correlation_id: 0,
            value: Some(Bytes::from_static(b"v")),
            outcome: None,
        })),
    ]);
    let answer = forward_cache_request(
        &owner,
        &target(),
        &key(),
        "k",
        "token",
        &CacheRequest::GetVersioned,
    )
    .await
    .expect("served as a plain read");
    assert_eq!(answer.value.as_deref(), Some(&b"v"[..]));
    assert_eq!(answer.outcome, None);
    assert_eq!(
        owner.kinds(),
        vec![
            Kind::ConditionalForwardCacheOp,
            Kind::AuthorizedForwardCacheOp
        ],
    );
}

/// A lease claim travels as its own kind, so an owner that predates lease
/// tokens refuses it rather than writing without minting; and a plain answer
/// to one is not taken as a claim without a token.
#[tokio::test]
async fn a_lease_claim_fails_closed_on_an_owner_that_predates_it() {
    use felix_wire::internal::{ForwardCacheOk, ForwardCacheOutcome, Kind};

    let put_if = CacheRequest::PutIf {
        value: Bytes::from_static(b"v"),
        ttl_ms: 0,
        condition: felix_storage::CacheCondition::Absent,
    };
    let owner = ScriptedOwner::new([Ok(refused(ErrorCode::UnsupportedKind))]);
    let err = forward_lease_put_if(&owner, &target(), &key(), "w7", "token", &put_if)
        .await
        .expect_err("refused");
    assert!(err.to_string().contains("lease"), "{err}");
    assert_eq!(owner.kinds(), vec![Kind::LeaseForwardCacheOp]);

    let owner = ScriptedOwner::new([Ok(InternalMessage::ForwardCacheOk(ForwardCacheOk {
        correlation_id: 0,
        value: None,
        outcome: Some(ForwardCacheOutcome {
            applied: true,
            version: Some(1),
        }),
    }))]);
    forward_lease_put_if(&owner, &target(), &key(), "w7", "token", &put_if)
        .await
        .expect_err("a plain answer to a lease claim is refused");
}

/// **A forward names its route's incarnation once there is one**, whatever
/// the owner's handshake recorded: every owner it reaches offered to read it.
/// A stream or cache from before incarnations travels as it always did.
#[tokio::test]
async fn a_forward_names_its_incarnation_once_there_is_one() {
    let cases = [
        (9, Some(PeerCapabilities::BASELINE), Some(9)),
        (0, Some(PeerCapabilities::BASELINE), None),
        // No handshake recorded yet: still named, nothing is looked up.
        (9, None, Some(9)),
    ];
    for (incarnation, offered, named) in cases {
        let target = ForwardTarget {
            incarnation,
            ..target()
        };
        let owner = ScriptedOwner {
            offered,
            ..ScriptedOwner::new([
                Ok(accepted(0, 0)),
                Ok(InternalMessage::ForwardCacheOk(ForwardCacheOk {
                    correlation_id: 0,
                    value: None,
                    outcome: None,
                })),
            ])
        };
        forward_publish(
            &owner,
            &target,
            &key(),
            AckMode::OnCommit,
            "token",
            vec![Bytes::from_static(b"an order")],
            None,
            None,
            Duration::from_secs(30),
        )
        .await
        .expect("accepted");
        forward_cache_op(&owner, &target, &key(), "k", "token", &CacheRequest::Get)
            .await
            .expect("answered");
        assert_eq!(
            *owner.incarnations.lock().expect("lock"),
            vec![named, named],
            "incarnation {incarnation}, owner offered {offered:?}",
        );
    }
}

/// **An owner whose capabilities cannot be learned is never sent a plain
/// forward for a client that presented a certificate chain.** It may bind
/// subjects and refuse the forward, or worse, be sent none of the chain it
/// checks. The attempt fails before anything is sent, and is retried as one.
#[tokio::test]
async fn a_failed_capability_lookup_never_sends_a_plain_forward() {
    let target = target();
    let certified = ForwardCredential {
        token: "token".into(),
        client_chain: Some(vec![Bytes::from_static(b"leaf")].into()),
    };
    let owner = ScriptedOwner {
        offered: None,
        unreachable: true,
        ..ScriptedOwner::new([Ok(accepted(0, 0))])
    };
    let err = forward_publish(
        &owner,
        &target,
        &key(),
        AckMode::OnCommit,
        certified.clone(),
        vec![Bytes::from_static(b"an order")],
        None,
        None,
        Duration::from_secs(30),
    )
    .await
    .expect_err("never learned what the owner reads");
    assert!(matches!(err, ForwardError::Refused { .. }), "{err}");
    let err = forward_cache_op(&owner, &target, &key(), "k", &certified, &CacheRequest::Get)
        .await
        .expect_err("never learned what the owner reads");
    assert!(matches!(err, ForwardError::Refused { .. }), "{err}");
    assert_eq!(owner.attempts(), 0, "a forward went out without the chain");
}

async fn forward_with_headers(
    owner: &ScriptedOwner,
) -> std::result::Result<Option<(u64, u64)>, ForwardError> {
    forward_publish(
        owner,
        &target(),
        &key(),
        AckMode::OnCommit,
        "token",
        vec![Bytes::from_static(b"an order")],
        Some(vec![Some(Bytes::from_static(b"trace"))]),
        None,
        Duration::from_secs(30),
    )
    .await
}

/// A forward with header blocks goes as its own kind, to an owner that offers
/// the capability, and is never taken back to a kind without them: an owner that refuses the headered one is
/// refused rather than sent the batch without them.
#[tokio::test]
async fn a_forward_with_headers_is_never_resent_without_it() {
    let owner = ScriptedOwner::new([Ok(accepted(10, 10))]);
    forward_with_headers(&owner).await.expect("accepted");
    assert_eq!(
        owner.kinds(),
        vec![felix_wire::internal::Kind::HeaderedForwardPublish]
    );

    let owner = ScriptedOwner::new([
        Ok(refused(ErrorCode::UnsupportedKind)),
        Ok(accepted(10, 10)),
    ]);
    let err = forward_with_headers(&owner).await.expect_err("refused");
    assert!(
        matches!(
            err,
            ForwardError::Refused {
                code: Some(ErrorCode::UnsupportedKind),
                ..
            }
        ),
        "{err:?}"
    );
    assert_eq!(
        owner.attempts(),
        1,
        "the batch was sent again without its headers"
    );
}

/// A sequenced forward with no headers travels as its own kind, and an owner
/// that refuses it is not sent the batch again without its producer and sequence, which would
/// drop the idempotence the caller relies on.
#[tokio::test]
async fn a_sequenced_forward_without_headers_is_never_resent_without_it() {
    let owner = ScriptedOwner::new([
        Ok(refused(ErrorCode::UnsupportedKind)),
        Ok(accepted(10, 10)),
    ]);
    let err = forward_publish(
        &owner,
        &target(),
        &key(),
        AckMode::OnCommit,
        "token",
        vec![Bytes::from_static(b"an order")],
        None,
        Some(felix_wire::internal::ForwardProducer {
            producer_id: 7,
            sequence: 0,
            per_record: false,
        }),
        Duration::from_secs(30),
    )
    .await
    .expect_err("refused");
    assert!(
        matches!(
            err,
            ForwardError::Refused {
                code: Some(ErrorCode::UnsupportedKind),
                ..
            }
        ),
        "{err:?}"
    );
    assert_eq!(
        owner.kinds(),
        vec![felix_wire::internal::Kind::PlainSequencedForwardPublish],
        "the batch was sent again without its sequence"
    );
}

/// A redirect to an owner that never offered `RECORD_HEADERS` ends in a typed
/// refusal the publish path reports as `feature_not_enabled`, not a generic
/// failure. The batch is not sent to that owner.
#[tokio::test]
async fn a_redirect_to_an_owner_without_the_capability_is_refused_as_unsupported() {
    let owner = ScriptedOwner::new([
        Ok(moved_to("broker-c", "10.0.0.5:7002", 5)),
        Err(PeerError::Unsupported {
            node_id: "broker-c".to_string(),
            kind: felix_wire::internal::Kind::HeaderedForwardPublish,
        }),
    ]);
    let err = forward_with_headers(&owner).await.expect_err("refused");
    assert!(
        matches!(
            err,
            ForwardError::Refused {
                code: Some(ErrorCode::UnsupportedKind),
                ..
            }
        ),
        "{err:?}"
    );
}

async fn publish_as(
    owner: &ScriptedOwner,
    credential: &ForwardCredential,
) -> std::result::Result<Option<(u64, u64)>, ForwardError> {
    forward_publish(
        owner,
        &target(),
        &key(),
        AckMode::OnCommit,
        credential,
        vec![Bytes::from_static(b"an order")],
        None,
        None,
        Duration::from_secs(30),
    )
    .await
}

/// **A client's certificate chain reaches only an owner that reads it.** It
/// travels around the request to an owner that offered `CLIENT_CERTS`, and
/// any other owner gets the request exactly as before.
#[tokio::test]
async fn the_client_chain_goes_only_to_an_owner_that_offered_to_read_it() {
    let chain: Arc<[Bytes]> = vec![Bytes::from_static(b"leaf"), Bytes::from_static(b"ca")].into();
    let certified = ForwardCredential {
        token: "token".into(),
        client_chain: Some(Arc::clone(&chain)),
    };
    use felix_wire::internal::Kind;

    let reads = ScriptedOwner::new([Ok(accepted(0, 0))]).offering(PeerCapabilities::CLIENT_CERTS);
    publish_as(&reads, &certified).await.expect("forwarded");
    assert_eq!(reads.kinds(), vec![Kind::ClientCertified]);
    assert_eq!(reads.chains(), vec![Some(chain.to_vec())]);

    let older = ScriptedOwner::new([Ok(accepted(0, 0))]);
    publish_as(&older, &certified).await.expect("forwarded");
    assert_eq!(older.kinds(), vec![Kind::AuthorizedForwardPublish]);
    assert_eq!(older.chains(), vec![None]);

    // No chain, nothing to carry.
    let bare = ScriptedOwner::new([Ok(accepted(0, 0))]).offering(PeerCapabilities::CLIENT_CERTS);
    publish_as(&bare, &"token".into()).await.expect("forwarded");
    assert_eq!(bare.kinds(), vec![Kind::AuthorizedForwardPublish]);

    // A cache op carries it the same way.
    let cache = ScriptedOwner::new([Ok(InternalMessage::ForwardCacheOk(ForwardCacheOk {
        correlation_id: 0,
        value: None,
        outcome: None,
    }))])
    .offering(PeerCapabilities::CLIENT_CERTS);
    forward_cache_op(
        &cache,
        &target(),
        &key(),
        "k",
        &certified,
        &CacheRequest::Get,
    )
    .await
    .expect("forwarded");
    assert_eq!(cache.kinds(), vec![Kind::ClientCertified]);
    assert_eq!(cache.chains(), vec![Some(chain.to_vec())]);
}

/// **A storage refusal is not sent again.** The owner wrote nothing and will
/// not until space is freed, so the client hears it at once.
#[tokio::test]
async fn a_storage_refusal_is_not_sent_again() {
    use crate::serving::quic::client_error::ClientError;
    use felix_wire::internal::ForwardCacheError;

    for (code, client, reason) in [
        (
            ErrorCode::StorageQuota,
            felix_wire::ErrorCode::LimitExceeded,
            "storage_quota",
        ),
        (
            ErrorCode::DiskLow,
            felix_wire::ErrorCode::Overloaded,
            "disk_low",
        ),
    ] {
        let owner = ScriptedOwner::new([Ok(refused(code)), Ok(accepted(3, 3))]);
        let publish = forward(&owner).await.expect_err("refused");
        assert_eq!(owner.attempts(), 1, "{code:?} was sent again");

        let owner =
            ScriptedOwner::new([Ok(InternalMessage::ForwardCacheError(ForwardCacheError {
                correlation_id: 0,
                code,
                detail: "d".to_string(),
            }))]);
        let put = CacheRequest::Put {
            value: Bytes::from_static(b"v"),
            ttl_ms: 0,
        };
        let put = forward_cache_request(&owner, &target(), &key(), "k", "token", &put)
            .await
            .expect_err("refused");
        assert_eq!(owner.attempts(), 1, "{code:?} was sent again");

        for err in [publish, put] {
            let answered = ClientError::from_anyhow(&err.into());
            assert_eq!(answered.code(), &client);
            assert_eq!(answered.retry(), felix_wire::RetryClass::RetryAfter);
            let detail = answered.detail().expect("a detail");
            assert_eq!(detail.reason.as_deref(), Some(reason));
        }
    }
}
