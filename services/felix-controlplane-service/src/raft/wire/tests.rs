use super::*;

fn head() -> SnapshotHead {
    SnapshotHead {
        vote: Vote {
            term: 3,
            voted_for: 2,
            committed: true,
        },
        meta: SnapshotMeta {
            last_log_id: Some(LogId { term: 3, index: 41 }),
            last_membership: StoredMembership {
                log_id: Some(LogId { term: 1, index: 0 }),
                membership: Membership {
                    configs: vec![[1, 2, 3].into()],
                    nodes: Default::default(),
                },
            },
        },
    }
}

#[test]
fn a_snapshot_head_round_trips() {
    let bytes = head().encode();
    assert_eq!(SnapshotHead::decode(&bytes), Some(head()));
    assert!(SnapshotHead::decode(&bytes[..bytes.len() - 1]).is_none());
    // The chunk request an older release sends.
    assert!(
        SnapshotHead::decode(br#"{"vote":{},"meta":{},"offset":0,"data":[],"done":true}"#)
            .is_none()
    );
}

/// A log id is its term and its index, with no node id to lose.
#[test]
fn ids_keep_their_term_and_index() {
    let id = LogId { term: 9, index: 4 };
    assert_eq!(LogId::from(&types::LogId::from(id)), id);
    let vote = Vote {
        term: 9,
        voted_for: 3,
        committed: false,
    };
    assert_eq!(Vote::from(&types::Vote::from(vote)), vote);
    assert_eq!(
        serde_json::to_value(id).expect("json"),
        serde_json::json!({"term": 9, "index": 4})
    );
}

/// The bytes members exchange and the membership and snapshot meta the store
/// keeps. A member of the same release line reads them from a peer, and its
/// own store across a restart, so a renamed field or variant must fail here
/// rather than in a mixed group.
#[test]
fn the_peer_and_stored_forms_are_pinned() {
    let vote = Vote {
        term: 5,
        voted_for: 2,
        committed: true,
    };
    let id = |term, index| Some(LogId { term, index });
    let membership = Membership {
        configs: vec![[1, 2].into()],
        nodes: [(
            1,
            Node {
                addr: "10.0.0.1:7000".into(),
                ..Node::default()
            },
        )]
        .into(),
    };
    let entries = vec![
        Entry {
            log_id: LogId { term: 5, index: 7 },
            payload: Payload::Blank,
        },
        Entry {
            log_id: LogId { term: 5, index: 8 },
            payload: Payload::Normal(vec![1, 2]),
        },
        Entry {
            log_id: LogId { term: 5, index: 9 },
            payload: Payload::Membership(membership.clone()),
        },
    ];
    let cases: Vec<(serde_json::Value, &str)> = vec![
        (
            serde_json::to_value(VoteRequest {
                vote,
                last_log_id: id(4, 6),
                leadership_transfer_from: None,
            })
            .expect("json"),
            r#"{"last_log_id":{"index":6,"term":4},"vote":{"committed":true,"term":5,"voted_for":2}}"#,
        ),
        (
            serde_json::to_value(VoteResponse {
                vote,
                vote_granted: false,
                last_log_id: None,
            })
            .expect("json"),
            r#"{"last_log_id":null,"vote":{"committed":true,"term":5,"voted_for":2},"vote_granted":false}"#,
        ),
        (
            serde_json::to_value(AppendEntriesRequest {
                vote,
                prev_log_id: id(4, 6),
                entries,
                leader_commit: id(4, 6),
            })
            .expect("json"),
            r#"{"entries":[{"log_id":{"index":7,"term":5},"payload":"Blank"},{"log_id":{"index":8,"term":5},"payload":{"Normal":[1,2]}},{"log_id":{"index":9,"term":5},"payload":{"Membership":{"configs":[[1,2]],"nodes":{"1":{"addr":"10.0.0.1:7000"}}}}}],"leader_commit":{"index":6,"term":4},"prev_log_id":{"index":6,"term":4},"vote":{"committed":true,"term":5,"voted_for":2}}"#,
        ),
        (
            serde_json::to_value(Reply::<AppendEntriesResponse>::Ok(
                AppendEntriesResponse::PartialSuccess(id(5, 8)),
            ))
            .expect("json"),
            r#"{"Ok":{"PartialSuccess":{"index":8,"term":5}}}"#,
        ),
        (
            serde_json::to_value(Reply::<AppendEntriesResponse>::Ok(
                AppendEntriesResponse::HigherVote(vote),
            ))
            .expect("json"),
            r#"{"Ok":{"HigherVote":{"committed":true,"term":5,"voted_for":2}}}"#,
        ),
        (
            serde_json::to_value(Reply::<InstallSnapshotResponse>::Err(serde_json::json!(
                "stopped"
            )))
            .expect("json"),
            r#"{"Err":"stopped"}"#,
        ),
        (
            serde_json::to_value(SnapshotMeta {
                last_log_id: id(5, 9),
                last_membership: StoredMembership {
                    log_id: id(5, 9),
                    membership,
                },
            })
            .expect("json"),
            r#"{"last_log_id":{"index":9,"term":5},"last_membership":{"log_id":{"index":9,"term":5},"membership":{"configs":[[1,2]],"nodes":{"1":{"addr":"10.0.0.1:7000"}}}}}"#,
        ),
    ];
    for (value, pinned) in cases {
        let pinned: serde_json::Value = serde_json::from_str(pinned).expect("pinned json");
        assert_eq!(value, pinned);
    }
}

/// A node without an incarnation is the bytes it was before incarnations,
/// and those bytes read back as unrecorded. A recorded one round-trips.
#[test]
fn a_node_without_an_incarnation_keeps_its_old_form() {
    let old = Node {
        addr: "10.0.0.1:7000".into(),
        ..Node::default()
    };
    let bytes = serde_json::to_string(&old).expect("encode");
    assert_eq!(bytes, r#"{"addr":"10.0.0.1:7000"}"#);
    assert_eq!(serde_json::from_str::<Node>(&bytes).expect("decode"), old);

    let recorded = Node {
        addr: "10.0.0.1:7000".into(),
        incarnation: Some("b".repeat(32)),
        retired: vec!["a".repeat(32)],
        claims: 2,
    };
    let bytes = serde_json::to_vec(&recorded).expect("encode");
    assert_eq!(
        serde_json::from_slice::<Node>(&bytes).expect("decode"),
        recorded
    );
}

/// A VoteRequest without leadership_transfer_from emits the exact old bytes,
/// old peers' frames decode with the field absent, and a transfer VoteRequest
/// and TransferLeader RPC frames round-trip cleanly.
#[test]
fn a_vote_request_without_leadership_transfer_keeps_its_old_form() {
    let vote = Vote {
        term: 6,
        voted_for: 2,
        committed: false,
    };
    let leader = Vote {
        term: 5,
        voted_for: 1,
        committed: true,
    };
    let plain = VoteRequest {
        vote,
        last_log_id: Some(LogId { term: 5, index: 8 }),
        leadership_transfer_from: None,
    };
    let plain_json = serde_json::to_string(&plain).expect("encode plain");
    assert!(!plain_json.contains("leadership_transfer_from"));
    assert_eq!(
        serde_json::from_str::<VoteRequest>(&plain_json).expect("decode plain"),
        plain
    );

    let transfer = VoteRequest {
        leadership_transfer_from: Some(leader),
        ..plain
    };
    let transfer_json = serde_json::to_string(&transfer).expect("encode transfer");
    assert_eq!(
        serde_json::from_str::<VoteRequest>(&transfer_json).expect("decode transfer"),
        transfer
    );

    let req = TransferLeaderRequest {
        from_leader: leader,
        to_node_id: 2,
        last_log_id: Some(LogId { term: 5, index: 8 }),
    };
    assert_eq!(
        serde_json::from_str::<TransferLeaderRequest>(&serde_json::to_string(&req).expect("req"))
            .expect("decode req"),
        req
    );
    for resp in [
        TransferLeaderResponse::Ok,
        TransferLeaderResponse::VoteChanged {
            expected: leader,
            actual: vote,
        },
        TransferLeaderResponse::LogNotFlushed {
            expected: Some(LogId { term: 5, index: 8 }),
            actual: None,
        },
    ] {
        let encoded = serde_json::to_string(&resp).expect("resp");
        assert_eq!(
            serde_json::from_str::<TransferLeaderResponse>(&encoded).expect("decode resp"),
            resp
        );
    }
}
