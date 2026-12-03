use super::*;

/// **The checksum covers each payload's length as well as its bytes.** Without
/// the length, a batch resplit in transit hashes the same as the original, and
/// a resplit batch is a different set of records — exactly the divergence the
/// checksum exists to catch.
#[test]
fn the_batch_checksum_separates_a_different_split_of_the_same_bytes() {
    let one = batch_checksum(
        &[Bytes::from_static(b"ab"), Bytes::from_static(b"c")],
        &[],
        &[],
        &[],
    );
    let other = batch_checksum(
        &[Bytes::from_static(b"a"), Bytes::from_static(b"bc")],
        &[],
        &[],
        &[],
    );

    assert_ne!(one, other);
}

#[test]
fn the_batch_checksum_is_stable_and_order_sensitive() {
    let batch = [Bytes::from_static(b"a"), Bytes::from_static(b"bb")];
    let reversed = [Bytes::from_static(b"bb"), Bytes::from_static(b"a")];

    assert_eq!(
        batch_checksum(&batch, &[], &[], &[]),
        batch_checksum(&batch, &[], &[], &[])
    );
    assert_ne!(
        batch_checksum(&batch, &[], &[], &[]),
        batch_checksum(&reversed, &[], &[], &[])
    );
    assert_eq!(
        batch_checksum(&[], &[], &[], &[]),
        batch_checksum(&[], &[], &[], &[])
    );
}

#[test]
fn marks_are_covered_by_the_checksum_and_absent_marks_change_nothing() {
    use super::super::ProducerMark;
    let batch = vec![Bytes::from_static(b"a"), Bytes::from_static(b"b")];
    let opens = ProducerMark::Opens {
        producer_id: 1,
        sequence: 2,
        len: 2,
    };
    let marked = [opens, ProducerMark::Continues];
    assert_ne!(
        batch_checksum(&batch, &marked, &[], &[]),
        batch_checksum(&batch, &[], &[], &[])
    );
    assert_ne!(
        batch_checksum(&batch, &marked, &[], &[]),
        batch_checksum(&batch, &[opens, ProducerMark::None], &[], &[])
    );
}

fn blocks(blocks: &[Option<&'static [u8]>]) -> Option<Vec<Option<Bytes>>> {
    Some(
        blocks
            .iter()
            .map(|block| block.map(Bytes::from_static))
            .collect(),
    )
}

/// A block covered by the checksum is a block a follower can tell differs
/// from the leader's. Without it, two records alike in everything else
/// would pass as the same.
#[test]
fn the_checksum_changes_when_only_a_header_differs() {
    let payloads = [Bytes::from_static(b"a"), Bytes::from_static(b"b")];
    let none = batch_checksum(&payloads, &[], &[], &[]);
    let one = batch_checksum(&payloads, &[], &[], &blocks(&[Some(b"x"), None]).unwrap());
    let other = batch_checksum(&payloads, &[], &[], &blocks(&[Some(b"y"), None]).unwrap());
    let moved = batch_checksum(&payloads, &[], &[], &blocks(&[None, Some(b"x")]).unwrap());
    assert_ne!(none, one);
    assert_ne!(one, other);
    assert_ne!(one, moved);
    // No block anywhere checksums as a batch that never had the section.
    assert_eq!(
        none,
        batch_checksum(&payloads, &[], &[], &blocks(&[None, None]).unwrap())
    );
}

/// **A refusal's reason travels after its detail, and only when set.** With
/// no reason the body is the original one, which a peer that predates
/// reasons decodes; with one, every reason comes back as sent.
#[test]
fn a_refusal_reason_round_trips_after_the_detail() {
    let refusal = |reason| {
        InternalMessage::ReplicateError(ReplicateError {
            correlation_id: 42,
            code: ErrorCode::FencedEpoch,
            expected_offset: 0,
            detail: "this broker accepted generation 4 from broker-d".to_string(),
            reason,
        })
    };
    let plain = refusal(None).encode().expect("encode");
    for reason in [
        RefusalReason::PromisedTo {
            generation: 4,
            leader: "broker-d".to_string(),
        },
        RefusalReason::Accepted {
            accepted: 6,
            sender: 4,
        },
        RefusalReason::View { have: 6, sender: 4 },
        RefusalReason::Assigned {
            assigned: 6,
            sender: 4,
        },
        RefusalReason::NotAReplica,
        RefusalReason::NotVoter,
    ] {
        let message = refusal(Some(reason));
        let frame = message.encode().expect("encode");
        assert!(frame.len() > plain.len());
        assert_eq!(InternalMessage::decode(frame).expect("decode"), message);
    }
    assert_eq!(
        InternalMessage::decode(plain).expect("decode"),
        refusal(None)
    );
}

/// **A reason this build does not know is refused**, not read as none: the
/// detail may say something else.
#[test]
fn an_unknown_refusal_reason_is_refused() {
    let frame = InternalMessage::ReplicateError(ReplicateError {
        correlation_id: 42,
        code: ErrorCode::Unauthorized,
        expected_offset: 0,
        detail: String::new(),
        reason: Some(RefusalReason::NotAReplica),
    })
    .encode()
    .expect("encode");
    let mut tampered = frame.to_vec();
    *tampered.last_mut().expect("a tag") = 99;
    assert!(InternalMessage::decode(Bytes::from(tampered)).is_err());
}
