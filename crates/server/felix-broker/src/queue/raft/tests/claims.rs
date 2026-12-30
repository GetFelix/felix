//! A consumer's claims on one leader: the in-flight cap, a poll's own
//! visibility, delayed and stale nacks, a seek voiding claims, what describe
//! counts, and what each claim says about its record.

use super::*;

/// Poll `G` at `now` for up to ten records, claimed for `visibility`, or the
/// reader's own when `None`.
async fn claim_at(fx: &Fixture, now: Instant, visibility: Option<Duration>) -> Vec<Claimed> {
    fx.groups
        .poll_below(
            &key(G),
            &fx.log,
            || Ok(u64::MAX),
            10,
            now,
            None,
            visibility,
            DEFAULT_CLAIMS,
            later(),
        )
        .await
        .expect("poll")
}

async fn claim_at_most(fx: &Fixture, max: usize) -> Vec<Claimed> {
    fx.groups
        .poll_below(
            &key(G),
            &fx.log,
            || Ok(u64::MAX),
            max,
            Instant::now(),
            None,
            None,
            DEFAULT_CLAIMS,
            later(),
        )
        .await
        .expect("poll")
}

fn offsets(claimed: &[Claimed]) -> Vec<u64> {
    claimed.iter().map(|c| c.offset).collect()
}

fn secs(base: Instant, secs: u64) -> Instant {
    base + Duration::from_secs(secs)
}

/// A group at its in-flight cap answers empty until an ack frees room.
#[tokio::test]
async fn a_group_at_its_in_flight_cap_gets_nothing_more() {
    let fx = Fixture {
        groups: RaftGroups::new(Fake::default(), VIS, 5).with_max_in_flight(2),
        ..fixture(5)
    };
    publish(&fx.log, 4).await;
    let now = Instant::now();

    assert_eq!(offsets(&claim_at(&fx, now, None).await), [0, 1]);
    assert!(
        claim_at(&fx, now, None).await.is_empty(),
        "handed out past the cap"
    );
    fx.groups.ack(&key(G), 0, later()).await.expect("ack");
    assert_eq!(offsets(&claim_at(&fx, now, None).await), [2]);
}

/// A poll's own visibility holds its claims past the reader's.
#[tokio::test]
async fn a_poll_can_ask_for_its_own_visibility() {
    let fx = fixture(5);
    publish(&fx.log, 1).await;
    let base = Instant::now();

    let claimed = claim_at(&fx, base, Some(Duration::from_secs(300))).await;
    assert_eq!(offsets(&claimed), [0]);
    assert!(claim_at(&fx, secs(base, 31), None).await.is_empty());
    assert_eq!(offsets(&claim_at(&fx, secs(base, 301), None).await), [0]);
}

/// A record handed back with a delay is owed only once the delay is over.
#[tokio::test]
async fn a_delayed_nack_is_redelivered_after_the_delay() {
    let fx = fixture(5);
    publish(&fx.log, 1).await;
    let base = Instant::now();
    claim_at(&fx, base, None).await;

    fx.groups
        .nack_after(
            &key(G),
            0,
            None,
            Duration::from_secs(10),
            secs(base, 1),
            later(),
        )
        .await
        .expect("nack");

    assert!(claim_at(&fx, secs(base, 5), None).await.is_empty());
    let again = claim_at(&fx, secs(base, 12), None).await;
    assert_eq!(offsets(&again), [0]);
    assert_eq!(again[0].attempts, 2);
}

/// **A late nack cannot take a redelivery from whoever now holds it.** The
/// first delivery's claim lapsed and the record went out again; that first
/// consumer's nack names its own delivery and is refused, so the second
/// claim stands.
#[tokio::test]
async fn a_nack_naming_a_lapsed_delivery_is_refused() {
    let fx = fixture(5);
    publish(&fx.log, 1).await;
    let base = Instant::now();
    let first = claim_at(&fx, base, None).await;
    let second = claim_at(&fx, secs(base, 31), None).await;
    assert_eq!(offsets(&second), [0]);
    assert_eq!((first[0].attempts, second[0].attempts), (1, 2));

    let now = secs(base, 32);
    for delay in [Duration::from_secs(600), Duration::ZERO] {
        let err = fx
            .groups
            .nack_after(&key(G), 0, Some(first[0].attempts), delay, now, later())
            .await
            .expect_err("a stale nack was taken");
        assert!(matches!(err, BrokerError::GroupClaimLapsed { offset: 0 }));
    }

    // The second delivery still holds its claim, and can extend and nack it.
    assert!(claim_at(&fx, secs(base, 33), None).await.is_empty());
    fx.groups
        .extend(&key(G), 0, second[0].attempts, VIS, now, later())
        .await
        .expect("the current claim was disturbed");
    fx.groups
        .nack_after(
            &key(G),
            0,
            Some(second[0].attempts),
            Duration::ZERO,
            now,
            later(),
        )
        .await
        .expect("nack the current delivery");
    let third = claim_at(&fx, secs(base, 34), None).await;
    assert_eq!(offsets(&third), [0]);
    assert_eq!(third[0].attempts, 3);
}

/// **A late ack cannot settle a redelivery held by another consumer (#2207).**
/// Holder A's claim lapses and Holder B claims the record at attempt 2.
/// Holder A's ack naming attempt 1 is refused with `GroupClaimLapsed` and
/// proposes nothing, leaving Holder B's claim intact until Holder B acks
/// attempt 2.
#[tokio::test]
async fn an_ack_naming_a_lapsed_delivery_is_refused() {
    let fx = fixture(5);
    publish(&fx.log, 1).await;
    let base = Instant::now();
    let first = claim_at(&fx, base, None).await;
    let second = claim_at(&fx, secs(base, 31), None).await;
    assert_eq!(offsets(&second), [0]);
    assert_eq!((first[0].attempts, second[0].attempts), (1, 2));

    let now = secs(base, 32);
    let proposals_before = fx.fake().state.lock().proposals.len();
    let err = fx
        .groups
        .ack_claim(&key(G), 0, Some(first[0].attempts), now, later())
        .await
        .expect_err("a stale ack was taken");
    assert!(matches!(err, BrokerError::GroupClaimLapsed { offset: 0 }));
    assert_eq!(
        fx.fake().state.lock().proposals.len(),
        proposals_before,
        "a stale ack must not propose anything"
    );

    // Holder B's claim still stands: nobody else gets the record, B can extend
    // it, and B's ack naming attempt 2 settles the record and advances cursor.
    assert!(claim_at(&fx, secs(base, 33), None).await.is_empty());
    fx.groups
        .extend(&key(G), 0, second[0].attempts, VIS, now, later())
        .await
        .expect("the second claim was disturbed");
    fx.groups
        .ack_claim(&key(G), 0, Some(second[0].attempts), now, later())
        .await
        .expect("ack the current delivery");
    assert_eq!(
        fx.groups
            .describe(&key(G), later())
            .await
            .expect("desc")
            .committed,
        Some(1)
    );
}

/// **An ack after visibility lapses (even before redelivery) is refused.**
/// The record stays owed for the next poll as attempt 2.
#[tokio::test]
async fn an_ack_naming_an_expired_unclaimed_delivery_is_refused() {
    let fx = fixture(5);
    publish(&fx.log, 1).await;
    let base = Instant::now();
    let first = claim_at(&fx, base, None).await;
    assert_eq!(first[0].attempts, 1);

    let err = fx
        .groups
        .ack_claim(&key(G), 0, Some(1), secs(base, 31), later())
        .await
        .expect_err("an expired claim was acked");
    assert!(matches!(err, BrokerError::GroupClaimLapsed { offset: 0 }));

    let second = claim_at(&fx, secs(base, 32), None).await;
    assert_eq!(offsets(&second), [0]);
    assert_eq!(second[0].attempts, 2);
}

/// **A stale ack racing a current ack in the same batch refuses only the stale one.**
#[tokio::test]
async fn a_stale_ack_and_current_ack_racing_in_one_batch_only_settle_the_current_delivery() {
    let fx = fixture(5);
    publish(&fx.log, 1).await;
    let base = Instant::now();
    let _first = claim_at(&fx, base, None).await;
    let second = claim_at(&fx, secs(base, 31), None).await;
    assert_eq!(second[0].attempts, 2);

    let now = secs(base, 32);
    let k = key(G);
    let (stale, current) = tokio::join!(
        fx.groups.ack_claim(&k, 0, Some(1), now, later()),
        fx.groups.ack_claim(&k, 0, Some(2), now, later()),
    );
    assert!(
        matches!(stale, Err(BrokerError::GroupClaimLapsed { offset: 0 })),
        "stale ack should fail: {stale:?}"
    );
    current.expect("current ack should succeed");
    assert_eq!(
        fx.groups
            .describe(&key(G), later())
            .await
            .expect("desc")
            .committed,
        Some(1)
    );
}

/// **A seek voids standing claims.** Extending or dead-lettering one
/// afterwards would hold or drop a record the group now owes.
#[tokio::test]
async fn a_claim_from_before_a_seek_cannot_be_extended_or_dead_lettered() {
    let fx = fixture(5);
    publish(&fx.log, 2).await;
    let base = Instant::now();
    assert_eq!(claim_at(&fx, base, None).await.len(), 2);

    fx.groups
        .seek(&key(G), 0, false, DEFAULT_CLAIMS, later(), || Ok(()))
        .await
        .expect("seek");

    let now = secs(base, 1);
    assert!(
        fx.groups
            .extend(&key(G), 0, 1, VIS, now, later())
            .await
            .is_err()
    );
    assert!(fx.groups.dead_letter(&key(G), 1, later()).await.is_err());
    assert!(fx.dead(G).is_empty());
    assert_eq!(offsets(&claim_at(&fx, secs(base, 2), None).await), [0, 1]);
}

/// Describe counts what is finished, handed out, owed and given up on.
#[tokio::test]
async fn describe_reports_the_cursor_and_what_is_outstanding() {
    let fx = fixture(5);
    let describe = async || {
        fx.groups
            .describe(&key(G), later())
            .await
            .expect("describe")
    };
    assert_eq!(
        describe().await,
        GroupSnapshot {
            committed: None,
            in_flight: 0,
            owed: 0,
            dead_letters: 0,
            claims: ClaimsSetting::Leader,
        }
    );
    publish(&fx.log, 4).await;
    assert_eq!(claim_at(&fx, Instant::now(), None).await.len(), 4);
    fx.groups.ack(&key(G), 0, later()).await.expect("ack");
    fx.groups.nack(&key(G), 1, later()).await.expect("nack");
    fx.groups
        .dead_letter(&key(G), 2, later())
        .await
        .expect("dead letter");

    assert_eq!(
        describe().await,
        GroupSnapshot {
            committed: Some(1),
            in_flight: 1,
            owed: 1,
            dead_letters: 1,
            claims: ClaimsSetting::Leader,
        }
    );
}

/// A record larger than a page of the log is still delivered, alone if it
/// must be.
#[tokio::test]
async fn a_record_larger_than_a_page_is_delivered() {
    let fx = fixture(5);
    let big = Bytes::from(vec![b'x'; 2 * PAGE_BYTES]);
    fx.log
        .append(&[Bytes::from_static(b"small"), big.clone()])
        .await
        .expect("append");

    let claimed = claim_at(&fx, Instant::now(), None).await;
    assert_eq!(offsets(&claimed), [0, 1]);
    assert_eq!(claimed[1].payload, big);
}

/// **A record says how many offsets below it were settled without
/// delivery.** Generation-start records are not a client's, so the record
/// after a run of them reports the run, and a consumer can tell the hole
/// will not fill.
#[tokio::test]
async fn a_record_after_generation_starts_reports_them_as_skipped() {
    let fx = fixture(5);
    publish(&fx.log, 1).await;
    for generation in [2, 3] {
        fx.log
            .append_generation_start_for_tests(generation)
            .await
            .expect("start");
    }
    publish(&fx.log, 1).await;

    let claimed = claim_at(&fx, Instant::now(), None).await;
    let skipped: Vec<(u64, u64)> = claimed
        .iter()
        .map(|c| (c.offset, c.skipped_before))
        .collect();
    assert_eq!(skipped, [(0, 0), (3, 2)]);
}

/// A record's publisher is stored with it, so a group hands it out with the
/// record, as a subscriber's replay does.
#[tokio::test]
async fn a_group_hands_out_each_records_publisher() {
    let fx = fixture(5);
    publish(&fx.log, 1).await;
    let alice = Bytes::from_static(b"alice");
    let pending = fx
        .log
        .begin_append_marked_at(
            1,
            &[Bytes::from_static(b"from alice")],
            &[],
            &[Some(alice.clone())],
            &[],
            None,
            felix_storage::log::WrittenBy::Leader,
        )
        .await
        .expect("append")
        .expect("at the tail");
    fx.log.commit(&pending).await.expect("commit");

    let claimed = claim_at(&fx, Instant::now(), None).await;
    assert_eq!(offsets(&claimed), [0, 1]);
    assert_eq!(claimed[0].publisher, None);
    assert_eq!(claimed[1].publisher, Some(alice));
}

/// **A cursor below a head trim's floor moves to it on the next poll**, and
/// a trim record past the cursor is passed over rather than stalling the
/// group.
#[tokio::test]
async fn a_group_below_a_trim_resumes_at_its_floor() {
    let fx = fixture(5);
    publish(&fx.log, 6).await;
    assert_eq!(offsets(&claim_at_most(&fx, 2).await), [0, 1]);

    let order = Arc::new(felix_storage::CommitSequencer::new(6));
    let (pending, _turn) = fx
        .log
        .begin_trim_if(6, 4, Bytes::from_static(b"h"), 0, &order)
        .await
        .expect("trim")
        .expect("at the tail");
    fx.log.commit(&pending).await.expect("commit");
    publish(&fx.log, 2).await;

    let claimed = claim_at(&fx, Instant::now(), None).await;
    assert_eq!(offsets(&claimed), [4, 5, 7, 8]);
    assert_eq!(claimed[2].skipped_before, 1, "the trim record is a skip");
    for claimed in &claimed {
        fx.groups
            .ack(&key(G), claimed.offset, later())
            .await
            .expect("ack");
    }
    assert_eq!(fx.cursor(G), Some(9));
}

/// An extension holds a claim past the visibility it was handed out with.
#[tokio::test]
async fn an_extended_claim_outlasts_the_visibility_timeout() {
    let fx = fixture(5);
    publish(&fx.log, 1).await;
    let base = Instant::now();
    let claimed = claim_at(&fx, base, None).await;

    fx.groups
        .extend(
            &key(G),
            0,
            claimed[0].attempts,
            Duration::from_secs(120),
            secs(base, 25),
            later(),
        )
        .await
        .expect("extend");

    assert!(claim_at(&fx, secs(base, 31), None).await.is_empty());
    assert_eq!(offsets(&claim_at(&fx, secs(base, 146), None).await), [0]);
}

/// A consumer's dead letter is listed, the group drains past it, and a
/// redrive hands it out again with its count started over.
#[tokio::test]
async fn a_consumer_dead_letter_is_listed_finished_and_redrivable() {
    let fx = fixture(5);
    publish(&fx.log, 2).await;
    let base = Instant::now();
    assert_eq!(claim_at(&fx, base, None).await.len(), 2);

    assert!(
        fx.groups
            .dead_letter(&key(G), 0, later())
            .await
            .expect("dead letter")
    );
    fx.groups.ack(&key(G), 1, later()).await.expect("ack");

    let listed = fx.groups.dead_letters(&key(G), later()).await;
    assert_eq!(listed.expect("list"), [0]);
    assert_eq!(fx.cursor(G), Some(2));
    assert!(claim_at(&fx, secs(base, 31), None).await.is_empty());

    assert!(
        fx.groups
            .redrive(&key(G), 0, later())
            .await
            .expect("redrive")
    );
    let again = claim_at(&fx, secs(base, 32), None).await;
    assert_eq!(offsets(&again), [0]);
    assert_eq!(again[0].attempts, 1, "a redrive starts the count again");
}

/// A seek back hands out again what the group had finished.
#[tokio::test]
async fn a_seek_backwards_replays_what_the_group_finished() {
    let fx = fixture(5);
    publish(&fx.log, 3).await;
    let base = Instant::now();
    for claimed in claim_at(&fx, base, None).await {
        fx.groups
            .ack(&key(G), claimed.offset, later())
            .await
            .expect("ack");
    }
    assert_eq!(fx.cursor(G), Some(3));

    let seek = fx
        .groups
        .seek(&key(G), 1, false, DEFAULT_CLAIMS, later(), || Ok(()))
        .await
        .expect("seek");
    assert_eq!(
        seek,
        Seek {
            offset: 1,
            moved: true
        }
    );
    assert_eq!(fx.cursor(G), Some(1));
    assert_eq!(offsets(&claim_at(&fx, secs(base, 1), None).await), [1, 2]);
}

/// **A late ack from before a seek does not count.** The claim was void the
/// moment the group moved, and taking the ack would mark a record the group
/// now owes as finished.
#[tokio::test]
async fn an_ack_for_a_claim_from_before_a_seek_is_refused() {
    let fx = fixture(5);
    publish(&fx.log, 3).await;
    let base = Instant::now();
    assert_eq!(claim_at(&fx, base, None).await.len(), 3);

    fx.groups
        .seek(&key(G), 0, false, DEFAULT_CLAIMS, later(), || Ok(()))
        .await
        .expect("seek");
    let acked = fx.groups.ack(&key(G), 1, later()).await;
    assert!(acked.is_err(), "a stale ack was taken: {acked:?}");
    assert_eq!(fx.cursor(G), Some(0));
    assert_eq!(
        offsets(&claim_at(&fx, secs(base, 1), None).await),
        [0, 1, 2]
    );
}
