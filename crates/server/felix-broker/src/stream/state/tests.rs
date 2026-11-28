//! Who a subscriber id refers to, and for how long.
//!
//! Both unregister paths work from an id captured earlier and neither holds a
//! lock across the gap: the publish fanout reaps senders it found closed after
//! releasing the log lock, and a subscription guard unregisters when it drops.
//! So the question these ask is whether an id can come to mean a different
//! subscriber than the one the caller meant — because if it can, the victim is
//! a subscriber that did nothing wrong and cannot tell it was unsubscribed.
use super::*;
use crate::stream::{ENTRY_OVERHEAD, SubQueuePolicy};

fn stream() -> StreamState {
    StreamState::new(
        1,
        16,
        SubQueuePolicy::DropNew,
        Default::default(),
        &Default::default(),
        None,
        crate::broker::ConsistencyLevel::Leader,
    )
}

fn registered_ids(state: &StreamState) -> Vec<u64> {
    state
        .subscriber_snapshot()
        .iter()
        .map(|entry| entry.id)
        .collect()
}

#[test]
fn a_departed_subscribers_id_is_not_handed_to_the_next_one() {
    let state = stream();

    let (first, _first_rx) = state.register_subscriber();
    state.remove_subscriber(first);
    let (second, _second_rx) = state.register_subscriber();

    assert_ne!(
        second, first,
        "the new subscriber inherited the departed one's id, so any reap still \
         holding that id would remove the wrong subscriber"
    );
}

#[test]
fn reaping_a_departed_subscriber_does_not_remove_its_successor() {
    // The interleaving in full: a publish captures a snapshot containing A,
    // A goes away, B registers, and only then does the publish reap what it
    // found closed. B is live and did nothing wrong.
    let state = stream();

    let (a, a_rx) = state.register_subscriber();
    let snapshot = state.subscriber_snapshot();
    assert_eq!(registered_ids(&state), vec![a]);

    // A departs: its receiver closes the channel, its guard unregisters.
    drop(a_rx);
    state.remove_subscriber(a);

    let (b, _b_rx) = state.register_subscriber();

    // The publish finishes and reaps the sender it found closed — A's, taken
    // from the snapshot it captured before any of this happened.
    let closed: Vec<u64> = snapshot
        .iter()
        .filter(|entry| entry.sender.is_closed())
        .map(|entry| entry.id)
        .collect();
    assert_eq!(closed, vec![a], "the snapshot should have found A closed");
    state.remove_subscribers(&closed);

    assert_eq!(
        registered_ids(&state),
        vec![b],
        "reaping the departed subscriber unregistered the live one; it still \
         holds a subscription that will never deliver again, and nothing tells \
         it so"
    );
}

#[test]
fn a_guard_dropping_late_does_not_unregister_its_successor() {
    // The same hazard from the other direction. A subscription's receiver is
    // dropped before its guard — they are separate fields, and `into_parts`
    // hands them out separately — so a reap can free the registration in
    // between, and the guard's own unregister then arrives after someone else
    // has registered.
    let state = stream();

    let (a, a_rx) = state.register_subscriber();
    drop(a_rx);
    // The publish path reaps A on the next fanout, before A's guard runs.
    state.remove_subscribers(&[a]);

    let (b, _b_rx) = state.register_subscriber();

    // Now A's guard finally drops.
    state.remove_subscriber(a);

    assert_eq!(
        registered_ids(&state),
        vec![b],
        "a late guard drop unregistered a subscriber that registered after it"
    );
}

#[test]
fn the_fanout_snapshot_keeps_a_stable_order() {
    // Not a correctness guarantee — delivery order across subscribers never
    // was one — but an order that reshuffles between publishes turns a fanout
    // timing difference into a hunt through whatever changed last.
    let state = stream();
    let mut keep = Vec::new();
    for _ in 0..8 {
        let (id, rx) = state.register_subscriber();
        keep.push((id, rx));
    }

    let ids = registered_ids(&state);
    let mut sorted = ids.clone();
    sorted.sort_unstable();
    assert_eq!(ids, sorted);

    // And it survives a removal from the middle.
    let victim = keep.remove(3).0;
    state.remove_subscriber(victim);
    let ids = registered_ids(&state);
    let mut sorted = ids.clone();
    sorted.sort_unstable();
    assert_eq!(ids, sorted);
    assert!(!ids.contains(&victim));
}

#[test]
fn append_batch_keeps_monotonic_sequences_and_trims_once() {
    let stream = StreamState::new(
        1,
        8,
        SubQueuePolicy::DropNew,
        Default::default(),
        &Default::default(),
        None,
        Default::default(),
    );
    let first = vec![
        Bytes::from_static(b"a"),
        Bytes::from_static(b"b"),
        Bytes::from_static(b"c"),
        Bytes::from_static(b"d"),
        Bytes::from_static(b"e"),
    ];
    stream.append_batch(&first, 3);
    let second = vec![Bytes::from_static(b"f"), Bytes::from_static(b"g")];
    stream.append_batch(&second, 3);

    let state = stream.log_state.lock();
    let seqs = state.log.iter().map(|entry| entry.seq).collect::<Vec<_>>();
    let payloads = state
        .log
        .iter()
        .map(|entry| entry.payload.clone())
        .collect::<Vec<_>>();

    assert_eq!(state.next_seq, 7);
    assert_eq!(seqs, vec![4, 5, 6]);
    assert_eq!(
        payloads,
        vec![
            Bytes::from_static(b"e"),
            Bytes::from_static(b"f"),
            Bytes::from_static(b"g")
        ]
    );
}

/// Ending subscribers closes every channel, including the clones the fanout
/// snapshot holds, after what was already queued.
#[tokio::test]
async fn ending_subscribers_drains_then_closes_each_one() {
    let state = stream();
    let (_first, mut first_rx) = state.register_subscriber();
    let (_second, mut second_rx) = state.register_subscriber();
    let (snapshot, _) = state
        .append_batch_at(
            &[Bytes::from_static(b"queued")],
            None,
            None,
            None,
            16,
            None,
            None,
            None,
            None,
        )
        .expect("no turn to supersede");
    for entry in snapshot.iter() {
        let envelope = crate::stream::delivery::DeliveryEnvelope::with_base_offset(
            &[Bytes::from_static(b"queued")],
            None,
        );
        entry
            .sender
            .try_send(crate::stream::delivery::QueuedDelivery::new(
                envelope,
                std::sync::Arc::clone(&state.queued_items),
                Default::default(),
            ))
            .expect("room in the queue");
    }
    drop(snapshot);

    assert_eq!(state.end_subscribers(None), 2);

    for rx in [&mut first_rx, &mut second_rx] {
        assert!(rx.recv().await.is_some(), "queued delivery was dropped");
        assert!(rx.recv().await.is_none(), "the subscription should end");
    }
    assert_eq!(state.subscriber_count(), 0);
    assert!(registered_ids(&state).is_empty());
}

/// A deleted stream tells its subscribers so, and a subscriber that registers
/// on the same state afterwards, having resolved it before the delete, ends
/// at once with the same reason instead of waiting on a stream nobody writes.
#[tokio::test]
async fn a_deleted_stream_ends_late_subscribers_too() {
    let state = stream();
    let (_id, mut early) = state.register_subscriber();

    assert_eq!(
        state.end_subscribers(Some(crate::handoff::Ending::Deleted)),
        1
    );
    assert!(early.recv().await.is_none());
    assert!(early.deleted());
    assert_eq!(early.moved(), None);

    let (_id, mut late) = state.register_subscriber();
    let ended = tokio::time::timeout(std::time::Duration::from_secs(5), late.recv())
        .await
        .expect("a late subscriber was kept");
    assert!(ended.is_none());
    assert!(late.deleted());
    assert_eq!(state.subscriber_count(), 0);
}

/// A move is not sticky: a subscriber registering after it, when the shard
/// comes back, is not told the old move.
#[tokio::test]
async fn a_move_does_not_end_later_subscribers() {
    let state = stream();
    let (_id, mut moved) = state.register_subscriber();
    let to = crate::ShardHandoff {
        node_id: Some("b".to_string()),
        addr: None,
        generation: 2,
    };
    state.end_subscribers(Some(crate::handoff::Ending::Moved(to.clone())));
    assert!(moved.recv().await.is_none());
    assert_eq!(moved.moved().map(|m| &m.to), Some(&to));
    assert!(!moved.deleted());

    let (_id, later) = state.register_subscriber();
    assert_eq!(later.moved(), None);
    assert!(!later.deleted());
    assert_eq!(state.subscriber_count(), 1);
}

#[test]
fn a_batch_the_ring_cannot_hold_still_moves_the_tail() {
    let stream = StreamState::new(
        1,
        8,
        SubQueuePolicy::DropNew,
        Default::default(),
        &crate::stream::RingBytes::new(0, ENTRY_OVERHEAD + 1),
        None,
        Default::default(),
    );
    stream.append_batch(&[Bytes::from_static(b"ab")], 16);
    stream.append_batch(&[Bytes::from_static(b"cdefgh")], 16);
    // Nothing in the ring, and nothing below the tail it could serve.
    assert_eq!(stream.tail_seq(), 2);
    assert_eq!(stream.oldest_seq(), 2);
    assert!(stream.register_with_backlog(1).is_err());
    stream.append_batch(&[Bytes::from_static(b"i")], 16);
    assert_eq!(stream.oldest_seq(), 2);
    assert_eq!(stream.tail_seq(), 3);
}

fn ring_stream(per_ring: usize, broker: usize) -> StreamState {
    StreamState::new(
        1,
        8,
        SubQueuePolicy::DropNew,
        Default::default(),
        &crate::stream::RingBytes::new(per_ring, broker),
        None,
        Default::default(),
    )
}

fn append_with_block(stream: &StreamState, payload: &'static [u8], block: Option<Bytes>) {
    stream.append_batch_at(
        &[Bytes::from_static(payload)],
        None,
        None,
        None,
        16,
        None,
        None,
        None,
        Some(&[block]),
    );
}

/// A headers block is held in the ring with its payload, so it counts toward
/// the budget a batch is admitted under.
#[test]
fn a_batch_whose_blocks_exceed_the_budget_is_not_kept() {
    let stream = ring_stream(0, 20 + ENTRY_OVERHEAD);
    append_with_block(&stream, b"ab", Some(Bytes::from(vec![1u8; 30])));
    assert_eq!(stream.tail_seq(), 1);
    assert_eq!(stream.oldest_seq(), 1, "the block did not fit");

    append_with_block(&stream, b"cd", Some(Bytes::from(vec![1u8; 10])));
    assert_eq!(stream.oldest_seq(), 1);
    assert_eq!(stream.tail_seq(), 2);
}

#[test]
fn blocks_count_toward_the_per_ring_bound() {
    let stream = ring_stream(40 + 2 * ENTRY_OVERHEAD, 0);
    for _ in 0..4 {
        append_with_block(&stream, b"ab", Some(Bytes::from(vec![1u8; 18])));
    }
    // 20 bytes a record under a 40 byte bound: two stay.
    assert_eq!(stream.tail_seq(), 4);
    assert_eq!(stream.oldest_seq(), 2);
}

#[test]
fn recovered_blocks_count_toward_the_budget() {
    let stream = ring_stream(0, 20 + ENTRY_OVERHEAD);
    let record = |offset| felix_storage::log::LogRecord {
        generation: None,
        offset,
        timestamp_micros: 0,
        checksum: 0,
        payload: Bytes::from_static(b"ab"),
        mark: Default::default(),
        publisher: None,
        headers: Some(Box::new(Bytes::from(vec![1u8; 18]))),
    };
    stream.hydrate(vec![record(0), record(1), record(2)], 3, 16);
    // 20 bytes a record under a 20 byte budget: only the newest stays.
    assert_eq!(stream.oldest_seq(), 2);
    assert_eq!(stream.tail_seq(), 3);
}

/// A trim released behind a gap on a broker that no longer leads applies its
/// floor but leaves the sequence below the gap, so the committed records in
/// it still reach readers from the pass over the log.
#[test]
fn a_released_trim_behind_a_gap_on_a_deposed_broker_keeps_the_sequence() {
    let stream = stream().on_engine_log();
    stream.append_batch(&[Bytes::from_static(b"a"), Bytes::from_static(b"b")], 16);
    assert!(stream.apply_trim(5, 1, None));
    {
        let state = stream.log_state.lock();
        assert_eq!(state.next_seq, 2);
        let seqs = state.log.iter().map(|entry| entry.seq).collect::<Vec<_>>();
        assert_eq!(seqs, vec![1]);
    }

    stream.leads_engine_log.store(true, Ordering::Release);
    assert!(stream.apply_trim(5, 1, None));
    assert_eq!(stream.log_state.lock().next_seq, 6);
}

/// **A conditional publish of three records blanked by the engine releases
/// all three offsets.** The stream's sequence moves past every one, and the
/// next publish reports the three as skipped, not as a drop.
#[test]
fn a_blanked_batch_of_three_releases_three_offsets() {
    let stream = stream();
    let blank = crate::stream::committed::HeldBatch::blank(4, 3);
    assert_eq!(blank.end(), 7);
    stream.log_state.lock().next_seq = 4;
    stream.pass_blank(blank.first_offset, blank.blanks);
    let state = stream.log_state.lock();
    assert_eq!(state.next_seq, 7);
    assert_eq!(state.generation_start_run, Some((7, 3)));
}

fn append_at(stream: &StreamState, first: u64, payloads: &[&'static [u8]]) {
    let payloads: Vec<Bytes> = payloads.iter().map(|p| Bytes::from_static(p)).collect();
    stream.append_batch_at(
        &payloads,
        Some(first),
        None,
        None,
        16,
        None,
        None,
        None,
        None,
    );
}

/// The binary search finds what the scan it replaced found, below, inside,
/// across the holes of and past the ring, and on an empty one.
#[test]
fn register_clamped_matches_a_scan_of_the_ring() {
    let empty = stream();
    let clamped = empty.register_clamped(3, None);
    assert!(clamped.backlog.is_empty());
    assert_eq!((clamped.ring_start, clamped.backlog_start), (3, 3));
    let clamped = empty.register_clamped(0, None);
    assert_eq!((clamped.ring_start, clamped.backlog_start), (0, 0));

    let stream = stream();
    append_at(&stream, 2, &[b"c", b"d"]);
    append_at(&stream, 6, &[b"g"]);
    append_at(&stream, 7, &[b"h", b"i"]);
    let ring: Vec<(u64, Bytes)> = {
        let state = stream.log_state.lock();
        state
            .log
            .iter()
            .map(|entry| (entry.seq, entry.payload.clone()))
            .collect()
    };
    assert_eq!(
        ring.iter().map(|(seq, _)| *seq).collect::<Vec<_>>(),
        [2, 3, 6, 7, 8]
    );
    for from in 0..12 {
        let start = from.max(2);
        let expected: Vec<_> = ring
            .iter()
            .filter(|(seq, _)| *seq >= start)
            .cloned()
            .collect();
        let expected_start = expected.first().map_or(9u64.max(start), |(seq, _)| *seq);
        let clamped = stream.register_clamped(from, None);
        let got: Vec<_> = clamped
            .backlog
            .into_iter()
            .map(|record| (record.offset, record.payload))
            .collect();
        assert_eq!(got, expected, "from {from}");
        assert_eq!(clamped.backlog_start, expected_start, "from {from}");
        assert_eq!(clamped.ring_start, start, "from {from}");
        stream.remove_subscriber(clamped.subscriber_id);
    }
}

/// A resume copies only the newest 1 MiB of the ring under the lock, on an
/// in-memory stream too. The copy runs to the tail, and `ring_start` says
/// where the part left for the caller to page begins.
#[test]
fn a_resume_copies_only_the_newest_part_of_the_ring() {
    let stream = stream();
    let payload = Bytes::from(vec![0u8; 4096]);
    for n in 0..1024u64 {
        stream.append_batch_at(
            std::slice::from_ref(&payload),
            Some(n),
            None,
            None,
            usize::MAX,
            None,
            None,
            None,
            None,
        );
    }
    let clamped = stream.register_clamped(0, None);
    let offsets: Vec<u64> = clamped.backlog.iter().map(|record| record.offset).collect();
    let first = clamped.backlog_start;
    assert!(first > 0 && offsets.len() < 1024);
    assert_eq!(offsets, (first..1024).collect::<Vec<_>>());
    assert!(offsets.len() * (4096 + ENTRY_OVERHEAD) <= BACKLOG_MAX_BYTES);
    assert_eq!(clamped.ring_start, 0);
    // The rest pages from the ring, contiguous up to the copy.
    let page = stream.ring_page(0, first, 64 * 1024).expect("in the ring");
    assert_eq!(page.first().map(|record| record.offset), Some(0));
    assert!(
        page.windows(2)
            .all(|pair| pair[1].offset == pair[0].offset + 1)
    );
}
