//! Leaders spread per stream as well as per node: a stream whose shards all
//! lead on one broker runs on that broker alone, however even the cluster's
//! totals look.
use std::collections::HashMap;

use super::*;
use crate::model::ConsistencyLevel;

const NODES: [&str; 3] = ["broker-0", "broker-1", "broker-2"];

fn quorum(name: &str, shards: u32) -> Stream {
    Stream {
        consistency: ConsistencyLevel::Quorum,
        ..replicated_stream(name, shards, 3)
    }
}

fn quorum_cache(name: &str, shards: u32) -> Cache {
    Cache {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        cache: name.to_string(),
        display_name: name.to_string(),
        shards,
        replication_factor: 3,
        consistency: ConsistencyLevel::Quorum,
        incarnation: 0,
    }
}

/// `kind`/`name`'s shards led as `counts` says, in order: the first
/// `counts[0]` on `broker-0`, and so on. Every broker holds a copy.
fn led(kind: ShardKind, name: &str, counts: [u32; 3]) -> Vec<ShardAssignment> {
    led_on(&NODES, 3, kind, name, &counts)
}

/// The same over `ids`, each shard with `rf` copies: its leader and the
/// brokers after it in `ids`, wrapping round.
fn led_on(
    ids: &[&str],
    rf: usize,
    kind: ShardKind,
    name: &str,
    counts: &[u32],
) -> Vec<ShardAssignment> {
    let mut shard = 0;
    let mut out = Vec::new();
    for (at, count) in counts.iter().enumerate() {
        for _ in 0..*count {
            let mut a = assigned(name, ids[at], &[]);
            a.key.shard = shard;
            a.key.kind = kind;
            a.replicas = (1..rf)
                .map(|i| ids[(at + i) % ids.len()].to_string())
                .collect();
            out.push(formed(a));
            shard += 1;
        }
    }
    out
}

/// One shard move: the shard, and the leader it left for the one it went to.
type Moved = (ShardKey, String, String);

/// Run passes, applying every write, until one writes nothing. Each shard's
/// group is formed on the set it names. Returns the
/// leader changes made, in order.
fn converge(
    streams: &[Stream],
    caches: &[Cache],
    existing: &mut [ShardAssignment],
    passes: usize,
) -> Vec<Moved> {
    converge_on(&live(&NODES), streams, caches, existing, passes)
}

fn converge_on(
    nodes: &[Node],
    streams: &[Stream],
    caches: &[Cache],
    existing: &mut [ShardAssignment],
    passes: usize,
) -> Vec<Moved> {
    let mut moved = Vec::new();
    for _ in 0..passes {
        let plan = plan_with(
            streams,
            caches,
            nodes,
            existing,
            &NothingCaughtUp,
            MovePolicy::default(),
        );
        let mut wrote = false;
        for (key, _, next) in plan.moves() {
            let slot = existing.iter_mut().find(|a| &a.key == key).expect("known");
            if slot.leader != next.leader {
                moved.push((key.clone(), slot.leader.clone(), next.leader.clone()));
            }
            let mut next = next.clone();
            next.generation = slot.generation + 1;
            // The group applies each step before the next pass: every
            // member it names votes.
            *slot = formed(next);
            wrote = true;
        }
        if !wrote {
            return moved;
        }
    }
    panic!("still moving after {passes} passes: {moved:?}");
}

/// Leaders per broker of `name` (any kind when `kind` is `None`).
fn spread(existing: &[ShardAssignment], kind: Option<ShardKind>, name: Option<&str>) -> Vec<u32> {
    spread_on(&NODES, existing, kind, name)
}

fn spread_on(
    ids: &[&str],
    existing: &[ShardAssignment],
    kind: Option<ShardKind>,
    name: Option<&str>,
) -> Vec<u32> {
    let mut counts = vec![0; ids.len()];
    for a in existing.iter().filter(|a| {
        kind.is_none_or(|kind| a.key.kind == kind) && name.is_none_or(|name| a.key.stream == name)
    }) {
        let at = ids.iter().position(|n| *n == a.leader).expect("a broker");
        counts[at] += 1;
    }
    counts
}

fn within_one(counts: &[u32]) -> bool {
    counts.iter().max().unwrap_or(&0) - counts.iter().min().unwrap_or(&0) <= 1
}

/// Whether every count of `shards` leaders over `brokers` is within one of
/// its share: what balance promises for the cluster's totals (#3434).
fn within_share(counts: &[u32], shards: u32, brokers: u32) -> bool {
    let (floor, ceil) = (shards / brokers, shards.div_ceil(brokers));
    counts.iter().all(|c| c + 1 >= floor && *c <= ceil + 1)
}

/// No shard's leader goes back to a broker that led it before (#3434).
fn assert_no_move_undone(moved: &[Moved]) {
    let mut held: HashMap<&ShardKey, Vec<&String>> = HashMap::new();
    for (key, from, to) in moved {
        let seen = held.entry(key).or_insert_with(|| vec![from]);
        assert!(!seen.contains(&to), "{key:?} back on {to}: {moved:?}");
        seen.push(to);
    }
}

/// The campaign's case: other streams fill two brokers to their share of
/// the cluster, and a 12-shard stream sits 1/1/10. It ends 4/4/4 and the
/// totals stay within the cluster's share.
#[test]
fn a_twelve_shard_stream_on_three_brokers_ends_four_four_four() {
    let streams = vec![
        quorum("perf", 12),
        quorum("perf-durable", 12),
        quorum("perf-durable-quorum", 12),
        quorum("perf-quorum", 12),
    ];
    let caches = vec![quorum_cache("perf-quorum", 12)];
    let mut existing: Vec<ShardAssignment> = [
        led(ShardKind::Stream, "perf", [8, 4, 0]),
        led(ShardKind::Stream, "perf-durable", [5, 6, 1]),
        led(ShardKind::Stream, "perf-durable-quorum", [2, 4, 6]),
        led(ShardKind::Stream, "perf-quorum", [1, 1, 10]),
        led(ShardKind::Cache, "perf-quorum", [5, 5, 2]),
    ]
    .concat();

    let moved = converge(&streams, &caches, &mut existing, 400);

    assert_eq!(
        spread(&existing, Some(ShardKind::Stream), Some("perf-quorum")),
        vec![4, 4, 4]
    );
    for (kind, name) in [
        (ShardKind::Stream, "perf"),
        (ShardKind::Stream, "perf-durable"),
        (ShardKind::Stream, "perf-durable-quorum"),
        (ShardKind::Cache, "perf-quorum"),
    ] {
        let counts = spread(&existing, Some(kind), Some(name));
        assert!(within_one(&counts), "{kind:?} {name}: {counts:?}");
    }
    let total = spread(&existing, None, None);
    assert!(within_one(&total), "totals {total:?}");
    assert_no_move_undone(&moved);
}

/// Several streams, each lopsided a different way, balance per stream and
/// end with totals within one of their share, with no leader handed back.
#[test]
fn several_streams_balance_per_stream_and_in_total() {
    let streams = vec![
        quorum("a", 12),
        quorum("b", 7),
        quorum("c", 4),
        quorum("d", 1),
        quorum("e", 2),
    ];
    let mut existing: Vec<ShardAssignment> = [
        led(ShardKind::Stream, "a", [0, 0, 12]),
        led(ShardKind::Stream, "b", [7, 0, 0]),
        led(ShardKind::Stream, "c", [0, 4, 0]),
        led(ShardKind::Stream, "d", [0, 0, 1]),
        led(ShardKind::Stream, "e", [0, 0, 2]),
    ]
    .concat();

    let moved = converge(&streams, &[], &mut existing, 400);

    for name in ["a", "b", "c", "d", "e"] {
        let counts = spread(&existing, None, Some(name));
        assert!(within_one(&counts), "{name}: {counts:?}");
    }
    let totals = spread(&existing, None, None);
    assert!(within_share(&totals, 26, 3), "{totals:?}");
    assert_no_move_undone(&moved);
}

/// A stream created beside brokers already at their share of the cluster's
/// leaders is placed evenly from the start, so it needs no move of its own.
#[test]
fn a_new_stream_beside_full_brokers_is_placed_evenly() {
    let streams = vec![quorum("old", 12), quorum("new", 12)];
    let existing = led(ShardKind::Stream, "old", [6, 6, 0]);
    let plan = plan_with(
        &streams,
        &[],
        &live(&NODES),
        &existing,
        &NothingCaughtUp,
        MovePolicy::default(),
    );
    let placed: Vec<ShardAssignment> = plan
        .to_place()
        .map(|(key, leader, replicas)| assignment_for(key, leader, replicas.to_vec()))
        .collect();
    assert_eq!(spread(&placed, None, Some("new")), vec![4, 4, 4]);

    let mut existing = [existing, placed].concat();
    let moved = converge(&streams, &[], &mut existing, 400);
    assert!(
        moved.iter().all(|(key, _, _)| key.stream == "old"),
        "the new stream moved: {moved:?}"
    );
    assert_eq!(spread(&existing, None, Some("new")), vec![4, 4, 4]);
    assert!(within_one(&spread(&existing, None, Some("old"))));
}

fn zoned(id: &str, zone: &str) -> Node {
    let mut n = node(id, NodeLifecycle::Live, None);
    n.spec.zone = Some(zone.to_string());
    n
}

/// Six brokers in three zones, three copies a shard: balancing the stream's
/// leaders keeps every shard in three zones. Every set starts as
/// `a-0`/`b-0`/`c-0`, so `a-1` can only take the seat `a-0` holds, and only
/// from a set another broker leads; that broker would have to go past its
/// share first, and a later move could hand that leader back. So `a-0`
/// keeps two over its share and `a-1` gets none (#3434).
#[test]
fn balancing_across_zones_keeps_each_shard_spread() {
    let ids = ["a-0", "b-0", "c-0", "a-1", "b-1", "c-1"];
    let nodes: Vec<Node> = ids.iter().map(|id| zoned(id, &id[..1])).collect();
    let streams = vec![quorum("s", 12)];
    let mut existing = led_on(&ids, 3, ShardKind::Stream, "s", &[12, 0, 0, 0, 0, 0]);

    let moved = converge_on(&nodes, &streams, &[], &mut existing, 2_000);

    let counts = spread_on(&ids, &existing, None, Some("s"));
    assert_eq!(counts, vec![4, 2, 2, 0, 2, 2], "after {moved:?}");
    assert_no_move_undone(&moved);
    for a in &existing {
        let zones: BTreeSet<&str> = a.nodes().map(|n| &n[..1]).collect();
        assert_eq!(zones.len(), 3, "{a:?}");
    }
}

/// On a cluster nothing happens to, balance never hands a leader back to a
/// broker that led it: every move is a leader change and so a short outage
/// on the shard. A broker gives leaders only down to its share and takes
/// them only up to it. Settled, further passes move nothing.
#[test]
fn a_stable_cluster_never_hands_a_leader_back() {
    let four = ["broker-0", "broker-1", "broker-2", "broker-3"];
    let cases: Vec<(&[&str], Vec<Stream>, Vec<ShardAssignment>)> = vec![
        (
            &four,
            vec![quorum("s", 12)],
            led_on(&four, 3, ShardKind::Stream, "s", &[12, 0, 0, 0]),
        ),
        (
            &four,
            vec![quorum("s", 10), quorum("t", 6)],
            [
                led_on(&four, 3, ShardKind::Stream, "s", &[7, 3, 0, 0]),
                led_on(&four, 3, ShardKind::Stream, "t", &[0, 0, 6, 0]),
            ]
            .concat(),
        ),
        (
            &NODES,
            vec![quorum("s", 9), quorum("t", 9)],
            [
                led(ShardKind::Stream, "s", [9, 0, 0]),
                led(ShardKind::Stream, "t", [0, 5, 4]),
            ]
            .concat(),
        ),
    ];
    for (ids, streams, mut existing) in cases {
        let nodes = live(ids);
        let moved = converge_on(&nodes, &streams, &[], &mut existing, 2_000);

        assert_no_move_undone(&moved);
        for stream in &streams {
            let counts = spread_on(ids, &existing, None, Some(&stream.stream));
            assert!(within_one(&counts), "{}: {counts:?}", stream.stream);
        }
        for _ in 0..20 {
            let plan = plan_with(
                &streams,
                &[],
                &nodes,
                &existing,
                &NothingCaughtUp,
                MovePolicy::default(),
            );
            assert_eq!(plan.moves().count(), 0, "moved once settled: {plan:?}");
        }
    }
}

/// Fewer copies than brokers: each move copies the log to a broker that held
/// none, and the stream still ends even.
#[test]
fn three_copies_on_five_brokers_balance() {
    let ids = ["broker-0", "broker-1", "broker-2", "broker-3", "broker-4"];
    let streams = vec![quorum("s", 10), quorum("t", 7)];
    let mut existing = [
        led_on(&ids, 3, ShardKind::Stream, "s", &[10, 0, 0, 0, 0]),
        led_on(&ids, 3, ShardKind::Stream, "t", &[0, 3, 4, 0, 0]),
    ]
    .concat();

    let moved = converge_on(&live(&ids), &streams, &[], &mut existing, 2_000);

    assert_eq!(spread_on(&ids, &existing, None, Some("s")), vec![2; 5]);
    assert!(within_one(&spread_on(&ids, &existing, None, Some("t"))));
    assert!(within_one(&spread_on(&ids, &existing, None, None)));
    assert!(existing.iter().all(|a| a.replicas.len() == 2));
    assert_no_move_undone(&moved);
}

/// A broker joining a balanced cluster takes its share of every stream, and
/// no shard moves twice.
#[test]
fn a_joining_broker_takes_its_share_without_thrash() {
    let ids = ["broker-0", "broker-1", "broker-2", "broker-3"];
    let streams = vec![quorum("s", 12), quorum("t", 6), quorum("u", 3)];
    let mut existing = [
        led_on(&ids[..3], 3, ShardKind::Stream, "s", &[4, 4, 4]),
        led_on(&ids[..3], 3, ShardKind::Stream, "t", &[2, 2, 2]),
        led_on(&ids[..3], 3, ShardKind::Stream, "u", &[1, 1, 1]),
    ]
    .concat();

    let moved = converge_on(&live(&ids), &streams, &[], &mut existing, 2_000);

    assert_eq!(spread_on(&ids, &existing, None, Some("s")), vec![3; 4]);
    for name in ["t", "u"] {
        assert!(
            within_one(&spread_on(&ids, &existing, None, Some(name))),
            "{name}"
        );
    }
    // Totals end within one of their share (#3434).
    let totals = spread_on(&ids, &existing, None, None);
    assert!(within_share(&totals, 21, 4), "{totals:?}");
    assert_no_move_undone(&moved);
    let mut seen = BTreeSet::new();
    for (key, _, _) in &moved {
        assert!(
            seen.insert((key.stream.clone(), key.shard)),
            "{key:?} moved twice: {moved:?}"
        );
    }
    assert!(moved.iter().all(|(_, _, to)| to == "broker-3"), "{moved:?}");
}

/// A draining broker is no broker's peer for balance: it is emptied, the
/// stream spreads over the rest, and nothing is moved onto it.
#[test]
fn a_draining_broker_is_left_out_of_the_balance() {
    let ids = ["broker-0", "broker-1", "broker-2", "broker-3"];
    let mut nodes = live(&ids);
    nodes[3].status.lifecycle = NodeLifecycle::Draining;
    let streams = vec![quorum("s", 12)];
    let mut existing = led_on(&ids, 3, ShardKind::Stream, "s", &[0, 0, 6, 6]);

    let moved = converge_on(&nodes, &streams, &[], &mut existing, 2_000);

    assert_eq!(
        spread_on(&ids, &existing, None, Some("s")),
        vec![4, 4, 4, 0]
    );
    assert!(moved.iter().all(|(_, _, to)| to != "broker-3"), "{moved:?}");
    assert_no_move_undone(&moved);
}

/// A broker capped by `max_shards` is never pushed past its cap to even a
/// stream out, and the rest settle without trading shards. The cap leaves
/// the stream's share of 4 out of reach: `broker-1` stops at its ceiling,
/// and `broker-0` keeps the rest rather than push another broker past its
/// share, which a later move could undo (#3434).
#[test]
fn a_capped_broker_is_not_filled_past_its_cap() {
    let ids = ["broker-0", "broker-1", "broker-2"];
    let mut nodes = live(&ids);
    nodes[2].spec.capacity.max_shards = Some(2);
    let streams = vec![stream("s", 12)];
    let mut existing = led_on(&ids, 1, ShardKind::Stream, "s", &[10, 0, 2]);

    let moved = converge_on(&nodes, &streams, &[], &mut existing, 2_000);

    assert_eq!(spread_on(&ids, &existing, None, Some("s")), vec![6, 4, 2]);
    assert_no_move_undone(&moved);
}

/// One single-shard stream or cache per name, led where `at` says (an index
/// into `ids`), each with `rf` copies.
fn single_shards(
    ids: &[&str],
    rf: usize,
    kind: ShardKind,
    names_at: &[(&str, usize)],
) -> Vec<ShardAssignment> {
    names_at
        .iter()
        .flat_map(|(name, at)| {
            let mut counts = vec![0; ids.len()];
            counts[*at] = 1;
            led_on(ids, rf, kind, name, &counts)
        })
        .collect()
}

/// Caches sort before the `wl.*` streams, so a balance that took the first
/// over-share shard in key order would move a cache and fence its writes.
fn assert_no_cache_moved(moved: &[Moved]) {
    assert!(
        moved.iter().all(|(key, _, _)| key.kind != ShardKind::Cache),
        "a cache moved: {moved:?}"
    );
}

/// Streams deleted from one broker leave the totals two apart, 3/3/1 on a
/// share of 2 to 3. That is within one of the share, so balance moves
/// nothing: a leader one off costs less than the election a move is
/// (#3434), and no cache moves.
#[test]
fn a_delete_leaves_totals_within_one_of_their_share_in_place() {
    let caches: Vec<Cache> = ["drains", "epochs", "leases"]
        .iter()
        .map(|name| quorum_cache(name, 1))
        .collect();
    let names = ["wl.w0", "wl.w1", "wl.w2", "wl.w3"];
    let streams: Vec<Stream> = names.iter().map(|name| quorum(name, 1)).collect();
    // wl.w4 and wl.w5, led on broker-2, were deleted: totals 3/3/1.
    let mut existing = [
        single_shards(
            &NODES,
            3,
            ShardKind::Cache,
            &[("drains", 0), ("epochs", 1), ("leases", 2)],
        ),
        single_shards(
            &NODES,
            3,
            ShardKind::Stream,
            &[("wl.w0", 0), ("wl.w1", 0), ("wl.w2", 1), ("wl.w3", 1)],
        ),
    ]
    .concat();

    let moved = converge(&streams, &caches, &mut existing, 100);

    assert!(moved.is_empty(), "{moved:?}");
    assert_eq!(spread(&existing, None, None), vec![3, 3, 1]);
}

/// A drain on five brokers fills its destinations only up to the cluster's
/// share, which can leave the totals two apart. Evening them out moves
/// streams, and the caches stay where they are.
#[test]
fn a_drain_on_five_brokers_leaves_the_caches_in_place() {
    let ids = ["broker-0", "broker-1", "broker-2", "broker-3", "broker-4"];
    let mut nodes = live(&ids);
    nodes[4].status.lifecycle = NodeLifecycle::Draining;
    let single = |name: &str| Cache {
        replication_factor: 1,
        ..quorum_cache(name, 1)
    };
    let caches: Vec<Cache> = ["drains", "epochs", "leases"]
        .iter()
        .map(|name| single(name))
        .collect();
    let mut placed = vec![];
    let mut at = |broker: usize, count: usize| {
        for _ in 0..count {
            let name = format!("wl.w{}", placed.len());
            placed.push((name, broker));
        }
    };
    at(1, 2);
    at(2, 2);
    at(3, 4);
    at(4, 6);
    let streams: Vec<Stream> = placed
        .iter()
        .map(|(name, _)| replicated_stream(name, 1, 1))
        .collect();
    let names_at: Vec<(&str, usize)> = placed.iter().map(|(n, b)| (n.as_str(), *b)).collect();
    let mut existing = [
        single_shards(
            &ids,
            1,
            ShardKind::Cache,
            &[("drains", 0), ("epochs", 1), ("leases", 2)],
        ),
        single_shards(&ids, 1, ShardKind::Stream, &names_at),
    ]
    .concat();

    let moved = converge_on(&nodes, &streams, &caches, &mut existing, 2_000);

    let totals = spread_on(&ids, &existing, None, None);
    assert_eq!(totals[4], 0, "{moved:?}");
    assert!(within_one(&totals[..4]), "{totals:?} {moved:?}");
    assert_no_cache_moved(&moved);
}

/// Totals 3/1/1 on a share of 1 to 2 are within one of it, so no shard
/// moves for them, a cache least of all: every client of a cache waits
/// while it moves (#3434).
#[test]
fn totals_within_one_of_their_share_move_no_cache() {
    let caches: Vec<Cache> = ["drains", "epochs"]
        .iter()
        .map(|name| quorum_cache(name, 1))
        .collect();
    let streams = vec![quorum("s", 3)];
    // `s` is already 1/1/1, so its shard on broker-0 has nowhere to go
    // without widening the stream. Totals 3/1/1.
    let mut existing = [
        single_shards(&NODES, 3, ShardKind::Cache, &[("drains", 0), ("epochs", 0)]),
        led(ShardKind::Stream, "s", [1, 1, 1]),
    ]
    .concat();

    let moved = converge(&streams, &caches, &mut existing, 100);

    assert!(moved.is_empty(), "{moved:?}");
}

/// Streams created a batch per pass, as an orchestrator creating a stream per
/// job does, take their leaders without moving anyone else's. Choosing among
/// brokers under the ceiling of the cluster's share let a batch end the totals
/// two apart, and the balancer then moved the first shard in key order off the
/// broker leading most. That was the same few caches each time, and moving
/// one holds its writes for the fence.
#[test]
fn creating_streams_in_batches_moves_no_existing_leader() {
    let caches: Vec<Cache> = ["drains", "epochs", "leases"]
        .iter()
        .map(|name| quorum_cache(name, 1))
        .collect();
    let mut streams: Vec<Stream> = Vec::new();
    let mut existing: Vec<ShardAssignment> = plan_with(
        &streams,
        &caches,
        &live(&NODES),
        &[],
        &NothingCaughtUp,
        MovePolicy::default(),
    )
    .to_place()
    .map(|(key, leader, replicas)| assignment_for(key, leader, replicas.to_vec()))
    .collect();
    let mut moved = Vec::new();
    for batch in 0..20 {
        for job in 0..16 {
            let id = batch * 16 + job;
            streams.push(quorum(&format!("job.{id}.out"), 1));
            streams.push(quorum(&format!("job.{id}.snap"), 1));
        }
        let plan = plan_with(
            &streams,
            &caches,
            &live(&NODES),
            &existing,
            &NothingCaughtUp,
            MovePolicy::default(),
        );
        moved.extend(
            plan.moves()
                .map(|(key, step, _)| format!("{}: {step:?}", key.stream)),
        );
        let placed: Vec<ShardAssignment> = plan
            .to_place()
            .map(|(key, leader, replicas)| assignment_for(key, leader, replicas.to_vec()))
            .collect();
        assert_eq!(placed.len(), 32, "batch {batch} placed {placed:?}");
        existing.extend(placed);
        assert!(within_one(&spread(&existing, None, None)), "batch {batch}");
    }
    assert!(moved.is_empty(), "moved {moved:?}");
}
