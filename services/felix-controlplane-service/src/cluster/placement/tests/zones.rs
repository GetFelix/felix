//! A shard's copies are spread across the zones brokers register at first
//! placement. Where that cannot be done the copies are placed anyway and the
//! shard is reported in `Plan::unspread`. An operator's move says what it
//! does to the spread.
use super::*;

fn zoned(id: &str, zone: Option<&str>) -> Node {
    let mut node = node(id, NodeLifecycle::Live, None);
    node.spec.zone = zone.map(str::to_string);
    node
}

/// Nodes named `<zone><n>`, each in the zone its name starts with.
fn in_zones(ids: &[&str]) -> Vec<Node> {
    ids.iter().map(|id| zoned(id, Some(&id[..1]))).collect()
}

fn key_of(stream: &str, shard: u32) -> ShardKey {
    ShardKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: stream.to_string(),
        shard,
        kind: ShardKind::Stream,
    }
}

fn zone_of<'a>(nodes: &'a [Node], id: &str) -> Option<&'a str> {
    nodes
        .iter()
        .find(|node| node.node_id == id)
        .and_then(|node| node.spec.zone.as_deref())
}

fn placed_sets(plan: &Plan) -> Vec<Vec<String>> {
    plan.to_place()
        .map(|(_, leader, replicas)| {
            std::iter::once(leader.to_string())
                .chain(replicas.iter().cloned())
                .collect()
        })
        .collect()
}

fn only_decision(plan: &Plan) -> &Decision {
    assert_eq!(plan.shards.len(), 1);
    &plan.shards[0].decision
}

#[test]
fn every_copy_of_a_shard_is_in_a_different_zone() {
    let nodes = in_zones(&["a1", "a2", "b1", "b2", "c1", "c2"]);
    let streams = vec![replicated_stream("orders", 24, 3)];

    let plan = plan(&streams, &[], &nodes, &[], &NothingCaughtUp);

    let sets = placed_sets(&plan);
    assert_eq!(sets.len(), 24);
    for set in sets {
        let zones: BTreeSet<_> = set.iter().map(|id| zone_of(&nodes, id)).collect();
        assert_eq!(zones.len(), 3, "{set:?} shares a zone");
    }
    assert!(plan.unspread.is_empty(), "{:?}", plan.unspread);
}

/// One broker in `b` with room for one copy: the other shards still get both
/// copies, in `a`, and are reported as the fallback they are.
#[test]
fn copies_that_cannot_be_spread_are_placed_anyway_and_reported() {
    let mut nodes = in_zones(&["a1", "a2", "b1"]);
    nodes[2].spec.capacity.max_shards = Some(1);
    let streams = vec![replicated_stream("orders", 4, 2)];

    let plan = plan(&streams, &[], &nodes, &[], &NothingCaughtUp);

    let mut crowded = Vec::new();
    for (key, leader, replicas) in plan.to_place() {
        assert_eq!(
            replicas.len(),
            1,
            "{key:?}: the second copy is still placed"
        );
        if leader != "b1" && replicas[0] != "b1" {
            crowded.push(key.clone());
        }
    }
    assert_eq!(crowded.len(), 3);
    assert_eq!(plan.unspread, crowded);
}

/// All in one zone is as spread as that cluster gets, so there is nothing
/// to report.
#[test]
fn a_single_zone_is_not_reported() {
    let nodes = in_zones(&["a1", "a2", "a3"]);
    let plan = plan(
        &[replicated_stream("orders", 6, 3)],
        &[],
        &nodes,
        &[],
        &NothingCaughtUp,
    );

    assert_eq!(plan.to_place().count(), 6);
    assert!(plan.unspread.is_empty(), "{:?}", plan.unspread);
}

/// A broker without a zone shares one with nobody, so the two in `a` are
/// never both given a copy of one shard while a zoneless broker has room.
#[test]
fn a_broker_without_a_zone_counts_as_its_own() {
    let nodes = vec![
        zoned("a1", Some("a")),
        zoned("a2", Some("a")),
        zoned("n1", None),
        zoned("n2", None),
    ];
    let plan = plan(
        &[replicated_stream("orders", 12, 3)],
        &[],
        &nodes,
        &[],
        &NothingCaughtUp,
    );

    let sets = placed_sets(&plan);
    assert_eq!(sets.len(), 12);
    for set in sets {
        assert_eq!(set.len(), 3);
        assert!(
            !(set.contains(&"a1".to_string()) && set.contains(&"a2".to_string())),
            "{set:?} has both copies in a"
        );
    }
    assert!(plan.unspread.is_empty(), "{:?}", plan.unspread);
}

/// What a cluster of brokers that predate zones gets: the same placement as
/// one where every broker is alone in its zone.
#[test]
fn no_zones_places_as_if_every_broker_had_its_own() {
    let ids = ["n1", "n2", "n3", "n4", "n5"];
    let without: Vec<Node> = ids.iter().map(|id| zoned(id, None)).collect();
    let alone: Vec<Node> = ids.iter().map(|id| zoned(id, Some(id))).collect();
    let streams = vec![replicated_stream("orders", 20, 3)];

    assert_eq!(
        plan(&streams, &[], &without, &[], &NothingCaughtUp),
        plan(&streams, &[], &alone, &[], &NothingCaughtUp),
    );
}

/// The same copies with no zones reported are left alone: nothing crowds.
#[test]
fn without_zones_nothing_is_reseated() {
    let nodes: Vec<Node> = ["a1", "a2", "b1"]
        .iter()
        .map(|id| zoned(id, None))
        .collect();

    let plan = plan(
        &[replicated_stream("orders", 1, 2)],
        &[],
        &nodes,
        &[assigned("orders", "a1", &["a2"])],
        &NothingCaughtUp,
    );

    assert_eq!(only_decision(&plan), &Decision::Kept);
}

fn operator_move(
    streams: &[Stream],
    nodes: &[Node],
    existing: &[ShardAssignment],
    to: &str,
) -> Result<OperatorStep, Refused> {
    let catalog = Catalog {
        streams,
        caches: &[],
        nodes,
        existing,
        caught_up: &NothingCaughtUp,
        policy: MovePolicy::default(),
    };
    start_move(&catalog, &key_of("orders", 0), to)
}

/// A move to a zone the shard lacks reports the zone it gains.
#[test]
fn an_operator_move_reports_the_zone_it_adds() {
    let nodes = in_zones(&["a1", "a2", "b1", "c1"]);
    let decided = operator_move(
        &[replicated_stream("orders", 1, 3)],
        &nodes,
        &[formed(assigned("orders", "a1", &["a2", "b1"]))],
        "c1",
    )
    .expect("started");

    assert_eq!(
        decided.zones,
        Some(ZoneImpact {
            before: 2,
            after: 3
        })
    );
}

/// With no zone reported there is nothing to say, and the response stays as
/// it was before zones existed.
#[test]
fn without_zones_an_operator_move_reports_none() {
    let nodes: Vec<Node> = ["a1", "a2", "b1"]
        .iter()
        .map(|id| zoned(id, None))
        .collect();
    let decided = operator_move(
        &[replicated_stream("orders", 1, 2)],
        &nodes,
        &[formed(assigned("orders", "a1", &["b1"]))],
        "a2",
    )
    .expect("started");

    assert_eq!(decided.zones, None);
}
