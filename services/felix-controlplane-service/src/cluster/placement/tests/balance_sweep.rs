//! Leader balance over many generated stable clusters: brokers, zones,
//! streams, replication factors and caps drawn from a seeded generator.
//! Nothing happens to any cluster while it balances, so balance must settle
//! without moving a leader back to a broker that led the shard before
//! (#3434).
use std::collections::HashMap;

use super::*;
use crate::model::ConsistencyLevel;

/// xorshift64*: deterministic, so a failing fixture is named by its seed.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    /// In `lo..=hi`.
    fn range(&mut self, lo: usize, hi: usize) -> usize {
        lo + (self.next() % (hi - lo + 1) as u64) as usize
    }
}

struct Fixture {
    ids: Vec<String>,
    nodes: Vec<Node>,
    streams: Vec<Stream>,
    existing: Vec<ShardAssignment>,
}

fn fixture(seed: u64) -> Fixture {
    let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let brokers = rng.range(3, 9);
    let zones = rng.range(1, 3);
    let ids: Vec<String> = (0..brokers).map(|i| format!("broker-{i}")).collect();
    let zone_of = |i: usize| (zones > 1).then(|| format!("z{}", i % zones));
    let mut nodes: Vec<Node> = ids
        .iter()
        .enumerate()
        .map(|(i, id)| {
            let mut n = node(id, NodeLifecycle::Live, None);
            n.spec.zone = zone_of(i);
            n
        })
        .collect();

    let mut streams = Vec::new();
    let mut existing = Vec::new();
    for s in 0..rng.range(1, 3) {
        let rf = if rng.range(0, 1) == 0 { 1 } else { 3 };
        let shards = rng.range(1, 14) as u32;
        let name = format!("s{s}");
        streams.push(Stream {
            consistency: ConsistencyLevel::Quorum,
            ..replicated_stream(&name, shards, rf)
        });
        // Lopsided: leaders drawn from the first few brokers only.
        let crowd = rng.range(1, brokers);
        for shard in 0..shards {
            let leader = rng.range(0, crowd - 1);
            let mut set = vec![leader];
            // Followers in zones the set lacks first, so the set starts spread.
            while set.len() < rf as usize {
                let mut candidates: Vec<usize> =
                    (0..brokers).filter(|i| !set.contains(i)).collect();
                candidates.sort_by_key(|i| {
                    let fresh = set.iter().all(|j| zone_of(*j) != zone_of(*i));
                    (!fresh || zone_of(*i).is_none(), rng.next())
                });
                set.push(candidates[0]);
            }
            let mut a = assigned(
                &name,
                &ids[leader],
                &set[1..]
                    .iter()
                    .map(|i| ids[*i].as_str())
                    .collect::<Vec<_>>(),
            );
            a.key.shard = shard;
            existing.push(formed(a));
        }
    }
    // Sometimes cap one broker at the roles it holds, or one more.
    if rng.range(0, 3) == 0 {
        let at = rng.range(0, brokers - 1);
        let roles = existing
            .iter()
            .filter(|a| a.nodes().any(|n| *n == ids[at]))
            .count() as u32;
        nodes[at].spec.capacity.max_shards = Some(roles + rng.range(0, 1) as u32);
    }
    Fixture {
        ids,
        nodes,
        streams,
        existing,
    }
}

/// The broker the tally counts a shard for: an RF 1 move's destination from
/// its first write, as placement counts it.
fn counted_leader(a: &ShardAssignment, streams: &[Stream]) -> String {
    let rf = streams
        .iter()
        .find(|s| s.stream == a.key.stream)
        .map_or(1, |s| s.replication_factor);
    match a.replicas.as_slice() {
        [to] if rf == 1 => to.clone(),
        _ => a.leader.clone(),
    }
}

/// Sum of squared leader counts per stream, then cluster-wide.
fn potential(existing: &[ShardAssignment], streams: &[Stream]) -> (u64, u64) {
    let mut per: HashMap<(String, String), u64> = HashMap::new();
    let mut total: HashMap<String, u64> = HashMap::new();
    for a in existing {
        let leader = counted_leader(a, streams);
        *per.entry((a.key.stream.clone(), leader.clone()))
            .or_default() += 1;
        *total.entry(leader).or_default() += 1;
    }
    let sq = |m: &mut dyn Iterator<Item = u64>| m.map(|c| c * c).sum::<u64>();
    (sq(&mut per.into_values()), sq(&mut total.into_values()))
}

/// What went wrong balancing one fixture, if anything.
fn check(seed: u64) -> Option<String> {
    let Fixture {
        ids,
        nodes,
        streams,
        mut existing,
    } = fixture(seed);
    let key_of = |a: &ShardAssignment| (a.key.stream.clone(), a.key.shard);
    let mut led: HashMap<(String, u32), Vec<String>> = existing
        .iter()
        .map(|a| (key_of(a), vec![counted_leader(a, &streams)]))
        .collect();
    let debug = std::env::var("SWEEP_SEED").ok() == Some(seed.to_string());
    if debug {
        for a in &existing {
            eprintln!(
                "{} {} {} {:?}",
                a.key.stream, a.key.shard, a.leader, a.replicas
            );
        }
        for n in &nodes {
            eprintln!(
                "{} {:?} {:?}",
                n.node_id, n.spec.zone, n.spec.capacity.max_shards
            );
        }
    }
    for pass in 0..500 {
        let plan = plan_with(
            &streams,
            &[],
            &nodes,
            &existing,
            &NothingCaughtUp,
            MovePolicy::default(),
        );
        let moves: Vec<_> = plan
            .moves()
            .map(|(k, step, next)| (k.clone(), step.clone(), next.clone()))
            .collect();
        if moves.is_empty() {
            return uneven(seed, &ids, &nodes, &streams, &existing);
        }
        for (key, step, next) in moves {
            let before = potential(&existing, &streams);
            let slot = existing.iter_mut().find(|a| a.key == key).expect("known");
            let mut next = next;
            next.generation = slot.generation + 1;
            *slot = formed(next);
            let after = potential(&existing, &streams);
            if debug {
                eprintln!(
                    "pass {pass} {} {} {step:?} {before:?}->{after:?}",
                    key.stream, key.shard
                );
            }
            let shard = (key.stream.clone(), key.shard);
            let now = counted_leader(
                existing.iter().find(|a| a.key == key).expect("known"),
                &streams,
            );
            let seen = led.get_mut(&shard).expect("known");
            if seen.last() == Some(&now) {
                continue;
            }
            if seen.contains(&now) {
                return Some(format!(
                    "seed {seed} pass {pass}: {shard:?} back on {now} after {seen:?} ({step:?}); brokers {ids:?}"
                ));
            }
            seen.push(now);
            if after >= before {
                return Some(format!(
                    "seed {seed} pass {pass}: {shard:?} {step:?} did not lower the potential {before:?} -> {after:?}"
                ));
            }
        }
    }
    Some(format!("seed {seed}: still moving after 500 passes"))
}

/// Where no capacity cap blocks a move (including zoned clusters, #3586),
/// whether some stream's leaders end outside [floor, ceil] of its share, or
/// some total more than one outside the cluster's.
fn uneven(
    seed: u64,
    ids: &[String],
    nodes: &[Node],
    streams: &[Stream],
    existing: &[ShardAssignment],
) -> Option<String> {
    let uncapped = nodes.iter().all(|n| n.spec.capacity.max_shards.is_none());
    if !uncapped {
        return None;
    }
    let unzoned = nodes.iter().all(|n| n.spec.zone.is_none());
    let brokers = ids.len() as u32;
    let count = |name: Option<&str>| -> Vec<u32> {
        ids.iter()
            .map(|id| {
                existing
                    .iter()
                    .filter(|a| name.is_none_or(|name| a.key.stream == name))
                    .filter(|a| counted_leader(a, streams) == *id)
                    .count() as u32
            })
            .collect()
    };
    for stream in streams {
        // RF 1 balance intentionally skips copying a full log when cluster
        // totals are already even; RF > 1 streams must settle evenly even
        // across zones (#3586).
        if !unzoned && stream.replication_factor <= 1 {
            continue;
        }
        let (floor, ceil) = (stream.shards / brokers, stream.shards.div_ceil(brokers));
        let counts = count(Some(&stream.stream));
        if counts.iter().any(|c| *c < floor || *c > ceil) {
            return Some(format!(
                "seed {seed}: {} ends {counts:?}, share {floor}..={ceil}",
                stream.stream
            ));
        }
    }
    let shards: u32 = streams.iter().map(|s| s.shards).sum();
    let (floor, ceil) = (shards / brokers, shards.div_ceil(brokers));
    let totals = count(None);
    if totals.iter().any(|t| t + 1 < floor || *t > ceil + 1) {
        return Some(format!(
            "seed {seed}: totals end {totals:?}, share {floor}..={ceil}"
        ));
    }
    None
}

/// The balance contract (#3434), over 256 generated stable clusters: every
/// fixture settles within 500 passes, every leader change strictly lowers
/// (sum of squared stream counts, sum of squared totals), and no shard's
/// leader goes back to a broker that led it before. Evenness is second to
/// that: where any broker can take any seat, each stream ends within its
/// share and each total within one of the cluster's.
#[test]
fn generated_stable_clusters_balance_without_moving_a_leader_back() {
    let failures: Vec<String> = (0..256).filter_map(check).collect();
    assert!(
        failures.is_empty(),
        "{} of 256 fixtures failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}
