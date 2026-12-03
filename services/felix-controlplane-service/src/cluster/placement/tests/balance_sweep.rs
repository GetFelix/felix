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
    // Relays not yet passed on, as (stream, the broker relayed to): a
    // leader change that left both potentials level. The broker must then
    // hand a leader of that stream on, lowering them.
    let mut relayed: Vec<(String, String)> = Vec::new();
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
            if let Some((stream, to)) = relayed.first() {
                return Some(format!(
                    "seed {seed}: a leader of {stream} relayed to {to}, which never passed one on"
                ));
            }
            return None;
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
            let from = seen.last().expect("one at least").clone();
            seen.push(now.clone());
            let from_relayed = relayed
                .iter()
                .position(|(stream, to)| *stream == key.stream && *to == from);
            if after.0 < before.0 || (after.0 == before.0 && after.1 < before.1) {
                if let Some(at) = from_relayed {
                    relayed.remove(at);
                }
            } else if after.0 == before.0 && from_relayed.is_none() {
                relayed.push((key.stream.clone(), now));
            } else {
                return Some(format!(
                    "seed {seed} pass {pass}: {shard:?} {step:?} raised the potential {before:?} -> {after:?}"
                ));
            }
        }
    }
    Some(format!("seed {seed}: still moving after 500 passes"))
}

/// 256 generated stable clusters each settle within 500 passes, no shard's
/// leader goes back to a broker that led it before, and every leader change
/// lowers the per-stream sum of squared leader counts (or the totals'
/// with the streams' level), except a relay, whose shard moves on and lowers
/// it next.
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
