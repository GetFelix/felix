//! A member restarted onto a damaged `raft-purged` or `raft-snapshot` (#3704).
//!
//! Both files hold what nothing else can rebuild: where the log starts and
//! the state its start stands for. `docs/storage-format.md` says a file that
//! is present and does not decode fails the open, a file of another version
//! or with reserved bytes set included, even under a correct checksum. A
//! member that opened anyway would serve from a wrong purged id. The only way
//! back is an empty directory, which the member refills from its peers.

use super::*;

const FILES: [&str; 2] = ["raft-purged", "raft-snapshot"];

/// What damage leaves of `good`: a label and the bytes, per kind.
fn torn(good: &[u8]) -> Vec<(String, Vec<u8>)> {
    let mut longer = good.to_vec();
    longer.push(0);
    let mut cuts: Vec<(String, Vec<u8>)> = [0, 1, good.len() / 2, good.len() - 1]
        .into_iter()
        .map(|len| (format!("cut to {len} bytes"), good[..len].to_vec()))
        .collect();
    cuts.push(("one byte too long".into(), longer));
    cuts
}

/// A bit flipped in the checksum, and in the body the checksum covers.
fn bad_crc(file: &str, good: &[u8]) -> Vec<(String, Vec<u8>)> {
    let crc_at = crc_at(file);
    let flip = |at: usize| {
        let mut bytes = good.to_vec();
        bytes[at] ^= 0x01;
        bytes
    };
    vec![
        ("crc bit flipped".into(), flip(crc_at)),
        ("index bit flipped".into(), flip(15)),
        ("last byte flipped".into(), flip(good.len() - 1)),
    ]
}

/// The reserved bytes set, and the version raised, each with the checksum
/// recomputed so only that field is wrong.
fn unknown_fields(file: &str, good: &[u8]) -> Vec<(String, Vec<u8>)> {
    let sealed = |edit: &dyn Fn(&mut [u8])| {
        let mut bytes = good.to_vec();
        edit(&mut bytes);
        let at = crc_at(file);
        let crc = if file == "raft-purged" {
            crc32(&[&bytes[..at]])
        } else {
            crc32(&[&bytes[..at], &bytes[at + 4..]])
        };
        bytes[at..at + 4].copy_from_slice(&crc.to_be_bytes());
        bytes
    };
    vec![
        (
            "reserved bytes set".into(),
            sealed(&|bytes| bytes[6..8].copy_from_slice(&[0, 1])),
        ),
        (
            "version raised".into(),
            sealed(&|bytes| bytes[4..6].copy_from_slice(&2u16.to_be_bytes())),
        ),
    ]
}

/// Where the file keeps its crc.
fn crc_at(file: &str) -> usize {
    if file == "raft-purged" { 24 } else { 36 }
}

fn crc32(parts: &[&[u8]]) -> u32 {
    let mut crc = !0u32;
    for byte in parts.iter().flat_map(|part| part.iter()) {
        crc ^= u32::from(*byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0xEDB8_8320 & (!(crc & 1)).wrapping_add(1));
        }
    }
    !crc
}

/// A group of one stream shard whose members each purged below a trim, so
/// every shard directory holds both files.
struct Purged {
    sim: Arc<Sim>,
    /// The first offset every member still serves.
    floor: u64,
}

/// Run `scenario` on a started group, on a runtime seeded as a run is.
fn with_purged_group<F, Fut>(seed: u64, scenario: F)
where
    F: FnOnce(Purged, Rng) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let mut builder = tokio::runtime::Builder::new_current_thread();
    builder.enable_all().start_paused(true);
    let _draws = felix_replication::raft::seed_timers(seed);
    felix_common::jitter::sim::seed(seed);
    let runtime = builder.build().expect("build the simulation runtime");
    runtime.block_on(async {
        crate::clock::install();
        let config = RaftSimConfig {
            disks: Disks::Wipe,
            shards: 1,
            durable_streams: true,
            ..RaftSimConfig::default()
        };
        let mut rng = Rng::new(seed);
        let sim = Sim::start(&config, &mut rng).await.expect("start");
        let stop = CancellationToken::new();
        let control_plane = tokio::spawn(sim.clone().control_plane(stop.clone()));
        let floor = purge_every_member(&sim).await;
        scenario(
            Purged {
                sim: sim.clone(),
                floor,
            },
            rng,
        )
        .await;
        stop.cancel();
        let _ = control_plane.await;
        for member in 0..sim.members.len() {
            sim.at(member).runtime.shutdown().await;
        }
    });
}

/// Write to the shard, trim it, and purge every member below the trim.
/// Returns the trim's floor.
async fn purge_every_member(sim: &Arc<Sim>) -> u64 {
    let shard = key(0);
    for member in 0..sim.members.len() {
        let broker = &sim.at(member).broker;
        broker.allow_head_trims_when(|| true);
        broker.allow_raft_head_trims_when(|| true);
    }
    let leader = wait_for("a leader", || sim.leader(0)).await;
    for process in 0..30 {
        assert!(
            sim.append(process, leader, 0).await,
            "the leader did not acknowledge a write"
        );
    }
    let at = sim.at(leader);
    let tail = at.engine.read_bound(&shard).expect("a read bound");
    let floor = tail - 5;
    at.engine
        .trim_at(
            &at.broker,
            &at.streams[0],
            &shard,
            at.engine.open_term(&shard),
            floor,
            tail,
            Bytes::from_static(b"damage"),
            AckAt::Flushed,
            ANSWER * 5,
        )
        .await
        .expect("the trim is proposed")
        .complete()
        .await
        .map_err(|_| "the trim failed")
        .unwrap();
    for member in 0..sim.members.len() {
        let log = sim.at(member).logs[0].clone();
        wait_for("the trim to apply", || {
            (log.readable_base() == floor).then_some(())
        })
        .await;
        wait_for_async("a purge pass", || async {
            sim.at(member).runtime.purge_below_floor(&shard).await
        })
        .await;
    }
    floor
}

async fn wait_for<T>(what: &str, mut ready: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(found) = ready() {
            return found;
        }
        assert!(Instant::now() < deadline, "no {what} within 60s");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_for_async<T, Fut: std::future::Future<Output = Option<T>>>(
    what: &str,
    mut ready: impl FnMut() -> Fut,
) -> T {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(found) = ready().await {
            return found;
        }
        assert!(Instant::now() < deadline, "no {what} within 60s");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

impl Sim {
    /// Stop `member` as a disk fault does, and let go of its directory.
    async fn stop_for_repair(&self, member: usize) {
        let at = self.at(member);
        self.links.set_down(member, true);
        at.down.cancel();
        at.runtime.shutdown().await;
        for log in &at.logs {
            let _ = log.close().await;
        }
        drop(at.root.lock().take());
    }

    /// Start `member` on its directory as a restart does, without putting
    /// it back in the group.
    async fn try_start(&self, member: usize, rng: &mut Rng) -> anyhow::Result<Member> {
        let opening = Opening {
            member,
            shards: self.shards,
            rate: self.rates[member],
            wire: Arc::new(Wire::new(member, self.links.clone(), rng.fork())),
            dir: &self.dirs[member].0,
            copies: true,
            control_plane: self.control_plane.lock()[member],
            minted: &self.minted,
            opens: &self.opens,
            run: None,
            stale_groups: false,
            group_fence: false,
            durable: true,
        };
        open_member(opening).await.map(|(opened, _)| opened)
    }
}

fn path_of(sim: &Sim, member: usize, file: &str) -> (PathBuf, PathBuf) {
    (sim.dirs[member].0.clone(), shard_dir(0).join(file))
}

fn read_file(sim: &Sim, member: usize, file: &str) -> Vec<u8> {
    let (root, path) = path_of(sim, member, file);
    sim_fs::read_file(&root, &path)
        .expect("the root is registered")
        .unwrap_or_else(|| panic!("{} holds no {file} after a purge", name(member)))
}

fn write_file(sim: &Sim, member: usize, file: &str, bytes: &[u8]) {
    let (root, path) = path_of(sim, member, file);
    sim_fs::write_file(&root, &path, bytes).expect("the root is registered");
}

/// Every damage of `good` the issue names, for `file`.
fn damages(file: &str, good: &[u8]) -> Vec<(String, Vec<u8>)> {
    let mut all = torn(good);
    all.extend(bad_crc(file, good));
    all.extend(unknown_fields(file, good));
    all
}

/// A follower restarted onto a damaged file refuses to start, naming the
/// file, whatever the damage, and the file's own bytes still start it.
#[test]
fn a_member_refuses_to_start_on_a_damaged_purged_or_snapshot_file() {
    with_purged_group(11, |held, mut rng| async move {
        let sim = held.sim;
        let victim = (0..sim.members.len())
            .find(|m| Some(*m) != sim.leader(0))
            .expect("a follower");
        sim.stop_for_repair(victim).await;
        for file in FILES {
            let good = read_file(&sim, victim, file);
            // The unharmed file starts it, so a refusal below is the damage.
            let opened = sim
                .try_start(victim, &mut rng)
                .await
                .unwrap_or_else(|err| panic!("{file} as written did not start: {err:#}"));
            opened.runtime.shutdown().await;
            for log in &opened.logs {
                let _ = log.close().await;
            }
            drop(opened.root.lock().take());
            for (what, bytes) in damages(file, &good) {
                write_file(&sim, victim, file, &bytes);
                let refused = match sim.try_start(victim, &mut rng).await {
                    Ok(opened) => {
                        let base = opened.logs[0].readable_base();
                        panic!(
                            "{} started on {file} with {what} and serves from {base} \
                             (the purge was to {})",
                            name(victim),
                            held.floor
                        );
                    }
                    Err(err) => format!("{err:#}"),
                };
                assert!(
                    refused.contains(file),
                    "{file} with {what}: the refusal does not name the file: {refused}"
                );
            }
            write_file(&sim, victim, file, &good);
        }
    });
}

/// A damaged file is not read as an absent one: a member started on any
/// single flipped bit of either file refuses, so none of the bytes can be
/// lost without the open noticing.
#[test]
fn no_single_flipped_bit_of_either_file_starts_a_member() {
    with_purged_group(12, |held, mut rng| async move {
        let sim = held.sim;
        let victim = (0..sim.members.len())
            .find(|m| Some(*m) != sim.leader(0))
            .expect("a follower");
        sim.stop_for_repair(victim).await;
        for file in FILES {
            let good = read_file(&sim, victim, file);
            // The control: the bytes as written start the member, so a
            // refusal below is the flipped bit and nothing else.
            let opened = sim
                .try_start(victim, &mut rng)
                .await
                .unwrap_or_else(|err| panic!("{file} as written did not start: {err:#}"));
            opened.runtime.shutdown().await;
            for log in &opened.logs {
                let _ = log.close().await;
            }
            drop(opened.root.lock().take());
            for at in 0..good.len() {
                let mut bytes = good.clone();
                bytes[at] ^= 0x80;
                write_file(&sim, victim, file, &bytes);
                match sim.try_start(victim, &mut rng).await {
                    Ok(_) => panic!("{file} with bit 7 of byte {at} flipped started a member"),
                    Err(err) => assert!(
                        format!("{err:#}").contains(file),
                        "{file} with byte {at} flipped: the refusal does not name it: {err:#}"
                    ),
                }
            }
            write_file(&sim, victim, file, &good);
        }
    });
}

/// A member whose files are damaged comes back once its directory is
/// emptied: it refills from its peers and serves from the same floor they do.
#[test]
fn an_emptied_directory_recovers_from_peers_after_a_refused_start() {
    with_purged_group(13, |held, mut rng| async move {
        let sim = held.sim;
        let victim = (0..sim.members.len())
            .find(|m| Some(*m) != sim.leader(0))
            .expect("a follower");
        sim.stop_for_repair(victim).await;
        for file in FILES {
            let good = read_file(&sim, victim, file);
            write_file(&sim, victim, file, &good[..good.len() / 2]);
            assert!(
                sim.try_start(victim, &mut rng).await.is_err(),
                "{file} cut in half started"
            );
        }
        // What an operator does with the refusal in front of them.
        sim_fs::wipe(&sim.dirs[victim].0, &shard_dir(0)).expect("wipe the shard directory");
        let covered = vec![sim.covered(victim, 0)];
        sim.reopen(victim, Scope::Shard(0), &Replace::Wipe, &covered, &mut rng)
            .await;
        let leader = sim.leader(0).expect("a leader");
        let leader_log = sim.at(leader).logs[0].clone();
        let log = sim.at(victim).logs[0].clone();
        wait_for("the copy to catch up", || {
            (log.committed_offset() >= leader_log.committed_offset().saturating_sub(1)
                && log.committed_offset() > 0)
                .then_some(())
        })
        .await;
        assert_eq!(
            log.readable_base(),
            leader_log.readable_base(),
            "the refilled copy serves from a different floor than its peers"
        );
        assert!(
            sim.findings.lock().is_empty(),
            "findings: {:?}",
            sim.findings.lock()
        );
    });
}
