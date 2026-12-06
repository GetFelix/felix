# Raft gate matrix, main vs v0.7.3, 2026-12-05

Issues: #2646 (the gate), #2243 (groups per broker ladder).

## Verdict

**Gate: failed against v0.7.3.** Failing cells: single-quorum-lat, single-quorum-tput, single-leader-lat, single-leader-tput (single node, informational), rf3-quorum-lat, rf3-quorum-tput, rf3-leader-tput, rf3-fanout. Also not passing: rf3-idle-tput (no v0.7.3 measurement, so no ratio) and rf3-mqtt-tail (no Raft measurement in 4 rounds). Passing: single-oncommit-lat and -tput, rf3-oncommit-lat and -tput, rf3-leader-lat, rf3-kafka, rf3-kafka-tail. rf3-failover, rf3-mqtt, rf3-mqtt-lat, rf3-resume and rf3-follower-tail have no v0.7.3 side and are not judged.

## Conditions

- Raft side: main at 95401c3f3 (`felix-broker` built with the `raft` feature). Baseline: tag v0.7.3 (d4981b52a), its own `felix-broker`, `felix-controlplane` and `felix-loadgen`, hybrid engine by construction. A current client refuses a pre-0.8 broker, so each side is driven by its own loadgen.
- Machines: 3 x GCP c2d-standard-16 (AMD EPYC 7B13, 16 vCPU, 64 GiB), us-central1-a, Ubuntu 24.04, kernel 7.0.0-1021-gcp, one 100 GB pd-ssd boot disk each (data on the same disk, ext4 `noatime`), no external IPs. Nothing else ran on them; builds finished before the first cell and the harness checks every box is quiet between cells.
- Harness: `scripts/perf/raft-parity/run.sh` driven from box 1 over the private network, `ROUNDS=4`, sides `raft baseline`, defaults otherwise (60 s throughput, 30 s latency, 1 KiB, batch 16, 6 shards, 2,000 idle groups in `rf3-idle-tput`). Four rounds balance the side order but not the generator box (the report warns). Paired: every cell runs both sides back to back on a fresh cluster, order alternating by round. Tolerance per metric is 2 standard errors of the ratio, clamped to 3% to 10%.
- The two sides use different loadgens. Head's ingest runs a `learn_owners` warm-up before the measured window and v0.7.3's does not, and the `felix-client` versions differ (0.8.0-preview.3 against 0.7.3). If anything this favors Raft. In the RF 3 throughput and latency cells the measured window had 0 forwarded sends on both sides, so no effect shows in the ratios, but the client difference is not quantified.
- Ratios are Raft's standing against v0.7.3: above 1 is better for every metric, latency and CPU included.
- Harness change made for this run (in this PR): the baseline side uses its own loadgen (build.sh, node.sh, run.sh). Cells its loadgen cannot drive are n/a for the baseline: `rf3-mqtt`, `rf3-mqtt-lat`, `rf3-mqtt-tail`, `rf3-resume`, `rf3-follower-tail`, `rf3-failover`.
- Groups ladder: `scripts/ci/gate-groups-cell.sh` (the gate-groups workflow's trial script) on one c2d-standard-16, three brokers on one machine, RF 3, one trial per size, settle cap 600 s, 60 s idle window, `FELIX_TEST_TIMEOUT_SCALE=10`. Baseline v0.7.3 with the workflow's census patch. Load script: `groups-ladder/ladder-run.sh`.

## Per-cell verdict against v0.7.3

| cell | verdict vs v0.7.3 | failing metrics |
|---|---|---|
| single-oncommit-lat | PASS | - |
| single-oncommit-tput | PASS | - |
| single-quorum-lat | FAIL | raft ack_p50, raft ack_p99 |
| single-quorum-tput | FAIL | raft msg_s |
| single-leader-lat | FAIL | raft ack_p50, raft ack_p99 |
| single-leader-tput | FAIL | raft msg_s, raft ack_p99, raft cpu_kmsg |
| rf3-oncommit-lat | PASS | - |
| rf3-oncommit-tput | PASS | - |
| rf3-quorum-lat | FAIL | raft ack_p99, raft ack_p999 |
| rf3-quorum-tput | FAIL | raft msg_s, raft ack_p99 |
| rf3-leader-lat | PASS | - |
| rf3-leader-tput | FAIL | raft msg_s, raft ack_p99 |
| rf3-idle-tput | FAIL | baseline had an unmeasured round |
| rf3-failover | not reported as a recovery time (see below). Raw JSON in `loadgen-json/`. 3 failed sends per round |
| rf3-kafka | PASS | - |
| rf3-mqtt | N/A | - |
| rf3-fanout | FAIL | raft deliv_p99 |
| rf3-kafka-tail | PASS | - |
| rf3-mqtt-lat | N/A | - |
| rf3-mqtt-tail | N/A | raft had an unmeasured round |
| rf3-resume | N/A | - |
| rf3-follower-tail | N/A | - |

## Gating metrics

| cell | gating metric | v0.7.3 mean | Raft mean | ratio (>1 Raft better) | tolerance | verdict |
|---|---|---|---|---|---|---|
| single-oncommit-lat | ack p50 (us) | 1,192 | 1,216 | 0.980 | 6.6% | PASS |
| single-oncommit-lat | ack p99 (us) | 2,014 | 2,159 | 0.933 | 10.0% | PASS |
| single-oncommit-lat | ack p999 (us) | 2,937 | 3,160 | 0.929 | 10.0% | PASS |
| single-oncommit-lat | failed sends | 0.00 | 0.00 | 1.000 | 0.0% | PASS |
| single-oncommit-lat | broker CPU per 1000 messages (ms) | 276 | 236 | 1.169 | 10.0% | PASS |
| single-oncommit-tput | throughput (msg/s) | 91,675 | 106,495 | 1.162 | 3.0% | PASS |
| single-oncommit-tput | ack p99 (us) | 9,169 | 7,969 | 1.151 | 9.3% | PASS |
| single-oncommit-tput | failed sends | 0.00 | 0.00 | 1.000 | 0.0% | PASS |
| single-oncommit-tput | broker CPU per 1000 messages (ms) | 14.81 | 14.12 | 1.049 | 10.0% | PASS |
| single-quorum-lat | ack p50 (us) | 182 | 194 | 0.937 | 4.6% | FAIL |
| single-quorum-lat | ack p99 (us) | 272 | 306 | 0.888 | 10.0% | FAIL |
| single-quorum-lat | ack p999 (us) | 568 | 608 | 0.934 | 7.6% | PASS |
| single-quorum-lat | failed sends | 0.00 | 0.00 | 1.000 | 0.0% | PASS |
| single-quorum-lat | broker CPU per 1000 messages (ms) | 152 | 147 | 1.040 | 10.0% | PASS |
| single-quorum-tput | throughput (msg/s) | 223,994 | 198,692 | 0.887 | 3.1% | FAIL |
| single-quorum-tput | ack p99 (us) | 4,820 | 5,039 | 0.956 | 6.8% | PASS |
| single-quorum-tput | failed sends | 0.00 | 0.00 | 1.000 | 0.0% | PASS |
| single-quorum-tput | broker CPU per 1000 messages (ms) | 13.07 | 14.33 | 0.912 | 10.0% | PASS |
| single-leader-lat | ack p50 (us) | 178 | 196 | 0.907 | 3.0% | FAIL |
| single-leader-lat | ack p99 (us) | 271 | 311 | 0.873 | 3.9% | FAIL |
| single-leader-lat | ack p999 (us) | 632 | 657 | 0.961 | 10.0% | PASS |
| single-leader-lat | failed sends | 0.00 | 0.00 | 1.000 | 0.0% | PASS |
| single-leader-lat | broker CPU per 1000 messages (ms) | 149 | 147 | 1.009 | 10.0% | PASS |
| single-leader-tput | throughput (msg/s) | 228,318 | 194,471 | 0.852 | 3.6% | FAIL |
| single-leader-tput | ack p99 (us) | 5,463 | 12,669 | 0.431 | 10.0% | FAIL |
| single-leader-tput | failed sends | 0.00 | 0.00 | 1.000 | 0.0% | PASS |
| single-leader-tput | broker CPU per 1000 messages (ms) | 12.77 | 14.36 | 0.889 | 10.0% | FAIL |
| rf3-oncommit-lat | ack p50 (us) | 2,703 | 1,545 | 1.749 | 4.7% | PASS |
| rf3-oncommit-lat | ack p99 (us) | 3,960 | 2,008 | 1.972 | 10.0% | PASS |
| rf3-oncommit-lat | ack p999 (us) | 5,436 | 2,729 | 1.992 | 10.0% | PASS |
| rf3-oncommit-lat | failed sends | 0.00 | 0.00 | 1.000 | 0.0% | PASS |
| rf3-oncommit-lat | broker CPU per 1000 messages (ms) | 2,191 | 1,335 | 1.641 | 10.0% | PASS |
| rf3-oncommit-tput | throughput (msg/s) | 94,762 | 106,200 | 1.121 | 3.0% | PASS |
| rf3-oncommit-tput | ack p99 (us) | 7,380 | 7,185 | 1.027 | 6.6% | PASS |
| rf3-oncommit-tput | failed sends | 0.00 | 0.00 | 1.000 | 0.0% | PASS |
| rf3-oncommit-tput | broker CPU per 1000 messages (ms) | 47.66 | 46.20 | 1.032 | 10.0% | PASS |
| rf3-quorum-lat | ack p50 (us) | 546 | 492 | 1.110 | 3.5% | PASS |
| rf3-quorum-lat | ack p99 (us) | 738 | 2,614 | 0.282 | 3.2% | FAIL |
| rf3-quorum-lat | ack p999 (us) | 2,405 | 2,942 | 0.818 | 10.0% | FAIL |
| rf3-quorum-lat | failed sends | 0.00 | 0.00 | 1.000 | 0.0% | PASS |
| rf3-quorum-lat | broker CPU per 1000 messages (ms) | 1,041 | 961 | 1.083 | 10.0% | PASS |
| rf3-quorum-tput | throughput (msg/s) | 203,779 | 160,386 | 0.787 | 3.0% | FAIL |
| rf3-quorum-tput | ack p99 (us) | 6,918 | 71,182 | 0.097 | 10.0% | FAIL |
| rf3-quorum-tput | failed sends | 0.00 | 0.00 | 1.000 | 0.0% | PASS |
| rf3-quorum-tput | broker CPU per 1000 messages (ms) | 44.87 | 47.50 | 0.945 | 10.0% | PASS |
| rf3-leader-lat | ack p50 (us) | 216 | 211 | 1.023 | 3.0% | PASS |
| rf3-leader-lat | ack p99 (us) | 346 | 341 | 1.012 | 7.8% | PASS |
| rf3-leader-lat | ack p999 (us) | 642 | 646 | 0.993 | 4.7% | PASS |
| rf3-leader-lat | failed sends | 0.00 | 0.00 | 1.000 | 0.0% | PASS |
| rf3-leader-lat | broker CPU per 1000 messages (ms) | 1,051 | 595 | 1.766 | 10.0% | PASS |
| rf3-leader-tput | throughput (msg/s) | 225,592 | 195,760 | 0.868 | 4.2% | FAIL |
| rf3-leader-tput | ack p99 (us) | 42,123 | 62,138 | 0.678 | 10.0% | FAIL |
| rf3-leader-tput | failed sends | 0.00 | 0.00 | 1.000 | 0.0% | PASS |
| rf3-leader-tput | broker CPU per 1000 messages (ms) | 38.93 | 39.17 | 0.994 | 10.0% | PASS |
| rf3-kafka | throughput (msg/s) | 42,817 | 193,437 | 4.518 | 3.0% | PASS |
| rf3-kafka | ack p99 (us) | 811,250 | 130,250 | 6.228 | 10.0% | PASS |
| rf3-kafka | failed sends | 0.00 | 0.00 | 1.000 | 0.0% | PASS |
| rf3-kafka | broker CPU per 1000 messages (ms) | 56.42 | 31.70 | 1.780 | 10.0% | PASS |
| rf3-fanout | delivered throughput (msg/s) | 306,064 | 584,346 | 1.909 | 10.0% | PASS |
| rf3-fanout | delivery p99 (us) | 371,759 | 817,190 | 0.455 | 10.0% | FAIL |
| rf3-fanout | broker CPU per 1000 messages (ms) | 18.82 | 13.55 | 1.388 | 10.0% | PASS |
| rf3-kafka-tail | consumed throughput (msg/s) | 14,991 | 14,993 | 1.000 | 3.0% | PASS |
| rf3-kafka-tail | broker CPU per 1000 messages (ms) | 58.13 | 42.11 | 1.380 | 10.0% | PASS |

## Raft-only cells (v0.7.3 cannot run them), mean of 4 rounds

| cell | result |
|---|---|
| rf3-failover | leader kill to first committed publish 0.73, 1.39, 0.06, 0.43 ms by round; kill to subscriber caught up 0.69, 1.38, 0.02, 0.37 ms; 3 failed sends per round |
| rf3-mqtt | 73,100 msg/s (70,931 to 74,208), 8 connections, window 64 |
| rf3-mqtt-lat | 0.68 to 0.75 k msg/s at one in flight (about 1.4 ms per publish) |
| rf3-resume | 27.9k msg/s replayed, 279 resumes/s, 0 errors, 0 short reads |
| rf3-follower-tail | 60.0k msg/s delivered to 4 followers, 0 gaps, all served directly |
| rf3-mqtt-tail | publisher-failed in all 4 rounds (no measurement) |

## rf3-failover: what the number is

The loadgen's `first_commit_ms` is the time from the kill instant (unix time stamped on the killed broker's box just before SIGKILL) to the first acked publish after it, from one sequential publisher, in milliseconds. It is the gap to the next ack on any shard, not the time for the killed broker's shards to elect a new leader: the stream has several shards and acks on shards the dead broker did not lead continue at once. Values of 0.06 to 1.4 ms are therefore not election times and are dropped from the table. `caught_up_ms` has the same flaw. The 3 failed sends per round are the only visible trace of the outage. The cell is single trial per round (4 trials), has no v0.7.3 side, and a proper recovery time needs a measurement that waits on the killed broker's shards.

## Cells that failed to measure

- rf3-idle-tput baseline: the v0.7.3 loadgen failed in all 4 rounds with "no publish succeeded for 30s" after the 2,000 idle groups had formed. Cause not determined: the saved broker logs show shard-promotion warnings around that time but nothing that ties them to the failure, and v0.7.3's loadgen has no retry for shards that are still opening, so the loadgen or the broker may be responsible. There is no ratio. Raft ran it: 105.7k msg/s, idle groups formed in 61 to 70 s.
- rf3-mqtt-tail on Raft: the background publisher never finished in all 4 rounds. No baseline exists for the cell either.

## Groups per broker ladder (Raft = main, one trial per size)

| members per broker | side | RSS per broker, MB (mean of 3) | idle CPU, % of one core (mean of 3) | all groups served, s | all led as placed, s | survivors' peak RSS with one broker killed, MB |
|---|---|---|---|---|---|---|
| 100 | Raft (main) | 85 | 1.6 | 3 | 8 | - |
| 250 | v0.7.3 | 56 | 10.6 | 6 | 6 | - |
| 250 | Raft (main) | 135 | 3.0 | 15 | 15 | - |
| 500 | Raft (main) | 195 | 6.1 | 15 | 31 | - |
| 1,000 | v0.7.3 | 126 | 45.3 | 30 | 30 | - |
| 1,000 | Raft (main) | 302 | 12.3 | 32 | 54 | 410 |
| 2,000 | Raft (main) | 479 | 25.9 | 69 | 104 | - |
| 4,000 | v0.7.3 | 609 | 187.3 | 127 | 127 | - |
| 4,000 | Raft (main) | 836 | 63.7 | 129 | 205 | 970 (max of survivors, 993,116 kB) |
| 5,000 | Raft (main) | 982 | 85.6 | 169 | 258 | - |

Members per broker = shards, since three brokers hold RF 3. Linear fit of Raft RSS over the ladder: about 98 MB base plus 0.18 MB per member. v0.7.3 idle CPU is higher than Raft's at every size measured. With one broker killed under load at 4,000 members the survivors' peak was 993,116 kB, about 970 MB in the table's units (the higher of the two survivors; the other peaked at 975,152 kB); at 1,000, 410 MB. One trial per size.

Not measured by the checked-in trial script: disk before any data and open file descriptors per group, per-group memory with traffic, ack latency under a load spread over every group, and leader recovery time after a broker loss at each ladder size. The 5,000 point is idle only.
