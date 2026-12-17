### 2, 3. Throughput and p99 (raft against v0.7.3)

Each side runs its own load generator and cluster harness: the 0.8 client refuses a broker that does not advertise the 0.8 wire baseline, so it cannot drive the baseline release.

Ingest publishes straight to each shard's leader, as a real client does.

RF 1 on one broker and RF 3 on three, 1 KiB and 64 KiB, batch 64 for throughput and batch 1 for p50 and p99. rf3-1k is judged on throughput only, and rf3-1k-paced, the same load at 100,000 records/s, on its p99. A queue cell drains an RF 3 stream through one consumer group at the poll batch its name gives, judged on records acked per second and poll-to-ack p99. Cells run: rf3-1k. 1 s per trial, 6 rounds and more where a cell is undecided, baseline engine: release default. Head broker env: none. Loadgen in flight: default (4 publishers, 8 batches each). Each cell in its own job: false. Paired rule: the median of the per-round candidate/baseline ratios with its exact interval. Throughput passes when the lower end is above 0.97, p99 when the upper end is under 1.10, p50 turned over like throughput at 0.97. A cell with a void A/A check fails.

No table.
