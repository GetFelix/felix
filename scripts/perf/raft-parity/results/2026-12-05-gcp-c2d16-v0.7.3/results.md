# Raft vs hybrid parity matrix

Verdict: **N/A (needs hybrid and raft; only baseline, raft in this run)**

```
runid 20261205T182716Z
rev 95401c3f3d91ce344b2ea0b63d0498f8dd8ef713
sha256 aeb5b16bd6dc56e10625d7d656b3ed734dbfa16bb83f8c49743558f30238c03e  felix-loadgen
baseline_ref v0.7.3
baseline_rev v0.7.3 d4981b52a3136a3b4682596721803ede4bb20f87
baseline_sha256 8d861798f0a6d761b157e6e727416e08d33391d2a7ebd4d3eb82dd7e43204c21  felix-loadgen
baseline_na rf3-mqtt rf3-mqtt-lat rf3-mqtt-tail rf3-resume rf3-follower-tail rf3-failover
box1 10.128.0.18 c2d-standard-16 host=felix-parity-1 cpus=16 mem_kb=65836472 kernel=7.0.0-1021-gcp cpu="AMD EPYC 7B13" disk="/dev/root 96G"
box2 10.128.0.20 c2d-standard-16 host=felix-parity-2 cpus=16 mem_kb=65836472 kernel=7.0.0-1021-gcp cpu="AMD EPYC 7B13" disk="/dev/root 96G"
box3 10.128.0.19 c2d-standard-16 host=felix-parity-3 cpus=16 mem_kb=65836464 kernel=7.0.0-1021-gcp cpu="AMD EPYC 7B13" disk="/dev/root 96G"
control plane on parity-1
config SIDES="raft baseline" ROUNDS=4 CELLS="single-oncommit-lat single-oncommit-tput single-quorum-lat single-quorum-tput single-leader-lat single-leader-tput rf3-oncommit-lat rf3-oncommit-tput rf3-quorum-lat rf3-quorum-tput rf3-leader-lat rf3-leader-tput rf3-failover rf3-kafka rf3-mqtt rf3-mqtt-lat rf3-fanout rf3-kafka-tail rf3-mqtt-tail rf3-resume rf3-follower-tail rf3-idle-tput" SECS=60 LAT_SECS=30 FAIL_SECS=40 PAYLOAD=1024 BATCH=16 PUBLISHERS=8 IN_FLIGHT=4 LAT_PUBLISHERS=1 SHARDS=6 KEYS=48 FANOUT=4 FANOUT_TOTAL=200000 KAFKA_RECORDS=1000000 MQTT_CONNS=8 MQTT_WINDOW=64 TAIL_SECS=30 TAIL_PUBLISHERS=4 TAIL_IN_FLIGHT=4 KAFKA_TAIL_RATE=15000 MQTT_TAIL_RATE=15000 RESUME_HISTORY=20000 RESUME_SPAN=100 RESUME_WORKERS=4 TAIL_SUBS=4 IDLE_GROUPS=2000 IDLE_SHARDS=10 IDLE_BATCH=200 IDLE_BATCH_WAIT_SECS=180 IDLE_SETTLE_SECS=30
quiet_at_start  box1:load=0.60 busy=0 run=1 box2:load=0.75 busy=0 run=1 box3:load=0.50 busy=0 run=1
rounds 4
```

WARNING: ROUNDS=4 is not a multiple of 6: generator placement not balanced (the loadgen box and the side order rotate by round)

Gate: Raft >= hybrid on every gating metric within the measured noise. The ratio is Raft's standing (above 1 is better, for latency too). The tolerance is between 3% and 10%, 2 standard errors of the ratio. Broker CPU per 1000 messages is gated apart from that: Raft may use at most 10% more than hybrid.

| cell | verdict |
|---|---|
| single node, Quorum, fsync on_commit, batch 1 latency | N/A |
| single node, Quorum, fsync on_commit, batched throughput | N/A |
| single node, Quorum, fsync periodic, batch 1 latency | N/A |
| single node, Quorum, fsync periodic, batched throughput | N/A |
| single node, Leader, fsync periodic, batch 1 latency | N/A |
| single node, Leader, fsync periodic, batched throughput | N/A |
| RF 3, Quorum, fsync on_commit, batch 1 latency | N/A |
| RF 3, Quorum, fsync on_commit, batched throughput | N/A |
| RF 3, Quorum, fsync periodic, batch 1 latency | N/A |
| RF 3, Quorum, fsync periodic, batched throughput | N/A |
| RF 3, Leader, fsync periodic, batch 1 latency | N/A |
| RF 3, Leader, fsync periodic, batched throughput | N/A |
| RF 3, Quorum on_commit, batched throughput with idle groups on the same brokers | N/A |
| RF 3, Quorum on_commit, leader kill recovery | N/A |
| RF 3, Quorum on_commit, Kafka produce | N/A |
| RF 3, Quorum on_commit, MQTT QoS 1 publish | N/A |
| RF 3, Quorum on_commit, consumer fanout | N/A |
| RF 3, Quorum on_commit, Kafka consumer tailing a steady produce | N/A |
| RF 3, Quorum on_commit, MQTT QoS 1 publish, one connection, one in flight | N/A |
| RF 3, Quorum on_commit, MQTT subscribers tailing a steady QoS 1 publish | N/A |
| RF 3, Quorum on_commit, resume and replay on the leader under steady produce | N/A |
| RF 3, Quorum on_commit, tail subscribe on a follower under steady produce | N/A |

## Versus v0.7.3

Gate: the current hybrid and the current Raft must each be no worse than v0.7.3 on every gating metric, by the same noise rule. Ratios are the current engine's standing (above 1 is better). Verdict: **FAIL**

| cell | verdict | failing |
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
| rf3-failover | N/A | - |
| rf3-kafka | PASS | - |
| rf3-mqtt | N/A | - |
| rf3-fanout | FAIL | raft deliv_p99 |
| rf3-kafka-tail | PASS | - |
| rf3-mqtt-lat | N/A | - |
| rf3-mqtt-tail | N/A | raft had an unmeasured round |
| rf3-resume | N/A | - |
| rf3-follower-tail | N/A | - |

### single-oncommit-lat: PASS

| metric | gates | baseline mean | hybrid ratio | raft ratio | tolerance | hybrid | raft |
|---|---|---|---|---|---|---|---|
| ack p50 (us) | yes | 1192 | not in this run | 0.980 | 6.6% | not in this run | PASS |
| ack p99 (us) | yes | 2014 | not in this run | 0.933 | 10.0% | not in this run | PASS |
| ack p999 (us) | yes | 2937 | not in this run | 0.929 | 10.0% | not in this run | PASS |
| throughput (msg/s) | no | 813 | not in this run | 0.961 | 7.4% | not in this run | info |
| failed sends | yes | 0.00 | not in this run | 1.000 | 0.0% | not in this run | PASS |
| broker CPU per 1000 messages (ms) | yes | 276 | not in this run | 1.169 | 10.0% | not in this run | PASS |

### single-oncommit-tput: PASS

| metric | gates | baseline mean | hybrid ratio | raft ratio | tolerance | hybrid | raft |
|---|---|---|---|---|---|---|---|
| throughput (msg/s) | yes | 91675 | not in this run | 1.162 | 3.0% | not in this run | PASS |
| ack p99 (us) | yes | 9169 | not in this run | 1.151 | 9.3% | not in this run | PASS |
| ack p50 (us) | no | 5469 | not in this run | 1.166 | 3.0% | not in this run | info |
| failed sends | yes | 0.00 | not in this run | 1.000 | 0.0% | not in this run | PASS |
| broker CPU per 1000 messages (ms) | yes | 14.81 | not in this run | 1.049 | 10.0% | not in this run | PASS |

### single-quorum-lat: FAIL

| metric | gates | baseline mean | hybrid ratio | raft ratio | tolerance | hybrid | raft |
|---|---|---|---|---|---|---|---|
| ack p50 (us) | yes | 182 | not in this run | 0.937 | 4.6% | not in this run | FAIL |
| ack p99 (us) | yes | 272 | not in this run | 0.888 | 10.0% | not in this run | FAIL |
| ack p999 (us) | yes | 568 | not in this run | 0.934 | 7.6% | not in this run | PASS |
| throughput (msg/s) | no | 5133 | not in this run | 0.941 | 4.9% | not in this run | info |
| failed sends | yes | 0.00 | not in this run | 1.000 | 0.0% | not in this run | PASS |
| broker CPU per 1000 messages (ms) | yes | 152 | not in this run | 1.040 | 10.0% | not in this run | PASS |

### single-quorum-tput: FAIL

| metric | gates | baseline mean | hybrid ratio | raft ratio | tolerance | hybrid | raft |
|---|---|---|---|---|---|---|---|
| throughput (msg/s) | yes | 223994 | not in this run | 0.887 | 3.1% | not in this run | FAIL |
| ack p99 (us) | yes | 4820 | not in this run | 0.956 | 6.8% | not in this run | PASS |
| ack p50 (us) | no | 2020 | not in this run | 1.008 | 5.3% | not in this run | info |
| failed sends | yes | 0.00 | not in this run | 1.000 | 0.0% | not in this run | PASS |
| broker CPU per 1000 messages (ms) | yes | 13.07 | not in this run | 0.912 | 10.0% | not in this run | PASS |

### single-leader-lat: FAIL

| metric | gates | baseline mean | hybrid ratio | raft ratio | tolerance | hybrid | raft |
|---|---|---|---|---|---|---|---|
| ack p50 (us) | yes | 178 | not in this run | 0.907 | 3.0% | not in this run | FAIL |
| ack p99 (us) | yes | 271 | not in this run | 0.873 | 3.9% | not in this run | FAIL |
| ack p999 (us) | yes | 632 | not in this run | 0.961 | 10.0% | not in this run | PASS |
| throughput (msg/s) | no | 5228 | not in this run | 0.912 | 3.0% | not in this run | info |
| failed sends | yes | 0.00 | not in this run | 1.000 | 0.0% | not in this run | PASS |
| broker CPU per 1000 messages (ms) | yes | 149 | not in this run | 1.009 | 10.0% | not in this run | PASS |

### single-leader-tput: FAIL

| metric | gates | baseline mean | hybrid ratio | raft ratio | tolerance | hybrid | raft |
|---|---|---|---|---|---|---|---|
| throughput (msg/s) | yes | 228318 | not in this run | 0.852 | 3.6% | not in this run | FAIL |
| ack p99 (us) | yes | 5463 | not in this run | 0.431 | 10.0% | not in this run | FAIL |
| ack p50 (us) | no | 1938 | not in this run | 0.963 | 3.6% | not in this run | info |
| failed sends | yes | 0.00 | not in this run | 1.000 | 0.0% | not in this run | PASS |
| broker CPU per 1000 messages (ms) | yes | 12.77 | not in this run | 0.889 | 10.0% | not in this run | FAIL |

### rf3-oncommit-lat: PASS

| metric | gates | baseline mean | hybrid ratio | raft ratio | tolerance | hybrid | raft |
|---|---|---|---|---|---|---|---|
| ack p50 (us) | yes | 2703 | not in this run | 1.749 | 4.7% | not in this run | PASS |
| ack p99 (us) | yes | 3960 | not in this run | 1.972 | 10.0% | not in this run | PASS |
| ack p999 (us) | yes | 5436 | not in this run | 1.992 | 10.0% | not in this run | PASS |
| throughput (msg/s) | no | 359 | not in this run | 1.773 | 5.5% | not in this run | info |
| failed sends | yes | 0.00 | not in this run | 1.000 | 0.0% | not in this run | PASS |
| broker CPU per 1000 messages (ms) | yes | 2191 | not in this run | 1.641 | 10.0% | not in this run | PASS |

### rf3-oncommit-tput: PASS

| metric | gates | baseline mean | hybrid ratio | raft ratio | tolerance | hybrid | raft |
|---|---|---|---|---|---|---|---|
| throughput (msg/s) | yes | 94762 | not in this run | 1.121 | 3.0% | not in this run | PASS |
| ack p99 (us) | yes | 7380 | not in this run | 1.027 | 6.6% | not in this run | PASS |
| ack p50 (us) | no | 5313 | not in this run | 1.121 | 3.0% | not in this run | info |
| failed sends | yes | 0.00 | not in this run | 1.000 | 0.0% | not in this run | PASS |
| broker CPU per 1000 messages (ms) | yes | 47.66 | not in this run | 1.032 | 10.0% | not in this run | PASS |

### rf3-quorum-lat: FAIL

| metric | gates | baseline mean | hybrid ratio | raft ratio | tolerance | hybrid | raft |
|---|---|---|---|---|---|---|---|
| ack p50 (us) | yes | 546 | not in this run | 1.110 | 3.5% | not in this run | PASS |
| ack p99 (us) | yes | 738 | not in this run | 0.282 | 3.2% | not in this run | FAIL |
| ack p999 (us) | yes | 2405 | not in this run | 0.818 | 10.0% | not in this run | FAIL |
| throughput (msg/s) | no | 1777 | not in this run | 0.771 | 3.6% | not in this run | info |
| failed sends | yes | 0.00 | not in this run | 1.000 | 0.0% | not in this run | PASS |
| broker CPU per 1000 messages (ms) | yes | 1041 | not in this run | 1.083 | 10.0% | not in this run | PASS |

### rf3-quorum-tput: FAIL

| metric | gates | baseline mean | hybrid ratio | raft ratio | tolerance | hybrid | raft |
|---|---|---|---|---|---|---|---|
| throughput (msg/s) | yes | 203779 | not in this run | 0.787 | 3.0% | not in this run | FAIL |
| ack p99 (us) | yes | 6918 | not in this run | 0.097 | 10.0% | not in this run | FAIL |
| ack p50 (us) | no | 2198 | not in this run | 1.380 | 3.0% | not in this run | info |
| failed sends | yes | 0.00 | not in this run | 1.000 | 0.0% | not in this run | PASS |
| broker CPU per 1000 messages (ms) | yes | 44.87 | not in this run | 0.945 | 10.0% | not in this run | PASS |

### rf3-leader-lat: PASS

| metric | gates | baseline mean | hybrid ratio | raft ratio | tolerance | hybrid | raft |
|---|---|---|---|---|---|---|---|
| ack p50 (us) | yes | 216 | not in this run | 1.023 | 3.0% | not in this run | PASS |
| ack p99 (us) | yes | 346 | not in this run | 1.012 | 7.8% | not in this run | PASS |
| ack p999 (us) | yes | 642 | not in this run | 0.993 | 4.7% | not in this run | PASS |
| throughput (msg/s) | no | 4413 | not in this run | 1.044 | 3.0% | not in this run | info |
| failed sends | yes | 0.00 | not in this run | 1.000 | 0.0% | not in this run | PASS |
| broker CPU per 1000 messages (ms) | yes | 1051 | not in this run | 1.766 | 10.0% | not in this run | PASS |

### rf3-leader-tput: FAIL

| metric | gates | baseline mean | hybrid ratio | raft ratio | tolerance | hybrid | raft |
|---|---|---|---|---|---|---|---|
| throughput (msg/s) | yes | 225592 | not in this run | 0.868 | 4.2% | not in this run | FAIL |
| ack p99 (us) | yes | 42123 | not in this run | 0.678 | 10.0% | not in this run | FAIL |
| ack p50 (us) | no | 1090 | not in this run | 0.998 | 8.0% | not in this run | info |
| failed sends | yes | 0.00 | not in this run | 1.000 | 0.0% | not in this run | PASS |
| broker CPU per 1000 messages (ms) | yes | 38.93 | not in this run | 0.994 | 10.0% | not in this run | PASS |

### rf3-idle-tput: FAIL

| metric | gates | baseline mean | hybrid ratio | raft ratio | tolerance | hybrid | raft |
|---|---|---|---|---|---|---|---|
| throughput (msg/s) | yes | - | - | - | - | not in this run | N/A |
| ack p99 (us) | yes | - | - | - | - | not in this run | N/A |
| ack p50 (us) | no | - | - | - | - | not in this run | N/A |
| failed sends | yes | - | - | - | - | not in this run | N/A |
| broker CPU per 1000 messages (ms) | yes | - | - | - | - | not in this run | N/A |
| idle group formation (s) | no | - | - | - | - | not in this run | N/A |

### rf3-kafka: PASS

| metric | gates | baseline mean | hybrid ratio | raft ratio | tolerance | hybrid | raft |
|---|---|---|---|---|---|---|---|
| throughput (msg/s) | yes | 42817 | not in this run | 4.518 | 3.0% | not in this run | PASS |
| ack p99 (us) | yes | 811250 | not in this run | 6.228 | 10.0% | not in this run | PASS |
| ack p50 (us) | no | 740000 | not in this run | 19.221 | 10.0% | not in this run | info |
| failed sends | yes | 0.00 | not in this run | 1.000 | 0.0% | not in this run | PASS |
| broker CPU per 1000 messages (ms) | yes | 56.42 | not in this run | 1.780 | 10.0% | not in this run | PASS |

### rf3-fanout: FAIL

| metric | gates | baseline mean | hybrid ratio | raft ratio | tolerance | hybrid | raft |
|---|---|---|---|---|---|---|---|
| delivered throughput (msg/s) | yes | 306064 | not in this run | 1.909 | 10.0% | not in this run | PASS |
| publish throughput (msg/s) | no | 267762 | not in this run | 0.921 | 10.0% | not in this run | info |
| ack p99 (us) | yes | - | - | - | - | not in this run | N/A |
| delivery p99 (us) | yes | 371759 | not in this run | 0.455 | 10.0% | not in this run | FAIL |
| broker CPU per 1000 messages (ms) | yes | 18.82 | not in this run | 1.388 | 10.0% | not in this run | PASS |

### rf3-kafka-tail: PASS

| metric | gates | baseline mean | hybrid ratio | raft ratio | tolerance | hybrid | raft |
|---|---|---|---|---|---|---|---|
| consumed throughput (msg/s) | yes | 14991 | not in this run | 1.000 | 3.0% | not in this run | PASS |
| consumed / produced records | yes | - | - | - | - | not in this run | PASS |
| publisher rate / target | yes | - | - | - | - | not in this run | PASS |
| publish throughput (msg/s) | no | 14991 | not in this run | 1.000 | 3.0% | not in this run | info |
| broker CPU per 1000 messages (ms) | yes | 58.13 | not in this run | 1.380 | 10.0% | not in this run | PASS |

## single-oncommit-lat: N/A

| metric | gates | hybrid mean (sd) | raft mean (sd) | ratio | tolerance | verdict |
|---|---|---|---|---|---|---|
| ack p50 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| ack p99 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| ack p999 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| failed sends | yes | - | - | - | - | N/A (hybrid not in this run) |
| broker CPU per 1000 messages (ms) | yes | - | - | - | - | N/A (hybrid not in this run) |

## single-oncommit-tput: N/A

| metric | gates | hybrid mean (sd) | raft mean (sd) | ratio | tolerance | verdict |
|---|---|---|---|---|---|---|
| throughput (msg/s) | yes | - | - | - | - | N/A (hybrid not in this run) |
| ack p99 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| failed sends | yes | - | - | - | - | N/A (hybrid not in this run) |
| broker CPU per 1000 messages (ms) | yes | - | - | - | - | N/A (hybrid not in this run) |

## single-quorum-lat: N/A

| metric | gates | hybrid mean (sd) | raft mean (sd) | ratio | tolerance | verdict |
|---|---|---|---|---|---|---|
| ack p50 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| ack p99 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| ack p999 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| failed sends | yes | - | - | - | - | N/A (hybrid not in this run) |
| broker CPU per 1000 messages (ms) | yes | - | - | - | - | N/A (hybrid not in this run) |

## single-quorum-tput: N/A

| metric | gates | hybrid mean (sd) | raft mean (sd) | ratio | tolerance | verdict |
|---|---|---|---|---|---|---|
| throughput (msg/s) | yes | - | - | - | - | N/A (hybrid not in this run) |
| ack p99 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| failed sends | yes | - | - | - | - | N/A (hybrid not in this run) |
| broker CPU per 1000 messages (ms) | yes | - | - | - | - | N/A (hybrid not in this run) |

## single-leader-lat: N/A

| metric | gates | hybrid mean (sd) | raft mean (sd) | ratio | tolerance | verdict |
|---|---|---|---|---|---|---|
| ack p50 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| ack p99 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| ack p999 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| failed sends | yes | - | - | - | - | N/A (hybrid not in this run) |
| broker CPU per 1000 messages (ms) | yes | - | - | - | - | N/A (hybrid not in this run) |

## single-leader-tput: N/A

| metric | gates | hybrid mean (sd) | raft mean (sd) | ratio | tolerance | verdict |
|---|---|---|---|---|---|---|
| throughput (msg/s) | yes | - | - | - | - | N/A (hybrid not in this run) |
| ack p99 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| failed sends | yes | - | - | - | - | N/A (hybrid not in this run) |
| broker CPU per 1000 messages (ms) | yes | - | - | - | - | N/A (hybrid not in this run) |

## rf3-oncommit-lat: N/A

| metric | gates | hybrid mean (sd) | raft mean (sd) | ratio | tolerance | verdict |
|---|---|---|---|---|---|---|
| ack p50 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| ack p99 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| ack p999 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| failed sends | yes | - | - | - | - | N/A (hybrid not in this run) |
| broker CPU per 1000 messages (ms) | yes | - | - | - | - | N/A (hybrid not in this run) |

## rf3-oncommit-tput: N/A

| metric | gates | hybrid mean (sd) | raft mean (sd) | ratio | tolerance | verdict |
|---|---|---|---|---|---|---|
| throughput (msg/s) | yes | - | - | - | - | N/A (hybrid not in this run) |
| ack p99 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| failed sends | yes | - | - | - | - | N/A (hybrid not in this run) |
| broker CPU per 1000 messages (ms) | yes | - | - | - | - | N/A (hybrid not in this run) |

## rf3-quorum-lat: N/A

| metric | gates | hybrid mean (sd) | raft mean (sd) | ratio | tolerance | verdict |
|---|---|---|---|---|---|---|
| ack p50 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| ack p99 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| ack p999 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| failed sends | yes | - | - | - | - | N/A (hybrid not in this run) |
| broker CPU per 1000 messages (ms) | yes | - | - | - | - | N/A (hybrid not in this run) |

## rf3-quorum-tput: N/A

| metric | gates | hybrid mean (sd) | raft mean (sd) | ratio | tolerance | verdict |
|---|---|---|---|---|---|---|
| throughput (msg/s) | yes | - | - | - | - | N/A (hybrid not in this run) |
| ack p99 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| failed sends | yes | - | - | - | - | N/A (hybrid not in this run) |
| broker CPU per 1000 messages (ms) | yes | - | - | - | - | N/A (hybrid not in this run) |

## rf3-leader-lat: N/A

| metric | gates | hybrid mean (sd) | raft mean (sd) | ratio | tolerance | verdict |
|---|---|---|---|---|---|---|
| ack p50 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| ack p99 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| ack p999 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| failed sends | yes | - | - | - | - | N/A (hybrid not in this run) |
| broker CPU per 1000 messages (ms) | yes | - | - | - | - | N/A (hybrid not in this run) |

## rf3-leader-tput: N/A

| metric | gates | hybrid mean (sd) | raft mean (sd) | ratio | tolerance | verdict |
|---|---|---|---|---|---|---|
| throughput (msg/s) | yes | - | - | - | - | N/A (hybrid not in this run) |
| ack p99 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| failed sends | yes | - | - | - | - | N/A (hybrid not in this run) |
| broker CPU per 1000 messages (ms) | yes | - | - | - | - | N/A (hybrid not in this run) |

## rf3-idle-tput: N/A

| metric | gates | hybrid mean (sd) | raft mean (sd) | ratio | tolerance | verdict |
|---|---|---|---|---|---|---|
| throughput (msg/s) | yes | - | - | - | - | N/A (hybrid not in this run) |
| ack p99 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| failed sends | yes | - | - | - | - | N/A (hybrid not in this run) |
| broker CPU per 1000 messages (ms) | yes | - | - | - | - | N/A (hybrid not in this run) |

baseline not measured: r1 loadgen-failed, r2 loadgen-failed, r3 loadgen-failed, r4 loadgen-failed

## rf3-failover: N/A

| metric | gates | hybrid mean (sd) | raft mean (sd) | ratio | tolerance | verdict |
|---|---|---|---|---|---|---|
| leader kill to first commit (ms) | yes | - | - | - | - | N/A (hybrid not in this run) |
| leader kill to subscriber caught up (ms) | yes | - | - | - | - | N/A (hybrid not in this run) |

baseline n/a: the release cannot run this cell

## rf3-kafka: N/A

| metric | gates | hybrid mean (sd) | raft mean (sd) | ratio | tolerance | verdict |
|---|---|---|---|---|---|---|
| throughput (msg/s) | yes | - | - | - | - | N/A (hybrid not in this run) |
| ack p99 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| failed sends | yes | - | - | - | - | N/A (hybrid not in this run) |
| broker CPU per 1000 messages (ms) | yes | - | - | - | - | N/A (hybrid not in this run) |

## rf3-mqtt: N/A

| metric | gates | hybrid mean (sd) | raft mean (sd) | ratio | tolerance | verdict |
|---|---|---|---|---|---|---|
| throughput (msg/s) | yes | - | - | - | - | N/A (hybrid not in this run) |
| ack p99 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| broker CPU per 1000 messages (ms) | yes | - | - | - | - | N/A (hybrid not in this run) |

baseline n/a: the release cannot run this cell

## rf3-fanout: N/A

| metric | gates | hybrid mean (sd) | raft mean (sd) | ratio | tolerance | verdict |
|---|---|---|---|---|---|---|
| delivered throughput (msg/s) | yes | - | - | - | - | N/A (hybrid not in this run) |
| ack p99 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| delivery p99 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| broker CPU per 1000 messages (ms) | yes | - | - | - | - | N/A (hybrid not in this run) |

## rf3-kafka-tail: N/A

| metric | gates | hybrid mean (sd) | raft mean (sd) | ratio | tolerance | verdict |
|---|---|---|---|---|---|---|
| consumed throughput (msg/s) | yes | - | - | - | - | N/A (hybrid not in this run) |
| consumed / produced records | yes | - | - | - | - | N/A (hybrid not in this run) |
| publisher rate / target | yes | - | - | - | - | N/A (hybrid not in this run) |
| broker CPU per 1000 messages (ms) | yes | - | - | - | - | N/A (hybrid not in this run) |

## rf3-mqtt-lat: N/A

| metric | gates | hybrid mean (sd) | raft mean (sd) | ratio | tolerance | verdict |
|---|---|---|---|---|---|---|
| ack p50 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| ack p99 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| broker CPU per 1000 messages (ms) | yes | - | - | - | - | N/A (hybrid not in this run) |

baseline n/a: the release cannot run this cell

## rf3-mqtt-tail: N/A

| metric | gates | hybrid mean (sd) | raft mean (sd) | ratio | tolerance | verdict |
|---|---|---|---|---|---|---|
| delivered throughput (msg/s) | yes | - | - | - | - | N/A (hybrid not in this run) |
| publisher rate / target | yes | - | - | - | - | N/A (hybrid not in this run) |
| broker CPU per 1000 messages (ms) | yes | - | - | - | - | N/A (hybrid not in this run) |

raft not measured: r1 publisher-failed, r2 publisher-failed, r3 publisher-failed, r4 publisher-failed

baseline n/a: the release cannot run this cell

incomplete: a cell with an unmeasured round fails

## rf3-resume: N/A

| metric | gates | hybrid mean (sd) | raft mean (sd) | ratio | tolerance | verdict |
|---|---|---|---|---|---|---|
| replayed throughput (msg/s) | yes | - | - | - | - | N/A (hybrid not in this run) |
| resume to first record p50 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| resume to first record p99 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| failed resumes | yes | - | - | - | - | N/A (hybrid not in this run) |
| short reads | yes | - | - | - | - | N/A (hybrid not in this run) |
| first records below the resume offset | yes | - | - | - | - | N/A (hybrid not in this run) |
| publisher rate / target | yes | - | - | - | - | N/A (hybrid not in this run) |
| broker CPU per 1000 messages (ms) | yes | - | - | - | - | N/A (hybrid not in this run) |

baseline n/a: the release cannot run this cell

## rf3-follower-tail: N/A

| metric | gates | hybrid mean (sd) | raft mean (sd) | ratio | tolerance | verdict |
|---|---|---|---|---|---|---|
| delivered throughput (msg/s) | yes | - | - | - | - | N/A (hybrid not in this run) |
| delivery p50 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| delivery p99 (us) | yes | - | - | - | - | N/A (hybrid not in this run) |
| offset gaps (dropped records) | yes | - | - | - | - | N/A (hybrid not in this run) |
| publisher rate / target | yes | - | - | - | - | N/A (hybrid not in this run) |
| broker CPU per 1000 messages (ms) | yes | - | - | - | - | N/A (hybrid not in this run) |

baseline n/a: the release cannot run this cell

Notes:
- Hybrid and Raft ran the same binary on the same machines; FELIX_SHARD_ENGINE picks the engine.
  A baseline side, when present, ran the release's own broker, control plane and loadgen
  (a current client refuses a pre-0.8 broker); cells its loadgen cannot drive are n/a.
  The order of the sides rotates by round, each cell on a fresh cluster.
- `throughput` is what the publishers sent and the brokers acknowledged; `delivered
  throughput` (fanout only) counts subscriber deliveries and differs by the fanout factor.
- Batched cells measure a throughput profile; their ack latency is per batch and says
  nothing about request latency. The batch 1 cells are the latency profile.
- A gap that does not pass ships only with its root cause measured and shown to be an
  inherent safety cost.
