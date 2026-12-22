import json, statistics as st, sys
rows = [json.loads(l) for l in open(sys.argv[1])]
arms = ["v062", "v073", "v080", "v080-ordered"]
keys = [("acked_throughput_msg_s", "msg/s"), ("p50", "p50 us"), ("p99", "p99 us"),
        ("broker_cpu_us_per_msg", "broker CPU us/msg"), ("datagrams_per_msg", "datagrams/msg, both ways")]
def val(r, k): return r["batch_ack_latency_us"][k] if k in ("p50", "p99") else r[k]
print("| Version | trials | " + " | ".join(n for _, n in keys) + " |\n|" + "---|" * (len(keys) + 2))
for a in arms:
    got = [r for r in rows if r["arm"] == a]
    if not got: print(f"| {a} | 0 |" + " |" * len(keys)); continue
    print(f"| {a} | {len(got)} | " + " | ".join(f"{st.median(val(r, k) for r in got):,.2f} ({min(val(r, k) for r in got):,.2f} to {max(val(r, k) for r in got):,.2f})" for k, _ in keys) + " |")
by = {(r["round"], r["arm"]): r["acked_throughput_msg_s"] for r in rows}
print("\nPaired throughput ratios, by round:\n")
for a, b in [("v073", "v062"), ("v080", "v073"), ("v080", "v062"), ("v080-ordered", "v080"), ("v080-ordered", "v062")]:
    x = sorted(by[n, a] / by[n, b] for n, arm in by if arm == a and (n, b) in by)
    if x: print(f"- {a} / {b}: median {st.median(x):.3f}, {x[0]:.3f} to {x[-1]:.3f}, n={len(x)}")
