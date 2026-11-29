#!/usr/bin/env python3
"""Diag only: reduce one trial's samples to a JSON object on stdout.
usage: diag-summarize.py <dir> <device>"""
import json, re, sys, os
d, dev = sys.argv[1], sys.argv[2]

def pct(xs, p):
    if not xs: return None
    xs = sorted(xs); return xs[min(len(xs) - 1, int(round(p * (len(xs) - 1))))]

out = {}
rows = [l.split() for l in open(f"{d}/host.tsv") if l.strip()]
if len(rows) >= 2:
    f = lambda r, i: float(r[i])
    # columns: t, then (io some avg,tot full avg,tot) (cpu ...) (mem ...) = 12 values, steal, cpu total, rss
    a, b = rows[0], rows[-1]
    out["io_some_stall_us"] = f(b, 2) - f(a, 2)
    out["io_full_stall_us"] = f(b, 4) - f(a, 4)
    out["cpu_some_stall_us"] = f(b, 6) - f(a, 6)
    out["mem_some_stall_us"] = f(b, 10) - f(a, 10)
    out["mem_full_stall_us"] = f(b, 12) - f(a, 12)
    out["io_some_avg10_max"] = max(f(r, 1) for r in rows)
    out["cpu_some_avg10_max"] = max(f(r, 5) for r in rows)
    dt = f(b, 14) - f(a, 14)
    out["steal_pct"] = round(100 * (f(b, 13) - f(a, 13)) / dt, 3) if dt > 0 else None
    out["broker_rss_kb_max"] = max(f(r, 15) for r in rows)
    out["samples"] = len(rows)
# iostat -dx 1
try:
    lines = open(f"{d}/iostat.txt").read().splitlines()
    hdr = None; aw = []; waw = []; ut = []; qs = []
    for l in lines:
        p = l.split()
        if p and p[0] == "Device":
            hdr = p; continue
        if hdr and p and p[0] == dev and len(p) == len(hdr):
            g = lambda n: float(p[hdr.index(n)]) if n in hdr else None
            w = g("w_await"); r = g("r_await")
            if w is not None: waw.append(w)
            if r is not None and w is not None: aw.append(max(r, w))
            u = g("%util"); q = g("aqu-sz") if "aqu-sz" in hdr else g("avgqu-sz")
            if u is not None: ut.append(u)
            if q is not None: qs.append(q)
    out["io_await_max_ms"] = max(aw) if aw else None
    out["io_await_p99_ms"] = pct(aw, 0.99)
    out["io_w_await_max_ms"] = max(waw) if waw else None
    out["io_util_max"] = max(ut) if ut else None
    out["io_aqusz_max"] = max(qs) if qs else None
except FileNotFoundError:
    pass
# broker fsync histogram, summed over nodes
try:
    cnt = sm = 0.0; buckets = {}
    for l in open(f"{d}/metrics.txt"):
        m = re.match(r'felix_storage_sync_duration_seconds_(count|sum|bucket)(\{[^}]*\})? ([0-9.e+-]+)', l)
        if not m: continue
        v = float(m.group(3))
        if m.group(1) == "count": cnt += v
        elif m.group(1) == "sum": sm += v
        else:
            le = re.search(r'le="([^"]+)"', m.group(2) or "")
            if le:
                k = float("inf") if le.group(1) == "+Inf" else float(le.group(1))
                buckets[k] = buckets.get(k, 0) + v
    out["fsync_count"] = cnt
    out["fsync_mean_ms"] = round(1000 * sm / cnt, 3) if cnt else None
    p99 = None
    for k in sorted(buckets):
        if cnt and buckets[k] >= 0.99 * cnt: p99 = k; break
    out["fsync_p99_bucket_ms"] = None if p99 in (None, float("inf")) else 1000 * p99
except FileNotFoundError:
    pass
print(json.dumps(out))
