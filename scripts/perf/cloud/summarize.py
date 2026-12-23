#!/usr/bin/env python3
"""Reduce a session's cell directories to one row per cell and one per group.

    summarize.py <results-dir>
    summarize.py --cell <cell-dir>     one console line for one cell
    summarize.py --problems <cell-dir>   why the cell cannot be used: its client, its listeners, its series
    summarize.py --listeners <cell-dir>  each broker's packets by listener
    summarize.py --stall-check <cell-dir>  PASS or FAIL: the cell has what a pause would need explained

Reads <results-dir>/cells/*/ as written by cells.sh and writes:

  cells.csv   one row per trial: build, knobs, broker-side throughput and
              storage counters, client-side numbers, CPU, UDP errors,
              per-listener datagram share
  summary.md  trials of a cell grouped (name minus -tN): mean and spread,
              then the rejected cells and the seconds around every mid-run pause

The headline throughput is steady state, from each broker's 1 Hz counter
series (<broker>.series.tsv): the window when every generator was running
(gen.start/gen.end in its run output), less its first and last 10%, cut into
one-second steps summed over brokers, and the median step reported. Summing
per-generator averages, or dividing a before/after delta by the cell's
length, both count the ramp and the tail where some generators have stopped,
and misread an unfair split. Cells without a series are marked legacy and
keep only the older numbers, which are also kept beside the new ones.

Some released brokers never count an append on a Raft stream. A durable cell
whose counter stayed at zero is invalid, unless its build is declared to have
no counter: NO_APPEND_COUNTER_REFS="<sha or prefix> ...", set for the run
(cells.sh records it in meta.env) or when summarizing older results. Such a
cell is read from the publish bytes the broker accepted, marked
append_counter=missing, and left without append figures.

The loadgen's throughput is an enqueue rate for fire-and-forget publishes.
Standard library only, so it runs anywhere the drivers do.
"""

import csv
import datetime
import gzip
import json
import os
import re
import statistics
import sys
from pathlib import Path

BASE_KNOBS = {
    "FELIX_QUIC_LISTENERS": "listeners",
    "FELIX_IO_RUNTIME_THREADS": "io_threads",
    "FELIX_DURABLE_FSYNC_MODE": "fsync",
    "FELIX_ACK_ON_COMMIT": "ack_on_commit",
    "FELIX_STORAGE_IO_URING": "io_uring",
    "FELIX_PUB_INGRESS_WAIT": "ingress_wait",
}
CLIENT_PORTS = range(5000, 5064)
NA_FLAG_PCT = 5.0
ZERO_APPEND = ("append counter stayed at zero while the broker accepted publishes "
               "(a build without the counter is named in NO_APPEND_COUNTER_REFS)")
TRIM = 0.10
TRIM_MAX_SECS = 10   # a long run ramps no longer than a short one
# How far above an even share a broker's busiest listener may be. The pooled
# client's 64 publishers each send nearly everything through one listener, picked
# at random, so of four listeners the busiest takes 31% in the median run and
# more than 40% in 1 or 2 of 100. Generators that each use one listener put 48% or more
# on one of them nine times in ten.
LISTENER_MARGIN = 0.15
# Columns a series may lack, or hold as NA: older runs, and metrics the build
# does not export.
OPTIONAL_COLS = {"disk_count", "disk_writes", "disk_write_sectors", "disk_write_ms", "disk_flushes", "disk_in_flight",
                 "disk_io_ms", "hold_sum", "hold_count", "sync_sum", "sync_count", "unsynced_bytes"}
PAUSE_CONTEXT_SECS = 3
STACK_FRAMES = 8


def read_series(path):
    """(hz, rows, na): rows are dicts of floats keyed by the header's columns;
    na counts samples dropped for a failed scrape (NA).

    A NATS series (stats=nats) carries the server's received bytes in the
    publish column; it becomes the row's in_bytes, the ingress figure, since
    NATS clients use TCP and the per-port UDP counters stay at zero."""
    hz, cols, rows, nats, na = 100.0, None, [], False, 0
    for line in path.read_text(errors="replace").splitlines():
        if line.startswith("#"):
            m = re.search(r"\bhz=(\d+)", line)
            if m:
                hz = float(m.group(1))
            nats = nats or "stats=nats" in line
            continue
        parts = line.split("\t")
        if cols is None:
            cols = parts
            continue
        if len(parts) != len(cols):
            continue
        if any(v == "NA" and c not in OPTIONAL_COLS for c, v in zip(cols, parts)):
            na += 1
            continue
        try:
            row = {c: None if v == "NA" else float(v) for c, v in zip(cols, parts)}
        except ValueError:
            continue
        if nats:
            row["in_bytes"] = row.get("publish_bytes", 0.0)
        rows.append(row)
    return hz, rows, na


def at(rows, key, x):
    """A counter linearly interpolated at time x; None outside the series."""
    if not rows or x < rows[0]["t"] or x > rows[-1]["t"]:
        return None
    lo, hi = 0, len(rows) - 1
    while hi - lo > 1:
        mid = (lo + hi) // 2
        if rows[mid]["t"] <= x:
            lo = mid
        else:
            hi = mid
    a, b = rows[lo], rows[hi]
    if b["t"] == a["t"]:
        return a.get(key)
    va, vb = a.get(key), b.get(key)
    if va is None or vb is None:
        return None
    return va + (vb - va) * (x - a["t"]) / (b["t"] - a["t"])


def moving_window(series):
    """First to last sample where append or ingress moved on any broker."""
    lo = hi = None
    for _, rows in series.values():
        for prev, cur in zip(rows, rows[1:]):
            if cur["append_bytes"] > prev["append_bytes"] or ingress(cur) > ingress(prev):
                lo = prev["t"] if lo is None else min(lo, prev["t"])
                hi = cur["t"] if hi is None else max(hi, cur["t"])
    return lo, hi


def ingress(row):
    if "in_bytes" in row:
        return row["in_bytes"]
    return sum(v for k, v in row.items() if (m := re.match(r"^port\.(\d+)\.bytes$", k)) and int(m.group(1)) in CLIENT_PORTS)


def steady_state(series, gen_times):
    """Median one-second aggregate rates over the trimmed all-generators window.

    series: broker -> (hz, rows). gen_times: [(start, end)] per generator."""
    out = {"ss_window": None}
    if gen_times:
        w0, w1 = max(s for s, _ in gen_times), min(e for _, e in gen_times)
        out["ss_window"] = "gens"
    else:
        w0, w1 = moving_window(series)
        out["ss_window"] = "counters" if w0 is not None else None
    if w0 is None or w1 is None or w1 <= w0:
        out["ss_window"] = "no-overlap" if gen_times else None
        return out
    ramp = min(TRIM * (w1 - w0), TRIM_MAX_SECS)
    a, b = w0 + ramp, w1 - ramp
    grid = [a + i for i in range(int(b - a) + 1)] if b - a >= 1 else [a, b]
    if len(grid) < 2:
        grid = [a, b]
    steps = {k: [] for k in ("append", "publish", "ingress", "cores", "datagrams", "drops")}
    by_broker = {b: {k: [] for k in ("append", "publish", "ingress")} for b in series}
    starts = []
    for g0, g1 in zip(grid, grid[1:]):
        dt = g1 - g0
        acc = dict.fromkeys(steps, 0.0)
        own = {}
        ok = True
        for b_name, (hz, rows) in series.items():
            was = dict(acc)
            for name, key in (("append", "append_bytes"), ("publish", "publish_bytes"), ("datagrams", "udp_in"),
                              ("drops", "udp_rcvbuf_errors"), ("cores", "proc_ticks")):
                v0, v1 = at(rows, key, g0), at(rows, key, g1)
                if v0 is None or v1 is None:
                    ok = False
                    break
                d = max(v1 - v0, 0.0)
                acc[name] += d / hz if name == "cores" else d
            if not ok:
                break
            i0 = ingress_at(rows, g0)
            i1 = ingress_at(rows, g1)
            acc["ingress"] += max(i1 - i0, 0.0)
            own[b_name] = {k: acc[k] - was[k] for k in by_broker[b_name]}
        if ok:
            for k in steps:
                steps[k].append(acc[k] / dt)
            for b_name, moved in own.items():
                for k, v in moved.items():
                    by_broker[b_name][k].append(v / dt)
            starts.append(g0)
    n = len(steps["append"])
    out["publishing_from"], out["starts"], out["steps"], out["by_broker"] = w0, starts, steps, by_broker
    out["ss_secs"] = b - a
    out["ss_steps"] = n
    out["ss_all_gens_secs"] = w1 - w0
    if not n:
        return out
    med = statistics.median
    out["ss_append_mb_s"] = med(steps["append"]) / 1e6
    out["ss_publish_mb_s"] = med(steps["publish"]) / 1e6
    out["ss_ingress_mb_s"] = med(steps["ingress"]) / 1e6
    out["ss_datagrams_s"] = med(steps["datagrams"])
    out["ss_cores"] = med(steps["cores"])
    # Drops come in bursts; a median would read zero. Mean over the window.
    out["ss_drops_s"] = statistics.mean(steps["drops"])
    return out


def full_speed(rates):
    """The rate one second in ten exceeds. A pause of most of a run drags the
    median down with it and then looks normal; this it leaves alone."""
    return sorted(rates)[int(0.9 * (len(rates) - 1))]


def slow_seconds(starts, steps, durable):
    """(rates, the seconds under half of full speed), or None without ten seconds.
    The rate is what the headline uses: appended bytes when durable and counted,
    else accepted, else received."""
    rates = next((steps[k] for k in (("append",) if durable else ()) + ("publish", "ingress")
                  if steps.get(k) and full_speed(steps[k]) > 0), None)
    if not rates or len(rates) < 10:
        return None
    return rates, [t for t, r in zip(starts, rates) if r < full_speed(rates) / 2]


def find_pause(ss, durable):
    """The seconds of the steady window in which the cell as a whole, or any one
    broker, ran under half its full speed. None without a window of ten seconds.
    One of three brokers can stop while the sum still looks healthy."""
    whole = slow_seconds(ss.get("starts"), ss.get("steps") or {}, durable)
    if not whole:
        return None
    rates, slow = whole
    brokers = {}
    if len(ss["by_broker"]) > 1:
        for b, steps in ss["by_broker"].items():
            own = slow_seconds(ss["starts"], steps, durable)
            if own and own[1]:
                brokers[b] = own[1]
    return {"slow": sorted({*slow, *(t for ts in brokers.values() for t in ts)}), "brokers": brokers,
            "full": full_speed(rates), "rates": dict(zip(ss["starts"], rates)), "from": ss["publishing_from"]}


def second_detail(series, t):
    """What the disks and the broker did in the second from t, over all brokers.
    A figure is None unless every broker has it."""
    def moved(key):
        ds = [(at(rows, key, t), at(rows, key, t + 1)) for _, rows in series.values()]
        return None if any(None in d for d in ds) else sum(max(b - a, 0.0) for a, b in ds)

    def level(key):
        vs = [at(rows, key, t + 1) for _, rows in series.values()]
        return None if None in vs else sum(vs)

    def per(total, count, scale):
        return total / count * scale if total is not None and count else None

    writes, sectors, holds, syncs = moved("disk_writes"), moved("disk_write_sectors"), moved("hold_count"), moved("sync_count")
    return {
        "writes/s": (writes, 0), "disk MB/s": (per(sectors, 1, 512 / 1e6), 0),
        "ms per write": (per(moved("disk_write_ms"), writes, 1), 2), "flushes/s": (moved("disk_flushes"), 0),
        "in flight": (level("disk_in_flight"), 0), "disk busy %": (per(moved("disk_io_ms"), level("disk_count"), 0.1), 0),
        "holds": (holds, 0), "ms per hold": (per(moved("hold_sum"), holds, 1e3), 1),
        "syncs": (syncs, 0), "ms per sync": (per(moved("sync_sum"), syncs, 1e3), 2),
        "unsynced MB": (per(level("unsynced_bytes"), 1, 1e-6), 1),
    }


def pause_report(cell, series, pause):
    """The paused seconds of one cell and the few around them, as a table."""
    near = [t for t in pause["rates"] if any(abs(t - s) <= PAUSE_CONTEXT_SECS for s in pause["slow"])]
    lines, last = [], None
    alone = [f"{b} under half its own full speed: second " + ", ".join(f"{t - pause['from']:.0f}" for t in ts) + "."
             for b, ts in pause["brokers"].items()]
    for t in near:
        detail = second_detail(series, t)
        if last is None:
            lines += [f"### {cell}: {len(pause['slow'])} of {len(pause['rates'])} s paused, full speed {fmt(pause['full'] / 1e6)} MB/s", "",
                      *alone, *([""] if alone else []),
                      f"| second | MB/s | {' | '.join(detail)} |", "|---|---|" + "---|" * len(detail)]
        elif t - last > 1.5:
            lines.append("| ... | |" + " |" * len(detail))
        rate = fmt(pause["rates"][t] / 1e6)
        lines.append(f"| {t - pause['from']:.0f} | {f'**{rate}**' if t in pause['slow'] else rate} | "
                     + " | ".join(fmt(v, d) if v is None else f"{v:.{d}f}" for v, d in detail.values()) + " |")
        last = t
    return lines + [""]


def read_stalls(path):
    """One broker's record of blocked threads and disks (remote/stall-watch.py):
    start and stop facts, texts by number, blocked and once-a-second rows, and
    each metric's changes as (time, value)."""
    out = {"start": {}, "stop": {}, "texts": {}, "blocked": [], "host": [], "metrics": {}, "scrapes": []}
    with gzip.open(path, "rt") as f:
        for line in f:
            row = json.loads(line)
            if "text" in row:
                out["texts"][row["text"]] = row["is"]
            elif "d" in row:
                out["blocked"].append(row)
            elif "disk" in row:
                out["host"].append(row)
            elif "m" in row:
                out["scrapes"].append((row["t"], row["ms"]))
                for k, v in row["m"].items():
                    out["metrics"].setdefault(k, []).append((row["t"], v))
            else:
                out.update({k: v for k, v in row.items() if k in ("start", "stop")})
    return out


def trim_facts(cdir):
    """What the trim before this cell did, and how long the drives then had."""
    paths = sorted(cdir.glob("*.fresh.txt"))
    if not paths:
        return ""
    kv, text = kv_lines(paths[0]), paths[0].read_text()
    start_at = kv_lines(cdir / "meta.env").get("start_at")
    got = re.search(r"\((\d+) bytes\) trimmed", text)
    parts = [f"{int(got[1]) / 1e9:.1f} GB trimmed" if got else "size of the trim not recorded"]
    if "trim.secs" in kv:
        parts.append(f"in {float(kv['trim.secs']):.1f} s")
        if start_at:
            parts.append(f"{float(start_at) - float(kv['trim.end']):.0f} s before publishing began")
    if "free_bytes" in kv:
        parts.append(f"{int(kv['free_bytes']) / 1e9:.0f} GB free after it")
    return ", ".join(parts)


# /proc/diskstats after the name, by position.
READS, READ_SECTORS, READ_MS, WRITES, WRITE_SECTORS, WRITE_MS, IN_FLIGHT, BUSY_MS, FLUSHES, FLUSH_MS = 0, 2, 3, 4, 6, 7, 8, 9, 15, 16


def stall_rates(stalls, spans):
    """What each drive and the journal did over spans of seconds, as totals."""
    secs, drives = 0.0, {}
    extra = {"full_us": 0, "commits": 0, "dirty_mb": 0.0, "writeback_mb": 0.0, "commit_ms": []}
    host = stalls["host"]
    for p, q in zip(host, host[1:]):
        if not any(a <= (p["t"] + q["t"]) / 2 < b for a, b in spans):
            continue
        secs += q["t"] - p["t"]
        for d, now in q["disk"].items():
            was = p["disk"].get(d, now)
            got = drives.setdefault(d, [0] * len(now))
            for i, (x, y) in enumerate(zip(was, now)):
                got[i] += y if i == IN_FLIGHT else y - x   # in flight is a level, so summed over the samples
        if len(q["psi"]) > 1 and len(p["psi"]) > 1:
            extra["full_us"] += int(q["psi"][-1]) - int(p["psi"][-1])
        was, now = (re.search(r"(\d+) transactions", r["jbd2"]) for r in (p, q))
        extra["commits"] += int(now[1]) - int(was[1]) if was and now else 0
        # The kernel's own moving average, in microseconds.
        avg = re.search(r"(\d+)us average transaction commit time", q["jbd2"])
        if avg:
            extra["commit_ms"].append(int(avg[1]) / 1e3)
        extra["dirty_mb"] = max(extra["dirty_mb"], q["dirty"][0] / 1e3)
        extra["writeback_mb"] = max(extra["writeback_mb"], q["dirty"][1] / 1e3)
    return secs, drives, extra


def metric_at(stalls, name, t, default=0):
    return next((v for x, v in reversed(stalls["metrics"].get(name, [])) if x <= t), default)


def metric_moved(stalls, name, spans):
    return sum(metric_at(stalls, name, b) - metric_at(stalls, name, a) for a, b in spans)


def sync_spread(stalls, spans):
    """How long the syncs that ended in the spans took: a share per bucket, or,
    from a build whose histogram has none, its quantiles at the end."""
    name = "felix_storage_sync_duration_seconds"
    buckets = sorted((float(k[len(name) + 8:-1].replace("+Inf", "inf")), k) for k in stalls["metrics"] if k.startswith(name + "_bucket{"))
    if buckets:
        total, below, parts = metric_moved(stalls, buckets[-1][1], spans), 0, []
        for le, k in buckets:
            n = metric_moved(stalls, k, spans)
            if total and n > below:
                parts.append(f"<={le * 1e3:g} ms {100 * (n - below) / total:.1f}%")
            below = max(below, n)
        return ", ".join(parts) or "none ended"
    quantiles = sorted(k for k in stalls["metrics"] if k.startswith(name + "{"))
    end = spans[-1][1]
    return "quantiles over the exporter's last minute or so, not only these seconds: " + ", ".join(
        f"q{k[len(name) + 1:-1]} {metric_at(stalls, k, end) * 1e3:.2f} ms" for k in quantiles) if quantiles else "not exported"


def longest_waits(stalls, span):
    """Threads seen blocked on the same thing in consecutive samples through the
    span, longest first: (seconds, thread name, call, file)."""
    runs, last = {}, {}
    for r in stalls["blocked"]:
        if not span[0] - 1 <= r["t"] < span[1] + 1:
            continue
        for tid, name, _, stack, call, file in r["d"]:
            key = (tid, call, file, stack if not stalls["texts"].get(file) else None)
            began, seen = last.get(key, (r["t"], r["t"]))
            if r["t"] - seen > 0.8:
                began = r["t"]
            last[key] = (began, r["t"])
            held = r["t"] - began
            if held >= runs.get(key, (0,))[0]:
                runs[key] = (held, name, call, stalls["texts"].get(file) or "file not known")
    return sorted((v for v in runs.values() if v[0] > 0), reverse=True)


def stall_report(path, pause):
    """For each pause of one cell: the drives, the journal, the syncs and holds,
    and the blocked threads, with the unpaused rest of the window in brackets."""
    stalls = read_stalls(path)
    texts = stalls["texts"]
    groups = []
    for t in pause["slow"]:
        if groups and t - groups[-1][-1] <= PAUSE_CONTEXT_SECS:
            groups[-1].append(t)
        else:
            groups.append([t])
    calm = [(t, t + 1) for t in pause["rates"] if all(abs(t - s) > 1.5 for s in pause["slow"])]

    def share(spans, key):
        """key(blocked thread) -> how many were blocked so, on average."""
        seen = {}
        for r in stalls["blocked"]:
            if any(a <= r["t"] < b for a, b in spans):
                for x in r["d"]:
                    seen[key(x)] = seen.get(key(x), 0) + 1
        n = sum(b - a for a, b in spans) * 2
        return {k: v / n for k, v in seen.items()} if n else {}

    def place(x):
        return re.sub(r"\d+", "N", x[1]), x[4], texts.get(x[3]) or x[2]

    def per(x, n, scale=1.0, digits=1):
        return f"{x / n * scale:.{digits}f}" if n else "-"

    def drive(v, secs):
        return (per(v[WRITE_SECTORS], secs, 512 / 1e6), per(v[WRITES], secs, 1, 0), per(v[WRITE_MS], v[WRITES], 1, 2), per(v[FLUSHES], secs, 1, 0),
                per(v[FLUSH_MS], v[FLUSHES], 1, 2), per(v[READS], secs, 1, 0), per(v[READ_MS], v[READS], 1, 2), per(v[IN_FLIGHT], secs),
                per(v[BUSY_MS], secs, 0.1, 0))

    calm_secs, calm_drives, calm_extra = stall_rates(stalls, calm)
    calm_blocked = share(calm, place)
    out = []
    trim = trim_facts(path.parent)
    if trim:
        out += [f"Preparation: {trim}.", ""]
    for i, g in enumerate(groups, 1):
        span = (g[0], g[-1] + 1)
        secs, drives, extra = stall_rates(stalls, [span])
        when = datetime.datetime.fromtimestamp(g[0], datetime.timezone.utc).strftime("%H:%M:%S")
        out += [f"**Pause {i}** on {path.name.split('.')[0]}: {when} UTC, second {g[0] - pause['from']:.0f} of publishing, {span[1] - span[0]:.0f} s long, "
                f"{len(g)} of them under half rate. In brackets: the unpaused seconds of the same cell.", "",
                "| drive | write MB/s | writes/s | ms per write | flushes/s | ms per flush | reads/s | ms per read | in flight | busy % |", "|---" * 10 + "|"]
        for d, v in drives.items():
            if len(v) > FLUSH_MS:
                out.append(f"| {d} | " + " | ".join(f"{x} ({y})" for x, y in zip(drive(v, secs), drive(calm_drives.get(d, [0] * len(v)), calm_secs))) + " |")
        ended = [(span[0], span[1] + 1)]   # a wait is counted when it ends
        lines = []
        for label, name in (("holds", "felix_storage_raft_log_admit_wait_seconds"), ("syncs", "felix_storage_sync_duration_seconds")):
            n, total = metric_moved(stalls, name + "_count", ended), metric_moved(stalls, name + "_sum", ended)
            cn, ct = metric_moved(stalls, name + "_count", calm), metric_moved(stalls, name + "_sum", calm)
            lines.append(f"{label} that ended: {n:.0f}, {per(total, n, 1e3, 2)} ms each, {total:.1f} s in all "
                         f"({per(cn, calm_secs)} a second, {per(ct, cn, 1e3, 2)} ms each)")
        lines.append(f"how long those syncs took: {sync_spread(stalls, ended)}")
        lines.append(f"the same, unpaused: {sync_spread(stalls, calm)}")
        lines.append(f"journal: {per(extra['commits'], secs)} commits a second ({per(calm_extra['commits'], calm_secs)}), kernel's average commit time up to "
                     f"{max(extra['commit_ms'], default=0):.1f} ms ({max(calm_extra['commit_ms'], default=0):.1f})")
        moved = {k.removeprefix("felix_"): d for k in stalls["metrics"]
                 if re.search(r"slow|ceiling|fallback|roll|fail|recover|elect|reform|retention", k) and "{" not in k and not k.endswith(("_sum", "_count"))
                 and (d := metric_moved(stalls, k, ended)) > 0}
        lines.append("slow-path counters that moved: " + (", ".join(f"{k} +{d:g}" for k, d in sorted(moved.items())) or "none"))
        lines.append(f"every task on the host waiting for I/O {per(extra['full_us'], secs, 1e-4, 0)}% of the time ({per(calm_extra['full_us'], calm_secs, 1e-4, 0)}%), "
                     f"dirty up to {extra['dirty_mb']:.0f} MB ({calm_extra['dirty_mb']:.0f}), writeback up to {extra['writeback_mb']:.0f} MB ({calm_extra['writeback_mb']:.0f})")
        slowest = max((ms for t, ms in stalls["scrapes"] if span[0] <= t < span[1]), default=None)
        lines.append(f"slowest /metrics answer {slowest} ms" if slowest is not None else "/metrics did not answer")
        out += ["", *(f"- {x}" for x in lines), "", "| blocked, on average | thread | call | where, innermost first |", "|---" * 4 + "|"]
        top = sorted(share([span], place).items(), key=lambda kv: -kv[1])[:8]
        for (name, call, stack), n in top:
            frames = stack.split(" < ")
            where = " < ".join(frames[:STACK_FRAMES]) + (" < ..." if len(frames) > STACK_FRAMES else "")
            out.append(f"| {n:.1f} ({calm_blocked.get((name, call, stack), 0):.1f}) | {name} | {call or '-'} | {where.replace('|', '/')} |")
        if not top:
            out.append("| 0 | none | - | no thread was in uninterruptible sleep, so the wait was not in the kernel's I/O path |")
        files = share([span], lambda x: texts.get(x[5]) or "")
        named = sorted(((n, f) for f, n in files.items() if f), reverse=True)
        out += ["", f"Files with a blocked thread: {len(named)}; most often " + (", ".join(f"{f} ({n:.1f})" for n, f in named[:5]) or "none known") + "."]
        waits = longest_waits(stalls, span)
        out.append("Longest unbroken waits: " + ("; ".join(f"{s:.1f} s {name} {call} {file}" for s, name, call, file in waits[:5]) or "none over one sample") + ".")
        out.append("")
    log = stalls["stop"].get("kernel_log")
    if log:
        out += ["Kernel messages during the cell:", "", *(f"    {x}" for x in log[-20:]), ""]
    return out


def prewrite_report(pdir):
    """The plain write before the first cell: a verdict line, then each drive's
    rate every second. Its slow seconds are those under half of full speed."""
    out = []
    for path in sorted(pdir.glob("*.stall.jsonl.gz")):
        kv = kv_lines(pdir / path.name.replace(".stall.jsonl.gz", ".run.txt"))
        stalls = read_stalls(path)
        disks, host = stalls["start"].get("disks") or [], stalls["host"]
        lo, hi = float(kv.get("write.from", 0)), float(kv.get("write.to", 0))
        rows = []
        for p, q in zip(host, host[1:]):
            secs = q["t"] - p["t"]
            if lo + 1 <= p["t"] and q["t"] <= hi - 1 and secs > 0 and all(d in r["disk"] for d in disks for r in (p, q)):
                rows.append((p["t"], [[(b - a) / (1 if i == IN_FLIGHT else secs) for i, (a, b) in enumerate(zip(p["disk"][d], q["disk"][d]))] for d in disks]))
        if not rows:
            out += [f"{path.name}: no seconds recorded", ""]
            continue
        rate = [[v[WRITE_SECTORS] * 512 / 1e6 for v in vs] for _, vs in rows]
        full = full_speed([sum(r) for r in rate])
        slow = [i for i, r in enumerate(rate) if sum(r) < full / 2]
        out += [f"{int(kv.get('write.bytes', 0)) / 1e9:.0f} GB in {hi - lo:.0f} s, full speed {full:.0f} MB/s, slowest second {min(sum(r) for r in rate):.0f} MB/s; "
                + (f"{len(slow)} s under half of that, with no Felix running" if slow else "no second under half of that"), ""]
        out += [f"| second | MB/s | {' | '.join(f'{d} MB/s | {d} ms per write' for d in disks)} |", "|---|---|" + "---|---|" * len(disks)]
        for i, (t, vs) in enumerate(rows):
            total = f"{sum(rate[i]):.0f}"
            out.append(f"| {t - lo:.0f} | {f'**{total}**' if i in slow else total} | "
                       + " | ".join(f"{r:.0f} | {v[WRITE_MS] / v[WRITES] if v[WRITES] else 0:.2f}" for r, v in zip(rate[i], vs)) + " |")
        out.append("")
    return out or ["not recorded", ""]


def stall_check(cdir):
    """PASS, NOTE or FAIL lines: does this cell hold what a pause would need explained?"""
    lines = []

    def verdict(ok, what, detail, otherwise="FAIL"):
        lines.append(f"{'PASS' if ok else otherwise} {what}: {detail}")

    brokers = [p.name.split(".")[0] for p in sorted(cdir.glob("felixperf-broker-*.before.txt"))]
    for b in brokers or ["broker"]:
        path = cdir / f"{b}.stall.jsonl.gz"
        if not path.exists():
            verdict(False, b, "no stall record")
            continue
        s = read_stalls(path)
        start, stop, secs = s["start"], s["stop"], s["stop"].get("secs") or 0
        verdict(len(s["host"]) > 30 and bool(stop), f"{b} record", f"{len(s['host'])} seconds, {path.stat().st_size // 1024} KiB")
        verdict(start.get("can_read_stacks"), f"{b} kernel stacks", "readable" if start.get("can_read_stacks") else "not readable")
        disks = start.get("disks") or []
        verdict(disks and all(len(r["disk"].get(d, [])) > FLUSH_MS for r in s["host"] for d in disks), f"{b} drives",
                f"{' '.join(disks) or 'none'} under {' '.join(start.get('mount', [])[:1])}")
        verdict(start.get("jbd2") and all(r["jbd2"] for r in s["host"]), f"{b} journal", start.get("jbd2") or "not found")
        verdict("felix_storage_sync_duration_seconds_count" in s["metrics"], f"{b} metrics", f"{len(s['metrics'])} over {len(s['scrapes'])} scrapes")
        held = s["metrics"].get("felix_storage_raft_log_admit_wait_seconds_count", [(0, 0)])[-1][1]
        verdict(held == 0, f"{b} holds", f"{held:g} so far", "NOTE")
        total = sum(len(r["d"]) for r in s["blocked"])
        named = sum(1 for r in s["blocked"] for x in r["d"] if s["texts"].get(x[5]))
        verdict(bool(total), f"{b} blocked threads", f"in {len(s['blocked'])} of {stop.get('ticks')} samples, {named} of {total} with their file", "NOTE")
        cost = 100 * stop.get("cpu_secs", 0) / secs if secs else 100
        verdict(cost < 10, f"{b} sampler cost", f"{cost:.1f}% of one core")
    trim = trim_facts(cdir)
    verdict("not recorded" not in trim and "before publishing" in trim, "trim", trim or "not recorded")
    for note in lopsided(cdir, kv_lines(cdir / "meta.env")):
        verdict(False, "listeners", note, "NOTE")
    return lines


def ingress_at(rows, x):
    if "in_bytes" in rows[0]:
        return at(rows, "in_bytes", x) or 0.0
    keys = [k for k in rows[0] if (m := re.match(r"^port\.(\d+)\.bytes$", k)) and int(m.group(1)) in CLIENT_PORTS]
    return sum(at(rows, k, x) or 0.0 for k in keys)


def kv_lines(path):
    out = {}
    if not path.exists():
        return out
    for line in path.read_text(errors="replace").splitlines():
        line = line.strip()
        if "=" not in line or line.startswith(("!!", ">>")):
            continue
        key, value = line.split("=", 1)
        if " " in key:
            continue
        out[key] = value
    return out


def num(d, key):
    try:
        return float(d[key])
    except (KeyError, ValueError):
        return None


def delta(before, after, key):
    a, b = num(after, key), num(before, key)
    if a is None or b is None:
        return None
    # A counter that went backwards means the broker restarted mid-cell.
    return a - b if a >= b else None


def loadgen_json(path):
    """The instrument's result line: felix-loadgen's LOADGEN_JSON, or the
    NATS_BENCH_JSON that nats-agent reduces `nats bench` CSVs to, which uses
    the same key names (throughput_mb_s, throughput_msg_s, ack_latency_us)."""
    for line in reversed(path.read_text(errors="replace").splitlines()):
        for tag in ("LOADGEN_JSON ", "NATS_BENCH_JSON "):
            if line.startswith(tag):
                try:
                    return json.loads(line[len(tag):])
                except json.JSONDecodeError:
                    return None
    return None


def parse_args(args):
    toks = args.split()
    flags = {}
    for i, t in enumerate(toks):
        if t.startswith("--"):
            nxt = toks[i + 1] if i + 1 < len(toks) and not toks[i + 1].startswith("--") else "1"
            flags[t[2:]] = nxt
    return flags


def bound_listeners(before):
    """The client ports a broker had bound when the cell began."""
    return [int(p) for p in before.get("listen.ports", "").split(",") if p.isdigit() and int(p) in CLIENT_PORTS]


def listener_packets(cdir):
    """broker -> {client port: packets during the cell}, for brokers that bound
    several and have a count for every one of them."""
    out = {}
    for path in sorted(cdir.glob("felixperf-broker-*.before.txt")):
        b = path.name.split(".")[0]
        before, after = kv_lines(path), kv_lines(cdir / f"{b}.after.txt")
        got = {p: delta(before, after, f"port.{p}.pkts") for p in bound_listeners(before)}
        if len(got) > 1 and None not in got.values() and sum(got.values()):
            out[b] = got
    return out


def judged_for_listeners(meta):
    """A throughput cell. Left out: one publish in flight, where no listener is
    near its limit, and a stream kept to one shard, which has nothing to spread."""
    flags = parse_args(meta.get("args", ""))
    return flags.get("scenario") == "ingest" and flags.get("in-flight") != "1" and flags.get("shards") != "1"


def wanted_listeners(meta, before):
    """How many listeners the cell asked for, or None when nothing says."""
    want = meta.get("override.FELIX_QUIC_LISTENERS") or before.get("env.FELIX_QUIC_LISTENERS") or ""
    return int(want) if want.isdigit() and int(want) else None


def listener_gaps(cdir, meta):
    """What is missing to say how a throughput cell used the listeners it asked
    for. Without that the cell proves nothing, so each line spoils it."""
    if not judged_for_listeners(meta):
        return []
    paths = sorted(cdir.glob("felixperf-broker-*.before.txt"))
    out = [] if paths else ["no broker snapshot, so nothing says how the listeners were used"]
    for path in paths:
        b = path.name.split(".")[0]
        before, after = kv_lines(path), kv_lines(cdir / f"{b}.after.txt")
        ports, want = bound_listeners(before), wanted_listeners(meta, before)
        if want is None:
            out.append(f"{b}: nothing says how many listeners were asked for")
        elif len(ports) != want:
            out.append(f"{b}: bound {len(ports)} listeners, not the {want} asked for")
        elif want > 1:
            uncounted = [p for p in ports if delta(before, after, f"port.{p}.pkts") is None]
            if uncounted:
                out.append(f"{b}: no packet count for port {', '.join(map(str, uncounted))}")
            elif b not in listener_packets(cdir):
                out.append(f"{b}: no packets on any of its {want} listeners")
    return out


def lopsided(cdir, meta):
    """A line per broker whose busiest listener took too much of a throughput
    cell. One core reads a listener, so such a cell measures that core."""
    if not judged_for_listeners(meta):
        return []
    out = []
    for b, got in listener_packets(cdir).items():
        port, n = max(got.items(), key=lambda kv: kv[1])
        share, limit = n / sum(got.values()), 1 / len(got) + LISTENER_MARGIN
        if share > limit:
            out.append(f"{b}: port {port} took {100 * share:.0f}% of the packets over {len(got)} listeners (limit {100 * limit:.0f}%)")
    return out


def client_mode(meta, results):
    """plain (each publisher its own pooled client) or cluster (one client per
    generator), as the load generators reported it. pubsub reports its route:
    the cluster client publishes to the owner, a plain one to the entry broker."""
    ran = {"cluster" if j["cluster"] else "plain" for j in results if "cluster" in j}
    ran |= {{"owner": "cluster", "entry": "plain"}[j["publish_route"]] for j in results if j.get("publish_route") in ("owner", "entry")}
    return "/".join(sorted(ran)) or meta.get("client_mode", "")


def client_problems(cdir):
    meta = kv_lines(cdir / "meta.env")
    results = [j for g in meta.get("generators", "").split() if (p := cdir / f"{g}.run.txt").exists() and (j := loadgen_json(p))]
    want, ran = meta.get("client_mode"), client_mode({}, results)
    wrong = [f"the generators ran the {ran} client, not {want}"] if want in ("plain", "cluster") and ran not in ("", want) else []
    # An arm in LISTENER_REPORT_ONLY keeps a lopsided cell, with a note in the
    # summary. It needs the packet counts like any other: the note comes from them.
    return wrong + uncounted_appends(cdir, meta) + series_gaps(cdir, meta) + listener_gaps(cdir, meta) + (lopsided(cdir, meta) if meta.get("listener_check") != "report" else [])


def uncounted_appends(cdir, meta):
    """A durable cell that took in bytes and appended none, on a build nobody
    declared to be without the counter."""
    flags = parse_args(meta.get("args", ""))
    brokers = [p.name.split(".")[0] for p in sorted(cdir.glob("felixperf-broker-*.before.txt"))]
    stuck = append_stayed_zero(cdir, brokers, {k: flags.get(k, "") for k in ("stream", "scenario")})
    return [ZERO_APPEND] if stuck and not declared_no_counter(meta, broker_builds(cdir)) else []


def broker_builds(cdir):
    """The brokers' short commits, joined by commas."""
    refs = [kv_lines(p).get("bin.broker.ref", "").split()[1:2] for p in sorted(cdir.glob("felixperf-broker-*.before.txt"))]
    return ",".join(sorted({r[0][:12] for r in refs if r}))


def series_gaps(cdir, meta):
    """The brokers whose series did not come home, in a cell that recorded one."""
    if meta.get("series") != "1":
        return []
    brokers = [p.name.split(".")[0] for p in sorted(cdir.glob("felixperf-broker-*.before.txt"))]
    return [f"{b}: no series" for b in brokers
            if not (p := cdir / f"{b}.series.tsv").exists() or len(read_series(p)[1]) < 2]


def fsum(values):
    vals = [v for v in values if v is not None]
    return sum(vals) if vals else None


def fmax(values):
    vals = [v for v in values if v is not None]
    return max(vals) if vals else None


def cell_row(cdir, report=None):
    """The cell's row. A pause in it is written up at the end of `report`."""
    meta = kv_lines(cdir / "meta.env")
    if not meta:
        return None
    row = {"cell": cdir.name, "done": (cdir / "done").exists()}
    # A trial tag can sit inside a name as well as at its end (sweeps named
    # per trial); drop every one so a cell's trials share a group.
    trials = re.findall(r"-t(\d+)(?=-|$)", cdir.name)
    row["group"] = re.sub(r"-t\d+(?=-|$)", "", cdir.name)
    row["trial"] = int(trials[-1]) if trials else 1
    row["ref"] = meta.get("ref", "")
    row["arm"] = meta.get("arm", "")
    inv = cdir / "invalid.txt"
    row["invalid"] = "; ".join(inv.read_text(errors="replace").split("\n")).strip("; ") if inv.exists() else ""
    flags = parse_args(meta.get("args", ""))
    gens = meta.get("generators", "").split()
    row["generators"] = len(gens)
    for f in ("scenario", "stream", "payload-bytes", "batch", "in-flight", "concurrency", "keys", "fanout"):
        row[f.replace("-", "_")] = flags.get(f, "")
    row["loadgen_env"] = meta.get("loadgen_env", "").strip()
    overrides = {k[len("override."):]: v for k, v in meta.items() if k.startswith("override.")}
    for env, col in BASE_KNOBS.items():
        row[col] = overrides.get(env, "")
    row["other_overrides"] = " ".join(f"{k}={v}" for k, v in sorted(overrides.items()) if k not in BASE_KNOBS)

    brokers = sorted({p.name.split(".")[0] for p in cdir.glob("felixperf-broker-*.before.txt")})
    shas, appends, peaks, gbytes, syncs, sdur_s, sdur_c, bsum, bcnt = [], [], [], [], [], [], [], [], []
    fails, quorum, fwd, busy, cores, si, rcvbuf, inerr, active = [], [], [], [], [], [], [], [], []
    ports = {}
    listen = []
    for b in brokers:
        before = kv_lines(cdir / f"{b}.before.txt")
        after = kv_lines(cdir / f"{b}.after.txt")
        ref = before.get("bin.broker.ref", "")
        shas.append(ref.split()[1][:12] if len(ref.split()) > 1 else "")
        listen.append(before.get("listen.ports", ""))
        appends.append(num(after, "s.append_mb_s"))
        peaks.append(num(after, "s.append_peak_mb_s"))
        d = delta(before, after, "m.append_bytes")
        gbytes.append(d / 1e9 if d is not None else None)
        syncs.append(delta(before, after, "m.sync_total"))
        sdur_s.append(delta(before, after, "m.sync_dur_sum"))
        sdur_c.append(delta(before, after, "m.sync_dur_count"))
        bsum.append(delta(before, after, "m.sync_batch_sum"))
        bcnt.append(delta(before, after, "m.sync_batch_count"))
        fails.append(delta(before, after, "m.sync_failures"))
        quorum.append(delta(before, after, "m.quorum_failed"))
        fwd.append(delta(before, after, "m.forwarded"))
        active.append(num(after, "m.append_series_active"))
        busy.append(num(after, "s.cpu_busy"))
        cores.append(num(after, "s.proc_cores"))
        si.append(num(after, "s.cpu_si"))
        rcvbuf.append(delta(before, after, "udp.RcvbufErrors"))
        inerr.append(delta(before, after, "udp.InErrors"))
        for key in after:
            mp = re.match(r"^port\.(\d+)\.pkts$", key)
            if mp and int(mp.group(1)) in CLIENT_PORTS:
                d = delta(before, after, key)
                if d:
                    ports[int(mp.group(1))] = ports.get(int(mp.group(1)), 0) + d
    row["snap_append_mb_s"] = snap_rate(cdir, brokers)
    row["build_sha"] = ",".join(sorted(set(s for s in shas if s)))
    row["listen_ports"] = "|".join(listen)
    row["broker_append_mb_s"] = fsum(appends)
    row["broker_append_peak_mb_s"] = fsum(peaks)
    row["broker_append_gb"] = fsum(gbytes)
    row["active_logs"] = fsum(active)
    row["syncs"] = fsum(syncs)
    sc = fsum(sdur_c)
    row["sync_mean_ms"] = (fsum(sdur_s) / sc * 1e3) if sc else None
    bc = fsum(bcnt)
    row["sync_fanin"] = (fsum(bsum) / bc) if bc else None
    row["sync_failures"] = fsum(fails)
    row["quorum_failed"] = fsum(quorum)
    row["forwarded"] = fsum(fwd)
    row["broker_cpu_busy_max"] = fmax(busy)
    row["broker_proc_cores"] = fsum(cores)
    row["broker_cpu_si_max"] = fmax(si)
    row["udp_rcvbuf_errors"] = fsum(rcvbuf)
    row["udp_in_errors"] = fsum(inerr)
    total = sum(ports.values())
    row["port_share"] = " ".join(f"{p}:{100 * c / total:.0f}%" for p, c in sorted(ports.items())) if total else ""
    row["port_imbalance"] = (max(ports.values()) / min(ports.values())) if len(ports) > 1 else None

    row["listener_note"] = "; ".join(lopsided(cdir, meta)) if meta.get("listener_check") == "report" else ""
    problems = [p for p in client_problems(cdir) if p not in row["invalid"]]
    if problems:
        row["done"] = False
        row["invalid"] = "; ".join(filter(None, (row["invalid"], *problems)))

    results = []
    client_mb, client_msg, p50, p99, dp50, lcpu = [], [], None, None, None, []
    failed_sends, retries = [], []
    gp50 = gp99 = None
    gen_times, gen_rates, pub_secs = [], [], []
    for g in gens:
        run = cdir / f"{g}.run.txt"
        j = loadgen_json(run) if run.exists() else None
        lcpu.append(num(kv_lines(cdir / f"{g}.after.txt"), "s.cpu_busy"))
        rk = kv_lines(run)
        gs, ge = num(rk, "gen.start"), num(rk, "gen.end")
        if gs is not None and ge is not None:
            gen_times.append((gs, ge))
        if not j:
            continue
        results.append(j)
        failed_sends.append(j.get("failed_sends"))
        retries.append(j.get("publish_retries"))
        # pubsub is sized by record count, not time: how long it actually
        # published, so a run that is mostly drain is not read as steady.
        if j.get("scenario") == "pubsub" and j.get("publish_throughput_msg_s"):
            n = (j.get("warmup") or 0) + (j.get("total") or 0)
            pub_secs.append(n / j["publish_throughput_msg_s"])
        gen_rates.append((g, j.get("throughput_mb_s")))
        mb = j.get("throughput_mb_s")
        if mb is None and j.get("publish_throughput_msg_s") and j.get("payload_bytes"):
            mb = j["publish_throughput_msg_s"] * j["payload_bytes"] / 1e6
        client_mb.append(mb)
        client_msg.append(j.get("throughput_msg_s", j.get("publish_throughput_msg_s")))
        if p50 is None:
            lat = (j.get("ack_latency_us") or j.get("batch_ack_latency_us")
                   or (j.get("put") or {}).get("latency_us"))
            if lat:
                p50, p99 = lat.get("p50"), lat.get("p99")
            gl = (j.get("get") or {}).get("latency_us")
            if gl:
                gp50, gp99 = gl.get("p50"), gl.get("p99")
            dl = j.get("delivery_latency_us")
            if dl:
                dp50 = dl.get("p50")
    row["client_mode"] = client_mode(meta, results)
    row["failed_sends"], row["publish_retries"] = fsum(failed_sends), fsum(retries)
    row["client_mb_s"] = fsum(client_mb)
    row["client_msg_s"] = fsum(client_msg)
    row["lat_p50_us"], row["lat_p99_us"], row["delivery_p50_us"] = p50, p99, dp50
    row["get_p50_us"], row["get_p99_us"] = gp50, gp99
    row["loadgen_cpu_busy_max"] = fmax(lcpu)
    rates = [r for _, r in gen_rates if r]
    row["gen_mb_s"] = " ".join(f"{g.replace('felixperf-', '')}:{r:.0f}" for g, r in gen_rates if r is not None)
    row["gen_fairness"] = max(rates) / min(rates) if len(rates) > 1 else None
    row["gen_start_skew_s"] = (max(s for s, _ in gen_times) - min(s for s, _ in gen_times)) if gen_times else None
    row["gen_end_skew_s"] = (max(e for _, e in gen_times) - min(e for _, e in gen_times)) if gen_times else None
    series = {}
    na = total = 0
    for b in brokers:
        p = cdir / f"{b}.series.tsv"
        if p.exists():
            hz, rows, n = read_series(p)
            na += n
            total += n + len(rows)
            if len(rows) >= 2:
                series[b] = (hz, rows)
    # Rates interpolate across dropped samples; past a few percent a stall
    # could hide in the gaps, so the cell is flagged.
    row["ss_na_pct"] = 100 * na / total if total else None
    row["legacy"] = not series or len(series) < len(brokers)
    ss = {} if row["legacy"] else steady_state(series, gen_times if len(gen_times) == len(gens) else [])
    run_secs = max((e - st for st, e in gen_times), default=0)
    if pub_secs and run_secs and max(pub_secs) < 0.5 * run_secs:
        # The median second would be drain, reading as ~0. Quote the client.
        ss = {"ss_window": f"publish {max(pub_secs):.0f}s of {run_secs:.0f}s run; use client rates"}
    for k in SS_COLS:
        row[k] = ss.get(k)
    pause = find_pause(ss, "durable" in row["stream"] or row["stream"].startswith("nats"))
    row["paused_s"] = len(pause["slow"]) if pause else None
    if report is not None and pause and pause["slow"]:
        report += pause_report(cdir.name, series, pause)
        for path in sorted(cdir.glob("*.stall.jsonl.gz")):
            report += stall_report(path, pause)
    row["ss_records_s"], row["ss_payload_mb_s"] = records_rate(cdir, brokers, row)
    row["append_counter"] = ""
    stuck = append_stayed_zero(cdir, brokers, row)
    if stuck and not declared_no_counter(meta, row["build_sha"]):
        row["append_counter"] = "zero"
        row["done"] = False
        if ZERO_APPEND not in row["invalid"]:
            row["invalid"] = "; ".join(filter(None, (row["invalid"], ZERO_APPEND)))
    elif stuck:
        row["append_counter"] = "missing"
        # Left empty rather than zero, so nothing averages or compares them.
        for k in APPEND_COLS:
            row[k] = None
        accepted = row.get("ss_publish_mb_s")
        payload = num(row, "payload_bytes")
        row["ss_payload_mb_s"] = accepted
        row["ss_records_s"] = accepted * 1e6 / payload if accepted and payload else None
    row["results"] = sum(1 for g in gens if (cdir / f"{g}.run.txt").exists() and loadgen_json(cdir / f"{g}.run.txt"))
    return row


def declared_no_counter(meta, build_sha):
    """Whether the run, or whoever is summarizing it, said this cell's build
    has no append counter. build_sha is the brokers' short commits."""
    if meta.get("append_counter") == "none":
        return True
    builds = [meta.get("ref", ""), *filter(None, build_sha.split(","))]
    return any(b.startswith(r) or (len(b) >= 12 and r.startswith(b))
               for r in os.environ.get("NO_APPEND_COUNTER_REFS", "").split() for b in builds)


def append_stayed_zero(cdir, brokers, row):
    """A durable Felix cell whose brokers accepted publish bytes while their
    append counter stood still."""
    if "durable" not in row.get("stream", "") or row.get("scenario", "").startswith("nats"):
        return False
    appended, accepted = [], []
    for b in brokers:
        before = kv_lines(cdir / f"{b}.before.txt")
        after = kv_lines(cdir / f"{b}.after.txt")
        appended.append(delta(before, after, "m.append_bytes"))
        accepted.append(delta(before, after, "m.publish_bytes"))
    if None in appended or None in accepted:
        return False
    return sum(appended) == 0 and sum(accepted) > 0


def records_rate(cdir, brokers, row):
    """Steady-state records/s and payload MB/s: the steady append rate over
    the cell's mean appended record size (snapshot deltas of bytes over
    records), times the payload. Puts Felix and NATS on the same footing,
    since their stored records carry different per-record overhead. A NATS
    core cell appends nothing; its records come from what the server received."""
    db = dr = 0.0
    rate = row.get("ss_append_mb_s")
    keys = ("m.append_bytes", "m.append_records")
    if not rate and row.get("scenario", "").startswith("nats-core"):
        rate, keys = row.get("ss_ingress_mb_s"), ("m.publish_bytes", "m.publish_requests")
    for b in brokers:
        before = kv_lines(cdir / f"{b}.before.txt")
        after = kv_lines(cdir / f"{b}.after.txt")
        x, y = delta(before, after, keys[0]), delta(before, after, keys[1])
        if x is None or y is None:
            return None, None
        db += x
        dr += y
    try:
        payload = float(row.get("payload_bytes") or 0)
    except ValueError:
        payload = 0.0
    if not rate or not dr or not db:
        return None, None
    recs = rate * 1e6 / (db / dr)
    return recs, (recs * payload / 1e6 if payload else None)


# What an unfinished or invalid cell may still say about itself.
KEEP_UNDONE = {"cell", "done", "group", "trial", "ref", "arm", "invalid", "generators", "scenario", "stream", "payload_bytes",
               "batch", "in_flight", "concurrency", "keys", "fanout", "loadgen_env", *BASE_KNOBS.values(), "other_overrides",
               "build_sha", "failed_sends", "publish_retries", "client_mode", "paused_s", "listener_note"}

SS_COLS = ("ss_window", "ss_all_gens_secs", "ss_secs", "ss_steps", "ss_append_mb_s", "ss_ingress_mb_s",
           "ss_publish_mb_s", "ss_datagrams_s", "ss_drops_s", "ss_cores")

APPEND_COLS = ("ss_append_mb_s", "snap_append_mb_s", "broker_append_mb_s", "broker_append_peak_mb_s", "broker_append_gb")


def snap_rate(cdir, brokers):
    """Append MB/s from the before/after snapshots over the whole cell, the
    older and coarser measure, kept for comparison."""
    total, secs = 0.0, []
    for b in brokers:
        before = kv_lines(cdir / f"{b}.before.txt")
        after = kv_lines(cdir / f"{b}.after.txt")
        d = delta(before, after, "m.append_bytes")
        t0, t1 = num(before, "t"), num(after, "t")
        if d is None or t0 is None or t1 is None or t1 <= t0:
            return None
        total += d
        secs.append(t1 - t0)
    return total / max(secs) / 1e6 if secs else None


def cell_console_line(cdir):
    r = cell_row(cdir)
    if not r:
        return ""
    if r["invalid"]:
        return f"not valid: {r['invalid']}"
    old = f"sampler append {fmt(r['broker_append_mb_s'])}, snapshots {fmt(r['snap_append_mb_s'])}, client sum {fmt(r['client_mb_s'])} MB/s"
    fair = f"; gens {r['gen_mb_s']} (max/min {fmt(r['gen_fairness'], 2)})" if r["gen_mb_s"] else ""
    if r["paused_s"]:
        fair += f"; !! paused {r['paused_s']} s"
    if r["listener_note"]:
        fair += f"; listeners, not judged: {r['listener_note']}"
    if r["ss_na_pct"] and r["ss_na_pct"] > NA_FLAG_PCT:
        fair += f"; !! {r['ss_na_pct']:.0f}% of samples were failed scrapes"
    if r["append_counter"] == "missing" and r["ss_publish_mb_s"] is not None:
        return (
            f"no append counter: accepted publish {fmt(r['ss_publish_mb_s'])} MB/s, payload, not bytes on disk "
            f"({fmt(r['ss_records_s'], 0)} records/s), ingress {fmt(r['ss_ingress_mb_s'])} MB/s, "
            f"drops {fmt(r['ss_drops_s'], 0)}/s, cores {fmt(r['ss_cores'], 2)} over {fmt(r['ss_secs'], 0)}s "
            f"({r['ss_window']}){fair}; client sum {fmt(r['client_mb_s'])} MB/s"
        )
    if r["legacy"] or r["ss_append_mb_s"] is None:
        why = "legacy, no series" if r["legacy"] else f"no steady window ({r['ss_window']})"
        if not r["legacy"] and r["client_msg_s"]:
            why += f": client {fmt(r['client_msg_s'], 0)} msg/s"
        return f"{why}: {old}{fair}"
    return (
        f"steady append {fmt(r['ss_append_mb_s'])} MB/s ({fmt(r['ss_records_s'], 0)} records/s, "
        f"payload {fmt(r['ss_payload_mb_s'])} MB/s), ingress {fmt(r['ss_ingress_mb_s'])} MB/s, "
        f"drops {fmt(r['ss_drops_s'], 0)}/s, cores {fmt(r['ss_cores'], 2)} "
        f"over {fmt(r['ss_secs'], 0)}s of {fmt(r['ss_all_gens_secs'], 0)}s all-gens ({r['ss_window']}){fair}; "
        f"old: {old}"
    )


def fmt(v, digits=1):
    if v is None or v == "":
        return "-"
    if isinstance(v, float):
        return f"{v:.{digits}f}"
    return str(v)


def spread(vals):
    vals = [v for v in vals if v is not None]
    if not vals:
        return None, None
    mean = statistics.mean(vals)
    return mean, (100 * (max(vals) - min(vals)) / mean if mean and len(vals) > 1 else None)


def main():
    if len(sys.argv) > 2 and sys.argv[1] == "--kv":
        # Machine-readable steady-state numbers for the drivers; empty when there is no window.
        r = cell_row(Path(sys.argv[2]))
        if r and r["append_counter"] == "zero":
            print("append_counter=zero")
            return
        have = "ss_publish_mb_s" if r and r["append_counter"] else "ss_append_mb_s"
        if r and not r["legacy"] and r[have] is not None:
            for k in ("ss_append_mb_s", "ss_ingress_mb_s", "ss_drops_s", "ss_cores", "ss_publish_mb_s"):
                print(f"{k}={r[k] if r[k] is not None else ''}")
            if r["append_counter"]:
                print(f"append_counter={r['append_counter']}")
        return
    if len(sys.argv) > 2 and sys.argv[1] == "--declared-no-counter":
        cdir = Path(sys.argv[2])
        print("1" if declared_no_counter(kv_lines(cdir / "meta.env"), broker_builds(cdir)) else "0")
        return
    if len(sys.argv) > 2 and sys.argv[1] == "--cell":
        line = cell_console_line(Path(sys.argv[2]))
        if line:
            print(line)
        return
    if len(sys.argv) > 2 and sys.argv[1] == "--problems":
        for line in client_problems(Path(sys.argv[2])):
            print(line)
        return
    if len(sys.argv) > 2 and sys.argv[1] == "--listeners":
        for b, got in listener_packets(Path(sys.argv[2])).items():
            print(f"{b} " + " ".join(f"{p}:{100 * n / sum(got.values()):.0f}%" for p, n in sorted(got.items())))
        return
    if len(sys.argv) > 2 and sys.argv[1] == "--prewrite":
        print("\n".join(prewrite_report(Path(sys.argv[2]))))
        return
    if len(sys.argv) > 2 and sys.argv[1] == "--stall-check":
        print("\n".join(stall_check(Path(sys.argv[2]))))
        return
    root = Path(sys.argv[1] if len(sys.argv) > 1 else ".")
    pauses = []
    rows = [r for r in (cell_row(d, pauses) for d in sorted((root / "cells").glob("*")) if d.is_dir()) if r]
    if not rows:
        print(f"no cells under {root}/cells")
        return
    # A failed trial's rates look like results once they are in a table.
    rows = [r if r["done"] else {k: v if k in KEEP_UNDONE else None for k, v in r.items()} for r in rows]
    # The mark sits beside the rate it qualifies.
    cols = [c for c in rows[0] if c != "listener_note"]
    cols.insert(cols.index("ss_append_mb_s"), "listener_note")
    with open(root / "cells.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for r in rows:
            w.writerow({k: fmt(v, 3) if isinstance(v, float) else v for k, v in r.items()})

    groups = {}
    for r in rows:
        groups.setdefault(r["group"], []).append(r)
    lines = [f"# {root.name}", ""]
    sj = root / "session.json"
    if sj.exists():
        s = json.loads(sj.read_text())
        lines += [
            f"Session `{s.get('session')}`, tier {s.get('tier')}, {s.get('location')}; "
            f"brokers {s.get('broker_vm_size')} x{len((s.get('broker_ips') or '').split(','))}, "
            f"generators {s.get('loadgens')}; builds: {', '.join(s.get('builds') or []) or s.get('release_url') or s.get('release_tag')}; "
            f"loadgen {s.get('loadgen_spec')}; RTT ms {s.get('rtt_ms')}.",
            "",
        ]
    fio = []
    for p in sorted((root / "system").glob("*.fio.txt")):
        kv = kv_lines(p)
        for k, v in kv.items():
            if k.startswith("fio."):
                fio.append((p.name.split(".")[0], k[4:], v))
    if fio:
        lines += ["## Device baseline (fio, buffered write + fdatasync)", "", "| host | test | value |", "|---|---|---|"]
        lines += [f"| {h} | {k} | {v} |" for h, k, v in fio]
        lines.append("")
    lines += [
        "## Cells",
        "",
        *([
            "**Some durable cells have no append counter** (`of` reads `accepted (no append counter)`). "
            "Their MB/s is the publish payload the brokers accepted, not what they wrote to disk. Do not "
            "compare it with `append` rows; compare two builds on the `accepted MB/s` column instead, not `payload MB/s`, which for a build "
            "that counts appends includes every replica's copy.",
            "",
        ] if any(r.get("append_counter") == "missing" for r in rows) else []),
        "Append and ingress MB/s are steady state: the median one-second rate, summed over brokers, "
        "over the window every generator was running less its first and last 10% (10 s at most). Append counts "
        "record bytes (header included); ingress counts UDP bytes (IP/UDP headers included) on the "
        "client listener ports. Accepted is the publish payload the brokers took in, once however many "
        "replicas there are. Drops/s is UDP RcvbufErrors averaged over that window; cores is "
        "broker process CPU. Records/s and payload MB/s divide the steady append rate by the mean "
        "appended record size and multiply by the payload, so per-record overhead (Felix's record header, "
        "NATS's subject and metadata) does not count as throughput; compare systems on these. Fair is the fastest generator's MB/s over the slowest's. The old "
        "columns are the sampler's moving-counter append rate and the sum of client averages. "
        "MB/s is the stream's own rate, append when durable and ingress when in memory; `of` says which. "
        "`!! N% failed scrapes` marks a cell where over 5% of the broker samples were failed "
        "scrapes, so a stall could hide in the interpolation. "
        "`legacy` marks cells recorded without a series; `client only` marks pubsub cells that published for under "
        "half the run, where the client rate is the number. Spread is (max-min)/mean over trials. "
        "Client is the load generator's layout: `plain` gives each publisher a pooled client of its own, "
        "`cluster` shares one client per generator. Paused s counts, trial by trial, the seconds of the steady window in which the "
        "cell, or any one of its brokers, ran under half its full speed, the rate that one second in ten exceeds. `k of n trials` beside a rate counts the trials it comes from, "
        "when some have none.",
        "",
        "| cell | n | ref | knobs | MB/s (spread) | of | append MB/s | records/s | payload MB/s | ingress MB/s | accepted MB/s | drops/s | cores | fair | old append / client MB/s | p50 / p99 us | sync ms | fan-in | broker CPU % | gen CPU % | rcvbuf err | ports | client | paused s |",
        "|---" * 24 + "|",
    ]
    for g, rs in groups.items():
        ok = [r for r in rs if r["done"]]
        mode = "/".join(sorted({r["client_mode"] for r in rs if r["client_mode"]})) or "-"
        paused = " / ".join(fmt(r["paused_s"]) for r in rs)
        if not ok:
            why = "; ".join(sorted({r["invalid"] for r in rs if r["invalid"]})) or "did not finish"
            lines.append(f"| {g} | 0/{len(rs)} | {rs[0]['ref']} {rs[0]['arm']} | no valid trial: {why.replace('|', '/')} |" + " - |" * 18 + f" {mode} | {paused} |")
            continue
        use = ok
        bm, _ = spread([r["broker_append_mb_s"] for r in use])
        # The headline is what the stream does with the bytes: appended to the
        # log when durable, accepted when in memory (where append is always 0).
        durable = "durable" in str(use[0].get("stream") or "")
        metric, key = ("append", "ss_append_mb_s") if durable else ("ingress", "ss_ingress_mb_s")
        # One trial without the counter moves the whole group, so a mean never
        # mixes the two.
        if any(r["append_counter"] for r in use):
            metric, key = "accepted (no append counter)", "ss_publish_mb_s"
        legacy = all(r["legacy"] or r[key] is None for r in use)
        client_only = legacy and all(str(r["ss_window"] or "").startswith("publish ") for r in use)
        sa, ss = spread([r["ss_append_mb_s"] for r in use])
        sh, shs = spread([r[key] for r in use])
        have = sum(r[key] is not None for r in use)
        part = f"; {have} of {len(use)} trials" if have < len(use) else ""
        rr, _ = spread([r["ss_records_s"] for r in use])
        rp, _ = spread([r["ss_payload_mb_s"] for r in use])
        si, _ = spread([r["ss_ingress_mb_s"] for r in use])
        ac, _ = spread([r["ss_publish_mb_s"] for r in use])
        sd, _ = spread([r["ss_drops_s"] for r in use])
        sc, _ = spread([r["ss_cores"] for r in use])
        sf, _ = spread([r["gen_fairness"] for r in use])
        cm, _ = spread([r["client_mb_s"] for r in use])
        p50, _ = spread([r["lat_p50_us"] for r in use])
        p99, _ = spread([r["lat_p99_us"] for r in use])
        sm, _ = spread([r["sync_mean_ms"] for r in use])
        fi, _ = spread([r["sync_fanin"] for r in use])
        cpu, _ = spread([r["broker_cpu_busy_max"] for r in use])
        lcpu, _ = spread([r["loadgen_cpu_busy_max"] for r in use])
        rb = fsum([r["udp_rcvbuf_errors"] for r in use])
        r0 = use[0]
        na_max = fmax([r["ss_na_pct"] for r in use])
        na_note = f" !! {na_max:.0f}% failed scrapes" if na_max and na_max > NA_FLAG_PCT else ""
        if any(r["listener_note"] for r in use):
            na_note += " (one listener took most of it)"
        knobs = " ".join(
            f"{c}={r0[c]}" for c in ("listeners", "io_threads", "fsync", "ack_on_commit", "io_uring", "ingress_wait") if r0[c]
        )
        if r0["other_overrides"]:
            knobs += " " + r0["other_overrides"]
        if r0["loadgen_env"]:
            knobs += " client:" + r0["loadgen_env"]
        lines.append(
            f"| {g}{na_note} | {len(ok)}/{len(rs)} | {' '.join(filter(None, (r0['arm'], r0['ref'], r0['build_sha'])))} | {knobs} | "
            f"{('client only' if client_only else 'legacy') if legacy else f'{fmt(sh)} ({fmt(shs, 0)}%{part})'} | {metric} | {fmt(sa)} | {fmt(rr, 0)} | {fmt(rp)} | {fmt(si)} | {fmt(ac)} | {fmt(sd, 0)} | {fmt(sc, 2)} | {fmt(sf, 2)} | "
            f"{fmt(bm)} / {fmt(cm)} | {fmt(p50, 0)} / {fmt(p99, 0)} | {fmt(sm, 2)} | {fmt(fi)} | "
            f"{fmt(cpu, 0)} | {fmt(lcpu, 0)} | {fmt(rb, 0)} | {r0['port_share']} | {mode} | {paused} |"
        )
    lines.append("")
    notes = [f"- {r['cell']}: {r['listener_note']}" for r in rows if r["listener_note"]]
    if notes:
        lines += ["Cells marked `one listener took most of it` stand because that is how their version's client works, or because no rate "
                  "is taken from them. One core reads a listener, so their rates are that client's, not all the broker could take:", "", *notes, ""]
    rejected = [(r["cell"], r["invalid"]) for r in rows if r["invalid"]]
    # cells.sh moves an earlier try aside, named with the time, when the cell runs again.
    earlier = [(d.name, "; ".join((d / "invalid.txt").read_text(errors="replace").split("\n")).strip("; ") if (d / "invalid.txt").exists() else "")
               for d in sorted((root / "cells-invalid").glob("*")) if d.is_dir()]
    unfinished = sum(not r["done"] and not r["invalid"] for r in rows)
    lines += [
        "## Rejected cells",
        "",
        f"{len(rejected) + len(earlier)} rejected: {len(rejected)} in the table above without a figure, {len(earlier)} earlier "
        f"{'try' if len(earlier) == 1 else 'tries'} of a cell that ran again. {unfinished} did not finish.",
        "",
        *(f"- {name}: {why or 'no reason recorded'}" for name, why in rejected + earlier),
        *([""] if rejected or earlier else []),
    ]
    if pauses:
        lines += [
            "## Mid-run pauses",
            "",
            "Seconds in which the cell, or any one of its brokers, ran under half its full speed (the rate one second in ten exceeds) are bold; `second` counts from when publishing began. Disk figures are summed over "
            "the disks under `/data`, busy is their average. A hold (a Raft leader keeping writes back) or a sync is counted in the "
            "second it ends, so a long one shows after the pause it caused. `-` is a figure this run or build does not have.",
            "",
            *pauses,
        ]
    if (root / "prewrite").is_dir():
        prep = root / "system" / "final-prep.txt"
        trimmed = re.search(r"\((\d+) bytes\) trimmed", prep.read_text()) if prep.exists() else None
        lines += [
            "## Pre-write",
            "",
            "Large sequential writes with Felix stopped, before the first cell, because the first pause seen came after 312 GB of "
            "durable cells. This is not the history of the run that paused: that was many cells, each with its own trim and syncs. "
            + (f"The trim after it freed {int(trimmed[1]) / 1e9:.0f} GB." if trimmed else "What the trim after it freed is not recorded."),
            "",
            *prewrite_report(root / "prewrite"),
        ]
    (root / "summary.md").write_text("\n".join(lines))
    print(f">> {root / 'cells.csv'} ({len(rows)} rows), {root / 'summary.md'} ({len(groups)} groups)")


if __name__ == "__main__":
    main()
