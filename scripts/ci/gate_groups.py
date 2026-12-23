#!/usr/bin/env python3
"""Judge the groups-per-broker part of the no-regression gate (docs/release-gate.md, cell 10).

  gate_groups.py CELL_DIR OUT_DIR --engine raft --small N --large N --small-cpu P --large-cpu P
                 --over-baseline-mb MB --kill-add-mb MB --harness-ms MS --shipped-ms MS

CELL_DIR holds `<side>-<shards>.json` from gate-groups-cell.sh, `side` being `head` or `baseline`,
run at the harness's sync interval, and `<side>-<shards>-sync<MS>.json`, run at the shipped one.
The idle CPU verdict comes from the shipped run; the harness run's idle CPU is only reported.
Everything else is judged on the harness run. A file that ran at another interval stops the judge.
Writes OUT_DIR/result.json and OUT_DIR/section.md. A check that was not measured is
`unavailable`, never `pass`; a head trial that did not produce a file is a `fail`.
"""
import argparse
import json
import pathlib
import sys


def read(path, sync_ms):
    cell = json.loads(path.read_text(encoding="utf-8"))
    if cell.get("sync_ms") != sync_ms:
        raise SystemExit(f"{path.name}: ran at sync interval {cell.get('sync_ms')} ms, expected {sync_ms} ms")
    return cell


def load(root, side, shards, sync_ms, tag=""):
    path = pathlib.Path(root) / f"{side}-{shards}{tag}.json"
    return read(path, sync_ms) if path.exists() else None


def trials(root, side, shards, sync_ms, tag=""):
    """Every trial of one side and size, round 1 first: `<side>-<shards><tag>.json`, then `-r2`, `-r3`."""
    base = pathlib.Path(root)
    stem = f"{side}-{shards}{tag}"
    out = []
    for path in [base / f"{stem}.json"] + sorted(base.glob(f"{stem}-r*.json")):
        if path.exists():
            cell = read(path, sync_ms)
            if not cell.get("failed") and cell.get("rss_kb"):
                out.append(cell)
    return out


def paired_table(root, sizes, harness_ms, shipped_ms):
    """Per-trial resident memory and CPU, head against baseline, trial by trial."""
    rows = ["", "### Trials", "",
            f"| Members | Trial | Head RSS MB at {harness_ms} ms (per broker) | Baseline RSS MB at {harness_ms} ms "
            f"| Head/baseline RSS | Head CPU % at {shipped_ms} ms | Baseline CPU % at {shipped_ms} ms "
            f"| Head CPU % at {harness_ms} ms | Baseline CPU % at {harness_ms} ms |",
            "|---|---|---|---|---|---|---|---|---|"]
    rss = lambda c: [mb(v) for v in c["rss_kb"]] if c else None
    fmt = lambda v: " ".join(f"{x:.0f}" for x in v) if v else "none"
    cpu = lambda c: " ".join(f"{x:.2f}" for x in c["cpu_percent"]) if c else "none"
    for shards in sizes:
        h, b = (trials(root, side, shards, harness_ms) for side in ("head", "baseline"))
        hs, bs = (trials(root, side, shards, shipped_ms, f"-sync{shipped_ms}") for side in ("head", "baseline"))
        for i in range(max(map(len, (h, b, hs, bs)))):
            hc, bc, hsc, bsc = (t[i] if i < len(t) else None for t in (h, b, hs, bs))
            hr, br = rss(hc), rss(bc)
            ratio = f"{mean(hr) / mean(br):.3f}" if hr and br else "n/a"
            rows.append(f"| {shards} | {i + 1} | {fmt(hr)} | {fmt(br)} | {ratio} "
                        f"| {cpu(hsc)} | {cpu(bsc)} | {cpu(hc)} | {cpu(bc)} |")
    return rows


def mb(kb):
    return kb / 1024.0


def mean(values):
    return sum(values) / len(values)


# Idle CPU on a shared runner moves by a few percent between runs, so head must exceed v0.7 by more.
CPU_NOISE_FACTOR = 1.25


def check(name, status, detail):
    return {"name": name, "status": status, "detail": detail}


def formed(cell, shards, side):
    """Availability: the time until every group has some leader. A trial that never got there fails."""
    name = f"{shards}: every group has a leader ({side})"
    bad = "fail" if side == "head" else "unavailable"
    if cell is None:
        return check(name, bad, "the trial produced no result")
    if cell.get("failed"):
        return check(name, bad, f"no, after {cell['up_secs']} s: {cell.get('reason', '')}")
    seen = (cell.get("census") or {}).get("total", 0)
    if seen < shards:
        return check(name, bad, f"census saw {seen} of {shards} groups")
    return check(name, "reported", f"yes after {cell['avail_secs']} s (census of {seen} groups, slowest sweep "
                 f"{cell['census'].get('sweep_ms_max', '?')} ms); settle took {cell['settle_secs']} s"
                 + ("" if cell.get("settled") else ", cap reached"))


def unsettled(cell, baseline=False):
    """Why this side's idle sample cannot be used, or None. A sample taken while CPU was still moving decides
    nothing, and nor does a v0.7 sample from a cluster that never led every group as placed (a head
    that did not fails on `balanced`)."""
    if cell is None or cell.get("failed"):
        return None
    if not cell.get("settled"):
        return f"{cell.get('side', 'trial')} not settled in {cell['settle_secs']} s"
    if not cell.get("rss_kb"):
        return f"{cell.get('side', 'trial')} gave no resident-memory reading"
    if baseline and cell.get("balanced_secs") is None:
        return "v0.7 never led every group as placed"
    return None


def balanced(cell, shards):
    """Balance: the time until every group is led by the broker placement names (head only)."""
    name = f"{shards}: every group led by its placed leader"
    secs = cell.get("balanced_secs")
    if secs is not None:
        return check(name, "pass", f"after {secs} s (every group had a leader after {cell['avail_secs']} s)")
    c = cell.get("census") or {}
    return check(name, "fail", f"{c.get('total', 0) - c.get('placed', 0)} of {c.get('total', '?')} groups "
                 f"not led by the placed leader at the bound ({c.get('serving', '?')} were served)")


def slower(head, base, shards):
    """Head's time until every group has a leader against v0.7's in the same job: over 2x fails."""
    name = f"{shards}: time until every group has a leader at most 2x v0.7's"
    if base is None or base.get("failed"):
        return check(name, "unavailable", "the v0.7 baseline did not form, so there is nothing to compare")
    ratio = head["avail_secs"] / max(base["avail_secs"], 1)
    return check(name, "pass" if ratio <= 2 else "fail",
                 f"head {head['avail_secs']} s, v0.7 {base['avail_secs']} s ({ratio:.2f}x)")


def cpu_shown(head, base):
    shown = "head " + ", ".join(f"{c:.2f}%" for c in head["cpu_percent"])
    if base is not None and not base.get("failed"):
        shown += "; v0.7 " + ", ".join(f"{c:.2f}%" for c in base["cpu_percent"])
    return shown


def cpu_check(head, base, shards, cpu_limit):
    """Idle CPU passes under the absolute bound. Over it, it fails only when v0.7 in the same job is
    quieter by more than CPU_NOISE_FACTOR; otherwise the runner was not idle and a dedicated runner decides."""
    top = max(head["cpu_percent"])
    shown = cpu_shown(head, base)
    name = f"{shards}: idle CPU per broker under {cpu_limit}% of one core at {head['sync_ms']} ms sync interval"
    why = unsettled(head) or (unsettled(base, baseline=True) if base is not None and top >= cpu_limit else None)
    if why:
        return check(name, "unavailable", f"{why}; {shown}")
    if top < cpu_limit:
        return check(name, "pass", shown)
    if base is None or base.get("failed"):
        return check(name, "unavailable", f"{shown}; over the bound and no v0.7 run to compare; decided on a dedicated runner")
    floor = max(base["cpu_percent"])
    if top > floor * CPU_NOISE_FACTOR:
        return check(name, "fail", f"{shown}; over the bound and more than {CPU_NOISE_FACTOR}x v0.7's busiest")
    return check(name, "unavailable", f"{shown}; runner not idle, v0.7 at {floor:.1f}%; decided on a dedicated runner")


def idle_cpu_checks(shipped_head, shipped_base, head, base, shards, cpu_limit, shipped_ms, harness_ms):
    """The verdict on idle CPU, from the run at the shipped sync interval, and the harness interval's
    figure beside it with no verdict."""
    out = []
    for cell, side in ((shipped_head, "head"), (shipped_base, "baseline")):
        c = formed(cell, shards, side)
        out.append(dict(c, name=f"{c['name']} at {shipped_ms} ms sync interval"))
    if shipped_head is not None and not shipped_head.get("failed"):
        placed = balanced(shipped_head, shards)
        out.append(dict(placed, name=f"{placed['name']} at {shipped_ms} ms sync interval"))
        usable = shipped_base if shipped_base is None or not shipped_base.get("failed") else None
        out.append(cpu_check(shipped_head, usable, shards, cpu_limit))
    if head is None or head.get("failed") or not head.get("cpu_percent"):
        shown = "not measured"
    else:
        shown = cpu_shown(head, base)
        notes = [w for w in (unsettled(head), unsettled(base, baseline=True)) if w]
        shown = "; ".join([shown] + notes)
    out.append(check(f"{shards}: idle CPU per broker at {harness_ms} ms sync interval (not judged)", "reported", shown))
    return out


def at_interval(checks, cell):
    """Name the sync interval in every figure taken from this run."""
    ms = (cell or {}).get("sync_ms")
    return [dict(c, detail=f"{c['detail']} (sync interval {ms} ms)") for c in checks] if ms else checks


def small_checks(head, base, shards, over_mb):
    return at_interval(_small_checks(head, base, shards, over_mb), head)


def _small_checks(head, base, shards, over_mb):
    lead = [formed(head, shards, "head"), formed(base, shards, "baseline")]
    if head is None or head.get("failed"):
        return lead
    lead += [slower(head, base, shards), balanced(head, shards)]
    if base is not None and base.get("failed"):
        base = None
    return lead + _small(head, base, shards, over_mb)


def _small(head, base, shards, over_mb):
    out = []
    if base is None:
        out.append(check(
            f"{shards}: resident memory per broker at most {over_mb} MB over v0.7",
            "unavailable", "the v0.7 baseline trial did not run",
        ))
        return out
    why = unsettled(head) or unsettled(base, baseline=True)
    if why:
        out.append(check(f"{shards}: resident memory per broker at most {over_mb} MB over v0.7", "unavailable", why))
        return out
    floor = mean(base["rss_kb"])
    adds = [mb(r - floor) for r in head["rss_kb"]]
    out.append(check(
        f"{shards}: resident memory per broker at most {over_mb} MB over v0.7",
        "pass" if max(adds) <= over_mb else "fail",
        f"head {', '.join(f'{mb(r):.0f}' for r in head['rss_kb'])} MB; v0.7 "
        f"{', '.join(f'{mb(r):.0f}' for r in base['rss_kb'])} MB (mean {mb(floor):.0f}); "
        f"adds {', '.join(f'{a:+.0f}' for a in adds)} MB",
    ))
    return out


def large_checks(head, base, shards, kill_mb):
    return at_interval(_large_checks(head, base, shards, kill_mb), head)


def _large_checks(head, base, shards, kill_mb):
    lead = [formed(head, shards, "head"), formed(base, shards, "baseline")]
    if head is None or head.get("failed"):
        return lead
    lead += [slower(head, base, shards), balanced(head, shards)]
    if base is not None and base.get("failed"):
        base = None
    return lead + _large(head, base, shards, kill_mb)


def _large(head, base, shards, kill_mb):
    out = []
    total = f"head total {mb(sum(head.get('rss_kb') or [0])):.0f} MB idle"
    if base is not None:
        total += f"; v0.7 total {mb(sum(base['rss_kb'])):.0f} MB idle"
    out.append(check(f"{shards}: total memory (reported)", "reported", total))
    name = f"{shards}: Raft adds under {kill_mb} MB per broker with one broker killed under load"
    killed = head.get("killed")
    why = unsettled(head) or unsettled(base, baseline=True)
    if base is None:
        out.append(check(name, "unavailable", "the v0.7 baseline trial did not run"))
    elif why:
        out.append(check(name, "unavailable", why))
    elif not killed:
        out.append(check(name, "unavailable", "the kill-under-load phase did not run"))
    else:
        floor = mean(base["rss_kb"])
        adds = [mb(r - floor) for r in killed["survivor_peak_rss_kb"]]
        out.append(check(
            name, "pass" if max(adds) < kill_mb else "fail",
            f"survivors' peak {', '.join(f'{mb(r):.0f}' for r in killed['survivor_peak_rss_kb'])} MB "
            f"against v0.7 idle mean {mb(floor):.0f} MB; adds {', '.join(f'{a:+.0f}' for a in adds)} MB",
        ))
    return out


def verdict(checks):
    statuses = [c["status"] for c in checks if c["status"] != "reported"]
    if "fail" in statuses:
        return "fail"
    return "unavailable" if "unavailable" in statuses or not statuses else "pass"


def main(argv):
    p = argparse.ArgumentParser()
    p.add_argument("cells")
    p.add_argument("out")
    p.add_argument("--engine", default="raft")
    p.add_argument("--small", type=int, required=True)
    p.add_argument("--large", type=int, required=True)
    p.add_argument("--small-cpu", type=float, required=True)
    p.add_argument("--large-cpu", type=float, required=True)
    p.add_argument("--over-baseline-mb", type=float, required=True)
    p.add_argument("--kill-add-mb", type=float, required=True)
    p.add_argument("--harness-ms", type=int, required=True)
    p.add_argument("--shipped-ms", type=int, required=True)
    a = p.parse_args(argv)

    checks = []
    for shards, limit, rest, bound in ((a.small, a.small_cpu, small_checks, a.over_baseline_mb),
                                       (a.large, a.large_cpu, large_checks, a.kill_add_mb)):
        head, base = (load(a.cells, side, shards, a.harness_ms) for side in ("head", "baseline"))
        shipped = [load(a.cells, side, shards, a.shipped_ms, f"-sync{a.shipped_ms}") for side in ("head", "baseline")]
        checks += idle_cpu_checks(*shipped, head, base, shards, limit, a.shipped_ms, a.harness_ms)
        checks += rest(head, base, shards, bound)
    status = verdict(checks)
    bad = [c for c in checks if c["status"] in ("fail", "unavailable")]
    summary = {"pass": "every check measured and within its bound",
               "fail": "; ".join(c["name"] for c in checks if c["status"] == "fail"),
               "unavailable": "not measured: " + "; ".join(c["name"] for c in bad)}[status]
    out = pathlib.Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    (out / "result.json").write_text(json.dumps(
        {"part": "groups", "engine": a.engine, "status": status, "summary": summary,
         "checks": checks}), encoding="utf-8")
    lines = [f"### 6. Groups per broker: {status}", "",
             "Three brokers, RF 3, idle, resident memory and CPU read from `/proc` per broker. "
             "A hosted runner screens for gross failures: time and CPU are judged against v0.7 "
             "measured in the same job, and deciding numbers come from a dedicated runner.", "",
             f"Idle CPU is judged on a run at the shipped {a.shipped_ms} ms sync interval. Every other check, "
             f"and the idle CPU marked not judged, is from a run at the harness's {a.harness_ms} ms.", "",
             "| Check | Status | Measured |", "|---|---|---|"]
    lines += [f"| {c['name']} | {c['status']} | {c['detail']} |" for c in checks]
    lines += paired_table(a.cells, [a.small, a.large], a.harness_ms, a.shipped_ms)
    lines += ["", "10,000 members are not measured on a hosted runner."]
    (out / "section.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
