#!/usr/bin/env python3
"""Judge the groups-per-broker part of the no-regression gate (docs/release-gate.md, cell 10).

  gate_groups.py CELL_DIR OUT_DIR --engine raft --small N --large N --small-cpu P --large-cpu P
                 --over-baseline-mb MB --kill-add-mb MB

CELL_DIR holds `<side>-<shards>.json` from gate-groups-cell.sh, `side` being `head` or `baseline`.
Writes OUT_DIR/result.json and OUT_DIR/section.md. A check that was not measured is
`unavailable`, never `pass`; a head trial that did not produce a file is a `fail`.
"""
import argparse
import json
import pathlib
import sys


def load(root, side, shards):
    path = pathlib.Path(root) / f"{side}-{shards}.json"
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None


def trials(root, side, shards):
    """Every trial of one side and size, round 1 first: `<side>-<shards>.json`, then `-r2`, `-r3`."""
    base = pathlib.Path(root)
    paths = [base / f"{side}-{shards}.json"] + sorted(base.glob(f"{side}-{shards}-r*.json"))
    out = []
    for path in paths:
        if path.exists():
            cell = json.loads(path.read_text(encoding="utf-8"))
            if not cell.get("failed") and cell.get("rss_kb"):
                out.append(cell)
    return out


def paired_table(root, sizes):
    """Per-trial resident memory and CPU, head against baseline, trial by trial."""
    rows = ["", "### Trials", "",
            "| Members | Trial | Head RSS MB (per broker) | Baseline RSS MB | Head/baseline RSS | Head CPU % | Baseline CPU % |",
            "|---|---|---|---|---|---|---|"]
    rss = lambda c: [mb(v) for v in c["rss_kb"]] if c else None
    fmt = lambda v: " ".join(f"{x:.0f}" for x in v) if v else "none"
    cpu = lambda c: " ".join(f"{x:.2f}" for x in c["cpu_percent"]) if c else "none"
    for shards in sizes:
        h, b = trials(root, "head", shards), trials(root, "baseline", shards)
        for i in range(max(len(h), len(b))):
            hc, bc = (h[i] if i < len(h) else None), (b[i] if i < len(b) else None)
            hr, br = rss(hc), rss(bc)
            ratio = f"{mean(hr) / mean(br):.3f}" if hr and br else "n/a"
            rows.append(f"| {shards} | {i + 1} | {fmt(hr)} | {fmt(br)} | {ratio} | {cpu(hc)} | {cpu(bc)} |")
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


def unsettled(cell):
    """Why this side's idle sample cannot be used, or None. A sample taken while CPU was still moving decides nothing."""
    if cell is None or cell.get("failed"):
        return None
    if not cell.get("settled"):
        return f"{cell.get('side', 'trial')} not settled in {cell['settle_secs']} s"
    if not cell.get("rss_kb"):
        return f"{cell.get('side', 'trial')} gave no resident-memory reading"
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


def cpu_check(head, base, shards, cpu_limit):
    """Idle CPU passes under the absolute bound. Over it, it fails only when v0.7 in the same job is
    quieter by more than CPU_NOISE_FACTOR; otherwise the runner was not idle and a dedicated runner decides."""
    top = max(head["cpu_percent"])
    shown = "head " + ", ".join(f"{c:.2f}%" for c in head["cpu_percent"])
    name = f"{shards}: idle CPU per broker under {cpu_limit}% of one core"
    if base is not None and not base.get("failed"):
        shown += "; v0.7 " + ", ".join(f"{c:.2f}%" for c in base["cpu_percent"])
    why = unsettled(head) or (unsettled(base) if base is not None and top >= cpu_limit else None)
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


def small_checks(head, base, shards, cpu_limit, over_mb):
    lead = [formed(head, shards, "head"), formed(base, shards, "baseline")]
    if head is None or head.get("failed"):
        return lead
    lead += [slower(head, base, shards), balanced(head, shards)]
    if base is not None and base.get("failed"):
        base = None
    return lead + _small(head, base, shards, cpu_limit, over_mb)


def _small(head, base, shards, cpu_limit, over_mb):
    out = [cpu_check(head, base, shards, cpu_limit)]
    if base is None:
        out.append(check(
            f"{shards}: resident memory per broker at most {over_mb} MB over v0.7",
            "unavailable", "the v0.7 baseline trial did not run",
        ))
        return out
    why = unsettled(head) or unsettled(base)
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


def large_checks(head, base, shards, cpu_limit, kill_mb):
    lead = [formed(head, shards, "head"), formed(base, shards, "baseline")]
    if head is None or head.get("failed"):
        return lead
    lead += [slower(head, base, shards), balanced(head, shards)]
    if base is not None and base.get("failed"):
        base = None
    return lead + _large(head, base, shards, cpu_limit, kill_mb)


def _large(head, base, shards, cpu_limit, kill_mb):
    out = [cpu_check(head, base, shards, cpu_limit)]
    total = f"head total {mb(sum(head.get('rss_kb') or [0])):.0f} MB idle"
    if base is not None:
        total += f"; v0.7 total {mb(sum(base['rss_kb'])):.0f} MB idle"
    out.append(check(f"{shards}: total memory (reported)", "reported", total))
    name = f"{shards}: Raft adds under {kill_mb} MB per broker with one broker killed under load"
    killed = head.get("killed")
    why = unsettled(head) or unsettled(base)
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
    a = p.parse_args(argv)

    checks = small_checks(load(a.cells, "head", a.small), load(a.cells, "baseline", a.small),
                          a.small, a.small_cpu, a.over_baseline_mb)
    checks += large_checks(load(a.cells, "head", a.large), load(a.cells, "baseline", a.large),
                           a.large, a.large_cpu, a.kill_add_mb)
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
             "| Check | Status | Measured |", "|---|---|---|"]
    lines += [f"| {c['name']} | {c['status']} | {c['detail']} |" for c in checks]
    lines += paired_table(a.cells, [a.small, a.large])
    lines += ["", "10,000 members are not measured on a hosted runner."]
    (out / "section.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
