#!/usr/bin/env python3
"""Check the shipped Grafana dashboard and Prometheus alert rules against the code.

A dashboard panel that queries a metric nobody registers stays empty forever and
looks like "no traffic". So every `felix_*` name in deploy/observability/ has to
appear as a string literal in non-test Rust under crates/ or services/.

Registered is not enough: a metric can be recorded only by code a broker no
longer runs, which leaves the alert that reads it unable to fire. So each name
must also be recorded in some file outside NOT_ON_A_BROKER. Recorded means the
name, or a constant holding it from any crate, is the first argument of a
counter!, gauge! or histogram! call (or its t_ form), or is passed to one of the
functions in RECORDERS. The check does not follow calls: a recording site in
code nothing runs, outside those files, still counts.

Also checks that:
  * the chart's copy of the rules is byte-identical to the shipped file,
  * every alert carries a runbook_url that points at a real docs page and, when
    it names a heading, at a heading that exists,
  * a metric the code records only through the telemetry-gated t_*! macros is
    named only in the allowlist below, which the docs call telemetry-only,
  * the Markdown page production.md names only registered metrics too,
  * no query uses `_bucket`: the exporter renders histograms as summaries
    (quantile series plus _sum and _count) except the few it is given buckets for.

Uses PyYAML to read the rules when it is installed (the Helm job has it). Without
it, a small line reader handles the shipped one-line `expr:` form and a
block-scalar `expr` is refused, so the check still runs in the Rust CI job with
the other docs:evidence checks.
"""

from __future__ import annotations

import json
import pathlib
import re
import sys

try:
    import yaml
except ImportError:  # the fallback reader below covers the shipped shape
    yaml = None

ROOT = pathlib.Path(__file__).resolve().parent.parent
OBS = ROOT / "deploy" / "observability"
RULES = OBS / "prometheus" / "felix-alerts.yaml"
DASHBOARD = OBS / "grafana" / "felix-dashboard.json"
CHART_RULES = ROOT / "deploy" / "helm" / "felix" / "files" / "felix-alerts.yaml"
DOCS = ROOT / "docs-site" / "src" / "content" / "docs"
DOCS_HOST = "https://docs.getfelix.dev"
GUIDE = DOCS / "deployment" / "production.md"

# Recorded only on builds with the `telemetry` feature. A default build never
# exports them, so each use has to say so (dashboard panel descriptions and the
# guide's text do).
TELEMETRY_ONLY_OK = {"felix_publish_latency_ms", "felix_broker_ingress_queue_depth"}
# Files that read metrics by name without registering them.
CONSUMERS = ("bin/soak/",)

# The record log. Every shard a broker serves keeps its log as Raft frames, so
# nothing recorded only here ever reaches a broker's /metrics.
NOT_ON_A_BROKER = (
    "crates/server/felix-storage/src/disk_log.rs",
    "crates/server/felix-storage/src/disk_log/",
    "crates/server/felix-storage/src/segment/writer.rs",
)

NAME = re.compile(r"\bfelix_[a-z0-9_]+")
LITERAL = re.compile(r'"(felix_[a-z0-9_]+)"')
TELEMETRY_MACRO = re.compile(r't_(?:counter|gauge|histogram)!\(\s*"(felix_[a-z0-9_]+)"')
CONST = re.compile(r'\bconst\s+([A-Z][A-Z0-9_]*)\s*:\s*&(?:\'static\s+)?str\s*=\s*"(felix_[a-z0-9_]+)"')
COMMENT = re.compile(r"^\s*//.*$", flags=re.M)
# Functions that take a metric's name and record it.
RECORDERS = (
    "QueueBytes::new",
    "decrement_depth",
    "enqueue_with_policy",
    "reset_local_depth_only",
)
METRIC = r'(?:"(felix_[a-z0-9_]+)"|(?:\w+::)*([A-Z][A-Z0-9_]*)\b)'
RECORDED = re.compile(r"\b(?:t_)?(?:counter|gauge|histogram)!\s*[({\[]\s*" + METRIC)
PASSED = re.compile(r"\b(?:" + "|".join(RECORDERS) + r")\s*\(")
SUFFIXES = ("_sum", "_count")

failures: list[str] = []


def fail(message: str) -> None:
    failures.append(message)
    print(f"  FAIL {message}")


def sources() -> dict[str, str]:
    """Non-test Rust by repository path."""
    found: dict[str, str] = {}
    for base in ("crates", "services"):
        for path in (ROOT / base).rglob("*.rs"):
            rel = path.relative_to(ROOT)
            if "tests" in rel.parts or "testing" in rel.parts or path.name == "tests.rs":
                continue
            if any(marker in rel.as_posix() for marker in CONSUMERS):
                continue
            found[rel.as_posix()] = path.read_text(encoding="utf-8", errors="replace")
    return found


def registered_names(files: dict[str, str]) -> tuple[set[str], set[str]]:
    """Every metric name in the code, and those only the telemetry macros record."""
    names: set[str] = set()
    gated: set[str] = set()
    for text in files.values():
        gated.update(TELEMETRY_MACRO.findall(text))
        names.update(LITERAL.findall(TELEMETRY_MACRO.sub("", text)))
    gated -= names
    return names | gated, gated


def recording_files(files: dict[str, str]) -> dict[str, set[str]]:
    """Metric name -> the files that record it, empty for one only declared."""
    recorded: dict[str, set[str]] = {}
    # A constant can be recorded from another crate. When two crates use one
    # constant name for different metrics, the recording file's own crate wins.
    constants: dict[str, dict[str, str]] = {}
    code = {path: COMMENT.sub("", text) for path, text in files.items()}
    for path, text in code.items():
        for constant, name in CONST.findall(text):
            constants.setdefault(constant, {})[crate_of(path)] = name
            recorded.setdefault(name, set())
        for name in LITERAL.findall(text):
            recorded.setdefault(name, set())
    for path, text in code.items():
        for literal, constant in RECORDED.findall(text):
            by_crate = constants.get(constant, {})
            own = by_crate.get(crate_of(path))
            names = [literal] if literal else [own] if own else by_crate.values()
            for name in names:
                recorded[name].add(path)
        for call in PASSED.finditer(text):
            for name in LITERAL.findall(arguments(text, call.end())):
                recorded[name].add(path)
    return recorded


def arguments(text: str, start: int) -> str:
    """The text of a call's arguments, from just after its open parenthesis."""
    depth = 1
    for end in range(start, len(text)):
        depth += {"(": 1, ")": -1}.get(text[end], 0)
        if depth == 0:
            return text[start:end]
    return text[start:]


def crate_of(path: str) -> str:
    return path.partition("/src/")[0]


def check_recorded(source: str, texts: list[str], recorded: dict[str, set[str]]) -> None:
    for raw in sorted({name for text in texts for name in NAME.findall(text)}):
        name = raw
        for suffix in SUFFIXES:
            if name.endswith(suffix) and name[: -len(suffix)] in recorded:
                name = name[: -len(suffix)]
        if name not in recorded:
            continue  # check_names reports it
        live = [path for path in recorded[name] if not path.startswith(NOT_ON_A_BROKER)]
        if live:
            continue
        where = ", ".join(sorted(recorded[name])) or "nowhere"
        fail(f"{source}: `{raw}` is never recorded on a broker (recorded in: {where})")


def dashboard_queries(node: object) -> list[str]:
    found: list[str] = []
    if isinstance(node, dict):
        for key, value in node.items():
            if key in ("expr", "query") and isinstance(value, str):
                found.append(value)
            else:
                found.extend(dashboard_queries(value))
    elif isinstance(node, list):
        for item in node:
            found.extend(dashboard_queries(item))
    return found


def parse_rules(text: str) -> list[tuple[str, str, str]]:
    """(alert, expr, runbook_url) for every alerting rule."""
    if yaml is not None:
        out = []
        for group in yaml.safe_load(text)["groups"]:
            for rule in group["rules"]:
                if "alert" not in rule:
                    fail("a recording rule is not expected in the alert file")
                    continue
                url = (rule.get("annotations") or {}).get("runbook_url", "")
                out.append((rule["alert"], str(rule["expr"]), url))
        return out
    if re.search(r"^\s*expr:\s*[|>]", text, flags=re.M):
        fail("a block-scalar expr needs PyYAML to be read; install it or keep exprs on one line")
    alerts = re.findall(r"^\s*- alert:\s*(\S+)", text, flags=re.M)
    exprs = re.findall(r"^\s*expr:\s*(.+)$", text, flags=re.M)
    urls = re.findall(r'^\s*runbook_url:\s*"([^"]+)"', text, flags=re.M)
    if not (len(alerts) == len(exprs) == len(urls)):
        fail("alert, expr and runbook_url counts differ")
        return []
    return list(zip(alerts, exprs, urls))


def check_names(source: str, texts: list[str], known: set[str], gated: set[str]) -> None:
    for text in texts:
        if "_bucket" in text:
            fail(f"{source}: uses _bucket in `{text}`; most histograms are summaries")
        for raw in NAME.findall(text):
            name = raw
            for suffix in SUFFIXES:
                if name.endswith(suffix) and name[: -len(suffix)] in known:
                    name = name[: -len(suffix)]
            if name not in known:
                fail(f"{source}: `{raw}` is not registered anywhere in crates/ or services/")
            elif name in gated and name not in TELEMETRY_ONLY_OK:
                fail(f"{source}: `{raw}` is only recorded on telemetry builds; allowlist it and say so in the docs")


def slug(heading: str) -> str:
    text = re.sub(r"[`*_]", "", heading.strip().lower())
    text = re.sub(r"[^\w\s-]", "", text)
    return re.sub(r"\s", "-", text)


def check_runbooks(rules: list[tuple[str, str, str]]) -> None:
    alerts = [name for name, _, _ in rules]
    urls = [url for _, _, url in rules]
    if not all(urls):
        fail("an alert has no runbook_url")
    if len(set(alerts)) != len(alerts):
        fail("an alert name is used twice")
    for url in sorted(set(urls)):
        if not url.startswith(DOCS_HOST + "/"):
            fail(f"runbook_url {url} is not under {DOCS_HOST}")
            continue
        path, _, anchor = url[len(DOCS_HOST) + 1 :].partition("#")
        page = DOCS / (path.strip("/") + ".md")
        if not page.is_file():
            fail(f"runbook_url {url}: no page at {page.relative_to(ROOT)}")
            continue
        if anchor:
            headings = re.findall(r"^#{2,6}\s+(.+)$", page.read_text(encoding="utf-8"), flags=re.M)
            if anchor not in {slug(h) for h in headings}:
                fail(f"runbook_url {url}: no heading with that anchor")


def check_guide(known: set[str], gated: set[str]) -> None:
    text = re.sub(r"\]\([^)]*\)", "]", GUIDE.read_text(encoding="utf-8"))  # link targets
    check_names(str(GUIDE.relative_to(ROOT)), [text], known, gated)
    lines = text.splitlines()
    for number, line in enumerate(lines, 1):
        for name in NAME.findall(line):
            nearby = " ".join(lines[max(0, number - 3) : number + 2]).lower()
            if name in gated and "telemetry" not in nearby:
                fail(f"{GUIDE.name}:{number}: `{name}` is telemetry-only; say so next to it")


def main() -> int:
    files = sources()
    known, gated = registered_names(files)
    recorded = recording_files(files)
    if len(known) < 100:
        fail(f"found only {len(known)} registered metrics; the scan is broken")

    rules_text = RULES.read_text(encoding="utf-8")
    rules = parse_rules(rules_text)
    exprs = [expr for _, expr, _ in rules]
    check_names(str(RULES.relative_to(ROOT)), exprs, known, gated)
    check_recorded(str(RULES.relative_to(ROOT)), exprs, recorded)
    check_runbooks(rules)
    check_guide(known, gated)

    dash = json.loads(DASHBOARD.read_text(encoding="utf-8"))
    queries = dashboard_queries(dash)
    if not queries:
        fail("the dashboard has no queries")
    check_names(str(DASHBOARD.relative_to(ROOT)), queries, known, gated)
    check_recorded(str(DASHBOARD.relative_to(ROOT)), queries, recorded)

    if not CHART_RULES.is_file() or CHART_RULES.read_text() != rules_text:
        fail(f"{CHART_RULES.relative_to(ROOT)} differs from {RULES.relative_to(ROOT)}; copy it over")

    if failures:
        print(f"{len(failures)} problem(s)")
        return 1
    print(f"ok: {len(queries)} dashboard queries and {len(rules)} alert rules use registered metrics")
    return 0


if __name__ == "__main__":
    sys.exit(main())
