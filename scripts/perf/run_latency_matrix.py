#!/usr/bin/env python3
import argparse
import datetime as dt
import json
import os
import platform
import re
import shlex
import subprocess
import sys
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG = ROOT / "scripts" / "perf" / "presets.yml"
RAW_DIR = ROOT / "data" / "raw"
STDOUT_DIR = RAW_DIR / "stdout"
RAW_JSONL = RAW_DIR / "latency_demo_runs.jsonl"

DURATION_RE = re.compile(r"^([0-9]*\.?[0-9]+)\s*(us|ms)$")
RESULTS_RE = re.compile(
    r"Results \(publish n = (?P<publish>\d+), sampled (?P<sampled>\d+), received (?P<received>\d+), "
    # `unaccounted` is the current name (an expected-minus-observed shortfall,
    # not a queue-drop counter); `dropped`/`delivery drops` are accepted so the
    # parser can still read stdout captured before the rename.
    r"(?:dropped|delivery drops|unaccounted) (?P<dropped>\d+)\) payload=(?P<payload>\d+)B "
    r"fanout=(?P<fanout>\d+) batch=(?P<batch>\d+) "
    r"(?:binary|publish_fastpath)=(?P<binary>true|false):"
)

TIMING_RE = re.compile(
    r"(\w+)\s+p50=([0-9.]+\s*(?:us|ms)|n/a)\s+p99=([0-9.]+\s*(?:us|ms)|n/a)(?:\s+p999=([0-9.]+\s*(?:us|ms)|n/a))?"
)


def load_config(path: Path) -> dict:
    text = path.read_text(encoding="utf-8")
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        try:
            import yaml  # type: ignore

            return yaml.safe_load(text)
        except ImportError as exc:
            raise SystemExit(
                "Failed to parse presets.yml as JSON and PyYAML is not installed. "
                "Install PyYAML or keep presets.yml JSON-compatible."
            ) from exc


def run_cmd(cmd, env=None) -> str:
    return subprocess.check_output(cmd, env=env, text=True).strip()


def safe_cmd(cmd, env=None) -> str:
    try:
        return run_cmd(cmd, env=env)
    except Exception:
        return "unknown"


def collect_host_info() -> dict:
    info = {
        "hostname": safe_cmd(["hostname"]),
        "platform": platform.platform(),
        "machine": platform.machine(),
        "processor": platform.processor(),
        "cpu_count": os.cpu_count(),
        "uname": safe_cmd(["uname", "-a"]),
    }
    lscpu = safe_cmd(["lscpu"])
    if lscpu != "unknown":
        info["lscpu"] = lscpu
    return info


def parse_duration(value: str):
    value = value.strip()
    if value == "n/a":
        return None
    match = DURATION_RE.match(value)
    if not match:
        raise ValueError(f"Unrecognized duration: {value}")
    amount = float(match.group(1))
    unit = match.group(2)
    micros = amount if unit == "us" else amount * 1000.0
    return micros


def parse_metrics(stdout: str) -> dict:
    results_matches = list(RESULTS_RE.finditer(stdout))
    if not results_matches:
        raise ValueError("Could not find results header")
    results = results_matches[-1]

    def find_line(pattern: str):
        match = re.search(pattern, stdout, re.MULTILINE)
        if not match:
            raise ValueError(f"Missing metric line for pattern: {pattern}")
        return match.group(1)

    metrics = {
        "publish_total": int(results.group("publish")),
        "sample_total": int(results.group("sampled")),
        "received": int(results.group("received")),
        "dropped": int(results.group("dropped")),
        "payload_bytes": int(results.group("payload")),
        "fanout": int(results.group("fanout")),
        "batch": int(results.group("batch")),
        "binary": results.group("binary") == "true",
        "delivered_total": int(find_line(r"^\s*delivered total = (\d+)$")),
        "p50_raw": find_line(r"^\s*p50\s*=\s*([0-9.]+\s*(?:us|ms))$"),
        "p99_raw": find_line(r"^\s*p99\s*=\s*([0-9.]+\s*(?:us|ms))$"),
        "p999_raw": find_line(r"^\s*p999\s*=\s*([0-9.]+\s*(?:us|ms))$"),
        "throughput": float(find_line(r"^\s*throughput\s*=\s*([0-9.]+) msg/s$")),
        "effective_throughput": float(
            find_line(r"^\s*effective throughput\s*=\s*([0-9.]+) msg/s$")
        ),
        "delivered_throughput": float(
            find_line(r"^\s*delivered throughput\s*=\s*([0-9.]+) msg/s$")
        ),
        "delivered_per_sub_throughput": float(
            find_line(r"^\s*delivered per-sub throughput\s*=\s*([0-9.]+) msg/s$")
        ),
    }

    for key in ("p50", "p99", "p999"):
        micros = parse_duration(metrics[f"{key}_raw"])
        metrics[f"{key}_us"] = micros
        metrics[f"{key}_ms"] = micros / 1000.0 if micros is not None else None

    timing_line = None
    for line in stdout.splitlines():
        if line.strip().startswith("timings:"):
            timing_line = line
    if timing_line:
        timings = {}
        for match in TIMING_RE.finditer(timing_line):
            name = match.group(1)
            for idx, suffix in ((2, "p50"), (3, "p99"), (4, "p999")):
                raw = match.group(idx)
                if raw is None:
                    continue
                try:
                    micros = parse_duration(raw)
                except ValueError:
                    micros = None
                timings[f"{name}_{suffix}_us"] = micros
        metrics["timings_us"] = timings

    return metrics


def parse_filter(expr: str):
    if not expr:
        return {}
    filters = {}
    for part in expr.split(","):
        part = part.strip()
        if not part:
            continue
        if "=" not in part:
            raise ValueError(f"Invalid filter expression: {part}")
        key, value = part.split("=", 1)
        values = [v for v in re.split(r"[|;]", value) if v]
        filters[key.strip()] = set(v.strip() for v in values)
    return filters


def matches_filter(filters: dict, item: dict) -> bool:
    if not filters:
        return True
    for key, allowed in filters.items():
        actual = item.get(key)
        if actual is None:
            if key == "payload":
                actual = item.get("payload_bytes")
            elif key == "profile":
                actual = item.get("broker_profile")
        if actual is None:
            return False
        if str(actual) not in allowed:
            return False
    return True


def effective_total(workload: dict, batch: int, payload: int) -> int:
    """Scale message count so throughput runs measure sustained rate.

    A batch>1 run whose total payload volume fits inside the QUIC connection
    send window (64 MiB) measures buffer-fill rate, not throughput — the whole
    run is absorbed before backpressure appears, and the harness stops its
    clock when the last event arrives. Latency runs (batch<=1, acked) are
    paced per message and unaffected.

    `min_run_bytes` (default 256 MiB) and `max_total` (default 500k, which
    caps the blow-up for tiny payloads whose runs are per-message-bound
    anyway) are configurable per config file.
    """
    total = workload["total"]
    if batch <= 1:
        return total
    min_run_bytes = workload.get("min_run_bytes", 256 * 1024 * 1024)
    max_total = workload.get("max_total", 500_000)
    needed = -(-min_run_bytes // max(payload, 1))  # ceil div
    return max(total, min(needed, max_total))


def tail_of(path, lines: int = 40) -> str:
    """The last few lines of a failed run's captured output, for the log."""
    try:
        captured = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError as err:
        return f"  (could not read {path}: {err})"
    if not captured:
        return f"  (no output captured in {path})"
    shown = captured[-lines:]
    elided = len(captured) - len(shown)
    header = f"  --- last {len(shown)} line(s) of {path.name}"
    header += f", {elided} earlier line(s) elided ---" if elided else " ---"
    return "\n".join([header] + [f"  {line}" for line in shown])


def build_matrix(config: dict, trials: int, binary_override=None):
    workload = config["workload"]
    profiles = config["profiles"]
    presets = config["presets"]
    # `binary` accepts a list so one run can cover both encodings. It is not a
    # cosmetic switch: the demo enables per-message acks only when
    # `batch <= 1 && !binary`, so a binary-only sweep never measures the
    # request-latency configuration the published headline figure comes from.
    # Comparing a binary-only matrix against that figure shows a ~2x regression
    # that does not exist.
    binary_default = workload.get("binary", True)
    binary_setting = binary_override if binary_override is not None else binary_default
    binaries = (
        [bool(b) for b in binary_setting]
        if isinstance(binary_setting, (list, tuple))
        else [bool(binary_setting)]
    )

    matrix = []
    for profile_name, profile in profiles.items():
        for fanout in workload["fanout"]:
            for batch in workload["batch"]:
                for payload in workload["payload_bytes"]:
                    for preset_name, preset in presets.items():
                      for binary in binaries:
                        for trial_index in range(1, trials + 1):
                            matrix.append(
                                {
                                    "broker_profile": profile_name,
                                    "profile_env": profile.get("env", {}),
                                    "fanout": fanout,
                                    "batch": batch,
                                    "payload_bytes": payload,
                                    "warmup": workload["warmup"],
                                    "total": effective_total(workload, batch, payload),
                                    "binary": bool(binary),
                                    "preset": preset_name,
                                    "preset_args": preset.get("args", []),
                                    "trial_index": trial_index,
                                }
                            )
    return matrix


# One id per matrix invocation, stamped on every record it writes.
# FELIX_PERF_SESSION_ID overrides it so several filtered invocations (e.g. the
# fast pass's latency and throughput halves) land in one session and
# normalize_and_aggregate.py keeps them together instead of discarding all but
# the last invocation as stale.
SESSION_ID = os.environ.get("FELIX_PERF_SESSION_ID") or str(uuid.uuid4())


def main():
    parser = argparse.ArgumentParser(description="Run latency_demo across a matrix.")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG))
    parser.add_argument("--trials", type=int, default=None)
    parser.add_argument("--filter", default="")
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--binary", dest="binary", action="store_true")
    parser.add_argument("--no-binary", dest="binary", action="store_false")
    parser.set_defaults(binary=None)
    parser.add_argument(
        "--max-retries",
        type=int,
        default=2,
        help="Retries for a trial that exits nonzero or fails to parse, before "
        "recording it as a failure and moving on (default: 2).",
    )
    parser.add_argument(
        "--fail-fast",
        action="store_true",
        help="Abort the whole matrix on the first trial that exhausts its "
        "retries, instead of recording the failure and continuing.",
    )
    args = parser.parse_args()

    config_path = Path(args.config)
    config = load_config(config_path)
    trials = args.trials or int(config.get("defaults", {}).get("trials", 1))

    filters = parse_filter(args.filter)
    matrix = build_matrix(config, trials, args.binary)
    matrix = [item for item in matrix if matches_filter(filters, item)]

    if not matrix:
        raise SystemExit("No runs selected after applying filters.")

    RAW_DIR.mkdir(parents=True, exist_ok=True)
    STDOUT_DIR.mkdir(parents=True, exist_ok=True)

    git_sha = safe_cmd(["git", "rev-parse", "HEAD"], env={"LC_ALL": "C"})
    git_dirty = safe_cmd(["git", "status", "--porcelain"], env={"LC_ALL": "C"})
    host_info = collect_host_info()
    cargo_version = safe_cmd(["cargo", "--version"])
    rustc_version = safe_cmd(["rustc", "--version"])

    if args.dry_run:
        for item in matrix:
            # Selected by binary, not by package, so the same command runs the
            # baseline revision in perf-pr.yml even across a package rename.
            cmd = [
                "cargo",
                "run",
                "--release",
                "--bin",
                "latency-demo",
                "--features",
                "demo",
                "--",
            ]
            if item["binary"]:
                cmd.append("--binary")
            cmd += [
                "--fanout",
                str(item["fanout"]),
                "--batch",
                str(item["batch"]),
                "--payload",
                str(item["payload_bytes"]),
                "--warmup",
                str(item["warmup"]),
                "--total",
                str(item["total"]),
            ]
            cmd += item["preset_args"]
            print(" ".join(shlex.quote(c) for c in cmd))
        return

    completed = set()
    if args.resume and RAW_JSONL.exists():
        with RAW_JSONL.open("r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    record = json.loads(line)
                except json.JSONDecodeError:
                    continue
                workload = record.get("workload") or {}
                completed.add(
                    (
                        record.get("broker_profile"),
                        workload.get("fanout"),
                        workload.get("batch"),
                        workload.get("payload_bytes"),
                        record.get("preset"),
                        record.get("trial_index"),
                        workload.get("binary"),
                    )
                )

    permanently_failed = []

    with RAW_JSONL.open("a", encoding="utf-8") as jsonl:
        for idx, item in enumerate(matrix, 1):
            key = (
                item["broker_profile"],
                item["fanout"],
                item["batch"],
                item["payload_bytes"],
                item["preset"],
                item["trial_index"],
                item["binary"],
            )
            if key in completed:
                continue

            env = os.environ.copy()
            env.update(item["profile_env"])
            env["FELIX_DISABLE_TIMINGS"] = "1"

            cmd = [
                "cargo",
                "run",
                "--release",
                "--bin",
                "latency-demo",
                "--features",
                "demo",
                "--",
            ]
            if item["binary"]:
                cmd.append("--binary")
            cmd += [
                "--fanout",
                str(item["fanout"]),
                "--batch",
                str(item["batch"]),
                "--payload",
                str(item["payload_bytes"]),
                "--warmup",
                str(item["warmup"]),
                "--total",
                str(item["total"]),
            ]
            cmd += item["preset_args"]

            label = (
                f"profile={item['broker_profile']} preset={item['preset']} "
                f"fanout={item['fanout']} batch={item['batch']} "
                f"payload={item['payload_bytes']} trial={item['trial_index']}"
            )

            # A trial can fail transiently (nonzero exit, or output that doesn't parse)
            # under ambient host load rather than a real product regression — retry a
            # bounded number of times before giving up on it. Each attempt (including
            # failed ones) is still recorded to the JSONL for later inspection.
            attempt = 0
            record = None
            while True:
                attempt += 1
                run_id = str(uuid.uuid4())
                timestamp = dt.datetime.now(dt.timezone.utc).isoformat()

                print(f"[{idx}/{len(matrix)}] {label} (attempt {attempt})")

                process = subprocess.run(
                    cmd,
                    env=env,
                    text=True,
                    capture_output=True,
                    cwd=str(ROOT),
                )

                stdout_path = STDOUT_DIR / f"{run_id}.txt"
                with stdout_path.open("w", encoding="utf-8") as fh:
                    fh.write("STDOUT\n")
                    fh.write(process.stdout)
                    fh.write("\nSTDERR\n")
                    fh.write(process.stderr)

                record = {
                    "run_id": run_id,
                    # Identifies this matrix invocation. `git_sha` cannot do it:
                    # the interesting changes are usually uncommitted, so several
                    # sessions share one sha with `git_dirty: true`. The raw JSONL
                    # is append-only, so without this the derived data silently
                    # mixes every run ever performed.
                    "session_id": SESSION_ID,
                    "timestamp": timestamp,
                    "git_sha": git_sha,
                    "git_dirty": bool(git_dirty),
                    "host_info": host_info,
                    "cargo_version": cargo_version,
                    "rustc_version": rustc_version,
                    "command": cmd,
                    "command_str": " ".join(shlex.quote(c) for c in cmd),
                    "broker_profile": item["broker_profile"],
                    "broker_env": item["profile_env"],
                    "workload": {
                        "fanout": item["fanout"],
                        "batch": item["batch"],
                        "payload_bytes": item["payload_bytes"],
                        "warmup": item["warmup"],
                        "total": item["total"],
                        "binary": item["binary"],
                    },
                    "preset": item["preset"],
                    "preset_args": item["preset_args"],
                    "trial_index": item["trial_index"],
                    "attempt": attempt,
                    "exit_code": process.returncode,
                    "stdout_path": str(stdout_path),
                    "felix_env": {
                        k: env[k] for k in sorted(env) if k.startswith("FELIX_")
                    },
                }

                if process.returncode != 0:
                    record["parse_error"] = "nonzero exit"
                    record["raw_stdout"] = process.stdout
                else:
                    try:
                        record["metrics"] = parse_metrics(process.stdout)
                    except Exception as exc:
                        record["parse_error"] = str(exc)
                        record["raw_stdout"] = process.stdout

                jsonl.write(json.dumps(record) + "\n")
                jsonl.flush()

                if "parse_error" not in record:
                    break  # success

                if attempt > args.max_retries:
                    msg = (
                        f"[{idx}/{len(matrix)}] {label} failed after {attempt} "
                        f"attempt(s): {record['parse_error']}"
                    )
                    # The run's own output is the only thing that says *why*, and
                    # in CI the file it was captured to is thrown away with the
                    # runner. Printing the tail is what makes a failure here
                    # diagnosable from the log alone.
                    print(tail_of(stdout_path))
                    if args.fail_fast:
                        raise SystemExit(msg)
                    print(f"WARNING: {msg} -- recording as failed, continuing")
                    permanently_failed.append({**item, "error": record["parse_error"]})
                    break
                print(
                    f"[{idx}/{len(matrix)}] {label} attempt {attempt} failed "
                    f"({record['parse_error']}); retrying after a short pause"
                )
                # A back-to-back retry can land in the same transient
                # contention window that caused the failure (e.g. a runner
                # scheduling hiccup). A few seconds of separation makes the
                # retry more likely to actually be independent.
                time.sleep(5)

    if permanently_failed:
        print(
            f"\n{len(permanently_failed)}/{len(matrix)} trial(s) failed after "
            f"retries (see data/raw/stdout/ for captured output):"
        )
        for failed in permanently_failed:
            print(
                f"  profile={failed['broker_profile']} preset={failed['preset']} "
                f"fanout={failed['fanout']} batch={failed['batch']} "
                f"payload={failed['payload_bytes']} trial={failed['trial_index']}: "
                f"{failed['error']}"
            )
        raise SystemExit(1)


if __name__ == "__main__":
    main()
