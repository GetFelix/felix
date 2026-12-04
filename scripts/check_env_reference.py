#!/usr/bin/env python3
"""Verify that every environment variable the code reads is documented.

`docs-site/.../reference/environment-variables.md` calls itself a reference, and
a reference that silently omits a knob is worse than one that says it is partial
-- an operator concludes the setting does not exist. The page had drifted to
missing 59 of them before this check existed.

Variables used only by benchmarks, demos and the test harness are excluded by
name below rather than documented: they are not operational surface, and listing
them would bury the ones that are.
"""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
REFERENCE = REPO / "docs-site/src/content/docs/reference/environment-variables.md"

# Read by benchmarks, demos, or the test harness only. Not operational surface.
NOT_OPERATIONAL = {
    "FELIX_BENCH_EMBED_TS",
    "FELIX_CACHE_BENCH_CONCURRENCY",
    "FELIX_CACHE_BENCH_CONN_STATS",
    "FELIX_CACHE_BENCH_KEYS",
    "FELIX_CACHE_BENCH_OPS",
    "FELIX_CACHE_BENCH_PAYLOADS",
    "FELIX_CACHE_BENCH_SAMPLES",
    "FELIX_CACHE_BENCH_TIMINGS",
    "FELIX_CACHE_BENCH_TTL_MS",
    "FELIX_CACHE_BENCH_VALIDATE_EACH",
    "FELIX_CACHE_BENCH_WARMUP",
    "FELIX_CLUSTER_VERBOSE",
    "FELIX_DEMO_LOG_CAPACITY",
    # The history-checker campaign's seed, length, mode and nemesis.
    # Documented in `docs/history-checker.md`.
    "FELIX_HISTORY_DURATION_SECS",
    "FELIX_HISTORY_NEMESIS",
    "FELIX_HISTORY_SEED",
    "FELIX_LATENCY_DEMO_FAST",
    # Test-only fault injection. Documented in `docs/cluster-harness.md`, and
    # deliberately not advertised as a production setting.
    "FELIX_BROKER_WRAPPER",
    "FELIX_CLOCK_FAULT_FILE",
    # Debug and `fault-injection` builds only; a release broker ignores it.
    "FELIX_PEER_PARTITION_FILE",
    "FELIX_RAFT_WITHHOLD_FILE",
    "FELIX_STORAGE_BOOT_ID_FILE",
    "FELIX_STORAGE_FAULT_FILE",
    "FELIX_STORAGE_POWER_LOSS_ROOT",
    "FELIX_TEST_BROKER_OUTPUT",
    "FELIX_TEST_CLUSTER_LOG_DIR",
    # Debug builds only: the fleet features a broker reports, so a cluster
    # test can run one broker as an older or newer build.
    "FELIX_TEST_FLEET_FEATURES",
    # Overrides the Raft election timeout's upper bound (which is also how
    # long a leader's write lease lasts) for the client conformance fixture.
    "FELIX_TEST_RAFT_ELECTION_MAX_MS",
    # Overrides the Raft group thread count, which is derived from the
    # machine, for tests and A/B runs. Documented in `docs/per-shard-raft.md`.
    "FELIX_TEST_RAFT_GROUP_THREADS",
    # The placement hand-over budget, for a cluster test that must catch a
    # hand-over in flight. Documented in `docs/per-shard-raft.md`.
    "FELIX_TEST_RAFT_PLACED_PERMITS",
    "FELIX_TEST_RAFT_PLACED_STARTS_PER_SEC",
    # The cluster harness's default shard engine for a suite. Documented in
    # `docs/cluster-harness.md`.
    "FELIX_TEST_SHARD_ENGINE",
    "FELIX_TEST_TIMEOUT_SCALE",
    # Makes the io_uring storage tests fail instead of skip when no ring is
    # available. Documented in docs-site architecture/testing.md.
    "FELIX_TEST_REQUIRE_IO_URING",
}

# Not variables at all. The detector matches any quoted FELIX_* literal in Rust,
# and these are the TypeScript binding's error codes (`crates/sdk/felix-typescript`),
# which ride on an error message and reach JavaScript as `err.kind`. They are
# public API, documented in that package's `index.d.ts` and README, so they are
# named here rather than renamed to dodge a heuristic.
NOT_VARIABLES = {
    "FELIX_AUTH",
    "FELIX_CONNECTION",
    "FELIX_CURSOR",
    "FELIX_ERROR",
    "FELIX_INVALID",
    "FELIX_NOT_FOUND",
    "FELIX_OUTCOME_UNKNOWN",
    "FELIX_COMMIT",
    "FELIX_NOT_ON_OWNING_SHARD",
    "FELIX_EVENT_COUNT",
    "FELIX_PUBLISH_REFUSED",
    "FELIX_TRIM",
    "FELIX_OVERLOADED",
    "FELIX_SHARD_UNAVAILABLE",
}


def read_by_code() -> set[str]:
    out = subprocess.run(
        # Test files are excluded: a name that appears only in one is a
        # fixture — a deliberately wrong name, or a setting exercised by a
        # harness — not a knob an operator has. Counting them made
        # `FELIX_QUIC_BINDD` look like something to document.
        [
            "git",
            "grep",
            "-hoE",
            r'"FELIX_[A-Z0-9_]+"',
            "--",
            "*.rs",
            ":!*_tests.rs",
            ":!*/tests.rs",
            ":!*/tests/*",
        ],
        cwd=REPO,
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    return {line.strip('"') for line in out.splitlines()}


#: One section of the reference exists to show names that do **not** exist —
#: what a typo looks like, and what the startup warning suggests instead. Read
#: literally, every name in it is "documented and read by nothing", which is the
#: very thing it is explaining. Skipped rather than exempted by name, so the
#: examples can change without anyone remembering to update a list here.
EXAMPLES_OF_WRONG_NAMES = "## Typos in variable names"


def documented() -> set[str]:
    text = REFERENCE.read_text()
    if EXAMPLES_OF_WRONG_NAMES in text:
        start = text.index(EXAMPLES_OF_WRONG_NAMES)
        end = text.find("\n## ", start + 1)
        text = text[:start] + (text[end:] if end != -1 else "")
    return set(re.findall(r"FELIX_[A-Z0-9_]+", text))


def main() -> int:
    read = read_by_code() - NOT_VARIABLES
    expected = read - NOT_OPERATIONAL
    missing = sorted(expected - documented())
    # A variable that was renamed away leaves a stale entry, which sends an
    # operator to set something nothing reads.
    stale = sorted(documented() - read - NOT_OPERATIONAL)

    for name in missing:
        print(f"\033[31mFAIL\033[0m {name} is read by the code and not documented")
    for name in stale:
        print(f"\033[31mFAIL\033[0m {name} is documented and nothing reads it")
    print(
        f"{len(expected)} operational variable(s) checked, "
        f"{len(missing)} undocumented, {len(stale)} stale"
    )
    return 1 if missing or stale else 0


if __name__ == "__main__":
    sys.exit(main())
