"""campaign-final.sh with a baseline, and what both campaigns do when a run goes wrong.

Nothing here reaches a cloud: see test_rf3_baseline.py, whose pretend cluster this uses.

    python3 -m unittest scripts/perf/cloud/test_campaign_final.py
"""

import os
import re
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_rf3_baseline as rf3  # noqa: E402

HERE, NEW, BASE = rf3.HERE, rf3.NEW, rf3.BASE
SUB = rf3.SUB
FINAL = {"PAGE_ONLY": "1"}

INTERLEAVE = """#!/usr/bin/env bash
echo "nats $FELIX_RESET $STREAM_RF $STREAM_CONSISTENCY" >> "$STATE/log"
[ -z "${BLOCK_HANGS:-}" ] || { touch "$STATE/blocked"; sleep 300; }
for t in $(seq 1 "$AB_TRIALS"); do for pr in $AB_PAIRS; do for p in $AB_PAYLOADS; do
  for c in "ab-felix-$FELIX_LABEL-$pr-p$p-k$AB_KEYS-t$t" "ab-nats-$pr-p$p-s$AB_STREAMS-t$t"; do mkdir -p "$OUT/cells/$c"; touch "$OUT/cells/$c/done"; done
done; done; done
"""
FAKES = rf3.FAKES + r"""
SERVING=1
repl_status() { echo "under=0 shards=96 perf:0=48;perf-durable:0=48"; }
reset_streams() { echo "recreate $*" >> "$STATE/log"; }
have_label() { :; }
ensure_nats() { :; }
check_listeners() { :; }
collect_facts() { :; }
agent_on() {
  case "$2" in
    *"felix-agent wipe"*) echo "wipe" >> "$STATE/log" ;;
    *"felix-agent snapshot"*) snap 0 ;;
    # The generators answer at once, so each reports from its own copy and moves a whole file into place.
    *lg.sha256=*) local lg own; lg="$(echo "$2" | sed -n 's/.*loadgen\.\([a-z0-9]*\)\.ref.*= \(.\).*/\1 \2/p')"
      own="$(mktemp "$STATE/lg.XXXXXX")"; echo "$lg" > "$own"; mv "$own" "$STATE/lg"; echo "lg.sha256=${lg#* }" ;;
    *loadgen.v080.ref*) echo "$BUILD_SHA" ;;
    *loadgen.v062.ref*) echo "$BASELINE_REF" ;;
  esac
}
cell() {
  echo "cell $1 $(cut -c1 "$STATE/build") $(cat "$STATE/lg") secs=${CELL_SECS}" >> "$STATE/log"
  case "$1" in ${FAIL_CELL:-none}) return 0 ;; esac
  pretend_result "$1" "$*"
}
"""


class Final(rf3.Run):
    """The pretend cluster of rf3.Run, with one broker and campaign-final.sh."""

    campaign, step, plan, brokers, fakes, shards = "campaign-final.sh", "final", FINAL, "10.0.0.1", FAKES, 48

    def setUp(self):
        super().setUp()
        self.script(self.c / "nats/interleave.sh", INTERLEAVE)

    def az(self, verb):
        return [line for line in (self.state / "az").read_text().splitlines() if line.startswith(f"az vm {verb}")]

    def assertStopped(self, out):
        self.assertTrue(self.az("deallocate"), out)
        self.assertIn("deallocated (verified", out)


# Only the shared set-up is wanted from the parent, not its tests.
for _name in [n for n in dir(rf3.Run) if n.startswith("test_")]:
    setattr(Final, _name, None)


class Pairs(Final):
    def test_each_arm_has_its_own_build_loadgen_and_metadata(self):
        rc, log, out = self.run_it()
        self.assertEqual(rc, 0, out)
        cells = [line.split() for line in log if line.startswith("cell ")]
        old = [c[1] for c in cells if c[1].startswith("v062-")]
        self.assertEqual(len(old), 2 + 14)
        for _, name, build, tag, loadgen, secs in cells:
            self.assertEqual((build, tag, loadgen), ("b", "v062", "b") if name in old else ("a", "v080", "a"), name)
            self.assertEqual(secs, "secs=30" if "-smoke-" in name else "secs=90")
        self.assertEqual([line for line in log if line.startswith(("reseed", "wipe"))],
                         [x for sha in (NEW, BASE, NEW, BASE, NEW) for x in ("wipe", f"reseed {sha}")])
        # Each arm runs its own release's client.
        for name, client in (("v062-m-mem-p256-b64-ack-spread-t1", "plain"), ("v080-m-mem-p256-b64-ack-spread-t1", "cluster")):
            self.assertIn(f"client_mode={client}\n", (self.out / "cells" / name / "meta.env").read_text())
        self.assertIn("nats recreate 1 Leader", log)
        ident = (self.out / "cells/v062-l1-oncommit-p256-t1/identity.txt").read_text()
        self.assertIn(f"loadgen={BASE} lg.sha256=b", ident)
        self.assertIn(f"felixperf-controlplane running=x {BASE}", ident)
        # A durable cell starts on a stream made just before it.
        i = next(i for i, line in enumerate(log) if line.startswith("cell v062-l1-oncommit-p256-t1"))
        self.assertEqual(log[i - 1], "recreate perf-durable")
        self.assertIn("arm", (self.out / "cells.csv").read_text().splitlines()[0].split(","))
        self.assertStopped(out)

    def test_smoke_cell_failing_twice_stops_before_the_rest_is_paid_for(self):
        rc, log, out = self.run_it(FAIL_CELL="v062-*")
        self.assertNotEqual(rc, 0)
        self.assertEqual(self.cells(log), ["v080-smoke-dur-p4096-b64", "v080-smoke-lat-dur-p256"] + ["v062-smoke-dur-p4096-b64"] * 2)
        self.assertStopped(out)

    def test_stream_with_another_shard_count(self):
        rc, log, out = self.run_it(BROKER_SHARDS="12")
        self.assertNotEqual(rc, 0)
        self.assertIn("FAIL v080 shards: acks from 12, the highest 11; want 48", out)
        self.assertEqual([c for c in self.cells(log) if "-smoke-" not in c], [])
        inv = self.c / "sessions/t.env"
        inv.write_text(inv.read_text().replace("SHARDS=48", "SHARDS=12"))
        rc, log, out = self.run_it()
        self.assertNotEqual(rc, 0)
        self.assertIn("SHARDS=12, and the cells expect 48", out)
        self.assertEqual(log, [])

    def test_smoke_wants_the_listeners_the_plan_asked_for(self):
        rc, log, out = self.run_it(ASKED="1")
        self.assertNotEqual(rc, 0)
        self.assertRegex(out, r"FAIL v080 listeners: .*\(0 of 1 brokers used 4\)")
        self.assertEqual([c for c in self.cells(log) if "-smoke-" not in c], [])

    def test_smoke_trim_is_not_kept(self):
        plan = {"PAGE_ONLY": "0", "SKIP_GATE": "1", "MAX_HOURS": "40", "SMOKE_ONLY": "1", "NO_DEALLOC": "1"}
        rc, _, out = self.run_it(**plan)
        self.assertEqual(rc, 0, out)
        self.assertFalse((self.own / "trim").exists())
        rc, _, out = self.run_it(TRIM_FORCE="8", FAIL_CELL="v080-m-*", **{**plan, "SMOKE_ONLY": "0", "STOP": "1"})
        self.assertEqual((self.own / "trim").read_text(), "8\n")

    def test_gate_is_refused_and_the_vms_stopped(self):
        rc, log, out = self.run_it(PAGE_ONLY="0", FORCE="1")
        self.assertNotEqual(rc, 0)
        self.assertIn("set SKIP_GATE=1", out)
        self.assertEqual(log, [])
        self.assertStopped(out)


class PauseOnly(Final):
    """PAUSE_ONLY: the shapes that paused, with a record of why."""

    plan = {"PAUSE_ONLY": "1", "BASELINE_REF": "", "BASE_ARM": "", "CELL_ARM": "", "PAUSE_TRIALS": "2", "WRONG_BUILD": NEW}
    fakes = FAKES.replace('  pretend_result "$1" "$*"', """  echo "settings ${STALL_WATCH:-} ${CELL_CLIENT_MODE:-} report=${LISTENER_REPORT_ONLY:-} undeclared=${NO_APPEND_COUNTER_REFS:-}" >> "$STATE/log"
  [ -n "${NO_STALL:-}" ] || touch "$STATE/stall"
  pretend_result "$1" "$*\"""") + r"""
single_ready() { :; }
use_lg() { :; }
fetch_stalls() { :; }
eval "real_$(declare -f par_on)"
par_on() { case "$1" in */prewrite) echo prewrite >> "$STATE/log"; printf '%s' "$3" > "$STATE/prewrite.sh"; echo > "$1/felixperf-broker-0.run.txt" ;; *) real_par_on "$@" ;; esac; }
stop_nats_for_felix() { NATS_ACTIVE=0; }
python3() {
  case "$*" in *--stall-check*) if [ -e "$STATE/stall" ]; then echo "PASS record: here"; else echo "FAIL record: none"; fi ;; *) command python3 "$@" ;; esac
}
"""

    def setUp(self):
        super().setUp()
        (self.own / "setup.ok").unlink()   # the whole setup runs
        (self.state / "lg").write_text("v080 a\n")

    def test_the_first_cell_guards_the_rest(self):
        rc, log, out = self.run_it()
        self.assertEqual(rc, 0, out)
        self.assertEqual(self.cells(log), [f"{c}-t{t}" for t in (1, 2) for c in ("lc-dur-p4096-f1", "m-dur-p4096-b64-ack-spread", "m-dur-p256-b64-ack-spread")])
        self.assertEqual({line for line in log if line.startswith("settings")}, {"settings 1 cluster report= undeclared="})
        self.assertEqual({line.split()[-1] for line in log if line.startswith("cell ")}, {"secs=300"})
        # Plain writes with Felix stopped, deleted again, before the first cell and only once.
        self.assertEqual([i for i, line in enumerate(log) if line == "prewrite"], [log.index("prewrite")])
        self.assertLess(log.index("prewrite"), next(i for i, line in enumerate(log) if line.startswith("cell ")))
        sent = (self.state / "prewrite.sh").read_text()
        subprocess.run(["sh", "-n", self.state / "prewrite.sh"], check=True)
        order = [sent.index(s) for s in ("systemctl stop felix-broker", "felix-stall-watch start 'prewrite'", "--size=83446M", "rm -rf /data/prewrite", "felix-stall-watch stop prewrite")]
        self.assertEqual(order, sorted(order))
        for c in self.cells(log):   # every one on a new stream, as in the run that paused
            i = next(i for i, line in enumerate(log) if line.startswith(f"cell {c} "))
            self.assertEqual(log[i - 1], "recreate perf-durable", c)
        self.assertIn("0 rejected", (self.out / "summary.md").read_text())
        self.assertStopped(out)

    def test_without_a_record_nothing_more_is_paid_for(self):
        rc, log, out = self.run_it(NO_STALL="1")
        self.assertNotEqual(rc, 0)
        self.assertEqual(self.cells(log), ["lc-dur-p4096-f1-t1"])
        self.assertIn("smoke FAIL record: none", out)
        self.assertStopped(out)

    def test_a_build_that_uses_one_listener_is_rejected(self):
        self.run_it(ONE_PORT="all")
        text = (self.out / "summary.md").read_text()
        self.assertIn("- m-dur-p4096-b64-ack-spread-t1: felixperf-broker-0: port 5000 took 100%", text)
        self.assertRegex(text, r"[1-9]\d* rejected")

    def test_a_budget_stop_leaves_a_report(self):
        (self.c / "fakes.sh").write_text(self.fakes + 'eval "real_$(declare -f cell)"\ncell() { real_cell "$@"; DEADLINE=$(( $(date +%s) + 60 )); }\n')
        rc, log, out = self.run_it()
        self.assertNotEqual(rc, 0)
        self.assertRegex(out, r"FAIL spend stop: \S+ would run past")
        self.assertEqual(len(self.cells(log)), 1)
        self.assertTrue((self.out / "summary.md").exists())
        self.assertStopped(out)


class Money(Final):
    def test_azure_holds_the_stop_time_before_anything_starts(self):
        (self.own / "setup.ok").unlink()
        self.run_it(FAIL_CELL="v0*")
        n = len(self.brokers.split(",")) + 5
        first = (self.state / "az").read_text().splitlines()[: n + 1]
        self.assertTrue(all(re.search(r"auto-shutdown .* --time \d{4} ", line) for line in first[:n]), first)
        self.assertIn("vm start", first[n])

    def test_no_stop_time_means_no_run(self):
        rc, log, out = self.run_it(NO_SCHEDULE="1")
        self.assertNotEqual(rc, 0)
        self.assertEqual((log, self.az("start")), ([], []))
        self.assertStopped(out)

    def test_budget_already_spent(self):
        now = int(time.time())   # 21 h at $2.10, and the disks
        self.ledger.write_text(f"felix-perf-ledger 1\n{now} t start\n{now - 75600} x start\n{now - 75600} x rate 2.1\n{now - 75600} x idle 0.1\n{now} x gone\n")
        rc, log, out = self.run_it()
        self.assertNotEqual(rc, 0)
        self.assertIn("FAIL spend stop", out)
        self.assertEqual((log, self.az("start")), ([], []))
        self.assertStopped(out)

    def test_stops_before_work_the_budget_cannot_cover(self):
        # About $2.40 left, over an hour but too little for the NATS block, which is all that is asked for.
        rc, _, out = self.run_it(MAX_SPEND="4.4")
        self.assertNotEqual(rc, 0)
        self.assertRegex(out, r"FAIL spend stop: \S+ would run past")
        self.assertStopped(out)

    def test_interrupt_during_a_block(self):
        p = self.start(BLOCK_HANGS="1")
        for _ in range(1200):
            if (self.state / "blocked").exists() or p.poll() is not None:
                break
            time.sleep(0.1)
        began = time.time()
        p.send_signal(signal.SIGTERM)
        time.sleep(0.05)
        p.send_signal(signal.SIGTERM)
        rc, _, out = self.finish(p)
        self.assertEqual(rc, 143, out)
        self.assertLess(time.time() - began, 30)
        self.assertStopped(out)

    def test_unverified_stop_is_an_error(self):
        for env in ({"LIST_FAILS": "1"}, {"POWER": "running"}):
            rc, _, out = self.run_it(FAIL_CELL="v0*", **env)
            self.assertNotEqual(rc, 0)
            self.assertIn("NOT VERIFIED DEALLOCATED", out)
            self.assertNotIn("deallocated (verified", out)

    def test_kept_vms_get_a_time_limit(self):
        rc, _, out = self.run_it(NO_DEALLOC="1")
        self.assertEqual((rc, self.az("deallocate")), (0, []), out)
        self.assertIn("stays up and billing until", out)
        n = len(self.brokers.split(",")) + 5
        stops = [re.search(r"--time (\d{4})", line).group(1) for line in self.az("auto-shutdown")]
        self.assertEqual(len(stops), 2 * n)
        limit = time.gmtime(time.time() + 3600)
        got = int(stops[-1][:2]) * 60 + int(stops[-1][2:])
        self.assertLessEqual((limit.tm_hour * 60 + limit.tm_min - got) % 1440, 5)

    def test_failed_run_never_keeps_the_vms(self):
        rc, _, out = self.run_it(NO_DEALLOC="1", FAIL_CELL="v0*")
        self.assertNotEqual(rc, 0)
        self.assertStopped(out)


class ClusterMoney(Money):
    """The same, for campaign-rf3.sh."""

    campaign, step, plan, shards = "campaign-rf3.sh", "rf3", {**rf3.SKIP, "PAGE_ONLY": "1"}, 12
    brokers, fakes = "10.0.0.1,10.0.0.2,10.0.0.3", rf3.FAKES + r"""
eval "real_$(declare -f cell)"
cell() {
  [ -z "${FAIL_CELL:-}" ] || exit 9
  [ -z "${BLOCK_HANGS:-}" ] || { touch "$STATE/blocked"; command sleep 5; }
  real_cell "$@"
}
"""

    def test_stops_before_work_the_budget_cannot_cover(self):
        # The pretend clock stands still, so the deadline comes to the campaign.
        (self.c / "fakes.sh").write_text(self.fakes + 'cell() { real_cell "$@"; DEADLINE=$(( $(date +%s) + 60 )); }\n')
        rc, log, out = self.run_it()
        self.assertNotEqual(rc, 0)
        self.assertRegex(out, r"FAIL spend stop: \S+ would run past")
        self.assertEqual(len([line for line in log if line.startswith("cell ")]), 1)
        self.assertStopped(out)


class Page(unittest.TestCase):
    """PAGE_ONLY: what the $45 buys."""

    SHOWN = {f"m-{s}-ack-spread" for s in ("mem-p256-b1", "mem-p256-b64", "mem-p4096-b1", "mem-p4096-b64", "mem-p65536-b64",
                                           "dur-p256-b1", "dur-p256-b64", "dur-p4096-b1", "dur-p4096-b64", "dur-p65536-b64")}
    SHOWN |= {f"l1-{s}-p{p}" for s in ("oncommit", "periodic", "inmem") for p in (256, 4096)}
    SHOWN |= {f"lc-{m}-p{p}-f{f}" for m in ("mem", "dur") for p in (256, 4096) for f in (1, 16)}
    PAIRED = {"m-dur-p4096-b64-ack-spread", "m-mem-p4096-b64-ack-spread", "m-mem-p256-b64-ack-spread", "m-mem-p256-b1-ack-spread",
              "l1-oncommit-p256", "l1-oncommit-p4096", "l1-inmem-p256"}
    CLUSTER = {f"rf3-q-{m}-p{p}-b64-ack" for m in ("mem", "dur") for p in (256, 4096)} | {"rf3-lat-dur-p256"}

    def plan(self, campaign, *args, **env):
        with tempfile.TemporaryDirectory() as t:
            r = subprocess.run([str(HERE / campaign), "--dry-run", *args], capture_output=True, text=True,
                               env={**os.environ, "SESSION": "t", "OUT": t, "FELIX_PERF_STATE": t, "BUILD_SHA": NEW,
                                    "BASELINE_REF": "v0.6.2", "PAGE_ONLY": "1", **env})
        names = [n for n in re.findall(r"^\[ *\d+/\d+\] (\S+)", r.stdout, re.M) if "-smoke-" not in n and not n.startswith("nats")]
        return r, names

    def test_two_trials_of_every_figure_for_under_42_dollars(self):
        total = 0
        for campaign, shown, paired in (("campaign-final.sh", self.SHOWN, self.PAIRED), ("campaign-rf3.sh", self.CLUSTER, self.CLUSTER)):
            r, names = self.plan(campaign, "--trim=0")
            want = [f"v080-{c}-t{t}" for c in shown for t in (1, 2)] + [f"v062-{c}-t{t}" for c in paired for t in (1, 2)]
            self.assertEqual(sorted(names), sorted(want))
            for c in paired:   # each pair in a different order in its two trials
                first = [names.index(f"v062-{c}-t{t}") < names.index(f"v080-{c}-t{t}") for t in (1, 2)]
                self.assertEqual(first, [True, False], c)
            total += float(re.search(r"disks and address: [\d.]+ h, \$([\d.]+)", r.stdout).group(1))
        self.assertLessEqual(total, 42)
        self.assertGreater(total, 30)

    def test_the_core_of_the_page(self):
        r, names = self.plan("campaign-final.sh", PAGE_CORE="1", PAGE_ONLY="0")
        shapes = [f"m-{m}-p{p}-b64-ack-spread" for m in ("mem", "dur") for p in (256, 4096)]
        self.assertEqual(sorted(names), sorted(f"{arm}-{c}-t{t}" for arm in ("v062", "v080") for c in shapes for t in (1, 2)))
        self.assertIn("AB_PAIRS='dur-a64 inmem-b64' AB_PAYLOADS='4096 256' AB_TRIALS=2", r.stdout)

    def test_the_baseline_client_is_not_a_choice(self):
        # v0.6.2's cluster client uses one of four listeners, so the smoke check would stop such a run.
        self.assertIn("ingest clients: v062 plain, v080 cluster", self.plan("campaign-final.sh", BASELINE_CLIENT="cluster")[0].stdout)

    def test_a_build_without_the_listener_fix_is_refused(self):
        for plan in ({}, {"PAUSE_ONLY": "1", "PAGE_ONLY": "0", "BASELINE_REF": ""}):
            r = self.plan("campaign-final.sh", NO_SPREAD="1", **plan)[0]
            self.assertEqual((r.returncode, r.stdout), (2, ""))
            self.assertIn("is a 0.8 build without #4080", r.stderr)

    def test_no_trim_can_take_a_trial_away(self):
        for campaign in ("campaign-final.sh", "campaign-rf3.sh"):
            self.assertEqual(self.plan(campaign, "--trim=4")[0].returncode, 2)

    def test_without_a_baseline_nothing_is_renamed(self):
        for campaign, first in (("campaign-final.sh", "s0-new-mem-p256-b1-ack-spread-t1"), ("campaign-rf3.sh", "rf3-q-mem-p256-b1-ack-t1")):
            r, names = self.plan(campaign, BASELINE_REF="", PAGE_ONLY="0")
            self.assertEqual(names[0], first)
            self.assertNotRegex(r.stdout, r"smoke|v080|v062")


class Timeouts(unittest.TestCase):
    def call(self, script, **env):
        with tempfile.TemporaryDirectory() as t:
            az = Path(t) / "az"
            az.write_text("#!/bin/sh\necho \"$@\"\nexec sleep 60\n")
            az.chmod(0o755)
            began = time.time()
            r = subprocess.run(
                ["bash", "-c", script], capture_output=True, text=True, timeout=50,
                env={**os.environ, "PATH": f"{t}:{os.environ['PATH']}", "CLOUD": "azure", "SESSION": "t",
                     "AZURE_SUBSCRIPTION_ID": SUB, **env})
            return r, time.time() - began

    def test_the_provider_applies_the_campaigns_limits(self):
        for limit, cmd in (("RUNCMD_TIMEOUT", "az vm run-command invoke"), ("AZ_TIMEOUT", "az vm list")):
            other = {"RUNCMD_TIMEOUT": "40", "AZ_TIMEOUT": "40", limit: "1"}
            r, took = self.call(f'here={HERE}; source {HERE}/campaign-lib.sh; source {HERE}/provider/azure.sh; {cmd}', **other)
            self.assertNotEqual(r.returncode, 0, cmd)
            self.assertLess(took, 15, cmd)
            self.assertIn(f"--subscription {SUB}", r.stdout)

    def test_child_scripts_inherit_them(self):
        r, took = self.call(f"source {HERE}/campaign-lib.sh; bash -c 'source {HERE}/provider/azure.sh; az vm list'", AZ_TIMEOUT="1")
        self.assertNotEqual(r.returncode, 0)
        self.assertLess(took, 15)


class PausePlan(unittest.TestCase):
    def test_it_runs_one_build_alone(self):
        base = {**os.environ, "SESSION": "t", "OUT": "/nonexistent", "FELIX_PERF_STATE": "/nonexistent", "BUILD_SHA": NEW, "PAUSE_ONLY": "1"}
        for extra in ({"PAGE_ONLY": "1"}, {"BASELINE_REF": "v0.6.2"}):
            self.assertEqual(subprocess.run([str(HERE / "campaign-final.sh"), "--dry-run"], capture_output=True, env={**base, **extra}).returncode, 2)
        r = subprocess.run([str(HERE / "campaign-final.sh"), "--dry-run"], capture_output=True, text=True, env=base)
        self.assertEqual((r.returncode, r.stderr), (0, ""))
        self.assertIn("cells 6 (6 plan lines)", r.stdout)
        self.assertIn("load on durable streams: 30 min in 6 cells", r.stdout)
        self.assertIn("est=11.3m", r.stdout)
        self.assertEqual(subprocess.run([str(HERE / "campaign-final.sh"), "--dry-run"], capture_output=True, env={**base, "CELL_SECS": "700"}).returncode, 2)
        self.assertNotIn("nats", r.stdout)


del Final   # a base class, with no tests of its own

if __name__ == "__main__":
    unittest.main()
