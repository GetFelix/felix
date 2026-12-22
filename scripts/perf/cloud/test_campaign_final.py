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
SUB = "00000000-1111-2222-3333-444444444444"
FINAL = {"SKIP_GATE": "1", "SKIP_DF": "1", "SKIP_SW": "1", "SKIP_NATS_LAT": "1", "SKIP_NATS_TUNE": "1",
         "SKIP_M2_FF": "1", "RAB_ONLY_HEADLINE": "1", "CURVE_TRIALS": "1", "TRIM": "8", "TRIM_FORCE": "8", "MAX_HOURS": "22"}

# Logs each change, and can hang, refuse to stop the VMs or fail to list them.
AZ = """#!/usr/bin/env bash
case "$*" in
  "vm deallocate"*|"vm start"*|"vm auto-shutdown"*) echo "az $*" >> "$STATE/az" ;;
esac
case "$*" in
  "vm auto-shutdown"*) [ -z "${NO_SCHEDULE:-}" ] || exit 1 ;;
  *"powerState!="*) [ -e "$SETUP_OK" ] || echo felixperf-broker-0 ;;
  *"[name,powerState]"*)
    [ -z "${LIST_FAILS:-}" ] || exit 1
    for v in broker-0 broker-1 broker-2 controlplane loadgen loadgen1 loadgen2 loadgen3; do
      printf 'felixperf-%s\\tVM %s\\n' "$v" "${POWER:-deallocated}"; done ;;
esac
"""
INTERLEAVE = """#!/usr/bin/env bash
echo "nats $FELIX_RESET $STREAM_RF $STREAM_CONSISTENCY" >> "$STATE/log"
[ -z "${BLOCK_HANGS:-}" ] || { touch "$STATE/blocked"; sleep 300; }
for t in $(seq 1 "$AB_TRIALS"); do for pr in $AB_PAIRS; do for p in $AB_PAYLOADS; do
  for c in "ab-felix-$pr-p$p-k$AB_KEYS-t$t" "ab-nats-$pr-p$p-s$AB_STREAMS-t$t"; do mkdir -p "$OUT/cells/$c"; touch "$OUT/cells/$c/done"; done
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
    *lg.sha256=*) echo "$2" | sed -n 's/.*loadgen\.\([a-z]*\)\.ref.*= \(.\).*/\1 \2/p' > "$STATE/lg"; echo "lg.sha256=0" ;;
    *loadgen.new.ref*) echo "$BUILD_SHA" ;;
    *loadgen.rel.ref*) echo "$BASELINE_REF" ;;
  esac
}
cell() {
  local d="${OUT}/cells/$1"
  echo "cell $1 $(cut -c1 "$STATE/build") $(cat "$STATE/lg")" >> "$STATE/log"
  case "$1" in ${FAIL_CELL:-none}) return 0 ;; esac
  mkdir -p "$d"
  snap 0 > "$d/felixperf-broker-0.before.txt"; snap 5 > "$d/felixperf-broker-0.after.txt"
  touch "$d/done"
}
"""


class Final(rf3.Run):
    """The pretend cluster of rf3.Run, with one broker and campaign-final.sh."""

    campaign, plan, brokers, fakes = "campaign-final.sh", FINAL, "10.0.0.1", FAKES

    def setUp(self):
        super().setUp()
        self.script(self.c.parent / "bin/az", AZ)
        self.script(self.c / "nats/interleave.sh", INTERLEAVE)
        inv = self.c / "sessions/t.env"
        inv.write_text(inv.read_text().replace("10.0.0.1,10.0.0.2,10.0.0.3", self.brokers))
        self.path = self.c / self.campaign
        text, mark = self.path.read_text(), "\nsetup_session\n"
        if "fakes.sh" not in text:
            self.assertEqual(text.count(mark), 1)
            self.path.write_text(text.replace(mark, '\nsource "${here}/fakes.sh"' + mark))
        (self.c / "fakes.sh").write_text(self.fakes)
        self.ledger = self.c / "sessions/logs/spend.log"

    def env(self, **env):
        ok = "final/setup.ok" if self.campaign == "campaign-final.sh" else "rf3/setup.ok"
        return {**os.environ, "PATH": f"{self.c.parent}/bin:{os.environ['PATH']}", "SESSION": "t", "OUT": str(self.out),
                "STATE": str(self.state), "SETUP_OK": str(self.out / ok), "AZURE_SUBSCRIPTION_ID": SUB, "CLOUD": "azure",
                "BUILD_SHA": NEW, "BASELINE_REF": BASE, **self.plan, **env}

    def start(self, **env):
        for f in ("log", "az"):
            (self.state / f).write_text("")
        return subprocess.Popen([str(self.path)], env=self.env(**env), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)

    def finish(self, p):
        out = p.communicate(timeout=240)[0]
        logs = "".join(f.read_text() for f in sorted((self.c / "sessions/logs").glob("*-campaign.*")))
        return p.returncode, (self.state / "log").read_text().splitlines(), out + logs

    def run_it(self, **env):
        return self.finish(self.start(**env))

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
        rab = [c for c in cells if c[1].startswith("rab-")]
        self.assertEqual(len(rab), 28)
        self.assertEqual(cells[:28], rab)
        for _, name, build, tag, loadgen in cells:
            want = ("b", "rel", "b") if name.startswith("rab-rel-") else ("a", "new", "a")
            self.assertEqual((build, tag, loadgen), want, name)
        self.assertEqual([line for line in log if line.startswith(("reseed", "wipe"))],
                         ["wipe", f"reseed {NEW}", "wipe", f"reseed {BASE}", "wipe", f"reseed {NEW}"])
        self.assertIn("nats recreate 1 Leader", log)
        ident = (self.out / "cells/rab-rel-l1-oncommit-p256-t1/identity.txt").read_text()
        self.assertIn(f"loadgen={BASE} lg.sha256=0", ident)
        self.assertIn(f"felixperf-controlplane running=x {BASE}", ident)
        # A durable cell starts on a stream made just before it.
        i = next(i for i, line in enumerate(log) if line.startswith("cell rab-rel-l1-oncommit-p256-t1"))
        self.assertEqual(log[i - 1], "recreate perf-durable")
        self.assertStopped(out)

    def test_first_cell_failing_twice_stops_before_the_rest_is_paid_for(self):
        rc, log, out = self.run_it(FAIL_CELL="rab-rel-*")
        self.assertNotEqual(rc, 0)
        self.assertEqual(len([line for line in log if line.startswith("cell rab-rel-")]), 2, log)
        self.assertStopped(out)

    def test_gate_is_refused_and_the_vms_stopped(self):
        rc, log, out = self.run_it(SKIP_GATE="0", FORCE="1")
        self.assertNotEqual(rc, 0)
        self.assertIn("set SKIP_GATE=1", out)
        self.assertEqual(log, [])
        self.assertStopped(out)


class Money(Final):
    def test_azure_holds_the_stop_time_before_anything_starts(self):
        (self.out / "rf3/setup.ok").unlink()
        self.run_it(FAIL_CELL="rab-*")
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
        self.ledger.write_text(f"{int(time.time()) - 79200} x start\n{int(time.time())} x stop\n")   # 22 h at $2.04
        rc, log, out = self.run_it()
        self.assertNotEqual(rc, 0)
        self.assertIn("FAIL spend stop", out)
        self.assertEqual((log, self.az("start")), ([], []))
        self.assertStopped(out)

    def test_stops_before_work_the_budget_cannot_cover(self):
        # About $2.40 left, over an hour at either price but too little for the long work.
        rc, _, out = self.run_it(MAX_SPEND="3.4")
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
            rc, _, out = self.run_it(FAIL_CELL="rab-*", **env)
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
        rc, _, out = self.run_it(NO_DEALLOC="1", FAIL_CELL="rab-*")
        self.assertNotEqual(rc, 0)
        self.assertStopped(out)


class ClusterMoney(Money):
    """The same, for campaign-rf3.sh."""

    campaign, plan, brokers, fakes = "campaign-rf3.sh", rf3.SKIP, "10.0.0.1,10.0.0.2,10.0.0.3", rf3.FAKES + r"""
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


del Final   # a base class, with no tests of its own

if __name__ == "__main__":
    unittest.main()
