"""The baseline arm of campaign-rf3.sh: the plan, and whole runs against a pretend cluster.

Nothing here reaches a cloud. The scripts are copied to a temporary directory where the few
functions that touch a VM are replaced; the az on PATH only answers listings.

    python3 -m unittest scripts/perf/cloud/test_rf3_baseline.py
"""

import os
import re
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
NEW, BASE = "a" * 40, "b" * 40
SKIP = {"SKIP_LATP": "1", "SKIP_CACHE": "1", "SKIP_LF": "1", "SKIP_FAIL": "1"}

AZ = """#!/usr/bin/env bash
case "$*" in
  *"powerState!="*) [ -e "$OUT/rf3/setup.ok" ] || echo felixperf-broker-0 ;;
  *"[name,powerState]"*) for v in broker-0 broker-1 broker-2 controlplane loadgen loadgen1 loadgen2 loadgen3; do printf 'felixperf-%s\\tVM deallocated\\n' "$v"; done ;;
esac
"""
RESEED = """#!/usr/bin/env bash
echo "reseed $AB_ACTIVE_REF" >> "$STATE/log"
echo "${WRONG_BUILD:-$AB_ACTIVE_REF}" > "$STATE/build"
echo 1 > "$STATE/leader"
[ -z "${SURVIVES:-}" ] || echo "tenant HTTP 409"
echo ">> creating streams now that the brokers are up"
"""
# Sourced just before the run starts, so these win.
FAKES = r"""
sleep() { :; }
headline() { :; }
do_mtu() { :; }
do_preflight() { echo "PREFLIGHT OK"; }
wait_ready() { :; }
distribute_token() { :; }
refresh_client_token() { :; }
record_session() { :; }
reset_streams() { :; }
finalize_features() { echo "finalize $*" >> "$STATE/log"; echo "$*" > "$STATE/features"; }
finalize_incarnations() { echo "generation_start majority_ack lease_free_reads stream_incarnations cache_incarnations raft_memory_shards raft_batch_entries" > "$STATE/features"; }
snap() {
  echo "run.ref=x $(cat "$STATE/build")"
  echo "m.sync_total=$1"
  printf '%s\n' "${CURRENT_OVERRIDES}" | sed 's/^/env./' | grep -v "^env.${LOSE_SETTING:-none}="
}
agent_on() {
  case "$2" in
    *"felix-agent snapshot"*) snap 0 ;;
    *lg.sha256=*) echo "lg.sha256=0" ;;
  esac
}
configure() { CURRENT_REF="$1"; CURRENT_OVERRIDES="$(merge_env "$(base_overrides)" "${@:2}" ${EXTRA_BROKER_ENV})"; }
repl_status() { echo "under=0 shards=48 perf-quorum:0=4,1=4,2=4;perf-durable-quorum:0=4,1=4,2=4"; }
cp_remote() {
  case "$1" in
    *fleet/features*) echo "__FEAT_BEGIN__serving=${SERVING:-3} enabled=$(tr ' ' ',' < "$STATE/features")__FEAT_END__" ;;
    *pin.py*) if [ "$(cat "$STATE/leader")" = 0 ]; then echo "__PIN_BEGIN__leader=felixperf-broker-0 inflight=0 move=-__PIN_END__"
              else echo 0 > "$STATE/leader"; echo "__PIN_BEGIN__leader=felixperf-broker-1 inflight=0 move=201__PIN_END__"; fi ;;
  esac
}
cell() {
  local d="${OUT}/cells/$1" vm
  echo "cell $1 $(cat "$STATE/build" | cut -c1) secs=${CELL_SECS} leader=$(cat "$STATE/leader")" >> "$STATE/log"
  [ "$1" != "${STOP_AT:-}" ] || exit 9
  mkdir -p "$d"
  for vm in "${BROKER_VMS[@]}"; do snap 0 > "$d/$vm.before.txt"; snap "${SYNCS:-5}" > "$d/$vm.after.txt"; done
  touch "$d/done"
}
"""


class Plan(unittest.TestCase):
    def dry(self, *args, **env):
        with tempfile.TemporaryDirectory() as out:
            return subprocess.run(
                [str(HERE / "campaign-rf3.sh"), *(args or ("--dry-run",))],
                env={**os.environ, "SESSION": "t", "OUT": out, "BUILD_SHA": NEW, **env},
                capture_output=True, text=True)

    def cells(self, text):
        return re.findall(r"^\[ *\d+/\d+\] (\S+)", text, re.M)

    def test_no_baseline_plans_no_baseline_cells(self):
        got = self.dry()
        self.assertEqual(got.returncode, 0, got.stderr)
        self.assertEqual(got.stderr, "")
        self.assertNotIn("base", " ".join(self.cells(got.stdout)))
        self.assertNotIn("smoke", got.stdout)
        self.assertIn("TEARDOWN_AFTER_H=12", self.dry("--print-provision").stdout)

    def test_every_baseline_cell_has_a_twin_and_blocks_alternate(self):
        names = self.cells(self.dry(BASELINE_REF=BASE, **SKIP).stdout)
        base = [n for n in names if n.startswith("rf3-base-")]
        self.assertEqual(sorted("rf3-" + n[len("rf3-base-"):] for n in base), sorted(set(names) - set(base)))
        arms = []
        for n in names:
            arm = "base" if n in base else "new"
            if arms[-1:] != [arm]:
                arms.append(arm)
        self.assertEqual(arms, ["new", "base", "new", "base"])
        self.assertEqual(len(names), 52)

    def test_same_or_unknown_baseline(self):
        self.assertEqual(self.dry(BASELINE_REF=NEW).returncode, 2)
        self.assertIn("placeholder", self.dry(BASELINE_REF="no-such-ref").stderr)


class Run(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        t = Path(self.tmp.name)
        self.c = t / "cloud"
        shutil.copytree(HERE, self.c, ignore=shutil.ignore_patterns("sessions", "session.env", "__pycache__"))
        (self.c / "sessions/logs").mkdir(parents=True)
        (self.c / "session.env").write_text("")
        (self.c / "sessions/t.env").write_text(
            f'GROUP=g\nBROKER_IPS=10.0.0.1,10.0.0.2,10.0.0.3\nCONTROLPLANE_IP=10.0.0.9\nREPLICATION_FACTOR=3\n'
            f'LOADGENS="felixperf-loadgen felixperf-loadgen1 felixperf-loadgen2 felixperf-loadgen3"\nBROKER_LABELS="{NEW} {BASE}"\n')
        self.script(self.c / "reseed.sh", RESEED)
        self.script(self.c / "fio-baseline.sh", "#!/bin/sh\n")
        # Every function is defined by this line, and nothing has run yet.
        campaign, mark = (self.c / "campaign-rf3.sh").read_text(), "\nsetup_session\n"
        self.assertEqual(campaign.count(mark), 1)
        (self.c / "campaign-rf3.sh").write_text(campaign.replace(mark, '\nsource "${here}/fakes.sh"' + mark))
        (self.c / "fakes.sh").write_text(FAKES)
        self.state = t / "state"
        self.state.mkdir()
        (t / "bin").mkdir()
        self.script(t / "bin/az", AZ)
        self.out = t / "out"
        (self.out / "rf3").mkdir(parents=True)
        (self.out / "rf3/setup.ok").touch()

    def script(self, path, text):
        path.write_text(text)
        path.chmod(0o755)

    def run_it(self, **env):
        (self.state / "log").write_text("")
        r = subprocess.run(
            [str(self.c / "campaign-rf3.sh")],
            env={**os.environ, "PATH": f"{self.c.parent}/bin:{os.environ['PATH']}", "SESSION": "t", "OUT": str(self.out),
                 "STATE": str(self.state), "AZURE_SUBSCRIPTION_ID": "00000000-1111-2222-3333-444444444444",
                 "CLOUD": "azure", "BUILD_SHA": NEW, "BASELINE_REF": BASE, **SKIP, **env},
            capture_output=True, text=True, timeout=300)
        logs = "".join(p.read_text() for p in sorted((self.c / "sessions/logs").glob("rf3-campaign*")))
        return r.returncode, (self.state / "log").read_text().splitlines(), logs

    def test_whole_run_then_nothing_left(self):
        rc, log, out = self.run_it()
        self.assertEqual(rc, 0, out)
        cells = [line.split() for line in log if line.startswith("cell ")]
        self.assertEqual(len(cells), 52)
        for _, name, build, secs, leader in cells:
            self.assertEqual(build, "b" if name.startswith("rf3-base-") else "a", name)
            self.assertEqual(secs, "secs=30" if "-smoke-" in name else "secs=90")
            if "-lat-" in name:
                self.assertEqual(leader, "leader=0", name)
        self.assertEqual([line[7] for line in log if line.startswith("reseed")], ["a", "b", "a", "b"])
        ident = (self.out / "cells/rf3-base-lat-dur-p256-t1/identity.txt").read_text()
        self.assertIn(f"felixperf-controlplane running=x {BASE}", ident)
        self.assertIn("leader=felixperf-broker-0", ident)
        rc, log, out = self.run_it()
        self.assertEqual((rc, log), (0, []), out)

    def test_resume_continues_on_the_right_arm(self):
        rc, _, _ = self.run_it(STOP_AT="rf3-q-mem-p256-b64-ack-t1")
        self.assertNotEqual(rc, 0)
        rc, log, out = self.run_it()
        self.assertEqual(rc, 0, out)
        self.assertEqual(log[0], f"reseed {NEW}")
        self.assertTrue(log[1].startswith("cell rf3-q-mem-p256-b64-ack-t1 a"), log[1])

    def test_half_a_pair_is_measured_again_after_the_vms_stopped(self):
        self.run_it(STOP_AT="rf3-base-smoke-lat-dur-p256")
        (self.out / "rf3/setup.ok").unlink()
        _, log, out = self.run_it(STOP_AT="rf3-base-q-mem-p256-b1-ack-t1")
        self.assertEqual([line.split()[1] for line in log if line.startswith("cell ")],
                         ["rf3-smoke-lat-dur-p256", "rf3-base-smoke-lat-dur-p256", "rf3-base-q-mem-p256-b1-ack-t1"], out)
        self.assertEqual(len(list(self.out.glob("cells-unpaired/rf3-smoke-lat-dur-p256.*"))), 1)

    def refused(self, text, cells=0, **env):
        rc, log, out = self.run_it(**env)
        self.assertNotEqual(rc, 0, out)
        self.assertIn(text, out)
        self.assertEqual(len([line for line in log if line.startswith("cell ")]), cells, log)
        self.assertEqual(list(self.out.glob("cells/*/done")), [])

    def test_wrong_build_stops(self):
        self.refused("did not form its cluster", WRONG_BUILD="c" * 40)

    def test_missing_broker_stops(self):
        self.refused("want 3 brokers serving", SERVING="2")

    def test_old_metadata_stops(self):
        self.refused("kept the other arm's metadata", SURVIVES="1")

    def test_setting_not_applied_stops(self):
        self.refused("FELIX_DURABLE_FSYNC_MODE=on_commit is not in the broker's environment", cells=1,
                     LOSE_SETTING="FELIX_DURABLE_FSYNC_MODE")

    def test_durable_cell_without_fsyncs_stops(self):
        self.refused("only 0 of 3 brokers flushed", cells=1, SYNCS="0")

    def test_results_are_not_mixed(self):
        self.run_it(STOP_AT="rf3-smoke-lat-dur-p256")
        for env in ({"BASELINE_REF": ""}, {"BUILD_SHA": "c" * 40}):
            rc, log, out = self.run_it(**env)
            self.assertNotEqual(rc, 0)
            self.assertEqual(log, [])
        self.assertIn("set BASELINE_REF again", out)

    def test_baseline_not_added_to_finished_cells(self):
        (self.out / "cells/rf3-q-mem-p256-b1-ack-t1").mkdir(parents=True)
        (self.out / "cells/rf3-q-mem-p256-b1-ack-t1/done").touch()
        rc, log, out = self.run_it()
        self.assertNotEqual(rc, 0)
        self.assertIn("cannot be paired", out)


if __name__ == "__main__":
    unittest.main()
