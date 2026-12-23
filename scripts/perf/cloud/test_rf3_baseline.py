"""The baseline arm of campaign-rf3.sh: the plan, and whole runs against a pretend cluster.

Nothing here reaches a cloud. The scripts are copied to a temporary directory where the few
functions that touch a VM are replaced, and pretend_az.sh is the az on PATH.

    python3 -m unittest scripts/perf/cloud/test_rf3_baseline.py
"""

import csv
import os
import re
import shutil
import subprocess
import tempfile
import time
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
os.environ["PATH"] = f"{HERE}/pretend:{os.environ['PATH']}"   # the git that knows the build NEW
NEW, BASE = "a" * 40, "b" * 40
SUB = "00000000-1111-2222-3333-444444444444"
SKIP = {"SKIP_LATP": "1", "SKIP_CACHE": "1", "SKIP_LF": "1", "SKIP_FAIL": "1"}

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
do_preflight() { local i; for ((i = 0; i < NBROKERS; i++)); do echo "x OK fio 1"; done; echo "PREFLIGHT OK"; }
wait_ready() { :; }
distribute_token() { :; }
refresh_client_token() { :; }
record_session() { :; }
reset_streams() { :; }
finalize_features() { echo "finalize $*" >> "$STATE/log"; echo "$*" > "$STATE/features"; }
finalize_incarnations() { echo "generation_start majority_ack lease_free_reads stream_incarnations cache_incarnations raft_memory_shards raft_batch_entries" > "$STATE/features"; }
snap() {   # snap <fsyncs> [process start time]
  echo "run.ref=x $(cat "$STATE/build")"
  echo "proc.pid=7"; echo "proc.start=${2:-1}"; echo "boot=b"
  echo "m.sync_total=$1"
  printf '%s\n' "${CURRENT_OVERRIDES}" | sed 's/^/env./' | grep -v "^env.${LOSE_SETTING:-none}="
}
agent_on() {
  case "$2" in
    *"felix-agent snapshot"*) snap 0 ;;
    *lg.sha256=*) echo "lg.sha256=${SAME_LOADGEN:-$(echo "$2" | sed -n 's/.*ref)" = \(.\).*/\1/p')}" ;;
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
  pretend_result "$1" "$*"
}
# What the VMs would have left for finish_cell to judge. BAD_CELL picks the cells that CRASH (a VM),
# LOSE (a VM), FAILED (sends) or SILENT (a generator) spoil. Each broker binds the listeners it was
# asked for, or BOUND; ASKED is what the cell says it asked for.
pretend_result() {
  local d="${OUT}/cells/$1" vm crash="" lose="" failed=0 silent="" shards want ports p
  want="$(printf '%s\n' "${CURRENT_OVERRIDES}" | sed -n 's/^FELIX_QUIC_LISTENERS=//p')"; want="${want:-4}"
  ports="$(seq 5000 $(( 4999 + ${BOUND:-${ASKED:-${want}}} )))"
  fresh_cell_dir "$d"
  eval "${SPOIL:-}"
  case "$1" in ${BAD_CELL:-none}) crash="${CRASH:-}"; lose="${LOSE:-}"; failed="${FAILED:-0}"; silent="${SILENT:-}" ;; esac
  printf 'cell=%s\nref=r\narm=%s\ngenerators=%s\nargs=%s\nclient_mode=%s\n' "$1" "${CELL_ARM:-}" "${GENS[*]}" "${2#* * }" "${CELL_CLIENT_MODE:-}" > "$d/meta.env"
  echo "override.FELIX_QUIC_LISTENERS=${ASKED:-${want}}" >> "$d/meta.env"
  # NO_APPEND: the arm whose build does not count appends.
  local arm_sha="${BUILD_SHA}" appended=1000; [ "${CELL_ARM:-}" != "${BASE_ARM:-none}" ] || arm_sha="${BASELINE_REF}"
  [ "${CELL_ARM:-all}" != "${NO_APPEND:-}" ] || appended=0
  case " ${NO_APPEND_COUNTER_REFS:-} " in *" ${arm_sha} "*) echo "append_counter=none" >> "$d/meta.env" ;; esac
  case " ${LISTENER_REPORT_ONLY:-} " in *" all "*|*" ${CELL_ARM:-none} "*) echo "listener_check=report" >> "$d/meta.env" ;; esac
  for vm in "${BROKER_VMS[@]}" "$(cp_vm)"; do
    snap 0 > "$d/$vm.before.txt"
    [ "$vm" = "$lose" ] || snap "$([ "$vm" = "${NO_FSYNC:-}" ] && echo 0 || echo "${SYNCS:-5}")" "$([ "$vm" != "$crash" ] || echo 2)" > "$d/$vm.after.txt"
    # ONE_PORT: the arm whose generators all use the first listener. NO_COUNTS: the ports without a count.
    case "$vm" in *broker*)
      printf 'm.append_bytes=0\nm.publish_bytes=0\n' >> "$d/$vm.before.txt"
      printf 'm.append_bytes=%s\nm.publish_bytes=1000\n' "${appended}" >> "$d/$vm.after.txt"
      echo "listen.ports=$(echo $ports | tr ' ' ',')" >> "$d/$vm.before.txt"
      for p in $ports; do
        echo "port.$p.pkts=0" >> "$d/$vm.before.txt"
        case " ${NO_COUNTS:-} " in *" $p "*|*" all "*) continue ;; esac
        echo "port.$p.pkts=$(if [ "$p" = 5000 ]; then echo 100; elif [ "${CELL_ARM:-all}" = "${ONE_PORT:-}" ]; then echo 0; else echo 90; fi)" >> "$d/$vm.after.txt"
      done ;;
    esac
  done
  shards="$(seq 0 $(( ${BROKER_SHARDS:-${SHARDS}} - 1 )) | sed 's/.*/"&":9/' | tr '\n' ',')"
  for vm in "${GENS[@]}"; do
    [ "$vm" = "$silent" ] || echo "LOADGEN_JSON {\"scenario\":\"ingest\",\"failed_sends\":${failed},\"publish_retries\":0,\"acked_sends\":1000,\"forwarded_sends\":${FORWARDED:-0},\"cluster\":$([ "${RAN_AS:-${CELL_CLIENT_MODE:-cluster}}" = plain ] && echo false || echo true),\"throughput_mb_s\":77.5,\"per_shard_acked\":{${shards%,}}}" > "$d/$vm.run.txt"
  done
  finish_cell "$d" 0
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
        self.assertIn("TEARDOWN_AFTER_H=3 ", self.dry("--print-provision").stdout)

    def test_every_baseline_cell_has_a_twin_and_blocks_alternate(self):
        names = self.cells(self.dry(BASELINE_REF="v0.6.2", **SKIP).stdout)
        base = [n for n in names if n.startswith("v062-")]
        self.assertEqual(sorted("v080-" + n[len("v062-"):] for n in base), sorted(set(names) - set(base)))
        arms = []
        for n in names:
            arm = n[:4]
            if arms[-1:] != [arm]:
                arms.append(arm)
        self.assertEqual(arms, ["v080", "v062", "v080", "v062"])
        self.assertEqual(len(names), 52)

    def test_a_build_without_the_listener_fix_is_refused(self):
        for args in (("--dry-run",), ("--print-provision",), ()):
            r = self.dry(*args, NO_SPREAD="1", CAMP_CAFFEINATED="1")
            self.assertEqual((r.returncode, r.stdout), (2, ""), args)
            self.assertIn("is a 0.8 build without #4080", r.stderr)
        r = self.dry(LOADGEN_SHA="c" * 40)
        self.assertEqual(r.returncode, 2)
        self.assertIn("not in this checkout", r.stderr)

    def test_same_or_unknown_baseline(self):
        self.assertEqual(self.dry(BASELINE_REF=NEW).returncode, 2)
        self.assertIn("placeholder", self.dry(BASELINE_REF="no-such-ref").stderr)
        self.assertIn("NEW_ARM", self.dry(BASELINE_REF="v0.8.0").stderr)

    def test_two_arms_never_share_a_generic_name(self):
        for campaign in ("campaign-rf3.sh", "campaign-final.sh"):
            r = subprocess.run([str(HERE / campaign), "--dry-run"], capture_output=True, text=True,
                               env={**os.environ, "SESSION": "t", "BUILD_SHA": NEW, "BASELINE_REF": "v0.6.2", "PAGE_ONLY": "1"})
            names = [n for n in self.cells(r.stdout) if not n.startswith("nats-")]
            self.assertTrue(names, r.stderr)
            self.assertEqual([n for n in names if not n.startswith(("v080-", "v062-")) or re.search(r"\b(base|rel|new|old)\b", n)], [])


class Run(unittest.TestCase):
    """A copy of the scripts and a pretend cluster."""

    campaign, step, plan, brokers, fakes = "campaign-rf3.sh", "rf3", SKIP, "10.0.0.1,10.0.0.2,10.0.0.3", FAKES
    shards = 12

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        t = Path(self.tmp.name)
        self.c = t / "cloud"
        shutil.copytree(HERE, self.c, ignore=shutil.ignore_patterns("sessions", "session.env", "__pycache__"))
        (self.c / "sessions/logs").mkdir(parents=True)
        (self.c / "session.env").write_text("")
        (self.c / "sessions/t.env").write_text(
            f'GROUP=g\nBROKER_IPS={self.brokers}\nSHARDS={self.shards}\nCONTROLPLANE_IP=10.0.0.9\nREPLICATION_FACTOR=3\n'
            f'LOADGENS="felixperf-loadgen felixperf-loadgen1 felixperf-loadgen2 felixperf-loadgen3"\nBROKER_LABELS="{NEW} {BASE}"\n')
        self.script(self.c / "reseed.sh", RESEED)
        self.script(self.c / "fio-baseline.sh", "#!/bin/sh\n")
        # Every function is defined by this line, and nothing has run yet.
        self.path = self.c / self.campaign
        campaign, mark = self.path.read_text(), "\nsetup_session\n"
        self.assertEqual(campaign.count(mark), 1)
        self.path.write_text(campaign.replace(mark, '\nsource "${here}/fakes.sh"' + mark))
        (self.c / "fakes.sh").write_text(self.fakes)
        self.state = t / "state"
        (self.state / "stop").mkdir(parents=True)
        nodes = [f"broker-{i}" for i in range(len(self.brokers.split(",")))] + ["controlplane", "loadgen", "loadgen1", "loadgen2", "loadgen3"]
        self.vms = [f"felixperf-{n}" for n in nodes]
        (self.state / "vms").write_text("\n".join(self.vms) + "\n")
        self.perf = t / "perf"
        self.perf.mkdir()
        self.ledger = self.perf / "spend.log"
        self.ledger.write_text(f"felix-perf-ledger 1\n{int(time.time())} t start\n")
        (t / "bin").mkdir()
        shutil.copy(HERE / "pretend_az.sh", t / "bin/az")
        self.out = t / "out"
        self.own = self.out / self.step
        self.own.mkdir(parents=True)
        (self.own / "setup.ok").touch()
        (self.own / "preflight.txt").write_text("x OK fio 1\n" * len(self.brokers.split(",")) + "PREFLIGHT OK\n")

    def script(self, path, text):
        path.write_text(text)
        path.chmod(0o755)

    def env(self, **env):
        return {**os.environ, "PATH": f"{self.c.parent}/bin:{os.environ['PATH']}", "SESSION": "t", "OUT": str(self.out),
                "STATE": str(self.state), "SETUP_OK": str(self.own / "setup.ok"), "AZURE_SUBSCRIPTION_ID": SUB, "CLOUD": "azure",
                "FELIX_PERF_STATE": str(self.perf), "BUILD_SHA": NEW, "BASELINE_REF": BASE, "BASE_ARM": "v062", **self.plan, **env}

    def start(self, **env):
        for f in ("log", "az"):
            (self.state / f).write_text("")
        return subprocess.Popen([str(self.path)], env=self.env(**env), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)

    def finish(self, p):
        out = p.communicate(timeout=300)[0]
        logs = "".join(f.read_text() for f in sorted((self.c / "sessions/logs").glob("*-campaign.*")))
        return p.returncode, (self.state / "log").read_text().splitlines(), out + logs

    def run_it(self, **env):
        return self.finish(self.start(**env))

    def cells(self, log):
        return [line.split()[1] for line in log if line.startswith("cell ")]

    def test_whole_run_then_nothing_left(self):
        rc, log, out = self.run_it()
        self.assertEqual(rc, 0, out)
        cells = [line.split() for line in log if line.startswith("cell ")]
        self.assertEqual(len(cells), 52)
        for _, name, build, secs, leader in cells:
            self.assertEqual(build, "b" if name.startswith("v062-") else "a", name)
            self.assertEqual(secs, "secs=30" if "-smoke-" in name else "secs=90")
            if "-lat-" in name:
                self.assertEqual(leader, "leader=0", name)
        self.assertEqual([line[7] for line in log if line.startswith("reseed")], ["a", "b", "a", "b"])
        ident = (self.out / "cells/v062-rf3-lat-dur-p256-t1/identity.txt").read_text()
        self.assertIn(f"felixperf-controlplane running=x {BASE}", ident)
        self.assertIn("leader=felixperf-broker-0", ident)
        rc, log, out = self.run_it()
        self.assertEqual((rc, log), (0, []), out)

    def test_resume_continues_on_the_right_arm(self):
        rc, _, _ = self.run_it(STOP_AT="v080-rf3-q-mem-p256-b64-ack-t1")
        self.assertNotEqual(rc, 0)
        rc, log, out = self.run_it()
        self.assertEqual(rc, 0, out)
        self.assertEqual(log[0], f"reseed {NEW}")
        self.assertTrue(log[1].startswith("cell v080-rf3-q-mem-p256-b64-ack-t1 a"), log[1])

    def test_half_a_pair_is_measured_again_after_the_vms_stopped(self):
        self.run_it(STOP_AT="v062-rf3-smoke-lat-dur-p256")
        (self.out / "rf3/setup.ok").unlink()
        _, log, out = self.run_it(STOP_AT="v062-rf3-q-mem-p256-b1-ack-t1")
        self.assertEqual([line.split()[1] for line in log if line.startswith("cell ")],
                         ["v080-rf3-smoke-lat-dur-p256", "v062-rf3-smoke-lat-dur-p256", "v062-rf3-q-mem-p256-b1-ack-t1"], out)
        self.assertEqual(len(list(self.out.glob("cells-unpaired/v080-rf3-smoke-lat-dur-p256.*"))), 1)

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
        self.run_it(STOP_AT="v080-rf3-smoke-lat-dur-p256")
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

    # ---- a cell that must not be published

    def test_a_restart_or_a_failed_send_spoils_the_cell(self):
        bad = "v080-rf3-q-dur-p4096-b64-ack-t1"
        for env, why in (({"CRASH": self.vms[1]}, f"{self.vms[1]}: restarted during the cell"),
                         ({"CRASH": "felixperf-controlplane"}, "felixperf-controlplane: restarted"),
                         ({"LOSE": self.vms[0]}, f"{self.vms[0]}: no boot after the cell"),
                         ({"FAILED": "3"}, "12 failed sends"),
                         ({"SILENT": self.vms[-1]}, f"{self.vms[-1]}: no result")):
            with self.subTest(env):
                shutil.rmtree(self.out / "cells", ignore_errors=True)
                rc, log, out = self.run_it(PAGE_ONLY="1", BAD_CELL=bad, **env)
                self.assertNotEqual(rc, 0)
                self.assertIn(f"baseline pairs incomplete: {bad[5:]}", out)
                self.assertFalse((self.out / f"cells/{bad}/done").exists())
                self.assertIn(why, (self.out / f"cells/{bad}/invalid.txt").read_text())
                self.assertEqual(self.cells(log).count(bad), 2)   # tried again, and the first try is kept
                self.assertEqual(len(list(self.out.glob(f"cells-invalid/{bad}.*"))), 1)
                shutil.rmtree(self.out / "cells-invalid")
                if "FAILED" in env:
                    summary = (self.out / "summary.md").read_text()
                    row = next(line for line in summary.splitlines() if line.startswith(f"| {bad[:-3]} |"))
                    self.assertIn("1/2", row)   # the other trial stands

    # ---- the smoke check

    def test_smoke_check_names_what_is_wrong(self):
        for env, what in (({}, None),
                          ({"SPOIL": 'rm -f "$STATE/stop/felixperf-loadgen1"'}, "shutdown on every VM"),
                          ({"SPOIL": 'echo "1 t until 5" >> "$SPEND_LEDGER"'}, "ledger"),
                          ({"SPOIL": 'echo "PREFLIGHT OK" > "$ARM_DIR/preflight.txt"'}, "fio gate"),
                          ({"SPOIL": 'echo serving=3 enabled=lease_free_reads > "$ARM_DIR/features-v062.txt"'}, "v062 features"),
                          ({"SAME_LOADGEN": "x"}, "loadgens differ"),
                          ({"SPOIL": 'tail -1 "$ARM_DIR/loadgen-v080.txt" > "$STATE/x"; cp "$STATE/x" "$ARM_DIR/loadgen-v080.txt"'},
                           "v080 loadgen on every generator"),
                          ({"FORWARDED": "50"}, "v062 forwarded_sends"),
                          ({"BROKER_SHARDS": "1"}, "v080 shards"),
                          ({"ASKED": "1"}, r"v080 listeners: .*\(0 of 3 brokers used 2\)"),
                          ({"NO_FSYNC": self.vms[2]}, "v062 fsyncs")):
            with self.subTest(what):
                shutil.rmtree(self.out / "cells", ignore_errors=True)
                self.ledger.write_text(f"felix-perf-ledger 1\n{int(time.time())} t start\n")
                (self.own / "preflight.txt").write_text("x OK fio 1\n" * 3 + "PREFLIGHT OK\n")
                rc, log, out = self.run_it(SMOKE_ONLY="1", **env)
                check = (self.own / "smoke-check.txt").read_text()
                self.assertEqual(rc == 0, what is None, out)
                self.assertEqual([c for c in self.cells(log) if "-smoke-" not in c], [])
                self.assertEqual([line for line in check.splitlines() if not line.startswith("PASS")] != [], what is not None, check)
                self.assertGreaterEqual(check.count("PASS"), 15 if what is None else 1)
                if what:
                    self.assertRegex(check, f"(?m)^FAIL {what}")

    def test_one_busy_listener_stops_before_the_paid_cells(self):
        rc, log, out = self.run_it(ONE_PORT="v080")
        self.assertNotEqual(rc, 0)
        self.assertEqual([c for c in self.cells(log) if "-smoke-" not in c], [])
        self.assertIn("smoke cell v080-rf3-smoke-dur-p4096-b64 failed twice (felixperf-broker-0: port 5000 took 100% of the packets "
                      "over 2 listeners (limit 65%)", out)

    def test_a_v06_cluster_client_may_use_one_listener(self):
        rc, _, out = self.run_it(ONE_PORT="v062", SMOKE_ONLY="1")
        self.assertEqual(rc, 0, out)

    def test_missing_listener_evidence_spoils_measured_cells_too(self):
        bad = "v080-rf3-q-dur-p256-b64-ack-t1"
        for knob, why in (("NO_COUNTS=all", "no packet count for port 5000, 5001"), ("NO_COUNTS=5000", "no packet count for port 5000"),
                          ("BOUND=1", "bound 1 listeners, not the 2 asked for")):
            with self.subTest(knob):
                shutil.rmtree(self.out / "cells", ignore_errors=True)
                rc, _, out = self.run_it(PAGE_ONLY="1", SPOIL=f'case "$1" in {bad}) {knob};; *) NO_COUNTS=; BOUND=;; esac; '
                                         'ports="$(seq 5000 $(( 4999 + ${BOUND:-2} )))"')
                self.assertNotEqual(rc, 0)
                self.assertIn(f"baseline pairs incomplete: {bad[5:]}", out)
                self.assertIn(f"felixperf-broker-0: {why}\n", (self.out / f"cells/{bad}/invalid.txt").read_text())

    def test_a_durable_cell_that_appended_nothing_stops_the_smoke(self):
        rc, log, out = self.run_it(NO_APPEND="v080")
        self.assertNotEqual(rc, 0)
        self.assertEqual([c for c in self.cells(log) if "-smoke-" not in c], [])
        self.assertIn("smoke cell v080-rf3-smoke-dur-p4096-b64 failed twice (append counter stayed at zero", out)
        rc, _, out = self.run_it(NO_APPEND="v080", NO_APPEND_COUNTER_REFS=NEW, SMOKE_ONLY="1")
        self.assertEqual(rc, 0, out)

    def test_smoke_check_guards_every_start(self):
        rc, _, out = self.run_it(SMOKE_ONLY="1", NO_DEALLOC="1")
        self.assertEqual(rc, 0, out)
        self.assertFalse((self.own / "trim").exists())
        (self.own / "preflight.txt").write_text("PREFLIGHT OK\n")
        rc, log, out = self.run_it()
        self.assertNotEqual(rc, 0)
        self.assertIn("FAIL fio gate", out)
        self.assertEqual(self.cells(log), [])

    # ---- one campaign, one budget

    def test_second_campaign_is_refused(self):
        lock = self.perf / "campaign.lock"
        lock.mkdir()
        for owner, text in ((str(os.getpid()), "is running"), ("999999", "was left by a run that died")):
            (lock / "owner").write_text(f"{owner} other session.sh\n")
            rc, log, out = self.run_it()
            self.assertNotEqual(rc, 0)
            self.assertIn(text, out)
            self.assertEqual((log, (self.state / "az").read_text()), ([], ""))   # its VMs are not touched either
            self.assertTrue(lock.exists())

    def test_a_lost_ledger_stops_the_run(self):
        now = int(time.time())
        for text, why in ((None, "no usable spend ledger"), ("felix-perf-ledger 1\n", "does not know session t"),
                          (f"felix-perf-ledger 1\n{now} t start\n{now} other start\n", "another session is running")):
            self.ledger.unlink(missing_ok=True)
            if text:
                self.ledger.write_text(text)
            rc, log, out = self.run_it()
            self.assertNotEqual(rc, 0)
            self.assertIn(why, out)
            self.assertEqual(log, [])
            self.assertNotIn("vm start", (self.state / "az").read_text())
            self.assertEqual(self.ledger.exists(), text is not None)
            self.assertFalse((self.perf / "campaign.lock").exists())


class Cell(unittest.TestCase):
    """The real cell() of cells.sh, with only the transport replaced."""

    def run_cell(self, *want, scenario="ingest", loadgen="{}", **env):
        """One cell; what each VM was sent, and the cell's meta.env."""
        with tempfile.TemporaryDirectory() as t:
            t = Path(t)
            (t / "c").mkdir()
            shutil.copytree(HERE, t / "c", ignore=shutil.ignore_patterns("sessions", "session.env", "__pycache__"), dirs_exist_ok=True)
            (t / "c/sessions").mkdir()
            (t / "c/sessions/t.env").write_text('GROUP=g\nBROKER_IPS=1.1.1.1\nCONTROLPLANE_IP=1.1.1.2\nLOADGENS="felixperf-loadgen"\n')
            r = subprocess.run(["bash", "-c", f"""
                set -uo pipefail; here={t}/c; source {t}/c/cells.sh
                CURRENT_OVERRIDES=FELIX_QUIC_LISTENERS=1
                fetch_file() {{
                  case "$2" in ${{NO_FILE:-none}}) return 1 ;; esac
                  printf 't\tappend_bytes\n1\t1\n2\t2\n' | gzip | base64 > "$3"; echo "$2" >> {t}/fetched
                }}
                run_on_str() {{
                  printf '%s\n' "$2" > {t}/one.$$.$RANDOM$RANDOM
                  sh -n -c "$2" || echo "does not parse" >> {t}/bad
                  case "$2" in *"felix-loadgen --brokers"*) echo 'LOADGEN_JSON {loadgen}' ;; *) printf 'proc.pid=1\nproc.start=1\nboot=1\nrun.ref=x\nlisten.ports=5000\n' ;; esac
                }}
                cell one 1 --scenario {scenario} --stream perf --shards 48 --keys 48"""],
                env={**os.environ, "SESSION": "t", "CLOUD": "azure", "OUT": f"{t}/out", "AZURE_SUBSCRIPTION_ID": SUB, "FELIX_SCRATCH": f"{t}/s", **env},
                capture_output=True, text=True)
            self.assertFalse((t / "bad").exists(), r.stdout + r.stderr)
            d = t / "out/cells/one"
            return ([f.read_text() for f in t.glob("one.*")], (d / "meta.env").read_text(),
                    (d / "invalid.txt").read_text() if (d / "invalid.txt").exists() else "", sorted(f.name for f in d.glob("*.gz")))

    def flag(self, sent, help_text):
        """The client flag the generator's own script picks on a loadgen with this help."""
        script = next(s for s in sent if "felix-loadgen --brokers" in s)
        part = script[script.index("cl=\n"):script.index("felix-loadgen --brokers")]
        with tempfile.TemporaryDirectory() as t:
            (Path(t) / "felix-loadgen").write_text(f"#!/bin/sh\necho '{help_text}'\n")
            (Path(t) / "felix-loadgen").chmod(0o755)
            return subprocess.run(["sh", "-c", f'{part}\necho "[$cl]"'], check=True, capture_output=True, text=True,
                                  env={**os.environ, "PATH": f"{t}:{os.environ['PATH']}"}).stdout.strip()

    def test_each_client_mode_asks_for_its_client(self):
        old, new = "ingest: --cluster", "ingest: --no-cluster, --cluster (accepted)"
        for mode, flags in (("plain", ("[]", "[--no-cluster]")), ("cluster", ("[--cluster]", "[--cluster]")), ("", ("[--cluster]", "[--cluster]"))):
            ran = "false" if mode == "plain" else "true"
            sent, meta, invalid, _ = self.run_cell(CELL_CLIENT_MODE=mode, loadgen=f'{{"cluster":{ran}}}')
            self.assertEqual((self.flag(sent, old), self.flag(sent, new)), flags, mode)
            self.assertEqual(("client_mode=" + mode in meta.split()), bool(mode))
            self.assertEqual(invalid, "")
        self.assertIn("the generators ran the cluster client, not plain", self.run_cell(CELL_CLIENT_MODE="plain", loadgen='{"cluster":true}')[2])
        # pubsub chooses its own client, whatever the campaign asks of ingest.
        for flags, route, mode in (("", "owner", "cluster"), ("--batch 1", "owner", "cluster"), ("--batch 64", "entry", "plain"),
                                   ("--batch 1 --via-entry", "entry", "plain")):
            _, meta, invalid, _ = self.run_cell(CELL_CLIENT_MODE="plain", scenario=f"pubsub {flags}", loadgen=f'{{"publish_route":"{route}"}}')
            self.assertIn(f"client_mode={mode}\n", meta, flags)
            self.assertEqual(invalid, "", flags)
        self.assertIn("the generators ran the plain client, not cluster", self.run_cell(scenario="pubsub", loadgen='{"publish_route":"entry"}')[2])

    def test_a_stall_record_is_started_stopped_and_fetched(self):
        sent, meta, _, files = self.run_cell(STALL_WATCH="1")
        self.assertIn("stall_watch=1", meta)
        self.assertEqual(files, ["felixperf-broker-0.stall.jsonl.gz"])
        start = [s for s in sent if "felix-stall-watch start 'one'" in s]
        self.assertEqual((len(start), len([s for s in sent if "felix-stall-watch stop 'one'" in s])), (1, 1))
        body = start[0].split("<<'STALL_WATCH_EOF'\n")[1].split("\nSTALL_WATCH_EOF\n")[0]
        self.assertEqual(body, (HERE / "remote/stall-watch.py").read_text().rstrip("\n"))
        # The metrics address is read on the broker.
        with tempfile.TemporaryDirectory() as t:
            (Path(t) / "broker.env").write_text("A=1\nFELIX_BROKER_METRICS_BIND=0.0.0.0:9100\n")
            tail = start[0].split("\nSTALL_WATCH_EOF\n")[1].replace("/etc/felix/broker.env", f"{t}/broker.env").replace("python3 ", "echo ")
            self.assertIn("start one http://0.0.0.0:9100/metrics", subprocess.run(["sh", "-c", tail], capture_output=True, text=True).stdout)
        self.assertNotIn("felix-stall-watch", "".join(self.run_cell()[0]))
        self.assertIn("felixperf-broker-0: no stall record", self.run_cell(STALL_WATCH="1", NO_FILE="*felix-stall*")[2])

    def test_a_cell_without_its_series_is_not_done(self):
        self.assertEqual(self.run_cell(NO_FILE="*felix-samples*")[2], "felixperf-broker-0: no series\n")

    def test_the_whole_script_reaches_the_generator(self):
        with tempfile.TemporaryDirectory() as t:
            t = Path(t)
            shutil.copytree(HERE, t / "c", ignore=shutil.ignore_patterns("sessions", "__pycache__"))
            (t / "c/sessions").mkdir()
            (t / "c/sessions/t.env").write_text('GROUP=g\nBROKER_IPS=1.1.1.1\nCONTROLPLANE_IP=1.1.1.2\nLOADGENS="felixperf-loadgen"\n')
            r = subprocess.run(["bash", "-c", f"""
                set -uo pipefail; here={t}/c; source {t}/c/cells.sh
                CURRENT_OVERRIDES=FELIX_QUIC_LISTENERS=1
                fetch_series() {{ printf 't\tappend_bytes\n1\t1\n2\t2\n' > "$1/felixperf-broker-0.series.tsv"; }}
                run_on_str() {{
                  [ $# = 2 ] || echo "arguments: $#" >> {t}/bad
                  sh -n -c "$2" || echo "does not parse" >> {t}/bad
                  case "$2" in *"felix-loadgen --brokers"*) printf '%s' "$2" > {t}/sent; echo 'LOADGEN_JSON {{"failed_sends":0}}' ;;
                    *) printf 'proc.pid=1\nproc.start=1\nboot=1\nrun.ref=x\nlisten.ports=5000\n' ;; esac
                }}
                cell one 1 --scenario ingest --stream perf --shards 48 --keys 48"""],
                env={**os.environ, "SESSION": "t", "CLOUD": "azure", "OUT": f"{t}/out", "AZURE_SUBSCRIPTION_ID": SUB, "FELIX_SCRATCH": f"{t}/s"},
                capture_output=True, text=True)
            self.assertFalse((t / "bad").exists(), r.stdout + r.stderr)
            sent = (t / "sent").read_text()
            self.assertIn("--scenario ingest --stream perf --shards 48 --keys 48 ${cl} --start-at", sent)
            self.assertIn("cl=--cluster", sent)
            self.assertIn("but the broker says", sent)
            self.assertTrue((t / "out/cells/one/done").exists(), r.stdout + r.stderr)


class NatsCell(unittest.TestCase):
    """The real nats_cell and nats_lat, with only the transport replaced."""

    def test_a_cell_without_its_series_is_rejected_and_runs_again(self):
        for source, call, scenario in (("nats-lib.sh", "nats_cell x always js-sync 256 1 1 1 1", "NATS_BENCH_JSON"),
                                       ("nats-latency.sh", "nats_lat x always js 256", "LOADGEN_JSON")):
            with self.subTest(source), tempfile.TemporaryDirectory() as t:
                t = Path(t)
                shutil.copytree(HERE, t / "c", ignore=shutil.ignore_patterns("sessions", "session.env", "__pycache__"))
                (t / "c/sessions").mkdir()
                (t / "c/sessions/t.env").write_text('GROUP=g\nBROKER_IPS=1.1.1.1\nCONTROLPLANE_IP=1.1.1.2\nLOADGENS="felixperf-loadgen"\n')
                r = subprocess.run(["bash", "-c", f"""
                    set -uo pipefail; STEPS=none; source {t}/c/nats/{source}
                    nats_reset() {{ :; }}; calibrate() {{ echo 1; }}
                    nats_agent_on() {{ printf 'proc.id=1\nhost.mtu=1\n{scenario} {{}}\n'; }}
                    run_on_str() {{ echo '{scenario} {{}}'; }}
                    fetch_file() {{ [ -e {t}/again ] || return 1; printf 't\tappend_bytes\n1\t1\n2\t2\n' | gzip | base64 > "$3"; }}
                    EXPECT_MTU=1 NGEN=1
                    {call}; echo ===; ls "$OUT/cells/x"; cat "$OUT/cells/x/invalid.txt"
                    touch {t}/again; {call}; echo ===; ls "$OUT/cells/x" "$OUT/cells-invalid" """, f"{t}/c/nats/{source}"],
                    env={**os.environ, "SESSION": "t", "CLOUD": "azure", "OUT": f"{t}/out", "AZURE_SUBSCRIPTION_ID": SUB, "FELIX_SCRATCH": f"{t}/s"},
                    capture_output=True, text=True)
                _, first, second = r.stdout.split("===\n")
                self.assertNotIn("done", first.split(), r.stdout + r.stderr)
                self.assertIn("\nfelixperf-broker-0: no series\n", first)
                self.assertIn("done", second.split(), r.stdout + r.stderr)
                self.assertRegex(second, r"(?m)^x\.\d+$")


class Summary(unittest.TestCase):
    def test_a_group_without_a_valid_trial_has_no_number(self):
        with tempfile.TemporaryDirectory() as t:
            for name, valid in (("good-t1", True), ("bad-t1", False), ("bad-t2", False)):
                d = Path(t) / "cells" / name
                d.mkdir(parents=True)
                (d / "meta.env").write_text(f"cell={name}\nref=r\narm=v062\ngenerators=g\nargs=--scenario ingest --stream perf\noverride.FELIX_QUIC_LISTENERS=1\n")
                (d / "felixperf-broker-0.before.txt").write_text("listen.ports=5000\n")
                (d / "g.run.txt").write_text('LOADGEN_JSON {"throughput_mb_s": 777.7, "failed_sends": 4, "publish_retries": 2, "batch_ack_latency_us": {"p50": 888, "p99": 999}}\n')
                (d / ("done" if valid else "invalid.txt")).write_text("" if valid else "4 failed sends\n")
            subprocess.run([str(HERE / "summarize.py"), t] if os.access(HERE / "summarize.py", os.X_OK) else ["python3", str(HERE / "summarize.py"), t], check=True, capture_output=True)
            rows = [line for line in (Path(t) / "summary.md").read_text().splitlines() if line.startswith(("| good", "| bad"))]
            self.assertEqual(len(rows), 2)
            self.assertIn("777.7", rows[1])
            self.assertIn("no valid trial: 4 failed sends", rows[0])
            self.assertNotRegex(rows[0], r"777|888|999")
            self.assertEqual(rows[0].count("|"), rows[1].count("|"))
            table = list(csv.DictReader((Path(t) / "cells.csv").read_text().splitlines()))
            for r in table:
                self.assertEqual((r["client_mb_s"] != "", r["arm"], r["failed_sends"], r["publish_retries"]), (r["cell"] == "good-t1", "v062", "4", "2"))


if __name__ == "__main__":
    unittest.main()
