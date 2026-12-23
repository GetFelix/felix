"""session.sh and teardown.sh on Azure: what bills, who stops it, and what gets deleted.

The real scripts run in a temporary directory against pretend_az.sh. Nothing reaches a cloud.

    python3 -m unittest scripts/perf/cloud/test_session.py
"""

import os
import shutil
import signal
import subprocess
import tempfile
import time
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
os.environ["PATH"] = f"{HERE}/pretend:{os.environ['PATH']}"   # the git that knows the build of 40 a's
SUB = "00000000-1111-2222-3333-444444444444"
VMS = ["felixperf-" + v for v in ("broker-0", "broker-1", "broker-2", "controlplane", "loadgen", "loadgen-2")]


class Session(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.t = Path(tmp.name)
        self.c, self.state, self.perf = self.t / "cloud", self.t / "state", self.t / "perf"
        shutil.copytree(HERE, self.c, ignore=shutil.ignore_patterns("sessions", "session.env", "__pycache__"))
        (self.state / "stop").mkdir(parents=True)
        (self.t / "bin").mkdir()
        shutil.copy(HERE / "pretend_az.sh", self.t / "bin/az")
        for name, body in (("bicep", ":"), ("curl", "echo 9.9.9.9"), ("sleep", '[ "$1" -lt 100 ] || exec /bin/sleep "$1"')):
            self.script(self.t / "bin" / name, body)
        self.script(self.c / "seed.sh", '[ -z "${SEED_FAILS:-}" ]')
        (self.t / "key.pub").write_text("ssh-ed25519 x\n")
        self.ledger = self.perf / "spend.log"

    def script(self, path, body):
        path.write_text(f"#!/bin/bash\n{body}\n")
        path.chmod(0o755)

    def start(self, script="session.sh", **env):
        (self.state / "az").write_text("")
        base = {k: v for k, v in os.environ.items() if not k.startswith(("IDP_", "FELIX_", "GCP_"))}
        # A test run started with "&" ignores SIGINT, and bash cannot trap what it was started ignoring.
        def heed():
            for sig in (signal.SIGINT, signal.SIGHUP):
                signal.signal(sig, signal.SIG_DFL)
        return subprocess.Popen(
            [str(self.c / script)], preexec_fn=heed, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, start_new_session=True,
            env={**base, "PATH": f"{self.t}/bin:{os.environ['PATH']}", "STATE": str(self.state), "SPEND": str(self.ledger),
                 "FELIX_PERF_STATE": str(self.perf), "FELIX_SCRATCH": str(self.t / "scratch"), "SSH_KEY_FILE": str(self.t / "key.pub"),
                 "CLOUD": "azure", "AZURE_SUBSCRIPTION_ID": SUB, "SESSION": "s", "BROKER_REFS": "a" * 40, "LOADGEN_REF": "a" * 40,
                 "LOADGEN_COUNT": "2", "TEARDOWN_AFTER_H": "3", "TEARDOWN_POLLS": "3", "NEW_BUDGET": "" if self.ledger.exists() else "1", **env})

    def run_it(self, script="session.sh", **env):
        p = self.start(script, **env)
        out = p.communicate(timeout=120)[0]
        return p.returncode, out

    def events(self, session="s"):
        return [line.split()[2] for line in self.ledger.read_text().splitlines()[1:] if line.split()[1] == session]

    def az(self, verb):
        return [line for line in (self.state / "az").read_text().splitlines() if line.startswith(f"az {verb}")]

    def test_a_session_is_recorded_first_and_leaves_a_stop_on_every_vm(self):
        rc, out = self.run_it()
        self.assertEqual(rc, 0, out)
        before = [line.split()[2] for line in (self.state / "ledger-at-deployment").read_text().splitlines()[1:]]
        self.assertEqual(before, ["start", "rate", "idle"])
        self.assertEqual(sorted(p.name for p in (self.state / "stop").iterdir()), sorted(VMS))
        self.assertFalse(self.az("group delete"))
        self.assertIn("until", self.events())
        # The template sets the stop itself; no VM waits for this machine.
        self.assertRegex(self.az("deployment group create")[0], r" shutdownTime=\d{4} ")
        bicep = (HERE / "main.bicep").read_text()
        self.assertEqual(bicep.count("Microsoft.DevTestLab/schedules@"), 3)
        for vms in ("brokers[i].id", "controlPlane.id", "loadgens[i].id"):
            self.assertIn(f"targetResourceId: {vms}", bicep)

    def test_a_build_without_the_listener_fix_is_never_provisioned(self):
        for env, why in (({"NO_SPREAD": "1"}, "is a 0.8 build without #4080"), ({"BUILD_SHA": "c" * 40}, "not in this checkout"),
                         ({"NO_SPREAD": "1", "BROKER_REFS": "b" * 40}, "is a 0.8 build without #4080")):   # only the loadgen
            rc, out = self.run_it(**env)
            self.assertNotEqual(rc, 0)
            self.assertIn(why, out)
            self.assertEqual(self.az(""), [])
            self.assertFalse(self.ledger.exists())

    def assertDeleted(self, out):
        self.assertTrue(self.az("group delete"), out)
        self.assertFalse((self.state / "group").exists())
        self.assertEqual(self.events()[-1], "gone", out)

    def test_a_deployment_that_half_fails_is_deleted(self):
        rc, out = self.run_it(DEPLOY="fails")
        self.assertNotEqual(rc, 0)
        self.assertDeleted(out)

    def test_a_signal_during_the_deployment_deletes_it(self):
        for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
            p = self.start(DEPLOY="hangs")
            for _ in range(300):
                if (self.state / "deploying").exists() or p.poll() is not None:
                    break
                time.sleep(0.1)
            began = time.time()
            p.send_signal(sig)
            out = p.communicate(timeout=60)[0]
            self.assertEqual(p.returncode, 143, out)
            self.assertLess(time.time() - began, 20)
            self.assertDeleted(out)
            (self.state / "deploying").unlink()
            (self.state / "stop").mkdir(exist_ok=True)

    def test_one_vm_without_a_shutdown_deletes_the_session(self):
        for env in ({"NO_SCHEDULE_ON": "loadgen-2"}, {"LOST_SCHEDULE": VMS[1]}, {"LIST_FAILS": "1"}):
            rc, out = self.run_it(**env)
            self.assertNotEqual(rc, 0, env)
            self.assertFalse((self.c / "sessions/s.env").exists())
            self.assertDeleted(out)
            (self.state / "stop").mkdir(exist_ok=True)

    def test_a_later_failure_deallocates(self):
        rc, out = self.run_it(SEED_FAILS="1")
        self.assertNotEqual(rc, 0)
        self.assertFalse(self.az("group delete"))
        self.assertEqual(len(self.az("vm deallocate")), 1, out)
        self.assertEqual(self.events()[-1], "stop")

    def test_a_delete_that_does_not_happen_stays_in_the_ledger(self):
        rc, out = self.run_it(DEPLOY="fails", DELETE_IGNORED="1")
        self.assertNotEqual(rc, 0)
        self.assertIn("not verified deleted", out)
        self.assertNotIn("gone", self.events())

    def test_somebody_elses_group_is_left_alone(self):
        (self.state / "group").write_text("other\n")
        rc, out = self.run_it()
        self.assertNotEqual(rc, 0)
        self.assertIn("already exists", out)
        rc, out = self.run_it("teardown.sh")
        self.assertNotEqual(rc, 0)
        self.assertIn("not deleting", out)
        (self.state / "group").unlink()
        rc, _ = self.run_it(GROUP_QUERY_FAILS="1")   # cannot tell, so do not
        self.assertNotEqual(rc, 0)
        self.assertEqual(self.az("group"), [])

    def test_teardown_waits_until_the_group_is_gone(self):
        self.run_it()
        rc, out = self.run_it("teardown.sh")
        self.assertEqual(rc, 0, out)
        self.assertDeleted(out)

    def test_ledger_missing_or_damaged(self):
        for text in (None, "junk\n", "felix-perf-ledger 1\n1 s start\n1 s until\n"):
            self.perf.mkdir(exist_ok=True)
            self.ledger.unlink(missing_ok=True)
            if text:
                self.ledger.write_text(text)
            rc, out = self.run_it(NEW_BUDGET="")
            self.assertNotEqual(rc, 0)
            self.assertRegex(out, "no spend ledger|is damaged")
            self.assertEqual(self.az(""), [])
        rc, out = self.run_it(NEW_BUDGET="1")   # not over an old one
        self.assertNotEqual(rc, 0)
        self.assertEqual(self.az(""), [])

    def seed_ledger(self, *lines):
        self.perf.mkdir(exist_ok=True)
        now = int(time.time())
        self.ledger.write_text("felix-perf-ledger 1\n" + "".join(f"{now - ago} {rest}\n" for ago, rest in lines))

    def test_another_running_session_is_refused(self):
        self.seed_ledger((600, "other start"), (600, "other rate 2"), (600, "other idle 0.1"))
        rc, out = self.run_it()
        self.assertNotEqual(rc, 0)
        self.assertIn("session other is still running", out)
        self.assertEqual(self.az(""), [])

    def test_an_idle_session_is_charged_and_named(self):
        self.seed_ledger((360000, "other start"), (360000, "other rate 2"), (360000, "other idle 0.13"), (356400, "other stop"))
        _, out = self.run_it()
        self.assertIn("session other is deallocated but not torn down: $15.00 so far", out)

    def test_no_budget_no_deployment(self):
        self.seed_ledger((90000, "other start"), (90000, "other rate 2"), (90000, "other idle 0.1"), (0, "other gone"))
        rc, out = self.run_it()
        self.assertNotEqual(rc, 0)
        self.assertIn("under an hour left", out)
        self.assertEqual(self.az(""), [])


if __name__ == "__main__":
    unittest.main()
