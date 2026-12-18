"""Drives azure.sh and azure-gate-cell.sh against the fake az and ssh in stubs/.

Nothing here reaches Azure or any network: stubs/az, ssh, scp and sleep sit first on PATH,
log their arguments to $STUB_LOG and answer with canned output; stubs/gcloud fails if called.

    python3 -m unittest scripts/perf/raft-parity/test_azure_stub.py
"""

import json
import os
import subprocess
import tempfile
import time
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
SUB = "00000000-1111-2222-3333-444444444444"


class AzureStub(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        t = Path(self.tmp.name)
        key = t / "key"
        subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(key)], check=True)
        self.log = t / "log"
        self.env = {
            **os.environ,
            "PATH": f"{HERE / 'stubs'}:{os.environ['PATH']}",
            "STUB_LOG": str(self.log),
            "STUB_STATE": str(t / "state"),
            "AZURE_SUBSCRIPTION_ID": SUB,
            "SSH_KEY_FILE": f"{key}.pub",
            "OPERATOR_CIDR": "203.0.113.7/32",
            "PARITY_HOME": str(t / "home"),
            "NAME": "t",
            "STUB_HEAD_SHA": "a" * 40,
            "STUB_BASE_SHA": "b" * 40,
        }
        self.log.touch()

    def tearDown(self):
        self.tmp.cleanup()

    def azure(self, *args, env=None):
        return subprocess.run(
            [str(HERE / "azure.sh"), *args],
            env={**self.env, **(env or {})},
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=300,
        )

    def calls(self, prefix):
        return [l for l in self.log.read_text().splitlines() if l.startswith(prefix)]

    def test_refuses_without_a_subscription(self):
        env = dict(self.env)
        del env["AZURE_SUBSCRIPTION_ID"]
        for sub in ("provision", "teardown", "status"):
            r = subprocess.run([str(HERE / "azure.sh"), sub], env=env, stdin=subprocess.DEVNULL,
                               capture_output=True, text=True, timeout=60)
            self.assertNotEqual(r.returncode, 0, sub)
            self.assertIn("AZURE_SUBSCRIPTION_ID", r.stdout + r.stderr, sub)
        self.assertEqual(self.calls("az "), [], "az must not run without a subscription")

    def test_provision_creates_three_tagged_vms_with_auto_shutdown(self):
        r = self.azure("provision")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        creates = self.calls("az vm create")
        self.assertEqual(len(creates), 3, "all three VMs must be created")
        for line in creates:
            self.assertIn("--tags felix-perf=parity-t", line)
        self.assertEqual(len(self.calls("az vm auto-shutdown")), 3)
        group = self.calls("az group create")[0]
        self.assertIn("autoTeardownAfter=", group)
        # The stub rejects any az call without the pin, so a missing one would have failed above.
        self.assertTrue(all(f"--subscription {SUB}" in l for l in self.calls("az ")))
        self.assertEqual(self.calls("gcloud"), [])

    def test_teardown_fails_while_anything_remains(self):
        self.assertEqual(self.azure("provision").returncode, 0)
        r = self.azure("teardown", env={"STUB_LEAK": "1"})
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("still present", r.stdout + r.stderr)
        r = self.azure("teardown")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("no resource tagged felix-perf=parity-t remains", r.stdout)

    def test_cost_needs_a_listed_size(self):
        r = self.azure("cost")
        self.assertEqual(r.returncode, 0)
        self.assertRegex(r.stdout, r"\$\d+\.\d\d/h")
        r = self.azure("cost", env={"VM_SIZE": "Standard_X99"})
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("vm_price", r.stdout + r.stderr)

    def test_gate_cell_writes_the_gates_row(self):
        self.assertEqual(self.azure("provision").returncode, 0)
        results = Path(self.tmp.name) / "results.jsonl"
        env = {**self.env, "PARITY_STATE": str(Path(self.env["PARITY_HOME"]) / "t"),
               "GATE_RUNID": "gate-test", "ENGINE": "raft", "CLUSTER": "on", "INGEST_RATE": "100000"}
        run = lambda *a, e=env: subprocess.run([str(HERE / "azure-gate-cell.sh"), *a], env=e,
                                               stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=120)
        r = run("head", "head", "rf3-1k-paced", "3", "1024", "64", "10", "1", str(results))
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        row = json.loads(results.read_text().splitlines()[0])
        self.assertEqual((row["side"], row["cell"], row["engine"], row["target_msg_s"]),
                         ("head", "rf3-1k-paced", "raft", 100000))
        self.assertTrue(row["cluster"])
        # The baseline takes no engine, and a cell the Azure trial cannot run is refused.
        r = run("baseline", "baseline", "rf3-1k", "3", "1024", "64", "10", "1", str(results),
                e={**env, "ENGINE": "raft", "INGEST_RATE": ""})
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        r = run("head", "head", "mem-1k", "mem", "1024", "64", "10", "1", str(results))
        self.assertEqual(r.returncode, 2)

    def test_one_failed_create_deletes_the_group(self):
        r = self.azure("provision", env={"STUB_FAIL_VM": "2"})
        self.assertNotEqual(r.returncode, 0)
        self.assertEqual(len(self.calls("az vm create")), 3, "the other creates are waited for")
        self.assertEqual(len(self.calls("az group delete")), 1, "a half-built group must not stay up")
        self.assertIn("deleting felix-perf-parity-t", r.stdout + r.stderr)

    def test_a_failed_auto_shutdown_deletes_the_group(self):
        r = self.azure("provision", env={"STUB_FAIL_SHUTDOWN": "1"})
        self.assertNotEqual(r.returncode, 0)
        self.assertEqual(len(self.calls("az group delete")), 1)
        self.assertFalse((Path(self.env["PARITY_HOME"]) / "t" / "deadline").exists())

    def test_every_resource_carries_the_tag(self):
        self.assertEqual(self.azure("provision", env={"PLACEMENT": "ppg"}).returncode, 0)
        for kind in ("az group create", "az network nsg create", "az network vnet create",
                     "az ppg create", "az disk create", "az vm create"):
            lines = self.calls(kind)
            self.assertTrue(lines, kind)
            for line in lines:
                self.assertIn("felix-perf=parity-t", line, kind)

    def test_max_hours_is_one_to_twenty_three(self):
        for bad in ("0", "24", "x"):
            r = self.azure("cost", env={"MAX_HOURS": bad})
            self.assertEqual(r.returncode, 2, bad)

    def test_the_deadline_stops_the_job_and_deallocates(self):
        state = Path(self.env["PARITY_HOME"]) / "t"
        state.mkdir(parents=True)
        (state / "deadline").write_text(str(int(time.time()) + 2))
        r = self.azure("run-limited", "/bin/sleep", "60")
        self.assertNotEqual(r.returncode, 0)
        self.assertEqual(len(self.calls("az vm deallocate")), 3)
        self.assertIn("keep billing until", r.stdout + r.stderr)

    def test_all_fetches_results_before_it_tears_down(self):
        gate = Path(self.env["PARITY_HOME"]) / "t" / "gate" / "gate-x"
        gate.mkdir(parents=True)
        (gate / "verdict.md").write_text("| rf1-1k | msg_s | FAIL |\n")
        r = self.azure("all", env={"STUB_FAIL_BUILD": "1"})
        self.assertNotEqual(r.returncode, 0)
        log = self.log.read_text().splitlines()
        fetch = [i for i, l in enumerate(log) if "tar -c bin/REV" in l]
        delete = [i for i, l in enumerate(log) if l.startswith("az group delete")]
        self.assertTrue(fetch and delete, "fetch and teardown must both run")
        self.assertLess(fetch[0], delete[0])
        self.assertTrue((Path(self.env["PARITY_HOME"]) / "t" / "gate-x.tar.gz").exists())

    def test_gate_cell_runs_the_queue_cell(self):
        self.assertEqual(self.azure("provision").returncode, 0)
        results = Path(self.tmp.name) / "results.jsonl"
        env = {**self.env, "PARITY_STATE": str(Path(self.env["PARITY_HOME"]) / "t"),
               "GATE_RUNID": "gate-test", "ENGINE": "raft", "QUEUE_TOTAL": "30000"}
        r = subprocess.run([str(HERE / "azure-gate-cell.sh"), "head", "head", "queue-p100", "3", "1024", "100",
                            "30", "1", str(results)], env=env, stdin=subprocess.DEVNULL,
                           capture_output=True, text=True, timeout=120)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        row = json.loads(results.read_text().splitlines()[0])
        self.assertEqual((row["cell"], row["acked"], row["published"]), ("queue-p100", 30000, 30000))
        self.assertIn("--scenario queue", "\n".join(self.calls("ssh")))


if __name__ == "__main__":
    unittest.main()
