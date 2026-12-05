"""Tests for ipm_gate.py: python3 -m unittest discover -s scripts/perf -p 'test_ipm_gate.py'"""
import contextlib
import io
import shutil
import sys
import tempfile
import tomllib
import unittest
from pathlib import Path

import ipm_gate

BASELINE = """\
tolerance_pct = 3.0
max_drop_pct = 30.0

[aarch64]
commit = "abc"
toolchain = "rustc"
runs = 5
reps = 5
b1 = 300000
b64 = 9000

[aarch64.pace]
b1 = 20
b64 = 4000
"""


def cell(value, pace=None, reps=5, issued=None):
    return {
        "user_per_message": value,
        "user_spread_pct": 1.0,
        "pace_msg_s": pace,
        "reps": [{"issued_msg_s": issued if issued is not None else pace} for _ in range(reps)],
    }


def result(b1, b64=9000.0, pace=20, failures=(), commit="abc", reps=5, cpu="cpu-a", idle=None):
    cells = {
        "b1": cell(b1, pace, reps),
        "b64": cell(b64, 4000, reps),
        "b64_mqtt_idle": cell(b64 if idle is None else idle, 4000, reps),
    }
    return {
        "arch": "aarch64",
        "commit": commit,
        "toolchain": "rustc",
        "cpu": cpu,
        "cells": cells,
        "measurement_failures": list(failures),
    }


class GateTest(unittest.TestCase):
    def setUp(self):
        self.dir = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.dir)
        path = self.dir / "ipm-baseline.toml"
        path.write_text(BASELINE)
        self.old = ipm_gate.BASELINE
        ipm_gate.BASELINE = path
        self.addCleanup(setattr, ipm_gate, "BASELINE", self.old)

    def run_quietly(self, fn, *args):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = fn(*args)
        return code, out.getvalue()

    def test_within_tolerance_passes(self):
        code, _ = self.run_quietly(ipm_gate.check, result(305000), False)
        self.assertEqual(code, 0)

    def test_over_tolerance_is_a_regression(self):
        code, out = self.run_quietly(ipm_gate.check, result(320000), False)
        self.assertEqual(code, 1)
        self.assertIn("Regression", out)

    def test_a_failed_measurement_says_what_it_measured_and_that_a_repeat_may_be_real(self):
        failed = result(400000, failures=["b1 rep 2: fell behind"])
        failed["cells"]["b1"] = cell(400000, 20, issued=14.5)
        code, out = self.run_quietly(ipm_gate.check, failed, False)
        self.assertEqual(code, 1)
        self.assertIn("400000 instructions/message against a baseline of 300000 (+33.33%)", out)
        self.assertIn("issued 14.50 msg/s of 20", out)
        self.assertIn("may be a real slowdown", out)
        self.assertNotIn("Regression.", out)

    def test_a_cell_well_under_the_baseline_fails_with_its_own_exit_code(self):
        code, out = self.run_quietly(ipm_gate.check, result(300000, b64=9000 * 0.95, idle=9000 * 0.95), False)
        self.assertEqual(code, ipm_gate.EXIT_IMPROVED)
        self.assertEqual(code, 4)
        self.assertIn("improved beyond the tolerance", out)
        self.assertIn("refresh the baseline in this PR", out)

    def test_a_gain_inside_the_tolerance_passes(self):
        code, _ = self.run_quietly(ipm_gate.check, result(300000, b64=9000 * 0.98, idle=9000 * 0.98), False)
        self.assertEqual(code, 0)

    def test_a_regression_outranks_an_improvement(self):
        code, _ = self.run_quietly(ipm_gate.check, result(330000, b64=9000 * 0.95, idle=9000 * 0.95), False)
        self.assertEqual(code, 1)

    def test_a_dropped_idle_mqtt_cell_fails(self):
        dropped = result(300000)
        del dropped["cells"]["b64_mqtt_idle"]
        code, out = self.run_quietly(ipm_gate.check, dropped, False)
        self.assertEqual(code, 1)
        self.assertIn("b64_mqtt_idle", out)

    def test_a_dropped_baseline_cell_fails_instead_of_reading_as_a_pace_change(self):
        dropped = result(300000)
        del dropped["cells"]["b1"]
        code, out = self.run_quietly(ipm_gate.check, dropped, False)
        self.assertEqual(code, 1)
        self.assertIn("b1", out)
        self.assertNotIn("predates", out)

    def test_an_idle_mqtt_cell_at_another_pace_is_not_compared(self):
        odd = result(300000)
        odd["cells"]["b64_mqtt_idle"]["pace_msg_s"] = 2000
        code, _ = self.run_quietly(ipm_gate.check, odd, False)
        self.assertEqual(code, 1)

    def test_fewer_reps_than_the_baseline_fails(self):
        code, out = self.run_quietly(ipm_gate.check, result(300000, reps=2), False)
        self.assertEqual(code, 1)
        self.assertIn("2 reps", out)

    def test_a_missing_result_file_fails_the_check(self):
        old = sys.argv
        sys.argv = ["ipm_gate.py", "check", str(self.dir / "absent.json")]
        self.addCleanup(setattr, sys, "argv", old)
        code, out = self.run_quietly(ipm_gate.main)
        self.assertEqual(code, 1)
        self.assertIn("No result to compare", out)

    def test_a_run_at_another_pace_is_not_compared(self):
        code, out = self.run_quietly(ipm_gate.check, result(300000, pace=40), False)
        self.assertEqual(code, ipm_gate.EXIT_STALE_BASELINE)
        self.assertEqual(code, 3)
        self.assertIn("refresh needed", out)
        self.assertIn("not a regression", out)

    def test_update_refuses_fewer_than_five_runs(self):
        code, _ = self.run_quietly(ipm_gate.update, [result(300000)] * 4)
        self.assertEqual(code, 1)
        self.assertEqual(ipm_gate.BASELINE.read_text(), BASELINE)

    def test_update_refuses_runs_of_different_commits(self):
        runs = [result(300000)] * 4 + [result(300000, commit="def")]
        code, _ = self.run_quietly(ipm_gate.update, runs)
        self.assertEqual(code, 1)

    def test_update_takes_the_median_run_and_keeps_the_pace(self):
        runs = [result(v, commit="new") for v in (310000, 290000, 300500, 299000, 350000)]
        code, _ = self.run_quietly(ipm_gate.update, runs)
        self.assertEqual(code, 0)
        written = tomllib.loads(ipm_gate.BASELINE.read_text())
        self.assertEqual(written["aarch64"]["b1"], 300500)
        self.assertEqual(written["aarch64"]["runs"], 5)
        self.assertEqual(written["aarch64"]["commit"], "new")
        self.assertEqual(written["aarch64"]["pace"], {"b1": 20, "b64": 4000})
        self.assertNotIn("b64_mqtt_idle", written["aarch64"])

    def test_update_keeps_the_drop_limit_and_records_reps_runs_and_cpus(self):
        runs = [result(300000, commit="new", cpu=f"cpu-{i % 2}") for i in range(5)]
        code, _ = self.run_quietly(ipm_gate.update, runs, "new", [11, 12, 13, 14, 15])
        self.assertEqual(code, 0)
        written = tomllib.loads(ipm_gate.BASELINE.read_text())
        self.assertEqual(written["max_drop_pct"], 30.0)
        self.assertEqual(written["aarch64"]["reps"], 5)
        self.assertEqual(written["aarch64"]["run_ids"], [11, 12, 13, 14, 15])
        self.assertEqual(written["aarch64"]["cpus"], ["cpu-0", "cpu-1"])

    def test_update_refuses_a_result_from_another_commit_than_the_dispatched_one(self):
        runs = [result(300000, commit="new")] * 5
        code, out = self.run_quietly(ipm_gate.update, runs, "dispatched", None)
        self.assertEqual(code, 1)
        self.assertIn("dispatched", out)
        self.assertEqual(ipm_gate.BASELINE.read_text(), BASELINE)

    def test_update_refuses_runs_with_too_few_reps(self):
        runs = [result(300000, commit="new", reps=3)] * 5
        code, _ = self.run_quietly(ipm_gate.update, runs)
        self.assertEqual(code, 1)

    def test_update_refuses_the_same_run_listed_twice(self):
        runs = [result(300000, commit="new")] * 5
        code, _ = self.run_quietly(ipm_gate.update, runs, None, [1, 1, 2, 3, 4])
        self.assertEqual(code, 1)

    def with_b1_tolerance(self):
        ipm_gate.BASELINE.write_text(BASELINE + "\n[aarch64.tolerance_pct]\nb1 = 5.0\n")

    def test_a_cell_with_its_own_tolerance_passes_between_the_two_bounds(self):
        self.with_b1_tolerance()
        code, out = self.run_quietly(ipm_gate.check, result(300000 * 1.04), False)
        self.assertEqual(code, 0)
        self.assertIn("b1 +5.0%", out)

    def test_a_cell_with_its_own_tolerance_fails_over_it(self):
        self.with_b1_tolerance()
        code, out = self.run_quietly(ipm_gate.check, result(300000 * 1.06), False)
        self.assertEqual(code, 1)
        self.assertIn("tolerance 5.0%", out)

    def test_a_gain_inside_the_cells_own_tolerance_passes(self):
        self.with_b1_tolerance()
        code, _ = self.run_quietly(ipm_gate.check, result(300000 * 0.96), False)
        self.assertEqual(code, 0)

    def test_other_cells_keep_the_default_tolerance(self):
        self.with_b1_tolerance()
        code, out = self.run_quietly(ipm_gate.check, result(300000, b64=9000 * 1.04, idle=9000 * 1.04), False)
        self.assertEqual(code, 1)
        self.assertIn("tolerance 3.0%", out)

    def test_update_keeps_a_cells_own_tolerance(self):
        self.with_b1_tolerance()
        runs = [result(300000, commit="new") for _ in range(5)]
        code, _ = self.run_quietly(ipm_gate.update, runs, "new", None)
        self.assertEqual(code, 0)
        written = tomllib.loads(ipm_gate.BASELINE.read_text())
        self.assertEqual(written["aarch64"]["tolerance_pct"], {"b1": 5.0})

    def test_the_committed_baseline_loosens_only_aarch64_b1(self):
        committed = tomllib.loads(self.old.read_text())
        own = {arch: sec.get("tolerance_pct") for arch, sec in committed.items() if isinstance(sec, dict)}
        self.assertEqual(own, {"x86_64": None, "aarch64": {"b1": 5.0}})


if __name__ == "__main__":
    unittest.main()
