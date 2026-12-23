import contextlib
import io
import json
import math
import pathlib
import os
import re
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).parent))
import gate_groups  # noqa: E402
import gate_perf  # noqa: E402
import gate_report  # noqa: E402


def cells(base, head, key="msg_s", cell="c", aa=None):
    """Rows for one cell: round i has baseline base[i] and head head[i]."""
    out = {cell: {"baseline": [], "head": []}}
    for side, values in (("baseline", base), ("head", head), ("baseline_aa", aa or [])):
        for i, value in enumerate(values):
            out[cell].setdefault(side, []).append({"round": i, key: value})
    return out


def ratios(n, ratio, key="msg_s", **kw):
    """n rounds with the baseline at 100 and the head at 100 * ratio."""
    return cells([100.0] * n, [100.0 * r for r in ([ratio] * n if not isinstance(ratio, list) else ratio)], key, **kw)


def one(data, **kw):
    """The verdict of the first metric the data carries."""
    return [v for v in gate_perf.judge(data, **kw) if v["rounds"] or v["metric"] in
            {m for sides in data.values() for rows in sides.values() for r in rows for m in r}][0]


def p99(data, **kw):
    return [v for v in gate_perf.judge(data, **kw) if v["metric"] == "p99_us"][0]


class PairedRule(unittest.TestCase):
    def test_equal_candidate_passes(self):
        for n in (6, 12, 24):
            self.assertEqual(one(ratios(n, 1.0))["status"], "pass", n)

    def test_three_percent_regression_fails(self):
        for n in (6, 12, 24):
            self.assertEqual(one(ratios(n, 0.96))["status"], "fail", n)

    def test_exactly_at_the_bound_is_not_a_pass(self):
        self.assertNotEqual(one(ratios(6, 0.97))["status"], "pass")

    def test_throughput_straddling_the_bound_is_undecided_then_fails_at_24(self):
        spread = [0.95, 0.96, 0.98, 0.99, 1.0, 1.01]
        self.assertEqual(one(ratios(6, spread))["status"], "undecided")
        self.assertFalse(one(ratios(6, spread))["ok"])
        wide = spread * 4
        v = one(ratios(24, wide))
        self.assertEqual(v["status"], "fail")
        self.assertIn("not measured", v["reason"])

    def test_interval_ends_are_the_order_statistics(self):
        data = ratios(12, [1.0 + i / 100 for i in range(12)])
        v = one(data)
        self.assertEqual((round(v["lo"], 2), round(v["hi"], 2)), (1.01, 1.10))
        v = one(ratios(24, [1.0 + i / 100 for i in range(24)]))
        self.assertEqual((round(v["lo"], 2), round(v["hi"], 2)), (1.05, 1.18))
        v = one(ratios(6, [1.0 + i / 100 for i in range(6)]))
        self.assertEqual((round(v["lo"], 2), round(v["hi"], 2)), (1.00, 1.05))

    def test_coverage_of_the_intervals(self):
        self.assertAlmostEqual(gate_perf.coverage(6, 1), 0.96875)
        self.assertGreater(gate_perf.coverage(12, 2), 0.99)
        self.assertGreater(gate_perf.coverage(24, 6), 0.99)

    def test_p99_up_eleven_percent_fails_and_nine_passes(self):
        self.assertEqual(p99(ratios(6, 1.11, "p99_us"))["status"], "fail")
        self.assertEqual(p99(ratios(6, 1.09, "p99_us"))["status"], "pass")
        self.assertNotEqual(p99(ratios(6, 1.10, "p99_us"))["status"], "pass")

    def test_p99_is_judged_on_the_upper_end(self):
        # One noisy round pushes the upper end over 1.10: not a pass.
        v = p99(ratios(6, [1.0, 1.0, 1.0, 1.0, 1.0, 1.2], "p99_us"))
        self.assertEqual(v["status"], "undecided")

    def test_missing_side_fails(self):
        self.assertFalse(one({"c": {"head": [{"round": 0, "msg_s": 1}]}})["ok"])

    def test_missing_round_fails_even_when_the_rest_passes(self):
        data = ratios(6, 1.0)
        data["c"]["head"].pop()
        v = one(data)
        self.assertEqual(v["status"], "fail")
        self.assertIn("partial", v["reason"])

    def test_planned_rounds_make_a_short_run_fail(self):
        v = one(ratios(6, 1.0), rounds=12)
        self.assertEqual(v["status"], "fail")
        self.assertFalse(v["ok"])

    def test_a_round_off_the_ladder_cannot_decide(self):
        self.assertFalse(one(ratios(5, 1.0))["ok"])
        self.assertFalse(one(ratios(8, 1.0))["ok"])

    def test_expected_cell_with_no_rows_fails(self):
        data = ratios(6, 1.0)
        self.assertTrue(gate_perf.judge(data, expected=["c"])[0]["ok"])
        verdicts = gate_perf.judge(data, expected=["c", "gone"])
        self.assertEqual([v["ok"] for v in verdicts if v["cell"] == "gone"], [False, False])

    def test_exact_false_pass_rates_at_the_bound(self):
        # A candidate whose true median is the bound: each round lands above it
        # with probability 1/2. Count the patterns that pass, exactly.
        def passes(n):
            total = 0
            for below in range(n + 1):
                pattern = [0.96] * below + [0.98] * (n - below)
                if one(ratios(n, pattern))["ok"]:
                    total += math.comb(n, below)
            return total / 2**n

        self.assertEqual(passes(6), 1 / 64)
        self.assertLess(passes(12), 1 / 300)
        self.assertLess(passes(24), 1 / 300)
        self.assertEqual(passes(12), 13 / 4096)

    def test_a_p99_at_the_bound_has_the_same_false_pass_rate(self):
        def passes(n):
            total = 0
            for above in range(n + 1):
                pattern = [1.12] * above + [1.08] * (n - above)
                if p99(ratios(n, pattern, "p99_us"))["ok"]:
                    total += math.comb(n, above)
            return total / 2**n

        self.assertEqual(passes(6), 1 / 64)
        self.assertLess(passes(24), 1 / 300)

    def test_a_worse_candidate_passes_less_often(self):
        # 1.5% under the bound at six rounds: only an all-above pattern passes.
        self.assertEqual(one(ratios(6, [0.99] * 5 + [0.96]))["status"], "undecided")

    def test_p50_is_turned_over(self):
        # Half the latency is a gain; 3.2% more latency is under 0.97 once turned over.
        self.assertEqual(one(ratios(6, 0.5, "p50_us", cell="c-b1"))["status"], "pass")
        self.assertEqual(one(ratios(6, 1.032, "p50_us", cell="c-b1"))["status"], "fail")

    def test_batch_one_cells_judge_latency_only(self):
        data = ratios(6, 1.0, "p50_us", cell="rf1-1k-b1")
        for side, rows in data["rf1-1k-b1"].items():
            for r in rows:
                r["p99_us"] = 100.0
        self.assertEqual([v["metric"] for v in gate_perf.judge(data)], ["p50_us", "p99_us"])
        self.assertEqual([v["metric"] for v in gate_perf.judge(ratios(6, 1.0))], ["msg_s", "p99_us"])

    def test_queue_cells_judge_acked_rate_and_poll_to_ack_p99_at_any_poll_batch(self):
        for cell in ("queue-p1", "queue-p100", "queue-p1-b1"):
            self.assertEqual([v["metric"] for v in gate_perf.judge({cell: {}})], ["msg_s", "p99_us"], cell)
        self.assertEqual(one(ratios(6, 0.96, cell="queue-p100"))["status"], "fail")
        self.assertEqual(one(ratios(6, 1.0, cell="queue-p1000"))["status"], "pass")
        self.assertEqual(p99(ratios(6, 1.11, "p99_us", cell="queue-p100"))["status"], "fail")
        # A/A: a steady baseline keeps the pass, an unsteady one voids it.
        steady = ratios(6, 1.0, cell="queue-p100", aa=[100.0] * 6)
        self.assertEqual(one(steady, require_aa=True)["status"], "pass")
        noisy = ratios(6, 1.0, cell="queue-p100", aa=[90.0, 110.0] * 3)
        self.assertEqual(one(noisy, require_aa=True)["status"], "void")

    def test_queue_p1_is_reported_but_never_gates(self):
        v = one(ratios(6, 0.5, cell="queue-p1"))
        self.assertEqual(v["status"], "fail")
        self.assertTrue(v["informational"])
        self.assertIn("informational (fail)", gate_perf.render([v]))
        for cell in ("queue-p100", "queue-p1000"):
            self.assertFalse(one(ratios(6, 0.5, cell=cell))["informational"], cell)
        with tempfile.TemporaryDirectory() as d:
            def run(cell):
                path = os.path.join(d, cell + ".json")
                with open(path, "w") as f:
                    for side, rows in ratios(6, 0.5, cell=cell)[cell].items():
                        for r in rows:
                            f.write(json.dumps({**r, "cell": cell, "side": side}) + "\n")
                return gate_perf.main(["compare", path])
            self.assertEqual(run("queue-p1"), 0)
            self.assertEqual(run("queue-p100"), 1)
            self.assertEqual(run("queue-p1000"), 1)

    def test_flat_out_rf3_p99_is_reported_but_never_gates(self):
        v = p99(ratios(6, 2.0, "p99_us", cell="rf3-1k"))
        self.assertEqual((v["status"], v["informational"]), ("fail", True))
        self.assertFalse(one(ratios(6, 0.9, cell="rf3-1k"))["informational"], "its throughput still gates")
        for cell in ("rf3-1k-paced", "rf3-64k", "rf3-1k-b1", "rf1-1k"):
            v = p99(ratios(6, 2.0, "p99_us", cell=cell))
            self.assertEqual((v["status"], v["informational"]), ("fail", False), cell)
        self.assertFalse(p99(ratios(6, 2.0, "p99_us", cell="rf3-1k"), mode="engine")["informational"])

    def test_a_paced_p99_is_void_when_the_baseline_cannot_hold_the_rate(self):
        def paced(base_rate, head_p99, target=100000):
            row = lambda i, rate, tail: {"round": i, "target_msg_s": target, "msg_s": rate, "p99_us": tail}
            sides = {"baseline": [row(i, base_rate, 100.0) for i in range(6)],
                     "baseline_aa": [row(i, base_rate, 100.0) for i in range(6)],
                     "head": [row(i, 99900, head_p99) for i in range(6)]}
            return p99({"rf3-1k-paced": sides}, require_aa=True)
        self.assertEqual(paced(99900, 90.0)["status"], "pass")
        slow = paced(85000, 90.0)
        self.assertEqual((slow["status"], slow["ok"]), ("void", False))
        self.assertIn("0.85 of the offered rate", slow["reason"])
        self.assertEqual(paced(85000, 200.0)["status"], "fail", "a fail stays a fail")
        # Undecided on a saturated runner: void, so no more rounds are added.
        row = lambda i, rate, tail: {"round": i, "target_msg_s": 100000, "msg_s": rate, "p99_us": tail}
        tails = [60.0, 100.0, 150.0, 80.0, 130.0, 100.0]
        for rate, want in ((76000, "void"), (99900, "undecided")):
            sides = {"baseline": [row(i, rate, 100.0) for i in range(6)],
                     "baseline_aa": [row(i, rate, 100.0) for i in range(6)],
                     "head": [row(i, 99900, t) for i, t in enumerate(tails)]}
            self.assertEqual(p99({"rf3-1k-paced": sides}, require_aa=True)["status"], want, rate)
        unpaced = paced(99900, 90.0, target=None)
        self.assertEqual((unpaced["status"], unpaced["ok"]), ("void", False))

    def test_a_flat_out_rf3_p99_fail_leaves_the_run_passing_and_a_paced_one_does_not(self):
        with tempfile.TemporaryDirectory() as d:
            def run(cell, head_rate, head_p99):
                path = os.path.join(d, "rows")
                with open(path, "w") as f:
                    for i in range(6):
                        for side, rate, tail in (("baseline", 99900, 100.0), ("head", head_rate, head_p99)):
                            f.write(json.dumps({"cell": cell, "side": side, "round": i, "target_msg_s": 100000,
                                                "msg_s": rate, "p99_us": tail}) + "\n")
                with contextlib.redirect_stdout(io.StringIO()):
                    return gate_perf.main(["compare", path])
            self.assertEqual(run("rf3-1k", 99900, 200.0), 0)
            self.assertEqual(run("rf3-1k", 90000, 90.0), 1)
            self.assertEqual(run("rf3-1k-paced", 99900, 90.0), 0)
            self.assertEqual(run("rf3-1k-paced", 99900, 200.0), 1)
            self.assertEqual(run("rf3-1k-paced", 90000, 90.0), 1, "the head must hold the rate")

    def test_failover_uses_0_95_turned_over(self):
        data = ratios(6, 1.0, "outage_max_ms", cell="failover-x")
        self.assertEqual(one(data)["status"], "pass")
        # 6% slower: 1 / 1.06 = 0.943 is under 0.95.
        self.assertEqual(one(ratios(6, 1.06, "outage_max_ms", cell="failover-x"))["status"], "fail")
        # 4% slower is above 0.95 once turned over.
        self.assertEqual(one(ratios(6, 1.04, "outage_max_ms", cell="failover-x"))["status"], "pass")
        self.assertEqual(one(ratios(6, 1.06, "pause_max_ms", cell="move-x"))["status"], "fail")

    def test_failover_is_paired_in_engine_mode_too(self):
        data = ratios(6, 1.06, "outage_max_ms", cell="failover-x")
        self.assertEqual(one(data, mode="engine")["status"], "fail")

    def test_aa_half_width_over_the_margin_voids_the_cell(self):
        steady = [100.0] * 6
        noisy = [100.0, 100.0, 100.0, 100.0, 90.0, 110.0]
        self.assertEqual(one(ratios(6, 1.0, aa=steady))["status"], "pass")
        v = one(ratios(6, 1.0, aa=noisy))
        self.assertEqual(v["status"], "void")
        self.assertFalse(v["ok"])
        self.assertAlmostEqual(v["aa_half_width"], 0.10)

    def test_aa_margins_per_bound(self):
        # Half width 0.04: over the 3% margin of a 0.97 bound, under p99's 10%.
        aa = [100.0, 100.0, 100.0, 100.0, 96.0, 104.0]
        self.assertEqual(one(ratios(6, 1.0, aa=aa))["status"], "void")
        self.assertEqual(one(ratios(6, 1.0, "p99_us", aa=aa))["status"], "pass")
        # 0.95 bound: a 5% margin.
        self.assertEqual(one(ratios(6, 1.0, "outage_max_ms", cell="failover-x", aa=aa))["status"], "pass")

    def test_aa_is_not_a_band_for_the_candidate(self):
        # The A/A interval not containing 1.0 is fine as long as it is narrow.
        aa = [101.0] * 6
        self.assertEqual(one(ratios(6, 1.0, aa=aa))["status"], "pass")

    def test_required_aa_that_is_missing_voids(self):
        self.assertEqual(one(ratios(6, 1.0), require_aa=True)["status"], "void")

    def test_a_failing_candidate_stays_a_fail_without_aa(self):
        self.assertEqual(one(ratios(6, 0.9), require_aa=True)["status"], "fail")

    def test_main_exit_codes(self):
        def run(data):
            with tempfile.TemporaryDirectory() as d:
                path = pathlib.Path(d) / "r.jsonl"
                with open(path, "w") as f:
                    for cell, sides in data.items():
                        for side, rows in sides.items():
                            for r in rows:
                                f.write(json.dumps({"side": side, "cell": cell, "p99_us": 100.0, **r}) + "\n")
                with contextlib.redirect_stdout(io.StringIO()):
                    return gate_perf.main(["compare", str(path)])

        self.assertEqual(run(ratios(6, 1.0)), 0)
        self.assertEqual(run(ratios(6, 0.9)), 1)
        self.assertEqual(run(ratios(6, [0.95, 0.96, 0.98, 0.99, 1.0, 1.01])), 2)

    def test_failover_line_parses_every_unit(self):
        line = "failover heal: outage: 9 of 9 served, p50 Some(1.2s) p99 Some(2s) max Some(2.5s); 0 silent"
        self.assertEqual(gate_perf.failover_max_ms(line), 2500.0)
        self.assertEqual(gate_perf.failover_max_ms("failover heal: outage: 1 of 1 served, max Some(850ms);"), 850.0)
        self.assertIsNone(gate_perf.failover_max_ms("failover heal: outage: 0 of 1 served, max None"))

    def test_a_skipped_failover_test_says_it_skipped(self):
        name = "failover_heal::without_election_every_shard_of_a_killed_leader_serves_again"
        line = f"{name}: skipped on Raft: not built yet"
        out = f"running 1 test\ntest {name} ... {line}\nok\n"
        self.assertEqual(gate_perf.failover_skip(out), line)
        self.assertIsNone(gate_perf.failover_skip("failover heal: outage: 1 of 1 served, max Some(1s);"))
        with tempfile.TemporaryDirectory() as tmp:
            path = pathlib.Path(tmp) / "out.txt"
            path.write_text(out)
            with self.assertRaises(SystemExit) as exit:
                gate_perf.main(["failover-max", str(path)])
        self.assertIn("skipped itself", str(exit.exception.code))


class SingleNodeAllowance(unittest.TestCase):
    """The 0.8.0 single-node allowance: RF 1 cells against a v0.7.x baseline."""

    def test_rf1_throughput_inside_the_measured_cost_passes_only_with_the_allowance(self):
        data = ratios(6, 0.88, cell="rf1-1k")
        self.assertEqual(one(data)["status"], "fail")
        v = one(data, single_node_allowance=True)
        self.assertEqual(v["status"], "pass")
        self.assertTrue(v["allowance"])
        self.assertIn("0.8.0 single-node allowance", gate_perf.render([v]))

    def test_rf1_past_the_measured_cost_still_fails(self):
        self.assertEqual(one(ratios(6, 0.80, cell="rf1-64k"), single_node_allowance=True)["status"], "fail")
        self.assertEqual(p99(ratios(6, 1.25, "p99_us", cell="rf1-1k"), single_node_allowance=True)["status"], "fail")
        # Batch 1: p50 turned over, 25% more latency is under 0.85.
        self.assertEqual(one(ratios(6, 1.25, "p50_us", cell="rf1-1k-b1"), single_node_allowance=True)["status"], "fail")

    def test_rf1_batch_one_latency_inside_the_cost_passes(self):
        data = ratios(6, 1.10, "p50_us", cell="rf1-1k-b1")
        for rows in data["rf1-1k-b1"].values():
            for r in rows:
                r["p99_us"] = r["p50_us"] * 1.12
        verdicts = gate_perf.judge(data, single_node_allowance=True)
        self.assertEqual([(v["metric"], v["status"]) for v in verdicts], [("p50_us", "pass"), ("p99_us", "pass")])
        self.assertNotIn("pass", [v["status"] for v in gate_perf.judge(data)])

    def test_the_allowance_touches_no_other_cell_or_mode(self):
        v = one(ratios(6, 1.10, "p50_us", cell="rf3-1k-b1"), single_node_allowance=True)
        self.assertEqual(v["status"], "fail")
        self.assertFalse(v["allowance"])
        for cell in ("rf3-1k", "queue-p100", "fanout-1k", "mem-1k"):
            v = one(ratios(6, 0.88, cell=cell), single_node_allowance=True)
            self.assertEqual(v["status"], "fail", cell)
            self.assertFalse(v["allowance"], cell)
        # Engine mode keeps its own 0.90 floor for RF 1.
        v = one(ratios(6, 0.88, cell="rf1-1k"), mode="engine", single_node_allowance=True)
        self.assertEqual(v["status"], "fail")
        self.assertFalse(v["allowance"])

    def test_the_cli_flag_reaches_the_rule(self):
        data = ratios(6, 0.88, cell="rf1-1k")
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "r.jsonl")
            with open(path, "w") as f:
                for side, rows in data["rf1-1k"].items():
                    for r in rows:
                        f.write(json.dumps({"side": side, "cell": "rf1-1k", "p99_us": 100.0, **r}) + "\n")
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(gate_perf.main(["compare", path]), 1)
                self.assertEqual(gate_perf.main(["compare", path, "--single-node-allowance"]), 0)

    def test_the_workflow_applies_it_only_against_a_v07_baseline(self):
        text = (pathlib.Path(__file__).parents[2] / ".github/workflows/gate-perf.yml").read_text()
        case = 'allow=; case "$BASELINE" in v0.7.*) allow=--single-node-allowance ;; esac'
        rounds = (pathlib.Path(__file__).parents[2] / "scripts/ci/gate-perf-rounds.sh").read_text()
        self.assertEqual(text.count(case) + rounds.count(case), 3)
        self.assertEqual(len(re.findall(r"gate_perf\.py compare [^\n]*--aa \$allow", text + rounds)), 3)
        self.assertNotIn("--single-node-allowance \\", text + rounds)


class Workflow(unittest.TestCase):
    def test_head_runs_in_the_middle_slot_every_round(self):
        text = (pathlib.Path(__file__).parents[2] / "scripts/ci/gate-perf-rounds.sh").read_text()
        orders = re.findall(r'sides="([a-z_ ]+)"', text)
        self.assertEqual(len(orders), 2)
        for order in orders:
            self.assertEqual(order.split()[1], "head", order)
        self.assertEqual({o.split()[0] for o in orders}, {"baseline", "baseline_aa"})

    def test_failover_runs_and_expects_only_the_variant_raft_measures(self):
        text = (pathlib.Path(__file__).parents[2] / ".github/workflows/gate-failover.yml").read_text()
        self.assertEqual(re.findall(r"for variant in ([a-z_ ]+); do", text), ["without_election"] * 2)
        self.assertEqual(re.findall(r"--expect-cells (\S+)", text), ["failover-without_election"])

    def test_each_side_runs_its_own_cluster_harness(self):
        text = (pathlib.Path(__file__).parents[2] / ".github/workflows/gate-perf.yml").read_text()
        self.assertIn('"$CARGO_TARGET_DIR_BASELINE/release/felix-cluster"', text)
        self.assertIn('"$CARGO_TARGET_DIR_BASELINE/release/felix-loadgen"', text)
        self.assertNotIn('cp "$CARGO_TARGET_DIR_HEAD/release/felix-loadgen" /tmp/felix-gate/baseline/', text)
        self.assertIn("0.8 wire baseline", text)
        rounds = (pathlib.Path(__file__).parents[2] / "scripts/ci/gate-perf-rounds.sh").read_text()
        self.assertIn('scripts/ci/loadgen-supports-cluster.sh "$GATE_DIR/$side/felix-loadgen"', rounds)
        self.assertIn("side_engine=raft side_env=$HEAD_ENV; else side_engine=$BASELINE_ENGINE side_env=; fi", rounds)

    def test_the_vm_runner_reuses_the_workflow_code(self):
        root = pathlib.Path(__file__).parents[2]
        vm = (root / "scripts/perf/gate-perf-vm.sh").read_text()
        self.assertIn("scripts/ci/gate-perf-rounds.sh", vm)
        self.assertIn("gate-baseline-patch.sh", vm)
        self.assertIn("^      - name: Plan$", vm)
        self.assertIn("--max-run-duration=12h --instance-termination-action=DELETE", vm)
        self.assertEqual(subprocess.run(["bash", "-n", str(root / "scripts/perf/gate-perf-vm.sh")]).returncode, 0)

    def test_the_plan_job_validates_the_quick_run_inputs(self):
        text = (pathlib.Path(__file__).parents[2] / ".github/workflows/gate-perf.yml").read_text()
        self.assertIn('echo "unknown cell: $n"; exit 1', text)
        self.assertIn('echo "no cells selected"; exit 1', text)
        self.assertIn("ladder) targets=", text)
        self.assertIn("6|12|24) targets=$ROUNDS", text)
        self.assertIn('echo "rounds must be ladder, 6, 12 or 24"; exit 1', text)
        self.assertIn('""|raft) ;;', text)
        self.assertIn('echo "baseline_engine must be empty or raft"; exit 1', text)

    def test_compare_expects_the_selected_cells(self):
        text = (pathlib.Path(__file__).parents[2] / ".github/workflows/gate-perf.yml").read_text()
        self.assertIn('--expect-cells "$CELLS"', text)
        rounds = (pathlib.Path(__file__).parents[2] / "scripts/ci/gate-perf-rounds.sh").read_text()
        self.assertIn("for target in $TARGETS; do", rounds)
        self.assertIn("gate-perf-rounds.sh", text)

    def test_both_sides_get_the_same_fsync_policy_and_logs_are_kept(self):
        root = pathlib.Path(__file__).parents[2]
        text = (root / ".github/workflows/gate-perf.yml").read_text()
        self.assertIn("FELIX_DURABLE_FSYNC_MODE: periodic", text)
        self.assertIn('FELIX_DURABLE_FSYNC_INTERVAL_MS: "250"', text)
        self.assertIn("name: gate-perf-cluster-logs", text)
        cell = (root / "scripts/ci/gate-perf-cell.sh").read_text()
        self.assertIn("default:0) ;;", cell)  # a baseline with no engine must show no raft marker
        self.assertNotIn('if [ -n "$engine" ]; then\n  markers', cell)

    def plan_step(self, **env):
        """Run the plan job's script with the given inputs; returns (exit code, outputs, stderr)."""
        text = (pathlib.Path(__file__).parents[2] / ".github/workflows/gate-perf.yml").read_text()
        script = re.search(r"      - name: Plan\n.*?        run: \|\n(.*?)\n\n  ab:", text, re.S).group(1)
        script = "\n".join(line[10:] for line in script.splitlines())
        with tempfile.TemporaryDirectory() as tmp:
            out = pathlib.Path(tmp) / "out"
            base = dict(os.environ, ENGINE="raft", BASELINE="v0.7.1", SECONDS_PER_TRIAL="30",
                        CELLS="rf3-1k,rf1-1k-b1", ROUNDS="ladder", BASELINE_ENGINE="", HEAD_ENV="",
                        IN_FLIGHT="", PARALLEL="false", CLUSTER="on", GITHUB_OUTPUT=str(out),
                        GITHUB_STEP_SUMMARY=str(pathlib.Path(tmp) / "summary"))
            base.update(env)
            done = subprocess.run(["bash", "-c", script], env=base, capture_output=True, text=True)
            outputs = dict(l.split("=", 1) for l in out.read_text().splitlines()) if out.exists() else {}
        return done.returncode, outputs, done.stdout + done.stderr

    def test_defaults_plan_one_job_with_no_head_env(self):
        code, out, _ = self.plan_step()
        self.assertEqual(code, 0)
        self.assertEqual(out["head_env"], "")
        self.assertEqual(json.loads(out["matrix"]), [{"id": "all", "specs": out["specs"]}])

    def test_the_default_runs_one_queue_cell_and_the_others_when_named(self):
        code, out, _ = self.plan_step(CELLS="")
        self.assertEqual(code, 0)
        names = out["cells"].split(",")
        self.assertIn("queue-p100", names)
        self.assertIn("rf3-1k-paced", names)
        self.assertEqual(len(names), 10)
        self.assertFalse([n for n in names if n.startswith("mem-") or n in ("queue-p1", "queue-p1000")])
        code, out, _ = self.plan_step(CELLS="queue-p1,queue-p1000")
        self.assertEqual((code, out["specs"]), (0, "queue-p1:3:1024:1 queue-p1000:3:1024:1000"))

    def test_queue_cells_size_the_drain_and_the_baseline_gets_the_scenario(self):
        text = (pathlib.Path(__file__).parents[2] / ".github/workflows/gate-perf.yml").read_text()
        rounds = (pathlib.Path(__file__).parents[2] / "scripts/ci/gate-perf-rounds.sh").read_text()
        self.assertIn("QUEUE_TOTAL=$queue_total FANOUT_TOTAL=$fanout_total FANOUT_RATE=$fanout_rate BROKER_ENV=$side_env ENGINE=$side_engine \"$GATE_CELL\"", rounds)
        patch = (pathlib.Path(__file__).parents[2] / "scripts/ci/gate-baseline-patch.sh").read_text()
        self.assertIn("scripts/ci/gate-baseline-patch.sh /tmp/felix-gate-baseline", text)
        self.assertIn("gate-baseline-queue.sh", patch)

    def test_the_paced_fanout_cell_sets_a_rate_and_the_baseline_gets_it(self):
        text = (pathlib.Path(__file__).parents[2] / ".github/workflows/gate-perf.yml").read_text()
        rounds = (pathlib.Path(__file__).parents[2] / "scripts/ci/gate-perf-rounds.sh").read_text()
        self.assertIn("fanout-1k-paced) fanout_total=200000; fanout_rate=10000 ;;", rounds)
        self.assertIn("gate-baseline-fanout-rate.sh", (pathlib.Path(__file__).parents[2] / "scripts/ci/gate-baseline-patch.sh").read_text())

    def test_the_paced_rf3_cell_sets_a_rate_and_the_baseline_gets_it(self):
        text = (pathlib.Path(__file__).parents[2] / ".github/workflows/gate-perf.yml").read_text()
        rounds = (pathlib.Path(__file__).parents[2] / "scripts/ci/gate-perf-rounds.sh").read_text()
        self.assertIn('[ "$name" != rf3-1k-paced ] || ingest_rate=100000', rounds)
        self.assertIn("INGEST_RATE=$ingest_rate QUEUE_TOTAL", rounds)
        patch = (pathlib.Path(__file__).parents[2] / "scripts/ci/gate-baseline-patch.sh").read_text()
        self.assertGreater(patch.index("gate-baseline-ingest-rate.sh"), patch.index("gate-baseline-fanout-rate.sh"))

    def test_parallel_plans_one_job_per_cell(self):
        code, out, _ = self.plan_step(PARALLEL="true")
        self.assertEqual(code, 0)
        self.assertEqual([m["id"] for m in json.loads(out["matrix"])], ["rf3-1k", "rf1-1k-b1"])
        self.assertEqual(" ".join(m["specs"] for m in json.loads(out["matrix"])), out["specs"])

    def test_head_env_accepts_newline_and_space_pairs_as_data(self):
        code, out, _ = self.plan_step(HEAD_ENV="FELIX_ACK_ELICITING_THRESHOLD=2\nFOO_1=a/b:c  BAR=")
        self.assertEqual(code, 0)
        self.assertEqual(out["head_env"], "FELIX_ACK_ELICITING_THRESHOLD=2 FOO_1=a/b:c BAR=")

    def test_head_env_refuses_bad_keys_values_and_reserved_names(self):
        for bad in ("lower=1", "1A=1", "NOEQ", "A B=1", "A=$(id)", "A=1;rm", "A=`id`", "A=\"x",
                    "PATH=/x", "LD_PRELOAD=x", "FELIX_SHARD_ENGINE=raft", "GITHUB_ENV=x"):
            code, out, msg = self.plan_step(HEAD_ENV=bad)
            self.assertEqual(code, 1, bad)
            self.assertIn("head_env", msg, bad)
            self.assertNotIn("head_env", out, bad)

    def test_in_flight_is_a_small_number_or_empty(self):
        self.assertEqual(self.plan_step(IN_FLIGHT="1")[0], 0)
        for bad in ("0", "1x", "-1", "1000", "1 2"):
            self.assertEqual(self.plan_step(IN_FLIGHT=bad)[0], 1, bad)

    def test_head_env_reaches_only_the_head_brokers(self):
        root = pathlib.Path(__file__).parents[2]
        text = (root / ".github/workflows/gate-perf.yml").read_text()
        rounds = (root / "scripts/ci/gate-perf-rounds.sh").read_text()
        self.assertIn("gate-perf-rounds.sh", text)
        self.assertIn("side_engine=raft side_env=$HEAD_ENV; else side_engine=$BASELINE_ENGINE side_env=; fi", rounds)
        self.assertIn("BROKER_ENV=$side_env ENGINE=$side_engine \"$GATE_CELL\"", rounds)
        self.assertIn("GATE_CELL=${GATE_CELL:-scripts/ci/gate-perf-cell.sh}", rounds)
        cell = (root / "scripts/ci/gate-perf-cell.sh").read_text()
        self.assertIn('env ${broker_env[@]+"${broker_env[@]}"} "$bin/felix-cluster" up', cell)
        self.assertIsNone(re.search(r"\beval\b", cell))
        self.assertIsNone(re.search(r"\beval\b", text))

    def test_cluster_mode_is_detected_per_side_and_reported(self):
        root = pathlib.Path(__file__).parents[2]
        cell = (root / "scripts/ci/gate-perf-cell.sh").read_text()
        self.assertIn("loadgen-supports-cluster.sh", cell)
        self.assertIn("load+=(--cluster)", cell)
        self.assertIn("forwarded_sends", cell)
        self.assertIn("cluster mode forwarded", cell)
        text = (root / ".github/workflows/gate-perf.yml").read_text()
        rounds = (root / "scripts/ci/gate-perf-rounds.sh").read_text()
        self.assertIn("export CLUSTER", rounds)
        self.assertIn("forwarded through non-owners", rounds)
        self.assertIn("cluster: { type: string, default: \"on\" }", text)
        self.assertNotIn("CLUSTER=off\n", text)  # no quiet fallback
        self.assertEqual(self.run_cell(CLUSTER="auto").returncode, 2)
        self.assertEqual(self.run_cell(CLUSTER="bogus").returncode, 2)

    def test_topology_reports_modes_and_flags_a_mismatch(self):
        row = lambda cluster, fwd: {"round": 1, "cluster": cluster, "forwarded_sends": fwd, "acked_sends": 100}
        same = {"c": {"baseline": [row(True, 0)], "head": [row(True, 3)], "baseline_aa": [row(True, 0)]}}
        lines = gate_perf.topology(same)
        self.assertIn("c head: cluster, forwarded sends 3 of 100 acked (3.00%) over 1 trials", lines)
        self.assertFalse([l for l in lines if l.startswith("::warning::")])
        mixed = {"c": {"baseline": [{"round": 1}], "head": [row(True, 0)]}}
        self.assertEqual(gate_perf.topology(mixed), ["c head: cluster, forwarded sends 0 of 100 acked (0.00%) over 1 trials"])
        diff = {"c": {"baseline": [row(False, None)], "head": [row(True, 0)]}}
        self.assertTrue([l for l in gate_perf.topology(diff) if l.startswith("::warning::")])

    def test_cluster_detection_ignores_the_exit_code_of_help(self):
        root = pathlib.Path(__file__).parents[2]
        script = root / "scripts/ci/loadgen-supports-cluster.sh"
        with tempfile.TemporaryDirectory() as tmp:
            for text, want in (("  --cluster  accepted", 0), ("  --direct  only", 1)):
                fake = pathlib.Path(tmp) / "felix-loadgen"
                # Like the real binary: usage on stderr, exit 2.
                fake.write_text(f"#!/bin/sh\necho '{text}' >&2\nexit 2\n")
                fake.chmod(0o755)
                done = subprocess.run(["bash", "-c", f"set -euo pipefail; {script} {fake}"], capture_output=True)
                self.assertEqual(done.returncode, want, text)
        for path in ("scripts/ci/gate-perf-cell.sh", "scripts/ci/gate-perf-rounds.sh", ".github/workflows/perf-raft-pr.yml"):
            self.assertIn("loadgen-supports-cluster.sh", (root / path).read_text(), path)
            self.assertNotIn("--help 2>&1 | grep", (root / path).read_text(), path)

    def test_cluster_input_values_are_strings_not_yaml_booleans(self):
        import yaml
        root = pathlib.Path(__file__).parents[2]
        doc = yaml.safe_load((root / ".github/workflows/gate-perf.yml").read_text())
        trigger = doc.get("on", doc.get(True))
        dispatch = trigger["workflow_dispatch"]["inputs"]["cluster"]
        self.assertEqual(dispatch["options"], ["on", "off"])
        self.assertEqual(dispatch["default"], "on")
        self.assertEqual(trigger["workflow_call"]["inputs"]["cluster"]["default"], "on")

    def stub_bins(self, directory, help_text="--cluster ok"):
        """felix-cluster and felix-loadgen stubs; the loadgen logs its arguments to <dir>/args."""
        directory.mkdir(parents=True, exist_ok=True)
        (directory / "felix-cluster").write_text(
            '#!/bin/sh\necho "cluster up."\n'
            '[ "${FELIX_SHARD_ENGINE:-}" != raft ] || { mkdir -p "$TMPDIR/s"; echo raft > "$TMPDIR/s/engine"; }\n'
            # A `--cache NAME` start reports the cache like the real harness, with a Raft marker.
            'case " $* " in *" --cache "*) echo "cache perfcache: 1 shard(s), replication factor 3"\n'
            '  [ "${FELIX_SHARD_ENGINE:-}" != raft ] || { mkdir -p "$TMPDIR/caches/perfcache"; echo raft > "$TMPDIR/caches/perfcache/engine"; };; esac\n'
            'echo \'{"tenant_id":"t","namespace":"n","client_token":"x","nodes":[{"client_addr":"127.0.0.1:1"}]}\''
            ' > "$TMPDIR/felix-cluster.json"\nexec sleep 60\n')
        (directory / "felix-loadgen").write_text(
            '#!/bin/sh\ncase "$1" in --help) echo "%s" >&2; exit 2;; esac\n'
            'echo "$@" >> "%s/args"\n'
            'echo \'LOADGEN_JSON {"acked_throughput_msg_s":1,"batch_ack_latency_us":{"p50":1,"p99":2},'
            '"failed_sends":0,"acked_sends":100,"forwarded_sends":0,"concurrency":8,'
            '"put":{"n":1,"throughput_op_s":1,"latency_us":{"p50":1,"p99":2}},'
            '"get":{"n":1,"throughput_op_s":1,"latency_us":{"p50":1,"p99":2}}}\'\n' % (help_text, directory))
        for f in directory.iterdir():
            f.chmod(0o755)

    def run_workflow_step(self, workflow, name, tmp, values, paths):
        """Run one `run:` step of a workflow the way Actions would: its env block with the
        ${{ }} expressions filled from `values`, under `bash -e`, from the repo root. The
        fixed /tmp paths in `paths` are moved under tmp."""
        import yaml
        root = pathlib.Path(__file__).parents[2]
        doc = yaml.safe_load((root / ".github/workflows" / workflow).read_text())
        step = next(st for job in doc["jobs"].values() for st in job["steps"] if st.get("name") == name)

        def fill(text):
            def one(match):
                def value(term):
                    term = term.strip()
                    return term.strip("'") if term.startswith("'") else str(values[term])

                for part in match.group(1).split("||"):
                    # `a && 'b'` is 'b' when `a` is truthy, as Actions reads it.
                    terms = part.split("&&")
                    if all(value(term) not in ("", "false") for term in terms):
                        return value(terms[-1])
                return ""
            return re.sub(r"\$\{\{\s*(.*?)\s*\}\}", one, text)

        env = dict(os.environ, GITHUB_STEP_SUMMARY=str(pathlib.Path(tmp) / "summary"), GITHUB_OUTPUT=str(pathlib.Path(tmp) / "out"))
        env.update({k: fill(str(v)) for k, v in step.get("env", {}).items()})
        script = step["run"]
        for old, new in paths.items():
            script = script.replace(old, new)
            env = {k: v.replace(old, new) for k, v in env.items()}
        return subprocess.run(["bash", "-e", "-c", script], cwd=root, env=env, capture_output=True, text=True)

    def test_the_run_step_drives_both_sides_in_cluster_mode(self):
        values = {"inputs.seconds": "1", "inputs.baseline_ref": "v0.7.3", "inputs.baseline_engine": "",
                  "inputs.in_flight": "", "inputs.cluster": "on", "inputs.engine": "raft",
                  "inputs.rounds": "1", "inputs.parallel": "false", "inputs.capture": "false",
                  "matrix.specs": "c:3:1024:64", "needs.plan.outputs.targets": "1",
                  "needs.plan.outputs.head_env": ""}
        with tempfile.TemporaryDirectory() as tmp:
            gate = pathlib.Path(tmp) / "g"
            for side in ("baseline", "head"):
                self.stub_bins(gate / side)
            done = self.run_workflow_step("gate-perf.yml", "Run the cells, alternating sides", tmp, values,
                                          {"/tmp/felix-gate": str(gate)})
            self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
            for side in ("baseline", "head"):
                calls = (gate / side / "args").read_text().splitlines()
                self.assertTrue(calls and all("--cluster" in c for c in calls), (side, calls))
            values["inputs.cluster"] = "off"
        with tempfile.TemporaryDirectory() as tmp:
            gate = pathlib.Path(tmp) / "g"
            self.stub_bins(gate / "baseline", "--direct only")
            self.stub_bins(gate / "head")
            done = self.run_workflow_step("gate-perf.yml", "Run the cells, alternating sides", tmp, values,
                                          {"/tmp/felix-gate": str(gate)})
            self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
            self.assertNotIn("--cluster", (gate / "baseline" / "args").read_text())
            self.assertIn("forwarded through non-owners", (pathlib.Path(tmp) / "summary").read_text())
            values["inputs.cluster"] = "on"
        with tempfile.TemporaryDirectory() as tmp:
            gate = pathlib.Path(tmp) / "g"
            self.stub_bins(gate / "baseline", "--direct only")
            self.stub_bins(gate / "head")
            done = self.run_workflow_step("gate-perf.yml", "Run the cells, alternating sides", tmp, values,
                                          {"/tmp/felix-gate": str(gate)})
            self.assertEqual(done.returncode, 1)
            self.assertIn("::error::the baseline felix-loadgen (v0.7.3) has no --cluster", done.stdout)

    def test_the_raft_pr_run_step_drives_both_sides_in_cluster_mode(self):
        values = {"inputs.seconds": "", "inputs.rounds": "1"}
        with tempfile.TemporaryDirectory() as tmp:
            base = pathlib.Path(tmp) / "r"
            for side in ("baseline", "head"):
                self.stub_bins(base / side)
            done = self.run_workflow_step("perf-raft-pr.yml", "Run the cells, alternating sides", tmp, values,
                                          {"/tmp/felix-raft-pr": str(base)})
            self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
            for side in ("baseline", "head"):
                calls = (base / side / "args").read_text().splitlines()
                ingest = [c for c in calls if "--scenario cache" not in c]
                self.assertTrue(ingest and all("--cluster" in c for c in ingest), (side, calls))
                self.assertEqual(len(calls) - len(ingest), 1, (side, calls))
            cells = {json.loads(l)["cell"] for l in (base / "results.jsonl").read_text().splitlines()}
            self.assertLessEqual({"rf3-cache-put-1k", "rf3-cache-get-1k"}, cells)

    def test_the_plan_and_result_steps_run_with_cluster_on(self):
        values = {"inputs.engine": "raft", "inputs.baseline_ref": "v0.7.3", "inputs.seconds": "1",
                  "inputs.cells": "", "inputs.rounds": "ladder", "inputs.baseline_engine": "",
                  "inputs.head_env": "", "inputs.in_flight": "", "inputs.parallel": "false",
                  "inputs.cluster": "on", "needs.plan.outputs.run": "true",
                  "needs.plan.outputs.cells": "rf3-1k", "needs.plan.outputs.head_env": ""}
        with tempfile.TemporaryDirectory() as tmp:
            done = self.run_workflow_step("gate-perf.yml", "Plan", tmp, values, {})
            self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        with tempfile.TemporaryDirectory() as tmp:
            done = self.run_workflow_step("gate-perf.yml", "Write the result", tmp, values, {})
            self.assertEqual(done.returncode, 0, done.stdout + done.stderr)

    def fake_side(self, tmp, help_text, forwarded=0, acked=100):
        """A bin dir whose felix-cluster and felix-loadgen are shell stubs."""
        b = pathlib.Path(tmp) / "bin"
        b.mkdir()
        (b / "felix-cluster").write_text(
            '#!/bin/sh\necho "cluster up."\n'
            'echo \'{"tenant_id":"t","namespace":"n","client_token":"x","nodes":[{"client_addr":"127.0.0.1:1"}]}\''
            ' > "$TMPDIR/felix-cluster.json"\nexec sleep 60\n')
        (b / "felix-loadgen").write_text(
            '#!/bin/sh\ncase "$1" in --help) echo "%s" >&2; exit 2;; esac\n'
            'echo "$@" > "%s/args"\n'
            'echo \'LOADGEN_JSON {"acked_throughput_msg_s":1,"batch_ack_latency_us":{"p50":1,"p99":2},'
            '"failed_sends":0,"acked_sends":%d,"forwarded_sends":%d}\'\n' % (help_text, tmp, acked, forwarded))
        for f in b.iterdir():
            f.chmod(0o755)
        return b

    def cell_on(self, tmp, bin_dir, **env):
        root = pathlib.Path(__file__).parents[2]
        args = [str(root / "scripts/ci/gate-perf-cell.sh"), str(bin_dir), "head", "c", "3", "1024", "64", "1", "1", tmp + "/r"]
        return subprocess.run(args, env=dict(os.environ, **env), capture_output=True, text=True)

    def test_cluster_on_with_an_unsupported_side_fails_before_starting(self):
        with tempfile.TemporaryDirectory() as tmp:
            done = self.cell_on(tmp, self.fake_side(tmp, "--direct only"))
            self.assertEqual(done.returncode, 2)
            self.assertIn("::error::head's felix-loadgen has no --cluster", done.stderr)
            self.assertFalse(pathlib.Path(tmp, "r").exists())

    def test_cluster_on_passes_the_flag_and_off_runs_plain(self):
        with tempfile.TemporaryDirectory() as tmp:
            done = self.cell_on(tmp, self.fake_side(tmp, "--cluster ok"))
            self.assertEqual(done.returncode, 0, done.stderr)
            self.assertIn("--cluster", pathlib.Path(tmp, "args").read_text())
            self.assertTrue(json.loads(pathlib.Path(tmp, "r").read_text())["cluster"])
        with tempfile.TemporaryDirectory() as tmp:
            done = self.cell_on(tmp, self.fake_side(tmp, "--direct only"), CLUSTER="off")
            self.assertEqual(done.returncode, 0, done.stderr)
            self.assertNotIn("--cluster", pathlib.Path(tmp, "args").read_text())
            self.assertIn("cluster=false (CLUSTER=off)", done.stdout)
            self.assertFalse(json.loads(pathlib.Path(tmp, "r").read_text())["cluster"])

    def test_an_ingest_rate_paces_the_load_and_is_in_the_row(self):
        for rate, target in (("100000", 100000), ("", None)):
            with tempfile.TemporaryDirectory() as tmp:
                done = self.cell_on(tmp, self.fake_side(tmp, "--cluster ok"), INGEST_RATE=rate)
                self.assertEqual(done.returncode, 0, done.stderr)
                self.assertEqual("--rate 100000" in pathlib.Path(tmp, "args").read_text(), bool(rate))
                self.assertEqual(json.loads(pathlib.Path(tmp, "r").read_text())["target_msg_s"], target)

    def test_forwarding_over_one_percent_fails_the_trial(self):
        with tempfile.TemporaryDirectory() as tmp:
            done = self.cell_on(tmp, self.fake_side(tmp, "--cluster ok", forwarded=2))
            self.assertEqual(done.returncode, 1)
            self.assertIn("::error::head c round 1: cluster mode forwarded 2 of 100", done.stderr)
            self.assertFalse(pathlib.Path(tmp, "r").exists())
        with tempfile.TemporaryDirectory() as tmp:
            done = self.cell_on(tmp, self.fake_side(tmp, "--cluster ok", forwarded=50), CLUSTER="off")
            self.assertEqual(done.returncode, 0, done.stderr)

    def test_forwarding_under_one_percent_keeps_the_row_and_warns(self):
        with tempfile.TemporaryDirectory() as tmp:
            done = self.cell_on(tmp, self.fake_side(tmp, "--cluster ok", forwarded=1))
            self.assertEqual(done.returncode, 0, done.stderr)
            self.assertIn("::warning::head c round 1: cluster mode forwarded 1 of 100 acked sends (1.00%)", done.stderr)
            self.assertEqual(json.loads(pathlib.Path(tmp, "r").read_text())["forwarded_sends"], 1)
        with tempfile.TemporaryDirectory() as tmp:
            done = self.cell_on(tmp, self.fake_side(tmp, "--cluster ok", forwarded=0))
            self.assertNotIn("::warning::", done.stderr)

    def test_forwarding_with_no_acked_sends_fails_the_trial(self):
        with tempfile.TemporaryDirectory() as tmp:
            done = self.cell_on(tmp, self.fake_side(tmp, "--cluster ok", forwarded=1, acked=0))
            self.assertEqual(done.returncode, 1)
            self.assertIn("forwarded 1 of 0 acked", done.stderr)
            self.assertFalse(pathlib.Path(tmp, "r").exists())

    def fake_queue_side(self, tmp, acked=1100, in_flight=0, durable="true", foreign=0, dups=0):
        """A bin dir whose harness reports a stream and whose loadgen drains a queue."""
        b = pathlib.Path(tmp) / "bin"
        b.mkdir()
        (b / "felix-cluster").write_text(
            '#!/bin/sh\necho "$@" > "%s/cluster-args"\n'
            'echo "stream perf: 1 shard(s), replication factor 3, durable: %s"\necho "cluster up."\n'
            'echo \'{"tenant_id":"t","namespace":"n","client_token":"x","nodes":[{"client_addr":"127.0.0.1:1"}]}\''
            ' > "$TMPDIR/felix-cluster.json"\nexec sleep 60\n' % (tmp, durable))
        row = {"published": 1100, "acked": acked, "group_in_flight": in_flight, "group_committed": [1100],
               "group_tail": [1300], "ack_failures": 0, "foreign_records": foreign, "duplicate_records": dups, "acked_throughput_msg_s": 900.0,
               "poll_ack_latency_us": {"p50": 40, "p99": 90}, "poll_batch": 100, "consumers": 1,
               "shards": 1, "polls": 10, "redeliveries": 0, "drain_throughput_msg_s": 800.0}
        (b / "felix-loadgen").write_text(
            '#!/bin/sh\necho "$@" > "%s/args"\necho \'LOADGEN_JSON %s\'\n' % (tmp, json.dumps(row)))
        for f in b.iterdir():
            f.chmod(0o755)
        return b

    def test_a_queue_cell_drains_with_the_poll_batch_and_reports_acks(self):
        with tempfile.TemporaryDirectory() as tmp:
            done = self.cell_on(tmp, self.fake_queue_side(tmp), QUEUE_TOTAL="1000")
            self.assertEqual(done.returncode, 0, done.stderr)
            args = pathlib.Path(tmp, "args").read_text()
            for flag in ("--scenario queue", "--poll-batch 64", "--consumers 1", "--shards 1",
                         "--warmup 100", "--total 1000", "--batch 64"):
                self.assertIn(flag, args)
            self.assertNotIn("--cluster", args)
            self.assertIn("--shards 1", pathlib.Path(tmp, "cluster-args").read_text())
            self.assertIn("group check: head c round 1: engine release default, durable stream, 1 shard(s), "
                          "acked 1100 of 1100 records, 0 in flight, ack failures 0, 0 handed out that were not published, "
                          "0 handed out twice, log tail 1300 for 1100 "
                          "records (200 other entries)", done.stdout)
            row = json.loads(pathlib.Path(tmp, "r").read_text())
            self.assertEqual((row["msg_s"], row["p50_us"], row["p99_us"]), (900.0, 40, 90))
            self.assertNotIn("cluster", row)
            self.assertNotIn("::warning::", done.stderr)

    def test_a_queue_cell_reports_the_harness_probe_and_warns_about_duplicates(self):
        with tempfile.TemporaryDirectory() as tmp:
            done = self.cell_on(tmp, self.fake_queue_side(tmp, foreign=1), QUEUE_TOTAL="1000")
            self.assertEqual(done.returncode, 0, done.stderr)
            self.assertIn("1 handed out that were not published", done.stdout)
            self.assertNotIn("::warning::", done.stderr)
            self.assertEqual(json.loads(pathlib.Path(tmp, "r").read_text())["foreign_records"], 1)
        with tempfile.TemporaryDirectory() as tmp:
            done = self.cell_on(tmp, self.fake_queue_side(tmp, dups=2), QUEUE_TOTAL="1000")
            self.assertEqual(done.returncode, 0, done.stderr)
            self.assertIn("handed out 2 records a second time", done.stderr)

    def test_a_queue_cell_that_did_not_finish_the_drain_fails(self):
        for kw in ({"acked": 1099}, {"in_flight": 3}, {"durable": "false"}):
            with tempfile.TemporaryDirectory() as tmp:
                done = self.cell_on(tmp, self.fake_queue_side(tmp, **kw), QUEUE_TOTAL="1000")
                self.assertEqual(done.returncode, 1, kw)
                self.assertIn("::error::", done.stderr, kw)
                self.assertFalse(pathlib.Path(tmp, "r").exists(), kw)

    def test_a_queue_cell_refuses_bad_settings_before_starting(self):
        for env in ({"QUEUE_TOTAL": "x"}, {"QUEUE_TOTAL": "10", "QUEUE_SHARDS": "0"},
                    {"QUEUE_TOTAL": "10", "QUEUE_CONSUMERS": "a"}, {"QUEUE_TOTAL": "10", "FANOUT_TOTAL": "10"}):
            self.assertEqual(self.run_cell(**env).returncode, 2, env)

    def run_cell(self, **env):
        root = pathlib.Path(__file__).parents[2]
        with tempfile.TemporaryDirectory() as tmp:
            args = [str(root / "scripts/ci/gate-perf-cell.sh"), tmp, "head", "c", "1", "1024", "64", "1", "1", tmp + "/r"]
            return subprocess.run(args, env=dict(os.environ, **env), capture_output=True, text=True)

    def test_the_cell_script_refuses_a_bad_broker_env_or_in_flight_before_starting(self):
        for env in ({"BROKER_ENV": "lower=1"}, {"BROKER_ENV": "NOEQ"}, {"IN_FLIGHT": "x"},
                    {"INGEST_RATE": "x"}, {"INGEST_RATE": "5", "FANOUT_TOTAL": "10"}):
            done = self.run_cell(**env)
            self.assertEqual(done.returncode, 2, env)

    def test_in_flight_sets_one_publisher_with_that_window(self):
        cell = (pathlib.Path(__file__).parents[2] / "scripts/ci/gate-perf-cell.sh").read_text()
        self.assertIn("in_flight=$IN_FLIGHT; publishers=1", cell)
        self.assertIn('--in-flight "$in_flight" --concurrency "$publishers"', cell)
        self.assertIn("in_flight=8; publishers=4", cell)

    def test_the_result_job_merges_every_jobs_trials_and_judges_once(self):
        text = (pathlib.Path(__file__).parents[2] / ".github/workflows/gate-perf.yml").read_text()
        self.assertIn("pattern: gate-perf-trials-*", text)
        self.assertIn("gate_perf.py merge verdict/results.jsonl $files", text)
        self.assertEqual(re.findall(r"--expect-cells (\S+)", text), ['"${cells#,}"', '"$CELLS"'])
        self.assertIn("name: gate-perf-trials-${{ matrix.id }}", text)

    def test_a_non_pass_verdict_fails_the_part(self):
        text = (pathlib.Path(__file__).parents[2] / ".github/workflows/gate-perf.yml").read_text()
        self.assertIn('if .status == "pass" then "pass" else "fail" end', text)


class Merge(unittest.TestCase):
    def write(self, tmp, name, rows):
        path = pathlib.Path(tmp) / name
        path.write_text("".join(json.dumps(r) + "\n" for r in rows))
        return str(path)

    def rows(self, cell, ratio):
        return [{"side": s, "cell": cell, "round": i, "msg_s": v}
                for i in range(6) for s, v in (("baseline", 100.0), ("head", 100.0 * ratio), ("baseline_aa", 100.0))]

    def test_per_cell_files_merge_into_the_same_verdicts_as_one_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            a = self.write(tmp, "a", self.rows("rf1-1k", 1.0) + self.rows("rf1-1k-b1", 1.0))
            b = self.write(tmp, "b", self.rows("rf3-1k", 0.9))
            out = str(pathlib.Path(tmp) / "m")
            self.assertEqual(gate_perf.merge(out, [a, b]), 54)
            merged = gate_perf.judge(gate_perf.load(out), require_aa=True)
            one_file = self.write(tmp, "one", self.rows("rf1-1k", 1.0) + self.rows("rf1-1k-b1", 1.0) + self.rows("rf3-1k", 0.9))
            self.assertEqual(merged, gate_perf.judge(gate_perf.load(one_file), require_aa=True))
            status = {v["cell"]: v["status"] for v in merged if v["metric"] == "msg_s"}
            self.assertEqual(status, {"rf1-1k": "pass", "rf3-1k": "fail"})

    def test_a_cell_in_two_files_is_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            a = self.write(tmp, "a", self.rows("rf3-1k", 1.0))
            b = self.write(tmp, "b", self.rows("rf3-1k", 1.0))
            with self.assertRaises(ValueError):
                gate_perf.merge(str(pathlib.Path(tmp) / "m"), [a, b])
            with self.assertRaises(SystemExit):
                gate_perf.main(["merge", str(pathlib.Path(tmp) / "m"), a, b])

    def test_a_job_that_lost_its_trials_leaves_its_cell_failing(self):
        with tempfile.TemporaryDirectory() as tmp:
            a = self.write(tmp, "a", self.rows("rf1-1k", 1.0))
            out = str(pathlib.Path(tmp) / "m")
            gate_perf.merge(out, [a])
            v = gate_perf.judge(gate_perf.load(out), expected=["rf1-1k", "rf3-1k"], require_aa=True)
            self.assertEqual({x["cell"]: x["status"] for x in v if x["metric"] == "msg_s"},
                             {"rf1-1k": "pass", "rf3-1k": "fail"})


class EngineRule(unittest.TestCase):
    def test_throughput_within_ten_percent_passes(self):
        self.assertTrue(one(cells([100, 100], [91, 95]), mode="engine")["ok"])

    def test_throughput_down_eleven_percent_fails(self):
        self.assertFalse(one(cells([100, 100], [89, 89]), mode="engine")["ok"])

    def test_p99_up_twenty_percent_passes_and_more_fails(self):
        self.assertTrue(p99(cells([100], [120], "p99_us"), mode="engine")["ok"])
        self.assertFalse(p99(cells([100], [121], "p99_us"), mode="engine")["ok"])

    def test_p50_is_judged_at_0_90_turned_over(self):
        data = cells([100, 100], [105, 105], "p50_us", cell="c-b1")
        self.assertTrue(one(data, mode="engine")["ok"])
        self.assertFalse(one(cells([100, 100], [115, 115], "p50_us", cell="c-b1"), mode="engine")["ok"])

    def test_too_few_rounds_fails(self):
        data = cells([100, 100], [100, 100])
        self.assertTrue(one(data, mode="engine", min_rounds=2)["ok"])
        self.assertFalse(one(data, mode="engine", min_rounds=3)["ok"])


class Report(unittest.TestCase):
    def part(self, root, name, engine, status):
        d = pathlib.Path(root) / f"gate-{name}-{engine}"
        d.mkdir()
        (d / "result.json").write_text(json.dumps(
            {"part": name, "engine": engine, "status": status, "summary": "s"}))

    def verdict(self, statuses):
        with tempfile.TemporaryDirectory() as root:
            for name, status in statuses.items():
                self.part(root, name, "hybrid", status)
            return gate_report.overall(gate_report.read_parts(root, "hybrid"))

    def test_all_pass(self):
        self.assertEqual(self.verdict({n: "pass" for n, _ in gate_report.PARTS}), "PASS")

    def test_one_failure_fails(self):
        s = {n: "pass" for n, _ in gate_report.PARTS}
        s["perf"] = "fail"
        self.assertEqual(self.verdict(s), "FAIL")

    def test_not_applicable_part_is_ignored(self):
        s = {n: "pass" for n, _ in gate_report.PARTS}
        s["groups"] = "n/a"
        self.assertEqual(self.verdict(s), "PASS")

    def test_a_missing_part_is_incomplete(self):
        self.assertEqual(self.verdict({"history": "pass"}), "INCOMPLETE")

    def test_an_undecided_part_is_a_failure(self):
        s = {n: "pass" for n, _ in gate_report.PARTS}
        s["perf"] = "undecided"
        self.assertEqual(self.verdict(s), "FAIL")

    def test_unavailable_engine_is_not_available_not_pass(self):
        self.assertEqual(self.verdict({n: "unavailable" for n, _ in gate_report.PARTS}), "NOT AVAILABLE")


class GroupsPart(unittest.TestCase):
    """Cell 10: an unmeasured check is unavailable, never a pass."""

    def cell(self, rss_mb, cpu=0.5, killed=None, shards=1500, sync_ms=200):
        return {"sync_ms": sync_ms, "rss_kb": [m * 1024 for m in rss_mb], "cpu_percent": [cpu] * 3, "killed": killed,
                "up_secs": 40, "avail_secs": 40, "balanced_secs": 40, "settle_secs": 90, "settled": True,
                "side": "trial", "census": {"total": shards, "serving": shards, "placed": shards, "sweep_ms_max": 900}}

    def checks(self, head, base, shards=1500, limit=2):
        """Both intervals' runs read the same, so these cases exercise one CPU figure."""
        at = lambda c: c and dict(c, sync_ms=2000)
        out = gate_groups.idle_cpu_checks(at(head), at(base), head, base, shards, limit, 2000, 200)
        if shards == 1500:
            return out + gate_groups.small_checks(head, base, shards, 250)
        return out + gate_groups.large_checks(head, base, shards, 1024)

    def judge(self, small_head, small_base, large_head, large_base):
        return gate_groups.verdict(self.checks(small_head, small_base)
                                   + self.checks(large_head, large_base, 5000, 5))

    def cpu_verdict_check(self, checks):
        return [c for c in checks if "idle CPU per broker under" in c["name"]][0]

    def full(self):
        kill = {"survivor_peak_rss_kb": [900 * 1024, 950 * 1024]}
        return (self.cell([400] * 3), self.cell([200] * 3),
                self.cell([1500] * 3, killed=kill, shards=5000), self.cell([800] * 3, shards=5000))

    def test_all_measured_within_bounds_passes(self):
        self.assertEqual(self.judge(*self.full()), "pass")

    def test_memory_over_the_baseline_fails(self):
        a, b, c, d = self.full()
        self.assertEqual(self.judge(self.cell([460] * 3), b, c, d), "fail")

    def test_idle_cpu_over_the_bound_fails(self):
        a, b, c, d = self.full()
        b = self.cell([200] * 3, cpu=0.5)
        self.assertEqual(self.judge(self.cell([400] * 3, cpu=2.5), b, c, d), "fail")

    def test_missing_baseline_is_unavailable(self):
        a, b, c, d = self.full()
        self.assertEqual(self.judge(a, None, c, d), "unavailable")
        self.assertEqual(self.judge(a, b, c, None), "unavailable")

    def test_missing_kill_phase_is_unavailable(self):
        a, b, c, d = self.full()
        c["killed"] = None
        self.assertEqual(self.judge(a, b, c, d), "unavailable")

    def test_a_head_trial_that_did_not_run_fails(self):
        a, b, c, d = self.full()
        self.assertEqual(self.judge(None, b, c, d), "fail")
        self.assertEqual(self.judge(a, b, None, d), "fail")

    def test_head_that_never_got_every_leader_fails_with_its_time(self):
        a, b, c, d = self.full()
        lost = {"failed": "up", "up_secs": 612, "reason": "Error: not every Raft shard was led"}
        checks = self.checks(lost, b)
        self.assertEqual(gate_groups.verdict(checks), "fail")
        self.assertIn("612 s", checks[0]["detail"])
        self.assertEqual(self.judge(a, b, lost, d), "fail")

    def test_cpu_over_the_bound_fails_only_when_v07_is_quieter(self):
        a, b, c, d = self.full()
        noisy = self.cell([400] * 3, cpu=2.5)
        quiet_base = self.cell([200] * 3, cpu=0.5)
        self.assertEqual(self.judge(noisy, quiet_base, c, d), "fail")
        # v0.7 as busy as the head: the runner was not idle, so nothing is decided.
        busy_base = self.cell([200] * 3, cpu=60.0)
        checks = self.checks(noisy, busy_base)
        cpu = self.cpu_verdict_check(checks)
        self.assertEqual(cpu["status"], "unavailable")
        self.assertIn("dedicated runner", cpu["detail"])
        self.assertEqual(self.judge(noisy, busy_base, c, d), "unavailable")

    def test_cpu_noise_within_a_quarter_of_v07_is_not_a_fail(self):
        a, b, c, d = self.full()

        def cpu_status(head_cpu):
            checks = self.checks(self.cell([400] * 3, cpu=head_cpu), self.cell([200] * 3, cpu=40.0))
            return self.cpu_verdict_check(checks)["status"]

        self.assertEqual(cpu_status(40.0 * 1.25), "unavailable")
        self.assertEqual(cpu_status(40.0 * 1.25 + 0.1), "fail")

    def test_a_census_that_saw_no_groups_fails(self):
        a, b, c, d = self.full()
        for seen in (0, 1499):
            empty = dict(a, census={"total": seen, "serving": seen, "placed": seen})
            checks = self.checks(empty, b)
            self.assertEqual(gate_groups.verdict(checks), "fail", seen)
            self.assertIn(f"census saw {seen} of 1500", checks[0]["detail"])
        # The baseline's census gets the same rule, as a check that was not measured.
        checks = self.checks(a, dict(b, census={"total": 0}))
        self.assertEqual(gate_groups.verdict(checks), "unavailable")

    def test_an_unsettled_side_decides_nothing(self):
        a, b, c, d = self.full()
        unsettled = dict(a, settled=False, settle_secs=600, side="head")
        self.assertEqual(self.judge(unsettled, b, c, d), "unavailable")
        self.assertEqual(self.judge(a, dict(b, settled=False, settle_secs=600, side="baseline"), c, d), "unavailable")
        # Even a sample that would have failed: an unsettled one is not read.
        loud = dict(unsettled, rss_kb=[2000 * 1024] * 3, cpu_percent=[50.0] * 3)
        self.assertEqual(self.judge(loud, b, c, d), "unavailable")

    def test_an_empty_memory_reading_is_not_divided_by(self):
        a, b, c, d = self.full()
        self.assertEqual(self.judge(dict(a, rss_kb=[]), b, c, d), "unavailable")

    def test_twice_the_time_to_leaders_fails(self):
        a, b, c, d = self.full()
        slow = dict(a, avail_secs=100)
        self.assertEqual(self.judge(slow, b, c, d), "fail")

    def test_a_head_that_leads_but_never_balances_fails_with_the_count(self):
        a, b, c, d = self.full()
        lopsided = dict(a, balanced_secs=None, census={"total": 1500, "serving": 1500, "placed": 1200})
        checks = self.checks(lopsided, b)
        self.assertEqual(gate_groups.verdict(checks), "fail")
        self.assertIn("300 of 1500", [c["detail"] for c in checks if "placed leader" in c["name"]][0])

    def test_a_shipped_run_that_never_balances_fails(self):
        a, b = self.full()[:2]
        lopsided = dict(a, sync_ms=2000, balanced_secs=None, census={"total": 1500, "serving": 1500, "placed": 1200})
        checks = gate_groups.idle_cpu_checks(lopsided, dict(b, sync_ms=2000), a, b, 1500, 2, 2000, 200)
        self.assertEqual(gate_groups.verdict(checks), "fail")
        self.assertIn("placed leader at 2000 ms", [c["name"] for c in checks if c["status"] == "fail"][0])

    def test_a_baseline_that_never_balances_decides_nothing(self):
        a, b, c, d = self.full()
        self.assertEqual(self.judge(a, dict(b, balanced_secs=None), c, d), "unavailable")
        self.assertEqual(self.judge(a, b, c, dict(d, balanced_secs=None)), "unavailable")
        # Over the bound, its CPU would have decided the fail.
        noisy, lopsided = dict(a, sync_ms=2000, cpu_percent=[2.5] * 3), dict(b, sync_ms=2000, balanced_secs=None)
        checks = gate_groups.idle_cpu_checks(noisy, lopsided, a, b, 1500, 2, 2000, 200)
        self.assertEqual(self.cpu_verdict_check(checks)["status"], "unavailable")

    def test_baseline_that_never_formed_is_unavailable(self):
        a, b, c, d = self.full()
        lost = {"failed": "up", "up_secs": 300, "reason": "Too many open files"}
        self.assertEqual(self.judge(a, lost, c, d), "unavailable")

    def test_kill_under_load_over_a_gigabyte_fails(self):
        a, b, c, d = self.full()
        c["killed"] = {"survivor_peak_rss_kb": [800 * 1024 + 1100 * 1024, 900 * 1024]}
        self.assertEqual(self.judge(a, b, c, d), "fail")

    def write_run(self, root, shipped_cpu, harness_cpu, shipped_ms=2000, skip=()):
        """The files of one job: every side and size at both intervals. Returns the judge's checks."""
        a, b, c, d = self.full()
        for side, size, cell in (("head", 1500, a), ("baseline", 1500, b), ("head", 5000, c), ("baseline", 5000, d)):
            for tag, ms, cpu in (("", 200, harness_cpu), ("-sync2000", shipped_ms, shipped_cpu)):
                name = f"{side}-{size}{tag}.json"
                if name not in skip:
                    run = dict(cell, sync_ms=ms, cpu_percent=[cpu if side == "head" else 0.1] * 3)
                    (root / name).write_text(json.dumps(run), encoding="utf-8")
        with contextlib.redirect_stdout(io.StringIO()):
            gate_groups.main([str(root), str(root / "out"), "--small", "1500", "--large", "5000",
                              "--small-cpu", "2", "--large-cpu", "5", "--over-baseline-mb", "250",
                              "--kill-add-mb", "1024", "--harness-ms", "200", "--shipped-ms", "2000"])
        return json.loads((root / "out" / "result.json").read_text(encoding="utf-8"))

    def test_idle_cpu_is_judged_at_the_shipped_interval_only(self):
        with tempfile.TemporaryDirectory() as d:
            result = self.write_run(pathlib.Path(d), shipped_cpu=1.0, harness_cpu=30.0)
            self.assertEqual(result["status"], "pass", result["summary"])
            by_name = {c["name"]: c for c in result["checks"]}
            reported = by_name["1500: idle CPU per broker at 200 ms sync interval (not judged)"]
            self.assertEqual(reported["status"], "reported")
            self.assertIn("30.00%", reported["detail"])
            judged = by_name["1500: idle CPU per broker under 2.0% of one core at 2000 ms sync interval"]
            self.assertIn("1.00%", judged["detail"])
            section = (pathlib.Path(d) / "out" / "section.md").read_text(encoding="utf-8")
            self.assertIn("Head CPU % at 2000 ms", section)
            for check in result["checks"]:
                self.assertRegex(check["name"] + check["detail"], r"\b(200|2000) ms\b")
        with tempfile.TemporaryDirectory() as d:
            result = self.write_run(pathlib.Path(d), shipped_cpu=3.0, harness_cpu=0.5)
            self.assertEqual(result["status"], "fail")

    def test_no_run_at_the_shipped_interval_is_not_a_pass(self):
        with tempfile.TemporaryDirectory() as d:
            result = self.write_run(pathlib.Path(d), 1.0, 1.0, skip=("head-1500-sync2000.json",))
            self.assertEqual(result["status"], "fail")

    def test_a_run_at_another_interval_stops_the_judge(self):
        with tempfile.TemporaryDirectory() as d:
            with self.assertRaisesRegex(SystemExit, "ran at sync interval 200 ms, expected 2000 ms"):
                self.write_run(pathlib.Path(d), 1.0, 1.0, shipped_ms=200)


class GroupsSyncInterval(unittest.TestCase):
    """The interval a groups trial is labelled with is the one its brokers ran with."""

    ROOT = pathlib.Path(__file__).resolve().parents[2]

    def check(self, *values):
        with tempfile.TemporaryDirectory() as d:
            files = []
            for i, value in enumerate(values):
                env = ["PATH=/bin"] + ([] if value is None else [f"FELIX_CONTROLPLANE_SYNC_INTERVAL_MS={value}"])
                files.append(pathlib.Path(d) / str(i))
                files[-1].write_bytes("".join(f"{v}\0" for v in env).encode())
            return subprocess.run([str(self.ROOT / "scripts/ci/gate-check-sync-interval.sh"), "2000", *map(str, files)],
                                  capture_output=True, text=True)

    def test_every_broker_at_the_interval_passes(self):
        self.assertEqual(self.check(2000, 2000, 2000).returncode, 0)

    def test_one_broker_at_another_interval_fails_loudly(self):
        for other, shown in ((200, "=200,"), (None, "=unset,")):
            run = self.check(2000, other, 2000)
            self.assertEqual(run.returncode, 1, shown)
            self.assertIn(shown, run.stderr)

    def test_the_cell_checks_each_broker_it_measures(self):
        cell = (self.ROOT / "scripts/ci/gate-groups-cell.sh").read_text(encoding="utf-8")
        self.assertIn('gate-check-sync-interval.sh" "$sync_ms" "${environs[@]}"', cell)

    def test_the_workflow_intervals_are_the_shipped_and_harness_defaults(self):
        read = lambda path: (self.ROOT / path).read_text(encoding="utf-8")
        workflow = read(".github/workflows/gate-groups.yml")
        for name, source, field in (
                ("SHIPPED_SYNC_MS", "services/felix-broker-service/src/config.rs", "controlplane_sync_interval_ms"),
                ("HARNESS_SYNC_MS", "crates/testing/felix-cluster/src/config.rs", "sync_interval_ms")):
            default = re.search(rf"\b{field}: (\d+),", read(source)).group(1)
            self.assertIn(f'{name}: "{default}"', workflow)


if __name__ == "__main__":
    unittest.main()
