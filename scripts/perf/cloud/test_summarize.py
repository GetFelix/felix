"""summarize.py on a broker build that never counts an append on a Raft stream.

    python3 -m unittest scripts/perf/cloud/test_summarize.py
"""

import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import summarize  # noqa: E402
import v060_tables  # noqa: E402

try:
    import v060_charts
except ImportError:  # matplotlib
    v060_charts = None

PAYLOAD = 1000
PUBLISH_PER_S = 50_000_000
INGRESS_PER_S = 60_000_000
APPEND_PER_S = 55_000_000


def cell(root, name, *, append, stream="perf-durable", ref="c" * 40, publish=PUBLISH_PER_S, brokers=1):
    """A 100 s cell on one broker, one generator. `append` is the broker's
    append bytes a second, 0 for a build that does not count them."""
    d = Path(root) / "cells" / name
    d.mkdir(parents=True)
    (d / "meta.env").write_text(
        f"cell={name}\nref={ref}\ngenerators=g\nargs=--scenario ingest --stream {stream} --payload-bytes {PAYLOAD}\noverride.FELIX_QUIC_LISTENERS=1\n")
    (d / "done").write_text("")
    (d / "g.run.txt").write_text('gen.start=10\ngen.end=90\nLOADGEN_JSON {"throughput_mb_s": 50}\n')
    # Each broker leads an equal share of the publishes and appends a copy of all of them.
    publish //= brokers
    for i in range(brokers):
        for when, t in (("before", 0), ("after", 100)):
            (d / f"felixperf-broker-{i}.{when}.txt").write_text(
                f"t={t}\nm.append_bytes={t * append}\nm.append_records={t * append // PAYLOAD}\n"
                f"m.publish_bytes={t * publish}\nlisten.ports=5000\n")
        rows = [f"{t}\t0\t{t * append}\t{t * publish}\t0\t0\t{t * INGRESS_PER_S}" for t in range(101)]
        (d / f"felixperf-broker-{i}.series.tsv").write_text(
            "# hz=100\nt\tproc_ticks\tappend_bytes\tpublish_bytes\tudp_in\tudp_rcvbuf_errors\tport.5000.bytes\n"
            + "\n".join(rows) + "\n")
    return d


def gate(root):
    """campaign-final.sh's own gate, over the cells in root: (exit status, log)."""
    text = (HERE / "campaign-final.sh").read_text()
    funcs = "".join(
        f"{name}() {{" + text.split(f"\n{name}() {{", 1)[1].split("\n}\n", 1)[0] + "\n}\n"
        for name in ("kv_nums", "metric", "gate_check"))
    funcs += next(line for line in text.splitlines() if line.startswith("cell_nums()")) + "\n"
    stubs = f"""
        here={HERE}; OUT={root}; M=0; GATE_TRIALS=1; GATE_PCT=5; BUILD_SHA=new; P9_SHA=old
        GATE_SHAPES=("dur 1000 64 64 spread")
        is_done() {{ [ -e "$OUT/cells/$1/done" ]; }}
        shape_label() {{ echo x; }}
        plog() {{ echo "$*"; }}
    """
    r = subprocess.run(["bash", "-c", stubs + funcs + "gate_check"], capture_output=True, text=True)
    return r.returncode, r.stdout


def script(*args):
    return subprocess.run([sys.executable, str(HERE / "summarize.py"), *map(str, args)],
                          check=True, capture_output=True, text=True).stdout


class NoAppendCounter(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.declare("c" * 12)

    def declare(self, refs):
        """NO_APPEND_COUNTER_REFS for this test, in-process and in subprocesses."""
        was = os.environ.get("NO_APPEND_COUNTER_REFS")
        self.addCleanup(lambda: os.environ.pop("NO_APPEND_COUNTER_REFS", None) if was is None
                        else os.environ.update(NO_APPEND_COUNTER_REFS=was))
        os.environ["NO_APPEND_COUNTER_REFS"] = refs

    def test_a_durable_cell_falls_back_to_accepted_bytes(self):
        d = cell(self.root, "c-t1", append=0)
        r = summarize.cell_row(d)
        self.assertEqual(r["append_counter"], "missing")
        for k in summarize.APPEND_COLS:
            self.assertIsNone(r[k], k)
        self.assertAlmostEqual(r["ss_ingress_mb_s"], 60)
        self.assertAlmostEqual(r["ss_payload_mb_s"], 50)
        self.assertAlmostEqual(r["ss_records_s"], 50_000)
        self.assertIn("accepted publish 50.0 MB/s", script("--cell", d))
        kv = script("--kv", d).splitlines()
        self.assertIn("ss_append_mb_s=", kv)
        self.assertIn("append_counter=missing", kv)
        self.assertIn("ss_publish_mb_s=50.0", kv)

    def test_the_summary_says_which_number_it_is(self):
        cell(self.root, "old-t1", append=0)
        cell(self.root, "new-t1", append=APPEND_PER_S)
        script(self.root)
        text = (self.root / "summary.md").read_text()
        rows = {line.split("|")[1].strip(): [c.strip() for c in line.split("|")]
                for line in text.splitlines() if line.startswith(("| old ", "| new "))}
        self.assertEqual(rows["old"][5:8], ["50.0 (-%)", "accepted (no append counter)", "-"])
        self.assertEqual(rows["new"][5:8], ["55.0 (-%)", "append", "55.0"])
        self.assertIn("Do not compare it with `append` rows", text)

    def test_replicas_do_not_inflate_the_column_builds_are_compared_on(self):
        cell(self.root, "new-t1", append=APPEND_PER_S, brokers=3)
        cell(self.root, "old-t1", append=0)
        script(self.root)
        lines = [[c.strip() for c in line.split("|")] for line in (self.root / "summary.md").read_text().splitlines()
                 if line.startswith(("| cell ", "| old ", "| new "))]
        head, rows = lines[0], {r[1]: r for r in lines[1:]}
        accepted, payload = head.index("accepted MB/s"), head.index("payload MB/s")
        self.assertEqual((rows["new"][accepted], rows["old"][accepted]), ("50.0", "50.0"))
        self.assertEqual((rows["new"][payload], rows["old"][payload]), ("165.0", "50.0"))

    def test_the_gate_table_states_what_it_left_out(self):
        self.declare("")
        cell(self.root, "s0-p9-x-t1", append=APPEND_PER_S)
        cell(self.root, "s0-new-x-t1", append=0)
        table = v060_tables.gate(v060_tables.load(self.root))
        self.assertIn("| x | - | - | NOT VALID: 1 of 2 trials not valid, left out |", table)
        cell(self.root, "s0-new-x-t2", append=APPEND_PER_S)
        table = v060_tables.gate(v060_tables.load(self.root))
        self.assertIn("+0.0% (1 of 3 trials not valid, left out)", table)

    def test_the_gate_table_compares_like_with_like(self):
        cell(self.root, "s0-p9-x-t1", append=0)
        cell(self.root, "s0-new-x-t1", append=APPEND_PER_S)
        table = v060_tables.gate(v060_tables.load(self.root))
        self.assertIn("| x (accepted payload: no append counter) | 50 | 50 | +0.0% |", table)

    def test_a_build_that_should_count_and_reads_zero_is_not_valid(self):
        self.declare("")
        d = cell(self.root, "c-t1", append=0)
        r = summarize.cell_row(d)
        self.assertFalse(r["done"])
        self.assertIn("append counter stayed at zero", r["invalid"])
        self.assertIn("not valid", script("--cell", d))
        self.assertEqual(script("--kv", d).split(), ["append_counter=zero"])
        self.assertFalse(v060_tables.load(self.root)["c"][0]["done"])
        script(self.root)
        self.assertIn("no valid trial: append counter stayed at zero", (self.root / "summary.md").read_text())

    def test_recorded_metadata_declares_it_too(self):
        self.declare("")
        d = cell(self.root, "c-t1", append=0)
        with (d / "meta.env").open("a") as f:
            f.write("append_counter=none\n")
        self.assertEqual(summarize.cell_row(d)["append_counter"], "missing")

    def test_cells_record_a_declared_build(self):
        line = next(x for x in (HERE / "cells.sh").read_text().splitlines() if "append_counter=none" in x)
        for ref, want in (("c" * 40, "append_counter=none\n"), ("d" * 40, "")):
            out = subprocess.run(["bash", "-c", f"CURRENT_REF={ref}\n{line}"], check=True, capture_output=True, text=True)
            self.assertEqual(out.stdout, want)

    def test_the_gate_fails_when_a_counting_build_reads_zero(self):
        self.declare("")
        cell(self.root, "s0-p9-x-t1", append=APPEND_PER_S)
        cell(self.root, "s0-new-x-t1", append=0)
        status, log = gate(self.root)
        self.assertEqual(status, 1, log)
        self.assertIn("s0-new-x-t1 NOT VALID", log)
        self.assertIn("FAIL stage0", log)

    def test_the_gate_compares_publish_bytes_on_both_sides(self):
        # Ingress is the same on both; only accepted bytes show the new build is slower.
        cell(self.root, "s0-p9-x-t1", append=APPEND_PER_S)
        cell(self.root, "s0-new-x-t1", append=0, publish=PUBLISH_PER_S // 2)
        status, log = gate(self.root)
        self.assertEqual(status, 1, log)
        self.assertIn("new 25.0 p9 50.0 MB/s", log)
        self.assertIn("accepted publish bytes", log)

    @unittest.skipIf(v060_charts is None, "needs matplotlib")
    def test_the_nats_chart_says_when_felix_is_accepted_bytes(self):
        cell(self.root, "ab-felix-dur-b1-p256-k48-t1", append=0)
        g = v060_charts.load(self.root)
        self.assertEqual(
            v060_charts.nats_caveat(g, "dur-b1", "ab-felix-dur-b1-p256-k48", "group commit"),
            "group commit; Felix accepted, not stored")

    def test_the_failover_timeline_follows_accepted_bytes(self):
        cell(self.root, "c-fail-t1", append=0)
        script_text = (HERE / "campaign-rf3.sh").read_text()
        fail_py = script_text.split("<<'PY' || true\nimport glob, json", 1)[1].split("\nPY\n", 1)[0]
        out = subprocess.run(
            [sys.executable, "-c", "import glob, json" + fail_py, str(self.root / "cells/c-fail-t1"), "50", "70",
             script("--declared-no-counter", self.root / "cells/c-fail-t1").strip()],
            check=True, capture_output=True, text=True).stdout
        self.assertIn("no append counter", out)
        self.assertIn("baseline_accepted_mb_s=50", out)
        self.assertNotIn("two of three copies", out)
        undeclared = subprocess.run(
            [sys.executable, "-c", "import glob, json" + fail_py, str(self.root / "cells/c-fail-t1"), "50", "70", "0"],
            check=True, capture_output=True, text=True).stdout
        self.assertIn("NOT VALID", undeclared)

    def test_counted_and_in_memory_cells_are_left_alone(self):
        counted = summarize.cell_row(cell(self.root, "a-t1", append=APPEND_PER_S))
        self.assertEqual((counted["append_counter"], round(counted["ss_append_mb_s"])), ("", 55))
        memory = summarize.cell_row(cell(self.root, "b-t1", append=0, stream="perf"))
        self.assertEqual((memory["append_counter"], memory["ss_append_mb_s"]), ("", 0))


class Clients(unittest.TestCase):
    """Which client a cell ran, and how evenly it used the broker's listeners."""

    def made(self, packets, args="", ran=True, meta=""):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        d = cell(tmp.name, "x-t1", append=APPEND_PER_S)
        ports = range(5000, 5000 + len(packets))
        text = (d / "meta.env").read_text().replace("args=--scenario ingest", f"args=--scenario ingest {args}".rstrip())
        (d / "meta.env").write_text(text + f"override.FELIX_QUIC_LISTENERS={len(packets)}\n" + meta)
        (d / "g.run.txt").write_text(f'gen.start=10\ngen.end=90\nLOADGEN_JSON {{"throughput_mb_s":50,"cluster":{str(ran).lower()}}}\n')
        for when, n in (("before", 0), ("after", 1)):
            with (d / f"felixperf-broker-0.{when}.txt").open("a") as f:
                f.write(f"listen.ports={','.join(map(str, ports))}\n" + "".join(f"port.{p}.pkts={7 + n * k}\n" for p, k in zip(ports, packets)))
        return d

    def test_a_busy_listener_is_a_problem(self):
        for packets, limit in (((41, 20, 20, 19), 40), ((39, 21, 20, 20), None), ((100, 0, 0, 0), 40), ((66, 34), 65), ((64, 36), None),
                               ((100,), None), ((30, *[10] * 7), 28), ((25, *[11] * 6, 9), None)):
            got = script("--problems", self.made(packets))
            self.assertEqual(got, "" if limit is None else
                             f"felixperf-broker-0: port 5000 took {100 * packets[0] / sum(packets):.0f}% of the packets over {len(packets)} listeners (limit {limit}%)\n", packets)

    def test_cells_that_no_listener_limits_are_not_judged(self):
        for args in ("--in-flight 1", "--shards 1"):
            self.assertEqual(script("--problems", self.made((100, 0, 0, 0), args)), "", args)
        self.assertIn("took 100%", script("--problems", self.made((100, 0, 0, 0), "--in-flight 64 --shards 48")))

    def test_missing_evidence_is_a_problem(self):
        """In a reported cell too: its note comes from the same counts."""
        b = "felixperf-broker-0"
        for report in ("", "listener_check=report\n"):
            for what, file, was, now, why in (
                    ("no after-snapshot", "after", None, None, "no packet count for port 5000, 5001, 5002, 5003"),
                    ("busy port uncounted", "after", "port.5000.pkts=107\n", "", "no packet count for port 5000"),
                    ("no listeners seen", "before", "listen.ports=5000,5001,5002,5003", "x=", "bound 1 listeners, not the 4 asked for"),
                    ("one bound", "before", "listen.ports=5000,5001,5002,5003", "listen.ports=5000", "bound 1 listeners, not the 4 asked for"),
                    ("none bound", "before", "listen.ports=5000,5001,5002,5003", "listen.ports=", "bound 0 listeners, not the 4 asked for")):
                d = self.made((100, 0, 0, 0), meta=report)
                path = d / f"{b}.{file}.txt"
                if was is None:
                    path.unlink()
                else:
                    self.assertIn(was, path.read_text(), what)
                    path.write_text(path.read_text().replace(was, now))
                self.assertEqual(script("--problems", d), f"{b}: {why}\n", what)
                self.assertFalse(summarize.cell_row(d)["done"], what)
        d = self.made((25, 25, 25, 25))
        (d / "meta.env").write_text((d / "meta.env").read_text().replace("override.FELIX_QUIC_LISTENERS", "x"))
        self.assertEqual(script("--problems", d), f"{b}: nothing says how many listeners were asked for\n")
        with (d / f"{b}.before.txt").open("a") as f:   # what the broker runs with says it as well
            f.write("env.FELIX_QUIC_LISTENERS=4\n")
        self.assertEqual(script("--problems", d), "")
        self.assertEqual(script("--problems", self.made((0, 0, 0, 0))), f"{b}: no packets on any of its 4 listeners\n")

    def test_the_mark_goes_where_the_rate_goes(self):
        d = self.made((100, 0, 0, 0), meta="listener_check=report\n")
        root = d.parent.parent
        script(root)
        head = (root / "cells.csv").read_text().splitlines()[0].split(",")
        self.assertEqual(head.index("ss_append_mb_s") - head.index("listener_note"), 1)
        self.assertEqual(head.count("listener_note"), 1)
        groups = v060_tables.load(root)
        self.assertIn("| x (one listener took most of it) | 1/1 |", v060_tables.table(groups, ["x"]))
        d.rename(d.parent / "s0-new-x-t1")
        cell(root, "s0-p9-x-t1", append=APPEND_PER_S)
        self.assertIn("| x (one listener took most of it) |", v060_tables.gate(v060_tables.load(root)))

    @unittest.skipIf(v060_charts is None, "needs matplotlib")
    def test_a_chart_names_the_marked_cells_it_draws(self):
        d = self.made((100, 0, 0, 0), meta="listener_check=report\n")
        root = d.parent.parent
        d.rename(d.parent / "m-mem-p4096-b64-ack-spread-t1")
        done = []
        groups = v060_charts.load(root)
        v060_charts.chart_throughput(groups, root, done)
        self.assertIn("took most of the packets in m-mem-p4096-b64-ack-spread.", done[0].read_text())
        groups["m-mem-p4096-b64-ack-spread"][0]["one_listener"] = False
        v060_charts.chart_throughput(groups, root, done)
        self.assertNotIn("took most of the packets", done[1].read_text())

    def test_a_reported_cell_stands_with_a_note(self):
        d = self.made((100, 0, 0, 0), meta="listener_check=report\n")
        self.assertEqual(script("--problems", d), "")
        script(d.parent.parent)
        text = (d.parent.parent / "summary.md").read_text()
        self.assertIn("- x-t1: felixperf-broker-0: port 5000 took 100%", text)
        self.assertIn("| x (one listener took most of it) |", text)

    def test_the_client_is_recorded_and_checked(self):
        for ran, mode in ((True, "cluster"), (False, "plain")):
            d = self.made((25, 25, 25, 25), ran=ran, meta="client_mode=plain\n")
            self.assertEqual(script("--problems", d), "" if mode == "plain" else "the generators ran the cluster client, not plain\n")
            script(d.parent.parent)
            head, row = ([c.strip() for c in line.split("|")] for line in (d.parent.parent / "summary.md").read_text().splitlines()
                         if line.startswith(("| cell ", "| x ")))
            self.assertEqual((len(head), row[head.index("client")]), (len(row), mode))


class Counts(unittest.TestCase):
    """What the summary says about trials that gave no figure."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def test_a_mean_names_the_trials_it_comes_from(self):
        cell(self.root, "x-t1", append=APPEND_PER_S)
        (cell(self.root, "x-t2", append=APPEND_PER_S) / "felixperf-broker-0.series.tsv").unlink()
        script(self.root)
        text = (self.root / "summary.md").read_text()
        self.assertIn("| 55.0 (-%; 1 of 2 trials) | append |", text)

    def test_a_cell_that_recorded_a_series_needs_it(self):
        d = cell(self.root, "x-t1", append=APPEND_PER_S)
        with (d / "meta.env").open("a") as f:
            f.write("series=1\n")
        self.assertEqual(script("--problems", d), "")
        (d / "felixperf-broker-0.series.tsv").write_text("")
        self.assertEqual(script("--problems", d), "felixperf-broker-0: no series\n")

    def test_rejected_cells_are_counted(self):
        cell(self.root, "x-t1", append=APPEND_PER_S)
        d = cell(self.root, "x-t2", append=APPEND_PER_S)
        (d / "done").unlink()
        (d / "invalid.txt").write_text("4 failed sends\n")
        (cell(self.root, "x-t3", append=APPEND_PER_S) / "done").unlink()
        old = self.root / "cells-invalid/x-t1.170"
        old.mkdir(parents=True)
        (old / "invalid.txt").write_text("a remote step failed\ng: no result\n")
        script(self.root)
        text = (self.root / "summary.md").read_text()
        self.assertIn("2 rejected: 1 in the table above without a figure, 1 earlier try of a cell that ran again. 1 did not finish.", text)
        self.assertIn("- x-t2: 4 failed sends\n- x-t1.170: a remote step failed; g: no result\n", text)


class FetchInChunks(unittest.TestCase):
    """lib.sh's fallback for a file that blob storage would not take."""

    def fetch(self, size, **env):
        with tempfile.TemporaryDirectory() as t:
            r = subprocess.run(["bash", "-c", f"""
                set -uo pipefail; source {HERE}/lib.sh
                agent_on() {{
                  echo call >> {t}/calls
                  case "$2" in *__SIZE_BEGIN__*) echo "__SIZE_BEGIN__{size}__SIZE_END__" ;; *) sleep "${{CALL_SECS:-0}}"; echo "__CHUNK_BEGIN__xyz__CHUNK_END__" ;; esac
                }}
                [ -z "${{LEFT:-}}" ] || DEADLINE=$(( $(date +%s) + LEFT ))
                fetch_file_chunked vm /var/x {t}/out"""],
                env={**os.environ, "CLOUD": "azure", "SESSION": "t", "AZURE_SUBSCRIPTION_ID": "0", **env}, capture_output=True, text=True, timeout=60)
            return r.returncode, r.stderr, len((Path(t) / "calls").read_text().split())

    def test_a_small_file_comes_home(self):
        self.assertEqual(self.fetch(7000, LEFT="7200"), (0, "", 4))

    def test_a_large_file_stays_there(self):
        rc, err, calls = self.fetch(4_000_000)
        self.assertEqual((rc, calls), (1, 1))
        self.assertIn("too many to fetch in chunks", err)

    def test_it_stops_on_time_and_before_the_money_runs_out(self):
        rc, err, calls = self.fetch(90_000, FETCH_CHUNK_MAX_SECS="2", CALL_SECS="1")
        self.assertEqual(rc, 1)
        self.assertLess(calls, 6)
        self.assertIn("out of time", err)
        self.assertEqual(self.fetch(90_000, LEFT="200")[0::2], (1, 1))


if __name__ == "__main__":
    unittest.main()
