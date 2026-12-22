"""summarize.py on a broker build that never counts an append on a Raft stream.

    python3 -m unittest scripts/perf/cloud/test_summarize.py
"""

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import summarize  # noqa: E402
import v060_tables  # noqa: E402

PAYLOAD = 1000
PUBLISH_PER_S = 50_000_000
INGRESS_PER_S = 60_000_000
APPEND_PER_S = 55_000_000


def cell(root, name, *, append, stream="perf-durable"):
    """A 100 s cell on one broker, one generator. `append` is the broker's
    append bytes a second, 0 for a build that does not count them."""
    d = Path(root) / "cells" / name
    d.mkdir(parents=True)
    (d / "meta.env").write_text(
        f"cell={name}\nref=r\ngenerators=g\nargs=--scenario ingest --stream {stream} --payload-bytes {PAYLOAD}\n")
    (d / "done").write_text("")
    (d / "g.run.txt").write_text('gen.start=10\ngen.end=90\nLOADGEN_JSON {"throughput_mb_s": 50}\n')
    for when, t in (("before", 0), ("after", 100)):
        (d / f"felixperf-broker-0.{when}.txt").write_text(
            f"t={t}\nm.append_bytes={t * append}\nm.append_records={t * append // PAYLOAD}\n"
            f"m.publish_bytes={t * PUBLISH_PER_S}\n")
    rows = [f"{t}\t0\t{t * append}\t{t * PUBLISH_PER_S}\t0\t0\t{t * INGRESS_PER_S}" for t in range(101)]
    (d / "felixperf-broker-0.series.tsv").write_text(
        "# hz=100\nt\tproc_ticks\tappend_bytes\tpublish_bytes\tudp_in\tudp_rcvbuf_errors\tport.5000.bytes\n"
        + "\n".join(rows) + "\n")
    return d


def script(*args):
    return subprocess.run([sys.executable, str(HERE / "summarize.py"), *map(str, args)],
                          check=True, capture_output=True, text=True).stdout


class NoAppendCounter(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def test_a_durable_cell_falls_back_to_accepted_bytes(self):
        d = cell(self.root, "c-t1", append=0)
        r = summarize.cell_row(d)
        self.assertEqual(r["append_counter"], "missing")
        for k in summarize.APPEND_COLS:
            self.assertIsNone(r[k], k)
        self.assertAlmostEqual(r["ss_ingress_mb_s"], 60)
        self.assertAlmostEqual(r["ss_payload_mb_s"], 50)
        self.assertAlmostEqual(r["ss_records_s"], 50_000)
        self.assertIn("not bytes on disk", script("--cell", d))
        kv = script("--kv", d).splitlines()
        self.assertIn("ss_append_mb_s=", kv)
        self.assertIn("append_counter=missing", kv)

    def test_the_summary_says_which_number_it_is(self):
        cell(self.root, "old-t1", append=0)
        cell(self.root, "new-t1", append=APPEND_PER_S)
        script(self.root)
        text = (self.root / "summary.md").read_text()
        rows = {line.split("|")[1].strip(): [c.strip() for c in line.split("|")]
                for line in text.splitlines() if line.startswith(("| old ", "| new "))}
        self.assertEqual(rows["old"][5:8], ["60.0 (-%)", "ingress (no append counter)", "-"])
        self.assertEqual(rows["new"][5:8], ["55.0 (-%)", "append", "55.0"])
        self.assertIn("Do not compare them with `append` rows", text)

    def test_the_gate_table_compares_like_with_like(self):
        cell(self.root, "s0-p9-x-t1", append=0)
        cell(self.root, "s0-new-x-t1", append=APPEND_PER_S)
        table = v060_tables.gate(v060_tables.load(self.root))
        self.assertIn("| x (accepted payload: no append counter) | 50 | 50 | +0.0% |", table)

    def test_the_failover_timeline_follows_accepted_bytes(self):
        cell(self.root, "c-fail-t1", append=0)
        script_text = (HERE / "campaign-rf3.sh").read_text()
        fail_py = script_text.split("<<'PY' || true\nimport glob, json", 1)[1].split("\nPY\n", 1)[0]
        out = subprocess.run(
            [sys.executable, "-c", "import glob, json" + fail_py, str(self.root / "cells/c-fail-t1"), "50", "70"],
            check=True, capture_output=True, text=True).stdout
        self.assertIn("no append counter", out)
        self.assertIn("baseline_accepted_mb_s=50", out)
        self.assertNotIn("two of three copies", out)

    def test_counted_and_in_memory_cells_are_left_alone(self):
        counted = summarize.cell_row(cell(self.root, "a-t1", append=APPEND_PER_S))
        self.assertEqual((counted["append_counter"], round(counted["ss_append_mb_s"])), ("", 55))
        memory = summarize.cell_row(cell(self.root, "b-t1", append=0, stream="perf"))
        self.assertEqual((memory["append_counter"], memory["ss_append_mb_s"]), ("", 0))


if __name__ == "__main__":
    unittest.main()
