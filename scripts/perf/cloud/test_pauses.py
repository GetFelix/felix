"""Mid-run pauses: the two samplers on the VM, and what summarize.py makes of their records.

    python3 -m unittest scripts/perf/cloud/test_pauses.py
"""

import base64
import gzip
import http.server
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import summarize  # noqa: E402
from test_summarize import APPEND_PER_S, INGRESS_PER_S, cell, script  # noqa: E402

DISK = "disk_count disk_writes disk_write_sectors disk_write_ms disk_flushes disk_in_flight disk_io_ms".split()
BROKER = "hold_sum hold_count sync_sum sync_count unsynced_bytes".split()


def paused_cell(root, name, slow, *, extra=True, hold=True):
    """100 s at 50 MB/s, but 5 MB/s in the seconds named. A slow second has one write of 900 ms in
    flight, no flush, and ends one 2 s hold; the others have 1000 writes of 1 ms and 200 flushes."""
    d = cell(root, name, append=APPEND_PER_S)
    c = dict.fromkeys(["append", *DISK, *BROKER], 0)
    c["disk_count"] = 2
    rows = []
    for t in range(102):
        row = [t, 0, c["append"], c["append"], 0, 0, t * INGRESS_PER_S]
        if extra:
            row += [c[k] for k in DISK] + [c[k] if hold or not k.startswith("hold") else "NA" for k in BROKER]
        rows.append("\t".join(map(str, row)))
        stall = t in slow
        c["append"] += 5_000_000 if stall else 50_000_000
        c["disk_writes"] += 1 if stall else 1000
        c["disk_write_sectors"] += 1000 if stall else 100_000
        c["disk_write_ms"] += 900 if stall else 1000
        c["disk_flushes"] += 0 if stall else 200
        c["disk_in_flight"] = 7 if stall else 0
        c["disk_io_ms"] += 2000 if stall else 500
        c["hold_sum"] += 2 if stall else 0
        c["hold_count"] += 1 if stall else 0
        c["sync_sum"] += 0 if stall else 0.4
        c["sync_count"] += 0 if stall else 200
        c["unsynced_bytes"] = 3_000_000
    head = ["t", "proc_ticks", "append_bytes", "publish_bytes", "udp_in", "udp_rcvbuf_errors", "port.5000.bytes"] + (DISK + BROKER if extra else [])
    (d / "felixperf-broker-0.series.tsv").write_text("# hz=100\n" + "\t".join(head) + "\n" + "\n".join(rows) + "\n")
    return d


class Pauses(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def table(self):
        text = (self.root / "summary.md").read_text()
        lines = [[c.strip() for c in line.split("|")[1:-1]] for line in text.split("## Mid-run pauses")[1].splitlines() if line.startswith("|")]
        return [dict(zip(lines[0], line)) for line in lines[2:]]

    def test_the_seconds_under_half_speed_are_counted(self):
        # Publishing runs from second 10 to 90, so 12 and 88 are in the parts left out.
        for name, slow, want in (("steady", (), 0), ("paused", (30, 31, 32, 60), 4), ("ramp", (10, 11, 12, 88, 89), 0),
                                 ("mostly slow", range(30, 75), 45)):
            self.assertEqual(summarize.cell_row(paused_cell(self.root, f"{name}-t1", slow))["paused_s"], want, name)

    def test_one_brokers_pause_counts_though_the_sum_hides_it(self):
        d = paused_cell(self.root, "p-t1", ())
        slow = paused_cell(self.root, "q-t1", (30, 31))
        for i in (1, 2):
            for f in ("before.txt", "after.txt", "series.tsv"):
                (d / f"felixperf-broker-{i}.{f}").write_text((d / f"felixperf-broker-0.{f}").read_text())
        (d / "felixperf-broker-2.series.tsv").write_text((slow / "felixperf-broker-0.series.tsv").read_text())
        self.assertEqual(summarize.cell_row(d)["paused_s"], 2)
        script(self.root)
        self.assertIn("felixperf-broker-2 under half its own full speed: second 20, 21.", (self.root / "summary.md").read_text())

    def test_the_summary_counts_and_reports_them(self):
        d = paused_cell(self.root, "p-t1", (30, 31, 60))
        paused_cell(self.root, "p-t2", ())
        self.assertIn("!! paused 3 s", script("--cell", d))
        script(self.root)
        text = (self.root / "summary.md").read_text()
        head, row = ([c.strip() for c in line.split("|")] for line in text.splitlines() if line.startswith(("| cell ", "| p ")))
        self.assertEqual(row[head.index("paused s")], "3 / 0")
        self.assertIn("### p-t1: 3 of", text)
        self.assertNotIn("### p-t2", text)
        rows = self.table()
        # Three seconds either side of each pause, counted from the start of publishing, and a gap between.
        self.assertEqual([r["second"] for r in rows], [str(s) for s in range(17, 25)] + ["..."] + [str(s) for s in range(47, 54)])
        slow, fast = rows[3], rows[0]
        self.assertEqual(slow, {"second": "20", "MB/s": "**5.0**", "writes/s": "1", "disk MB/s": "1", "ms per write": "900.00",
                                "flushes/s": "0", "in flight": "7", "disk busy %": "100", "holds": "1", "ms per hold": "2000.0",
                                "syncs": "0", "ms per sync": "-", "unsynced MB": "3.0"})
        self.assertEqual((fast["MB/s"], fast["writes/s"], fast["disk MB/s"], fast["ms per write"], fast["flushes/s"], fast["disk busy %"],
                          fast["holds"], fast["ms per hold"], fast["ms per sync"]),
                         ("50.0", "1000", "51", "1.00", "200", "25", "0", "-", "2.00"))

    def test_what_a_build_or_an_old_run_lacks_is_a_dash(self):
        paused_cell(self.root, "p-t1", (30,), hold=False)
        script(self.root)
        row = self.table()[3]
        self.assertEqual((row["MB/s"], row["writes/s"], row["holds"], row["ms per hold"]), ("**5.0**", "1", "-", "-"))
        self.assertFalse(summarize.cell_row(self.root / "cells/p-t1")["ss_na_pct"])   # an absent metric is not a failed scrape
        paused_cell(self.root, "q-t1", (30,), extra=False)
        (self.root / "cells/p-t1").rename(self.root / "gone")
        script(self.root)
        self.assertEqual(set(list(self.table()[3].values())[2:]), {"-"})


# ---- the once-a-second sampler

AGENT_TOOLS = {
    "date": 'n=$(cat "$ROOT/n" 2>/dev/null || echo 0); echo $((n + 1)) > "$ROOT/n"; echo "$((100 + n)).25"',
    "curl": '[ "$(cat "$ROOT/n")" != 2 ] || exit 22; cat "$ROOT/metrics"; [ "$(cat "$ROOT/n")" -lt 3 ] || touch "$ROOT/samples/x.stop"',
    "sleep": ":", "pidof": "echo 7", "nproc": "echo 8", "getconf": "echo 100", "hostname": "echo h",
    "findmnt": 'echo "$ROOT/dev/md0"', "base64": "cat",
    "iptables": 'echo "1 2000 udp dpt:5000"; echo "1 30 udp dpt:5001"',
}
METRICS = """# TYPE felix_storage_append_bytes_total counter
felix_storage_append_bytes_total{shard="0"} 1000
felix_storage_append_bytes_total{shard="1"} 500
felix_publish_bytes_total 700
felix_storage_sync_duration_seconds{quantile="0.5"} 9
felix_storage_sync_duration_seconds_sum 1.25
felix_storage_sync_duration_seconds_count 40
felix_storage_unsynced_bytes 4096
"""
HOLD = """felix_storage_raft_log_admit_wait_seconds_sum{shard="0"} 0.5
felix_storage_raft_log_admit_wait_seconds_sum{shard="1"} 0.25
felix_storage_raft_log_admit_wait_seconds_count{shard="0"} 3
"""
ROW = "259 {} {} {r} 0 {rs} {rms} {w} 1 {s} {ms} {q} {io} 1 0 0 0 0 {f} {fms}\n"
IDLE = dict(r=0, rs=0, rms=0, w=9, s=9, ms=9, q=9, io=9, f=9, fms=9)


def pretend_disks(t, disks):
    """/data on md0 over `disks`, one of which is a partition of nvme0n1."""
    for d in ("dev", "proc/7", "proc/net", "sys/class/block/md0/slaves", "sys/devices/nvme0n1/nvme0n1p1"):
        (t / d).mkdir(parents=True)
    (t / "sys/devices/nvme0n1/nvme0n1p1/partition").touch()
    (t / "sys/class/block/nvme0n1p1").symlink_to(t / "sys/devices/nvme0n1/nvme0n1p1")
    (t / "dev/md0").touch()
    for d in disks:
        (t / "sys/class/block/md0/slaves" / d).touch()
    (t / "proc/diskstats").write_text(
        ROW.format(0, "sda", **IDLE) + ROW.format(1, "nvme0n1p1", **IDLE)
        + ROW.format(2, "nvme0n1", r=1, rs=2, rms=3, w=10, s=800, ms=30, q=1, io=40, f=5, fms=6)
        + ROW.format(3, "nvme1n1", r=1, rs=2, rms=3, w=20, s=1600, ms=50, q=2, io=60, f=6, fms=7) + ROW.format(4, "md0", **{**IDLE, "f": 0}))


class Sampler(unittest.TestCase):
    """The sampler of remote/felix-agent.sh against a pretend /proc and /sys."""

    def series(self, metrics, disks=("nvme0n1p1", "nvme1n1")):
        with tempfile.TemporaryDirectory() as t:
            t = Path(t).resolve()
            text = (HERE / "remote/felix-agent.sh").read_text().replace("/var/tmp/felix-samples", f"{t}/samples")
            for d in ("proc", "sys"):
                text = text.replace(f"/{d}/", f"{t}/{d}/")
            (t / "agent").write_text(text.replace("/etc/felix/broker.env", f"{t}/broker.env"))
            pretend_disks(t, disks)
            for d in ("bin", "samples"):
                (t / d).mkdir()
            (t / "metrics").write_text(metrics)
            (t / "proc/stat").write_text("cpu  1 2 3 4 5 6 7 8\n")
            (t / "proc/7/stat").write_text(" ".join(["0"] * 13 + ["11", "4"]) + "\n")
            (t / "proc/net/snmp").write_text("Udp: InDatagrams RcvbufErrors\nUdp: 55 2\n")
            for tool, body in AGENT_TOOLS.items():
                (t / "bin" / tool).write_text(f"#!/bin/sh\n{body}\n")
                (t / "bin" / tool).chmod(0o755)
            env = {**os.environ, "PATH": f"{t}/bin:{os.environ['PATH']}", "ROOT": str(t)}
            sh = "dash" if Path("/bin/dash").exists() else "sh"
            for args in (["_sample", "x", "http://m"], ["sampler-stop", "x"]):
                subprocess.run([sh, str(t / "agent"), *args], env=env, check=True, capture_output=True, text=True, timeout=60)
            lines = (t / "samples/x.series.tsv").read_text().splitlines()
            head = lines[1].split("\t")
            self.assertEqual({len(line.split("\t")) for line in lines[1:]}, {len(head)}, lines)
            return [dict(zip(head, line.split("\t"))) for line in lines[2:]], summarize.read_series(t / "samples/x.series.tsv")

    def test_a_line_holds_the_disks_and_the_flush_counters(self):
        rows, _ = self.series(METRICS + HOLD)
        self.assertEqual(rows[0], {
            "t": "100.250", "proc_ticks": "15", "append_bytes": "1500", "publish_bytes": "700", "udp_in": "55", "udp_rcvbuf_errors": "2",
            "port.5000.bytes": "2000", "port.5001.bytes": "30", **{f"port.{p}.bytes": "0" for p in (5002, 5003, 5004, 5005, 5006, 5007, 7000)},
            # nvme0n1 and nvme1n1: not the md device, the partition or the system disk.
            "disk_count": "2", "disk_writes": "30", "disk_write_sectors": "2400", "disk_write_ms": "80", "disk_flushes": "11",
            "disk_in_flight": "3", "disk_io_ms": "100",
            "hold_sum": "0.750000", "hold_count": "3", "sync_sum": "1.250000", "sync_count": "40", "unsynced_bytes": "4096"})

    def test_a_failed_scrape_and_a_missing_metric_are_not_zero(self):
        rows, got = self.series(METRICS)
        self.assertEqual([(r["append_bytes"], r["hold_sum"], r["hold_count"], r["sync_count"], r["disk_writes"]) for r in rows],
                         [("1500", "NA", "NA", "40", "30"), ("NA", "NA", "NA", "NA", "30"), ("1500", "NA", "NA", "40", "30")])
        kept = next(x for x in got if isinstance(x, list))
        self.assertEqual([(r["append_bytes"], r["hold_sum"], r["sync_sum"]) for r in kept], [(1500, None, 1.25)] * 2)

    def test_an_unknown_disk_is_not_zero(self):
        rows, _ = self.series(METRICS, disks=("nvme1n1", "nvme9n1"))
        self.assertEqual({rows[0][c] for c in DISK}, {"NA"})


# ---- blocked threads

FILE = "/data/felix/streams/s-3/0001.log"


class StallWatch(unittest.TestCase):
    """remote/stall-watch.py against a pretend broker with one blocked thread of three."""

    def test_a_cell_brings_home_who_was_blocked_and_on_what(self):
        with tempfile.TemporaryDirectory() as t:
            t = Path(t).resolve()
            pretend_disks(t, ("nvme0n1", "nvme1n1"))
            put = lambda p, text: ((t / p).parent.mkdir(parents=True, exist_ok=True), (t / p).write_text(text))   # noqa: E731
            put("proc/mounts", f"/dev/root / ext4 rw 0 0\n{t}/dev/md0 /data ext4 rw,noatime 0 0\n")
            put("proc/fs/jbd2/md0-8/info", "9 transactions (8 requested), each up to 65536 blocks\naverage: \n  24us average transaction commit time\n")
            put("proc/pressure/io", "some avg10=0.00 total=11\nfull avg10=0.00 total=5\n")
            put("proc/meminfo", "MemTotal: 9 kB\nDirty:   1234 kB\nWriteback:  56 kB\n")
            put("proc/self/stack", "[<0>] x\n")
            put("proc/7/comm", "felix-broker\n")
            put("proc/9/comm", "jbd2/md0-8\n")
            put("proc/9/stat", "9 (jbd2/md0-8) D 2")
            put("proc/9/wchan", "wait_on_buffer")
            put("proc/9/stack", "[<0>] wait_on_buffer+0x1/0x2\n")
            for tid, name, state in ((7, "felix-broker", "S"), (8, "sync (3) x", "D"), (10, "worker", "R")):
                put(f"proc/7/task/{tid}/stat", f"{tid} ({name}) {state} 1 1")
            put("proc/7/task/8/wchan", "jbd2_log_wait_commit")
            put("proc/7/task/8/stack", "[<0>] jbd2_log_wait_commit+0xe1/0x140\n[<0>] ext4_sync_file+0x1/0x2\n")
            put("proc/7/task/8/syscall", "75 0x1f 0x0 0x0 0x0 0x0 0x0 0x7ffd 0x7f00\n")
            (t / "proc/7/fd").mkdir()
            (t / "proc/7/fd/31").symlink_to(FILE)
            put("data/felix/a.log", "x" * 10)
            metrics = METRICS + 'felix_storage_sync_duration_seconds{shard="1",quantile="0.5"} 12\nother{quantile="1"} 5\n'

            class Page(http.server.BaseHTTPRequestHandler):
                def do_GET(self):
                    self.send_response(200)
                    self.end_headers()
                    self.wfile.write(metrics.encode())

                def log_message(self, *_):
                    pass

            server = http.server.HTTPServer(("127.0.0.1", 0), Page)
            self.addCleanup(server.server_close)
            self.addCleanup(server.shutdown)
            threading.Thread(target=server.serve_forever, daemon=True).start()
            env = {**os.environ, "STALL_ROOT": str(t), "STALL_TICK": "0.05"}
            run = lambda *a: subprocess.run([sys.executable, str(HERE / "remote/stall-watch.py"), *a], env=env, check=True,   # noqa: E731
                                            capture_output=True, text=True, timeout=60).stdout
            run("start", "c-t1", f"http://127.0.0.1:{server.server_port}/metrics")
            time.sleep(2.5)
            self.assertRegex(run("stop", "c-t1"), r"^stall_b64_bytes=\d+$")
            (t / "r.gz").write_bytes(base64.b64decode((t / "var/tmp/felix-stall/c-t1.jsonl.gz.b64").read_bytes()))
            got = summarize.read_stalls(t / "r.gz")
        start = got["start"]
        self.assertEqual((start["disks"], start["jbd2"], start["can_read_stacks"], start["mount"][3]), (["nvme0n1", "nvme1n1"], "md0-8", True, "rw,noatime"))
        self.assertEqual(start["files"][".log"][0], 1)
        self.assertEqual((start["metrics"], got["stop"]["metrics"]), (metrics, metrics))
        text = got["texts"]
        self.assertEqual([[x[0], x[1], x[2], text[x[3]], x[4], text[x[5]]] for x in got["blocked"][0]["d"]],
                         [[8, "sync (3) x", "jbd2_log_wait_commit", "jbd2_log_wait_commit < ext4_sync_file", "fdatasync", FILE],
                          [9, "jbd2/md0-8", "wait_on_buffer", "wait_on_buffer", "", ""]])
        host = got["host"][0]
        self.assertEqual(sorted(host["disk"]), ["md0", "nvme0n1", "nvme1n1"])
        v = host["disk"]["nvme0n1"]
        self.assertEqual([v[i] for i in (summarize.READS, summarize.READ_MS, summarize.WRITES, summarize.WRITE_SECTORS, summarize.WRITE_MS, summarize.IN_FLIGHT,
                                         summarize.BUSY_MS, summarize.FLUSHES, summarize.FLUSH_MS)], [1, 3, 10, 800, 30, 1, 40, 5, 6])
        self.assertEqual((host["psi"], host["dirty"], host["threads"]), (["11", "5"], [1234, 56], {"S": 1, "D": 1, "R": 1}))
        self.assertEqual({k: v[0][1] for k, v in got["metrics"].items()},
                         {"felix_storage_append_bytes_total": 1500, "felix_publish_bytes_total": 700, "felix_storage_sync_duration_seconds{0.5}": 12,
                          "felix_storage_sync_duration_seconds_sum": 1.25, "felix_storage_sync_duration_seconds_count": 40, "felix_storage_unsynced_bytes": 4096})


def stall_record(d, slow, *, stacks=True, buckets=True):
    """100 s at the rates of paused_cell on two drives: in the slow seconds nvme1n1 takes 50 ms a
    flush, one thread waits on one file throughout and another on its own."""
    rows = [{"start": {"disks": ["nvme1n1", "nvme2n1"], "jbd2": "md0-8", "mount": ["/dev/md0"], "can_read_stacks": stacks}},
            {"text": 0, "is": "jbd2_log_wait_commit < ext4_sync_file"}, {"text": 1, "is": FILE}, {"text": 2, "is": ""},
            {"text": 3, "is": "submit_bio_wait < blkdev_issue_flush"}, {"text": 4, "is": "/data/felix/other.log"}]
    disk = {n: [0] * 17 for n in ("nvme1n1", "nvme2n1")}
    commits, full, m = 0, 0, {"felix_storage_sync_duration_seconds_sum": 0.0, "felix_storage_sync_duration_seconds_count": 0,
                              "felix_storage_sync_duration_seconds_bucket{0.01}": 0, "felix_storage_sync_duration_seconds_bucket{+Inf}": 0,
                              "felix_storage_raft_log_slow_calls_total": 0}
    if not buckets:
        m = {k: v for k, v in m.items() if "{" not in k}
    for t in range(101):
        rows.append({"t": t, "disk": {n: list(v) for n, v in disk.items()}, "psi": ["0", str(full)], "dirty": [2000, 1000], "threads": {"S": 9},
                     "jbd2": f"{commits} transactions (1 requested)\n  {9000 if t - 1 in slow else 200}us average transaction commit time\n"})
        rows.append({"t": t, "m": dict(m), "ms": 4})
        stall = t in slow
        for half in (0, 0.5):
            if stall:
                rows.append({"t": t + half, "d": [[8, "felix-sync-8", "w", 0, "fdatasync", 1], [9, "felix-sync-9", "w", 3, "fdatasync", 4]][: 2 if half else 1]})
            elif not half:
                rows.append({"t": t, "d": [[8, "felix-sync-8", "w", 3, "fdatasync", 1]]})
        for n, v in disk.items():
            late = stall and n == "nvme1n1"
            v[summarize.WRITES] += 100
            v[summarize.WRITE_SECTORS] += 20_000
            v[summarize.WRITE_MS] += 100
            v[summarize.FLUSHES] += 10
            v[summarize.FLUSH_MS] += 500 if late else 5
        commits += 1 if stall else 20
        full += 900_000 if stall else 0
        ended = 2 if stall else 100
        m["felix_storage_sync_duration_seconds_count"] += ended
        m["felix_storage_sync_duration_seconds_sum"] += 1.0 if stall else 0.1
        if buckets:
            m["felix_storage_sync_duration_seconds_bucket{0.01}"] += 1 if stall else 100
            m["felix_storage_sync_duration_seconds_bucket{+Inf}"] += ended
        m["felix_storage_raft_log_slow_calls_total"] += 3 if stall else 0
    rows.append({"stop": {"secs": 100.0, "cpu_secs": 2.0, "ticks": 200, "kernel_log": ["nvme1: I/O timeout"]}})
    with gzip.open(d / "felixperf-broker-0.stall.jsonl.gz", "wt") as f:
        f.writelines(json.dumps(r) + "\n" for r in rows)
    with (d / "meta.env").open("a") as f:
        f.write("start_at=10\n")
    (d / "felixperf-broker-0.fresh.txt").write_text("/data: 100.6 GiB (108000000000 bytes) trimmed\ntrim.end=-150.000\ntrim.secs=4.250\nfree_bytes=1800000000000\nused=1\n")


class StallReport(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def test_a_pause_is_explained(self):
        slow = (30, 31, 32, 60)
        stall_record(paused_cell(self.root, "p-t1", slow), slow)
        script(self.root)
        text = (self.root / "summary.md").read_text()
        for want in ("Preparation: 108.0 GB trimmed, in 4.2 s, 160 s before publishing began, 1800 GB free after it.",
                     "**Pause 1** on felixperf-broker-0: 00:00:30 UTC, second 20 of publishing, 3 s long, 3 of them under half rate.",
                     "**Pause 2** on felixperf-broker-0: 00:01:00 UTC, second 50 of publishing, 1 s long",
                     # 20,000 sectors of 512 bytes a second. Only nvme1n1 flushes slowly.
                     "| nvme1n1 | 10.2 (10.2) | 100 (100) | 1.00 (1.00) | 10 (10) | 50.00 (0.50) |",
                     "| nvme2n1 | 10.2 (10.2) | 100 (100) | 1.00 (1.00) | 10 (10) | 0.50 (0.50) |",
                     "- holds that ended: 0,",
                     "<=10 ms 97.2%, <=inf ms 2.8%", "- the same, unpaused: <=10 ms 100.0%",
                     "- journal: 1.0 commits a second (20.0), kernel's average commit time up to 9.0 ms (0.2)",
                     "- slow-path counters that moved: storage_raft_log_slow_calls_total +9",
                     "waiting for I/O 90% of the time (0%)",
                     "| 1.0 (0.0) | felix-sync-N | fdatasync | jbd2_log_wait_commit < ext4_sync_file |",
                     "| 0.5 (0.5) | felix-sync-N | fdatasync | submit_bio_wait < blkdev_issue_flush |",
                     f"Files with a blocked thread: 2; most often {FILE} (1.0), /data/felix/other.log (0.5).",
                     f"Longest unbroken waits: 3.0 s felix-sync-8 fdatasync {FILE}", "    nvme1: I/O timeout"):
            self.assertIn(want, text)

    def test_the_pre_write_is_shown_drive_by_drive(self):
        paused_cell(self.root, "p-t1", ())
        for d in ("prewrite", "system"):
            (self.root / d).mkdir()
        (self.root / "system/final-prep.txt").write_text("trim_at=95\n/data: 326 GiB (350000000000 bytes) trimmed\n")
        disk = {n: [0] * 17 for n in ("nvme1n1", "nvme2n1")}
        rows = [{"start": {"disks": list(disk)}}]
        for t in range(101):
            rows.append({"t": t, "disk": {n: list(v) for n, v in disk.items()}, "psi": [], "dirty": [0, 0], "threads": {}, "jbd2": ""})
            for n, v in disk.items():
                stall = t == 40 and n == "nvme2n1"   # half of the total is not under half of it
                stall |= t == 60
                v[summarize.WRITES] += 10 if stall else 1000
                v[summarize.WRITE_SECTORS] += 1000 if stall else 1_000_000
                v[summarize.WRITE_MS] += 900 if stall else 1000
        with gzip.open(self.root / "prewrite/felixperf-broker-0.stall.jsonl.gz", "wt") as f:
            f.writelines(json.dumps(r) + "\n" for r in rows)
        (self.root / "prewrite/felixperf-broker-0.run.txt").write_text("write.from=10.5\nwrite.to=90.5\nwrite.bytes=350000000000\n")
        script(self.root)
        text = (self.root / "summary.md").read_text().split("## Pre-write")[1]
        for want in ("The trim after it freed 350 GB.", "350 GB in 80 s, full speed 1024 MB/s, slowest second 1 MB/s; 1 s under half of that, with no Felix running",
                     "| 30 | 513 | 512 | 1.00 | 1 | 90.00 |", "| 50 | **1** | 1 | 90.00 | 1 | 90.00 |"):
            self.assertIn(want, text)

    def test_a_long_run_ramps_no_longer(self):
        times = [(0, 300)]
        series = {"b": (100, [{"t": t, "append_bytes": t * 1e6, "publish_bytes": 0, "udp_in": 0, "udp_rcvbuf_errors": 0, "proc_ticks": 0} for t in range(301)])}
        self.assertEqual((summarize.steady_state(series, times)["starts"][0], summarize.steady_state(series, times)["ss_secs"]), (10, 280))

    def test_a_build_without_buckets_says_so(self):
        stall_record(paused_cell(self.root, "p-t1", (30,)), (30,), buckets=False)
        script(self.root)
        self.assertIn("how long those syncs took: not exported", (self.root / "summary.md").read_text())

    def test_the_first_cell_must_bring_the_record_home(self):
        d = paused_cell(self.root, "p-t1", ())
        self.assertIn("FAIL felixperf-broker-0: no stall record", script("--stall-check", d))
        stall_record(d, ())
        good = script("--stall-check", d)
        self.assertNotIn("FAIL", good)
        self.assertIn("PASS felixperf-broker-0 drives: nvme1n1 nvme2n1 under /dev/md0", good)
        stall_record(d, (), stacks=False)
        self.assertIn("FAIL felixperf-broker-0 kernel stacks: not readable", script("--stall-check", d))
        (d / "felixperf-broker-0.fresh.txt").unlink()
        self.assertIn("FAIL trim: not recorded", script("--stall-check", d))


if __name__ == "__main__":
    unittest.main()
