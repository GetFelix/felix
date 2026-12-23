#!/usr/bin/env python3
"""Why a broker's writes stop for a few seconds: what its blocked threads wait for, and what the
disks do meanwhile. Runs on the broker VM as root, for one cell.

    stall-watch.py start <tag> <metrics url> [data dir]
    stall-watch.py stop <tag>

Writes /var/tmp/felix-stall/<tag>.jsonl.gz.b64, one JSON object a line:
  {"start": ...}  the data volume, its journal and queue settings; df, segment files, all metrics
  {"t": ..., "d": [[tid, name, wchan, stack, call, file], ...]}   twice a second: threads in state
        D, of the broker and the data volume's journal. stack and file number an earlier
        {"text": n, "is": "..."}; call is the system call and file what it works on, where known
  {"t": ..., "disk": {...}, "psi": ..., "jbd2": ..., "dirty": ..., "threads": ...}   once a second
  {"t": ..., "m": {...}, "ms": n}   once a second: metrics that changed (sync durations with their
        buckets or quantiles), and how long the page took
  {"stop": ...}   as start, with the kernel's messages since then

A thread that is not blocked costs one read of its stat file.
"""
import base64
import gzip
import json
import os
import re
import subprocess
import sys
import threading
import time
import urllib.request

ROOT = os.environ.get("STALL_ROOT", "")   # tests: a pretend /proc and /sys
OUT = ROOT + "/var/tmp/felix-stall"
TICK = float(os.environ.get("STALL_TICK", "0.5"))
MAX_SECS = 1800   # nobody came back to stop it
SPREAD = "felix_storage_sync_duration_seconds"   # keeps its distribution, not only sum and count
# x86-64 system calls: those whose first argument is a file descriptor, and the others by name.
ON_FD = {"0": "read", "1": "write", "3": "close", "17": "pread64", "18": "pwrite64", "20": "writev", "74": "fsync", "75": "fdatasync",
         "77": "ftruncate", "277": "sync_file_range", "285": "fallocate", "296": "pwritev", "306": "syncfs", "328": "pwritev2"}
OTHER = {"82": "rename", "83": "mkdir", "87": "unlink", "257": "openat", "263": "unlinkat", "264": "renameat", "316": "renameat2",
         "426": "io_uring_enter"}


def read(path, default=""):
    try:
        with open(ROOT + path) as f:
            return f.read()
    except OSError:
        return default


def run(*cmd):
    try:
        return subprocess.run(cmd, capture_output=True, text=True, timeout=20).stdout
    except (OSError, subprocess.SubprocessError):
        return ""


def names(path):
    try:
        return sorted(os.listdir(ROOT + path))
    except OSError:
        return []


def stat_of(path):
    """(name, state) from a /proc stat file; the name may hold spaces and brackets."""
    text = read(path)
    end = text.rfind(")")
    return (text[text.find("(") + 1:end], text[end + 2:end + 3]) if end > 0 else ("", "")


def find(comm):
    return next((p for p in names("/proc") if p.isdigit() and read(f"/proc/{p}/comm").strip() == comm), None)


def members(dev):
    under = names(f"/sys/class/block/{dev}/slaves")
    return [d for u in under for d in members(u)] if under else [dev]


def page(url):
    with urllib.request.urlopen(url, timeout=5) as r:
        return r.read().decode()


def totals(text):
    """Each metric summed over its labels; an age is the oldest one."""
    out = {}
    for line in text.splitlines():
        spread = re.search(r'(?:quantile|le)="([^"]*)"', line)
        if line.startswith("#") or (spread and not line.startswith(SPREAD)):
            continue
        name, _, value = line.replace("{", " ").partition(" ")
        if spread:
            name += "{" + spread[1] + "}"
        try:
            v = float(value.rsplit(" ", 1)[-1])
        except ValueError:
            continue
        # A quantile, like an age, does not add up.
        out[name] = max(out.get(name, v), v) if "_age_" in name or (spread and "_bucket" not in name) else round(out.get(name, 0) + v, 6)
    return out


def files(top):
    """extension -> [files, bytes] under the data directory."""
    out = {}
    for d, _, fs in os.walk(ROOT + top):
        for f in fs:
            try:
                size = os.stat(os.path.join(d, f)).st_blocks * 512
            except OSError:
                continue
            n = out.setdefault(os.path.splitext(f)[1] or "-", [0, 0])
            n[0] += 1
            n[1] += size
    return out


class Watch:
    def __init__(self, tag, url, data):
        self.tag, self.url, self.data = tag, url, data
        self.lock, self.texts, self.done = threading.Lock(), {}, threading.Event()
        self.f = gzip.open(f"{OUT}/{tag}.jsonl.gz", "wt", compresslevel=6)
        mount = [line.split() for line in read("/proc/mounts").splitlines() if line.split()[1:2] == [data]]
        self.mount = mount[-1] if mount else []
        self.dev = os.path.basename(os.path.realpath(self.mount[0])) if self.mount else ""
        self.disks = members(self.dev) if self.dev else []
        self.journal = next((j for j in names("/proc/fs/jbd2") if j.startswith(self.dev + "-")), "") if self.dev else ""
        self.began = time.time()

    def put(self, **row):
        with self.lock:
            self.f.write(json.dumps(row, separators=(",", ":")) + "\n")

    def facts(self):
        s = os.statvfs(ROOT + self.data) if os.path.isdir(ROOT + self.data) else None
        try:
            metrics = page(self.url)
        except OSError as e:
            metrics = f"unavailable: {e}"
        return {"t": round(time.time(), 3), "df": s and [s.f_blocks * s.f_frsize, s.f_bavail * s.f_frsize],
                "files": files(self.data), "metrics": metrics}

    def stack(self, base):
        text = re.sub(r"\+0x\S+", "", re.sub(r"\[<[^>]*>\] ", "", read(base + "/stack"))).split("\n")
        return self.text(" < ".join(x.strip() for x in text if x.strip()))

    def text(self, text):
        if text not in self.texts:
            self.texts[text] = len(self.texts)
            self.put(text=self.texts[text], **{"is": text})
        return self.texts[text]

    def call(self, pid, base):
        """The system call a blocked thread is in, and its file. An io_uring worker has neither."""
        nr, *args = (read(base + "/syscall").split() or [""])
        file = ""
        if nr in ON_FD and args:
            try:
                file = os.readlink(f"{ROOT}/proc/{pid}/fd/{int(args[0], 16)}")
            except (OSError, ValueError):
                pass
        return ON_FD.get(nr) or OTHER.get(nr) or nr, self.text(file)

    def threads(self, pid, jbd2):
        """Every blocked thread, and how many threads are in each state."""
        blocked, states = [], {}
        for tid in names(f"/proc/{pid}/task") if pid else []:
            base = f"/proc/{pid}/task/{tid}"
            name, state = stat_of(base + "/stat")
            states[state] = states.get(state, 0) + 1
            if state == "D":
                blocked.append([int(tid), name, read(base + "/wchan"), self.stack(base), *self.call(pid, base)])
        if jbd2:
            name, state = stat_of(f"/proc/{jbd2}/stat")
            if state == "D":
                blocked.append([int(jbd2), name, read(f"/proc/{jbd2}/wchan"), self.stack(f"/proc/{jbd2}"), "", self.text("")])
        return blocked, states

    def host(self):
        disk = {}
        for line in read("/proc/diskstats").splitlines():
            f = line.split()
            if len(f) > 2 and f[2] in [self.dev, *self.disks]:
                disk[f[2]] = [int(x) for x in f[3:]]
        dirty = dict(re.findall(r"^(Dirty|Writeback):\s+(\d+)", read("/proc/meminfo"), re.M))
        return {"disk": disk, "psi": re.findall(r"total=(\d+)", read("/proc/pressure/io")),
                "jbd2": read(f"/proc/fs/jbd2/{self.journal}/info"), "dirty": [int(dirty.get(k, 0)) for k in ("Dirty", "Writeback")]}

    def scrape(self):
        """On a thread of its own, so a slow page does not hold up the rest."""
        last = {}
        while not self.done.wait(1):
            t = time.time()
            try:
                now = totals(page(self.url))
            except OSError as e:
                self.put(t=round(t, 3), m_failed=str(e))
                continue
            self.put(t=round(t, 3), ms=round((time.time() - t) * 1e3), m={k: v for k, v in now.items() if last.get(k) != v})
            last = now

    def run(self):
        queue = {d: {k: read(f"/sys/block/{d}/queue/{k}").strip() for k in
                     ("scheduler", "nr_requests", "wbt_lat_usec", "write_cache", "fua", "discard_max_bytes", "discard_granularity")}
                 for d in [self.dev, *self.disks]}
        journal = [x for x in run("dumpe2fs", "-h", self.mount[0]).splitlines() if re.match("Journal|Filesystem features|Block count", x)] \
            if self.mount else []
        # A blocked thread's stack is the point of all this, so say at once whether it can be read.
        self.put(start={**self.facts(), "kernel": read("/proc/version").strip(), "mount": self.mount, "journal": journal,
                        "queue": queue, "disks": self.disks, "jbd2": self.journal, "can_read_stacks": bool(read("/proc/self/stack").strip())})
        scraper = threading.Thread(target=self.scrape, daemon=True)
        scraper.start()
        pid, jbd2, second, n = None, find(f"jbd2/{self.journal}") if self.journal else None, 0, 0
        stop = f"{OUT}/{self.tag}.stop"
        record = f"{OUT}/{self.tag}.jsonl.gz"   # gone when a later cell has started
        while os.path.exists(record) and not os.path.exists(stop) and time.time() - self.began < MAX_SECS:
            t = time.time()
            if not pid or not os.path.exists(f"{ROOT}/proc/{pid}/task"):
                pid = find("felix-broker")
            blocked, states = self.threads(pid, jbd2)
            if blocked:
                self.put(t=round(t, 3), d=blocked)
            if int(t) != second or TICK < 0.1:
                second = int(t)
                self.put(t=round(t, 3), threads=states, **self.host())
            n += 1
            time.sleep(max(0.0, TICK - (time.time() - t)))
        self.done.set()
        scraper.join(6)
        if not os.path.exists(record):
            return
        cpu = os.times()
        self.put(stop={**self.facts(), "ticks": n, "cpu_secs": round(cpu.user + cpu.system, 2), "secs": round(time.time() - self.began, 1),
                       "kernel_log": run("dmesg", "--since", f"@{int(self.began)}").splitlines()[-200:]})
        self.f.close()
        with open(record, "rb") as src, open(f"{OUT}/{self.tag}.part", "wb") as dst:
            dst.write(base64.b64encode(src.read()))
        os.rename(f"{OUT}/{self.tag}.part", f"{OUT}/{self.tag}.jsonl.gz.b64")


def main():
    cmd, tag = sys.argv[1:3]
    os.makedirs(OUT, exist_ok=True)
    if cmd == "start":
        for f in os.listdir(OUT):   # an earlier cell's record has gone home
            os.unlink(f"{OUT}/{f}")
        log = open(f"{OUT}/{tag}.log", "w")
        subprocess.Popen([sys.executable, os.path.abspath(__file__), "run", *sys.argv[2:]], stdin=subprocess.DEVNULL,
                         stdout=log, stderr=log, start_new_session=True)
        print(f"stall={tag}")
    elif cmd == "run":
        Watch(tag, sys.argv[3], sys.argv[4] if len(sys.argv) > 4 else "/data").run()
    elif cmd == "stop":
        open(f"{OUT}/{tag}.stop", "w").close()
        done = f"{OUT}/{tag}.jsonl.gz.b64"
        for _ in range(300):
            if os.path.exists(done):
                print(f"stall_b64_bytes={os.path.getsize(done)}")
                return
            time.sleep(0.1)
        print(f"!! the stall record was not finished: {read(f'/var/tmp/felix-stall/{tag}.log')[-1500:]}")
        sys.exit(1)


if __name__ == "__main__":
    main()
