"""Local three-process recovery exercise and matched workload comparison."""
import contextlib
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import random
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.request

clock = time.monotonic
members = (1, 2, 3)
base = int(os.getenv("QW_PORT", random.randrange(18000, 37000)))
os.environ["QW_PORT"] = str(base)
client = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def rpc(i, path="status", cmd=None):
    req = urllib.request.Request(f"http://127.0.0.1:{base+i}/{path}",
                                 None if cmd is None else json.dumps(cmd).encode(),
                                 {"Content-Type": "application/json"})
    with client.open(req, timeout=1) as resp:
        return json.load(resp)


def wait(fn, timeout=6):
    end = clock() + timeout
    while clock() < end:
        try:
            result = fn()
            if result:
                return result
        except OSError:
            pass
        time.sleep(.04)
    raise RuntimeError(f"timeout waiting for {fn}")


class Lab:
    def __init__(self, folder):
        self.folder = Path(folder)
        self.procs = {}
        self.seq = 0

    def start(self, i):
        path = self.folder / str(i)
        mode = "start" if path.exists() else "init"
        self.procs[i] = subprocess.Popen(["./qw", mode, str(i), path])

    def stop(self, i):
        p = self.procs.pop(i)
        p.kill()
        p.wait(timeout=3)

    def elected(self):
        for i, p in self.procs.items():
            if p.poll() is not None:
                raise RuntimeError(f"member {i} exited")
            if rpc(i)["RecentMajority"]:
                return i

    def command(self, op, code="ok", **kw):
        self.seq += 1
        result = rpc(self.leader, "command", dict(Request=str(self.seq), Op=op, **kw))
        assert result["Code"] == code, result
        return result

    def consistent(self):
        states = [rpc(i) for i in members]
        if len({s["Digest"] for s in states}) == 1:
            return states[0]["Digest"]


@contextlib.contextmanager
def cluster():
    with tempfile.TemporaryDirectory() as tmp:
        lab = Lab(tmp)
        try:
            for i in members:
                lab.start(i)
            lab.leader = wait(lab.elected)
            yield lab
        finally:
            for i in list(lab.procs):
                lab.stop(i)


def cli(*args, expected=0):
    p = subprocess.run(["./qw", *args], capture_output=True, text=True, timeout=4)
    assert p.returncode == expected, (p.returncode, p.stdout, p.stderr)
    return p.stdout


def drill():
    with cluster() as lab:
        print(cli("status").strip())
        send = lab.command
        for job, keys in [("move", "AB"), ("rebuild", "B"), ("other", "C"),
                          ("transfer", "BD"), ("later", "D")]:
            send("submit", ID=job, Keys=list(keys))
        old = send("claim", Lease=300)
        assert old["ID"] == "move"
        lost = dict(Request="lost", Op="claim", Lease=15000)
        before = rpc(lab.leader, "command", lost)
        assert before["ID"] == "other"
        first = lab.leader
        start = clock()
        lab.stop(first)
        lab.leader = wait(lab.elected)
        assert before == json.loads(cli("send", json.dumps(lost)))
        send("complete", ID="other", Token=before["Token"])
        print("leader", first, "->", lab.leader, "progress_ms", round((clock()-start)*1000, 2))
        cli("status", expected=3)
        new = send("claim", Lease=10000)
        assert new["Token"] > old["Token"] and new["ID"] == "move"
        send("complete", "stale", ID="move", Token=old["Token"])
        send("fail", ID="move", Token=new["Token"])
        chain = json.loads(cli("explain", "later"))
        impact = json.loads(cli("explain", "move"))
        print("stale rejected, blockers", chain["Blockers"], "would release", impact["WouldRelease"])
        assert chain["Blockers"] == ["transfer", "rebuild", "move"]
        assert impact["WouldRelease"] == ["rebuild"]
        send("resolve", ID="move", Note="operator checked destination")
        for job in ["rebuild", "transfer", "later"]:
            r = send("claim", Lease=5000)
            assert r["ID"] == job
            send("complete", ID=job, Token=r["Token"])
        for _ in range(18):
            send("claim", "empty", Lease=500)
        lab.start(first)
        wait(lambda: rpc(first)["Base"] >= 32)
        original = wait(lab.consistent)
        for i in members:
            lab.stop(i)
        for i in members:
            lab.start(i)
        lab.leader = wait(lab.elected)
        assert wait(lab.consistent) == original
        assert rpc(lab.leader, "explain?id=move")["Job"]["Resolution"]
        for i in members:
            if i != lab.leader:
                lab.stop(i)
        send("submit", "unavailable", ID="uncertain", Keys=["Q"])
        cli("status", expected=3)
        print("snapshot installed, restart digest", original, "minority refused")


def contention():
    with cluster() as lab, ThreadPoolExecutor(6) as pool:
        for i in range(6):
            lab.command("submit", ID=str(i), Keys=[str(i)])
        def claim(i):
            return rpc(lab.leader, "command", dict(Request=f"worker{i}", Op="claim", Lease=30000))
        results = list(pool.map(claim, range(6)))
        ordered = sorted(results, key=lambda r: r["Token"])
        assert [r["ID"] for r in ordered] == list(map(str, range(6)))
        assert [r["Token"] for r in ordered] == list(range(1, 7))
        assert results == list(pool.map(claim, range(6)))
        print("six concurrent claims, six unique grants, six identical retries")


def bench():
    for mode in ["fifo", "uniform", "skew"]:
        with cluster() as lab:
            start = clock()
            for i in range(48):
                key = "global" if mode == "fifo" else str(i % 8)
                if mode == "skew" and i % 4:
                    key = "0"
                lab.command("submit", ID=str(i), Keys=[key])
            blocked = rpc(lab.leader)["Waiting"]
            times = []
            for _ in range(48):
                begin = clock()
                r = lab.command("claim", Lease=5000)
                times.append((clock()-begin)*1000)
                lab.command("complete", ID=r["ID"], Token=r["Token"])
            elapsed = clock()-start
            print(mode, "blocked", blocked, "jobs/s", round(48/elapsed, 2),
                  "dispatch_ms p50/p95/p99", *[round(x, 3) for x in
                  [statistics.median(times), sorted(times)[45], max(times)]],
                  "commands 144 timeouts 0", flush=True)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    if sys.argv[1:] == ["bench"]:
        bench()
    else:
        drill()
        contention()
