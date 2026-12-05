#!/usr/bin/env python3
"""Chaos test: 3 local kvserver processes, leader kill, rejoin, full-cluster crash, snapshot catch-up."""
import argparse
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

LINE = re.compile(r"^(\S+) node=(\d+) role=(\w+) term=(\d+) leader=(\S+)")
procs: dict[int, subprocess.Popen[bytes]] = {}
failed = False


def check(name: str, ok: bool, extra: str = "") -> bool:
    global failed
    failed = failed or not ok
    print(f"{'PASS' if ok else 'FAIL'}: {name} {extra}".rstrip(), flush=True)
    return ok


def free_ports(n: int) -> list[int]:
    socks = [socket.socket() for _ in range(n)]
    for s in socks:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in socks]
    for s in socks:
        s.close()
    return ports


class Cluster:
    def __init__(self, build: Path, root: Path, snapshot_threshold: int = 0) -> None:
        self.build, self.root, self.snap_at = build, root, snapshot_threshold
        self.ports = dict(zip((1, 2, 3), free_ports(3)))

    def ep(self, *ids: int) -> str:
        return ",".join(f"127.0.0.1:{self.ports[i]}" for i in (ids or self.ports))

    def start(self, i: int) -> None:
        peers = ",".join(f"{j}=127.0.0.1:{p}" for j, p in self.ports.items() if j != i)
        log = open(self.root / f"node{i}.log", "ab")
        extra = ["--snapshot-threshold", str(self.snap_at)] if self.snap_at else []
        procs[i] = subprocess.Popen(
            [str(self.build / "kvserver"), "--id", str(i), "--listen", f"127.0.0.1:{self.ports[i]}",
             "--data-dir", str(self.root / f"data{i}"), "--peers", peers, *extra],
            stdout=log, stderr=log)

    def kill(self, i: int) -> None:
        procs[i].send_signal(signal.SIGKILL)
        procs[i].wait()

    def ctl(self, eps: str, *args: str) -> tuple[int, str]:
        try:
            r = subprocess.run([str(self.build / "kvctl"), "--endpoints", eps, "--timeout-ms", "2000", *args],
                               capture_output=True, text=True, timeout=15)
        except subprocess.TimeoutExpired:
            return 3, ""
        return r.returncode, r.stdout.strip()

    def status(self, eps: str) -> list[tuple[int, str, str]]:
        """Return (node, role, leader) per answering endpoint."""
        rc, out = self.ctl(eps, "status")
        rows = [m.groups() for m in map(LINE.match, out.splitlines()) if m]
        if rc == 0 and out and not rows:
            raise RuntimeError(f"unexpected kvctl status format: {out!r}")
        return [(int(r[1]), r[2], r[4]) for r in rows]

    def leader(self, eps: str, exclude: int = 0) -> int:
        for node, role, _ in self.status(eps):
            if role == "leader" and node != exclude:
                return node
        return 0

    def wait(self, deadline: float, fn):  # type: ignore[no-untyped-def]
        end = time.monotonic() + deadline
        while time.monotonic() < end:
            res = fn()
            if res:
                return res
            time.sleep(0.3)
        return fn()

    def readable(self, eps: str, expect: dict[str, str]) -> bool:
        return all(self.ctl(eps, "get", k) == (0, v) for k, v in expect.items())


def run(c: Cluster, n: int) -> None:
    for i in c.ports:
        c.start(i)
    lead = c.wait(15, lambda: c.leader(c.ep()))
    if not check("1 leader elected", bool(lead), f"(node {lead})"):
        return
    data = {f"key-{i}": f"value-{i}" for i in range(n)}
    eps = [c.ep(i) for i in c.ports]
    ok = all(c.ctl(eps[i % 3], "put", k, v)[0] == 0 for i, (k, v) in enumerate(data.items()))
    if not check(f"2 wrote {n} keys via all endpoints", ok):
        return

    c.kill(lead)
    alive = [i for i in c.ports if i != lead]
    new = c.wait(10, lambda: c.leader(c.ep(*alive), exclude=lead))
    check("3a new leader after SIGKILL", bool(new), f"(killed {lead}, new {new})")
    check("3b keys readable on survivors", c.wait(10, lambda: c.readable(c.ep(*alive), data)))
    data["after-kill"] = "v"
    check("3c write after failover", c.wait(10, lambda: c.ctl(c.ep(*alive), "put", "after-kill", "v")[0] == 0))

    c.start(lead)
    check("4a restarted node answers status", c.wait(10, lambda: any(r[0] == lead for r in c.status(c.ep(lead)))))
    check("4b restarted node serves all keys alone", c.wait(15, lambda: c.readable(c.ep(lead), data)))

    for i in c.ports:
        c.kill(i)
    for i in c.ports:
        c.start(i)
    check("5a leader after full restart", bool(c.wait(15, lambda: c.leader(c.ep()))))
    check("5b keys durable after full crash", c.wait(15, lambda: c.readable(c.ep(), data)))


def snap_mtime(c: Cluster, i: int) -> int:
    f = c.root / f"data{i}" / "raft_state.snap"
    return f.stat().st_mtime_ns if f.exists() else 0


def snapshot_phase(c: Cluster, n: int) -> None:
    """Fresh cluster with a small snapshot threshold: compaction, then follower catch-up by snapshot."""
    for p in procs.values():
        if p.poll() is None:
            p.kill()
            p.wait()
    for i in c.ports:
        c.start(i)
    lead = c.wait(15, lambda: c.leader(c.ep()))
    if not check("6a snapshot cluster leader elected", bool(lead), f"(node {lead})"):
        return
    data = {f"snap-{i}": f"value-{i}" for i in range(n)}
    ok = all(c.ctl(c.ep(), "put", k, v)[0] == 0 for k, v in data.items())
    if not check(f"6b wrote {n} keys", ok):
        return
    before = c.wait(10, lambda: snap_mtime(c, lead))
    if not check("6c leader wrote raft_state.snap", bool(before)):
        return

    follower = next(i for i in c.ports if i != lead)
    others = [i for i in c.ports if i != follower]
    c.kill(follower)
    more = {f"snap-more-{i}": f"v-{i}" for i in range(n)}
    ok = all(c.wait(10, lambda k=k, v=v: c.ctl(c.ep(*others), "put", k, v)[0] == 0) for k, v in more.items())
    if not check(f"7a wrote {n} more keys with node {follower} down", ok):
        return
    data.update(more)
    check("7b leader snapshot advanced past follower", c.wait(10, lambda: snap_mtime(c, lead) > before))

    c.start(follower)
    check("8a lagging follower serves all keys alone", c.wait(30, lambda: c.readable(c.ep(follower), data)))

    for i in c.ports:
        c.kill(i)
    for i in c.ports:
        c.start(i)
    check("9a leader after full restart", bool(c.wait(15, lambda: c.leader(c.ep()))))
    check("9b all keys durable after full crash", c.wait(15, lambda: c.readable(c.ep(), data)))
    check("9c write after full restart", c.wait(10, lambda: c.ctl(c.ep(), "put", "snap-final", "v")[0] == 0)
          and c.ctl(c.ep(), "get", "snap-final") == (0, "v"))


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--build-dir", type=Path, required=True, help="dir containing kvserver and kvctl")
    ap.add_argument("--keys", type=int, default=50)
    a = ap.parse_args()
    for b in ("kvserver", "kvctl"):
        if not (a.build_dir / b).is_file():
            ap.error(f"{a.build_dir / b} not found")
    root = Path(tempfile.mkdtemp(prefix="kv-chaos-"))
    try:
        build = a.build_dir.resolve()
        run(Cluster(build, root), a.keys)
        (root / "snap").mkdir()
        snapshot_phase(Cluster(build, root / "snap", 20), 200)
    except KeyboardInterrupt:
        check("interrupted", False)
    except Exception as e:  # fail loudly but still clean up
        check("script error", False, repr(e))
    finally:
        for p in procs.values():
            if p.poll() is None:
                p.kill()
                p.wait()
        shutil.rmtree(root, ignore_errors=True)
    print("RESULT:", "FAIL" if failed else "PASS")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
