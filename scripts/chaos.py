#!/usr/bin/env python3
"""Chaos test: 3 local kvserver processes, leader kill, rejoin, full-cluster crash, snapshot catch-up, 2 shards,
live resharding under node kills and coordinator kills."""
import argparse
import os
import random
import re
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from itertools import count, islice
from pathlib import Path

LINE = re.compile(r"^(\S+) node=(\d+) role=(\w+) term=(\d+) leader=(\S+)")
procs: dict[int, subprocess.Popen[bytes]] = {}
failed = False


def check(name: str, ok: bool, extra: str = "") -> bool:
    global failed
    failed = failed or not ok
    print(f"{'PASS' if ok else 'FAIL'}: {name} {extra}".rstrip(), flush=True)
    return ok


def slot_of(key: str) -> int:
    # Must match SlotOf in include/kvstore/shard_map.h: FNV-1a 64 over the key bytes, mod 256.
    h = 0xCBF29CE484222325
    for b in key.encode():
        h = ((h ^ b) * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
    return h % 256


def shard_of(key: str, n: int = 2) -> int:
    return ((slot_of(key) + 1) * n - 1) // 256  # shard i owns slots [i*256/n, (i+1)*256/n)


def key_for(shard: int, prefix: str) -> str:
    return next(k for k in (f"{prefix}{i}" for i in count()) if shard_of(k) == shard)


def kill_all() -> None:
    for p in procs.values():
        if p.poll() is None:
            p.kill()
            p.wait()


def free_ports(n: int) -> list[int]:
    socks = [socket.socket() for _ in range(n)]
    for s in socks:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in socks]
    for s in socks:
        s.close()
    return ports


class Cluster:
    def __init__(self, build: Path, root: Path, snapshot_threshold: int = 0, shard: int = -1,
                 token: Path | None = None) -> None:
        self.build, self.root, self.snap_at, self.shard, self.token = build, root, snapshot_threshold, shard, token
        self.ports = dict(zip((1, 2, 3), free_ports(3)))

    def ep(self, *ids: int) -> str:
        return ",".join(f"127.0.0.1:{self.ports[i]}" for i in (ids or self.ports))

    def start(self, i: int) -> None:
        peers = ",".join(f"{j}=127.0.0.1:{p}" for j, p in self.ports.items() if j != i)
        log = open(self.root / f"node{i}.log", "ab")
        extra = ["--snapshot-threshold", str(self.snap_at)] if self.snap_at else []
        if self.shard >= 0:
            extra += ["--shard-id", str(self.shard), "--shard-count", "2"]
        if self.token:
            extra += ["--admin-token-file", str(self.token)]
        procs[self.pk(i)] = subprocess.Popen(
            [str(self.build / "kvserver"), "--id", str(i), "--listen", f"127.0.0.1:{self.ports[i]}",
             "--data-dir", str(self.root / f"data{i}"), "--peers", peers, *extra],
            stdout=log, stderr=log)

    def pk(self, i: int) -> int:
        return i + 10 * max(self.shard, 0)  # procs key, unique across shards

    def kill(self, i: int) -> None:
        procs[self.pk(i)].send_signal(signal.SIGKILL)
        procs[self.pk(i)].wait()

    def ctl(self, eps: str, *args: str, flag: str = "--endpoints", err: bool = False) -> tuple[int, str]:
        try:
            r = subprocess.run([str(self.build / "kvctl"), flag, eps, "--timeout-ms", "2000", *args],
                               capture_output=True, text=True, timeout=15)
        except subprocess.TimeoutExpired:
            return 124, ""  # not kvctl's own exit code 3 (key not found)
        if err:
            return r.returncode, r.stderr.strip()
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

    def readable(self, eps: str, expect: dict[str, str], flag: str = "--endpoints") -> bool:
        return all(self.ctl(eps, "get", k, flag=flag) == (0, v) for k, v in expect.items())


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
    kill_all()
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


def sharded_phase(build: Path, root: Path, n: int) -> None:
    """2 shards x 3 nodes: routing, WRONG_SHARD, shard 0 leader kill, full restart."""
    kill_all()  # snapshot phase nodes share procs keys 1..3 and 11..13
    cl = [Cluster(build, root / f"s{s}", shard=s) for s in (0, 1)]
    for c in cl:
        c.root.mkdir()
        for i in c.ports:
            c.start(i)
    spec = ";".join(f"{s}={c.ep()}" for s, c in enumerate(cl))

    def sput(k: str, v: str) -> bool:
        return cl[0].ctl(spec, "put", k, v, flag="--shards")[0] == 0

    def all_leaders() -> bool:
        return all(c.wait(15, lambda c=c: c.leader(c.ep())) for c in cl)

    if not check("10a both shards elected a leader", all_leaders()):
        return
    data = {f"sh-{i}": f"value-{i}" for i in range(n - 4)}
    ok = all(sput(k, v) for k, v in data.items())
    if not check(f"10b wrote {len(data)} keys via --shards", ok):
        return
    per = [sum(shard_of(k) == s for k in data) for s in (0, 1)]
    check("10c keys landed on both shards", min(per) > 0, f"({per})")
    check("10d all keys read back via --shards", cl[0].readable(spec, data, "--shards"))

    other = next(k for k in data if shard_of(k) == 1)
    rc, msg = cl[0].ctl(cl[0].ep(), "get", other, err=True)
    check("11 shard 0 nodes reject a shard 1 key (exit 1)", rc == 1 and "wrong shard" in msg, f"(rc {rc}, {msg!r})")

    lead = cl[0].leader(cl[0].ep())
    cl[0].kill(lead)
    alive = [i for i in cl[0].ports if i != lead]
    k1, k0 = key_for(1, "during-"), key_for(0, "after-")
    data[k1] = "v"
    check("12a shard 1 accepts a write during shard 0 re-election", cl[1].wait(10, lambda: sput(k1, "v")))
    new = cl[0].wait(10, lambda: cl[0].leader(cl[0].ep(*alive), exclude=lead))
    check("12b shard 0 elects a new leader", bool(new), f"(killed {lead}, new {new})")
    data[k0] = "v"
    check("12c shard 0 accepts writes again", cl[0].wait(10, lambda: sput(k0, "v")))

    cl[0].start(lead)
    check("13 killed shard 0 node answers status again",
          cl[0].wait(10, lambda: any(r[0] == lead for r in cl[0].status(cl[0].ep(lead)))))

    for c in cl:
        for i in c.ports:
            c.kill(i)
    for c in cl:
        for i in c.ports:
            c.start(i)
    check("14a both shards elect a leader after full restart", all_leaders())
    check("14b all keys durable after full crash", cl[0].wait(20, lambda: cl[0].readable(spec, data, "--shards")))


SLOTS = range(64, 128)  # slots moved 0 -> 1 and back; every one of them holds seeded keys


def slot_keys() -> dict[int, str]:
    """One key per slot, so every slot can be probed and seeded."""
    keys: dict[int, str] = {}
    for i in count():
        keys.setdefault(slot_of(f"probe-{i}"), f"probe-{i}")
        if len(keys) == 256:
            return keys
    return keys


class Writer(threading.Thread):
    """Puts unique keys through kvctl --shards and records every put that exited 0."""

    def __init__(self, c: Cluster, spec: str) -> None:
        super().__init__(daemon=True)
        self.c, self.spec, self.acked, self.moved_acks = c, spec, {}, 0
        self.halt = threading.Event()

    def run(self) -> None:
        for i in count():
            if self.halt.is_set():
                return
            if self.c.ctl(self.spec, "put", f"rs-{i}", f"val-{i}", flag="--shards")[0] == 0:
                self.acked[f"rs-{i}"] = f"val-{i}"
                self.moved_acks += slot_of(f"rs-{i}") in SLOTS


class HotWriter(Writer):
    """Rewrites a few keys of the moved slots. `acked` holds the last acked value of each key and
    `maybe` a later overwrite that failed and may still have applied."""

    def __init__(self, c: Cluster, spec: str) -> None:
        super().__init__(c, spec)
        self.keys = list(islice((k for k in (f"hot-{i}" for i in count()) if slot_of(k) in SLOTS), 6))
        self.maybe: dict[str, str] = {}

    def run(self) -> None:
        for rounds in count():
            for key in self.keys:
                if self.halt.is_set():
                    return
                value = f"round-{rounds}"
                if self.c.ctl(self.spec, "put", key, value, flag="--shards")[0] == 0:
                    self.acked[key] = value
                    self.maybe.pop(key, None)
                    self.moved_acks += 1
                else:
                    self.maybe[key] = value


def owns(c: Cluster, key: str) -> int:
    """1 if the shard serves the key (found, or a genuine not-found), 0 if it answers the wrong shard
    error, -1 if neither settles in time (timeout, no leader, MIGRATING)."""
    res = [0]

    def settled() -> bool:
        rc, msg = c.ctl(c.ep(), "get", key, err=True)
        if rc in (0, 3):
            res[0] = 1
        elif rc == 1 and "wrong shard" in msg:
            res[0] = 0
        else:
            return False
        return True

    return res[0] if c.wait(15, settled) else -1


def slot_owners(cl: list[Cluster], keys: dict[int, str]) -> dict[int, list[int]]:
    """Per slot the shards that serve it; -1 stands for a shard that gave no clear answer."""
    def one(slot_key: tuple[int, str]) -> tuple[int, list[int]]:
        answers = [owns(c, slot_key[1]) for c in cl]
        return slot_key[0], [-1 if a < 0 else s for s, a in enumerate(answers) if a != 0]

    with ThreadPoolExecutor(8) as pool:
        return dict(pool.map(one, keys.items()))


def chaos_tick(cl: list[Cluster], src: int, dst: int, rng: random.Random, down: dict[int, int]) -> int:
    """Restart a downed node or SIGKILL one (source leader, target leader or random); one per shard."""
    for s, node in list(down.items()):
        if rng.random() < 0.5:
            cl[s].start(node)
            del down[s]
            return 0
    pick = rng.choice(["src", "dst", "any"])
    shard = {"src": src, "dst": dst}.get(pick, rng.choice((src, dst)))
    if shard in down:
        return 0
    node = 0
    if pick != "any":
        node = cl[shard].leader(cl[shard].ep())
    node = node or rng.choice(list(cl[shard].ports))
    cl[shard].kill(node)
    down[shard] = node
    return 1


def chaos_move(cl: list[Cluster], spec: str, token: Path, src: int, dst: int, rng: random.Random,
               force_kill: bool) -> tuple[bool, int, int]:
    """kvctl reshard of SLOTS from src to dst while nodes die; a killed coordinator is rerun with --resume."""
    base = [str(cl[0].build / "kvctl"), "--shards", spec, "--timeout-ms", "2000", "--admin-token-file",
            str(token), "reshard", "--slots", f"{SLOTS[0]}-{SLOTS[-1]}", "--from", str(src), "--to", str(dst)]
    down: dict[int, int] = {}
    node_kills = coord_kills = 0
    end = time.monotonic() + 150
    done = resume = False
    with open(cl[0].root / "kvctl-reshard.log", "ab") as log:
        while not done and time.monotonic() < end:
            p = subprocess.Popen(base + (["--resume"] if resume else []), stdout=log, stderr=log)
            resume = True
            try:
                while p.poll() is None and time.monotonic() < end:
                    time.sleep(rng.uniform(0.2, 0.6))
                    if coord_kills < 2 and (force_kill and not coord_kills or rng.random() < 0.15):
                        if p.poll() is None:
                            p.kill()
                            coord_kills += 1
                        continue
                    node_kills += chaos_tick(cl, src, dst, rng, down)
            finally:
                if p.poll() is None:
                    p.kill()
                p.wait()
            done = p.returncode == 0
            for s, node in down.items():  # heal before the next attempt
                cl[s].start(node)
            down.clear()
            time.sleep(1)
    return done, node_kills, coord_kills


def reshard_phase(build: Path, root: Path, seed: int) -> None:
    """2 shards x 3 nodes with an admin token: kvctl reshard 0 -> 1 and back under writes and kills."""
    kill_all()
    rng = random.Random(seed)
    print(f"reshard phase seed {seed}", flush=True)
    (root / "secrets").mkdir(mode=0o700)
    token = root / "secrets" / "admin_token"
    with os.fdopen(os.open(token, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o400), "w") as f:
        f.write(secrets.token_hex(16) + "\n")
    cl = [Cluster(build, root / f"s{s}", shard=s, token=token) for s in (0, 1)]
    for c in cl:
        c.root.mkdir()
        for i in c.ports:
            c.start(i)
    spec = ";".join(f"{s}={c.ep()}" for s, c in enumerate(cl))
    if not check("15a both shards elected a leader", all(c.wait(15, lambda c=c: c.leader(c.ep())) for c in cl)):
        return
    keys = slot_keys()
    with ThreadPoolExecutor(8) as pool:
        seeded = list(pool.map(lambda k: cl[0].ctl(spec, "put", k, "seed-" + k, flag="--shards")[0] == 0,
                               keys.values()))
    if not check("15b seeded one key in every slot", all(seeded)):
        return
    acked = {k: "seed-" + k for k in keys.values()}
    expect_static = {s: [0] if s < 128 else [1] for s in range(256)}
    expect_moved = {s: [1] if s in SLOTS else expect_static[s] for s in range(256)}

    writers = [Writer(cl[0], spec), HotWriter(cl[0], spec)]
    for w in writers:
        w.start()
    results = []
    for step, (src, dst, want) in enumerate(((0, 1, expect_moved), (1, 0, expect_static))):
        before = sum(w.moved_acks for w in writers)
        ok, nk, ck = chaos_move(cl, spec, token, src, dst, rng, force_kill=step == 0)
        results.append((nk, ck))
        check(f"16{'ab'[step]} reshard {src} -> {dst} finished", ok, f"(node kills {nk}, coordinator kills {ck})")
        during = sum(w.moved_acks for w in writers) - before
        check(f"16{'cd'[step]} writers acked {during} puts to moved slots during the move", during > 10)
        for c in cl:
            for i in c.ports:
                if procs[c.pk(i)].poll() is not None:
                    c.start(i)
        check(f"16{'ef'[step]} leaders back", all(c.wait(20, lambda c=c: c.leader(c.ep())) for c in cl))
        got = slot_owners(cl, keys)
        check(f"17{'ab'[step]} exactly one shard owns each of 256 slots, as expected after the move",
              got == want, "" if got == want else str({s: o for s, o in got.items() if o != want[s]}))
    check("16g a coordinator was killed and resumed", results[0][1] > 0)
    check("16h nodes were killed", sum(nk for nk, _ in results) > 0)

    for w in writers:
        w.halt.set()
    for w in writers:
        w.join()
    acked.update(writers[0].acked)
    with ThreadPoolExecutor(8) as pool:
        bad = [k for k, ok in zip(acked, pool.map(
            lambda kv: cl[0].wait(20, lambda: cl[0].ctl(spec, "get", kv[0], flag="--shards") == (0, kv[1])),
            acked.items()), strict=True) if not ok]
    check(f"18a all {len(acked)} acked writes readable with the right value", not bad, str(bad[:5]))
    hot = writers[1]
    assert isinstance(hot, HotWriter)
    bad_hot = [k for k, v in hot.acked.items()
               if cl[0].ctl(spec, "get", k, flag="--shards")[1] not in (v, hot.maybe.get(k, v))]
    check("18b hot keys hold their last acked value (or a later unacked overwrite)",
          not bad_hot and len(hot.acked) == len(hot.keys), str(bad_hot))


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--build-dir", type=Path, required=True, help="dir containing kvserver and kvctl")
    ap.add_argument("--keys", type=int, default=50)
    ap.add_argument("--seed", type=int, default=int(time.time()), help="random choices of the reshard phase")
    a = ap.parse_args()
    # Vectors from shard_map.h; a mismatch means this helper drifted from the C++ hash.
    if [slot_of(k) for k in ("greeting", "foo", "a", "")] != [246, 119, 140, 37]:
        sys.exit("FNV-1a vectors diverged from shard_map.h")
    for b in ("kvserver", "kvctl"):
        if not (a.build_dir / b).is_file():
            ap.error(f"{a.build_dir / b} not found")
    root = Path(tempfile.mkdtemp(prefix="kv-chaos-"))
    try:
        build = a.build_dir.resolve()
        run(Cluster(build, root), a.keys)
        (root / "snap").mkdir()
        snapshot_phase(Cluster(build, root / "snap", 20), 200)
        (root / "sharded").mkdir()
        sharded_phase(build, root / "sharded", 100)
        (root / "reshard").mkdir()
        reshard_phase(build, root / "reshard", a.seed)
    except KeyboardInterrupt:
        check("interrupted", False)
    except Exception as e:  # fail loudly but still clean up
        check("script error", False, repr(e))
    finally:
        kill_all()
        shutil.rmtree(root, ignore_errors=True)
    print("RESULT:", "FAIL" if failed else "PASS")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
