"""Real 3-node cluster. Set KV_BUILD_DIR to a build directory containing kvserver."""
import os
import secrets
import socket
import subprocess
import threading
import time
from collections.abc import Iterator
from pathlib import Path

import pytest
from kvclient import KvClient, KvError, ShardedClient, WrongShard
from kvclient.sharded import slot_of

BUILD = os.environ.get("KV_BUILD_DIR")
pytestmark = pytest.mark.skipif(not BUILD, reason="KV_BUILD_DIR not set")


def free_ports(n: int) -> list[int]:
    socks = [socket.socket() for _ in range(n)]
    for s in socks:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in socks]
    for s in socks:
        s.close()
    return ports


@pytest.fixture
def cluster(tmp_path: Path) -> Iterator[list[str]]:
    ports = dict(zip((1, 2, 3), free_ports(3), strict=True))
    procs = []
    for i, port in ports.items():
        peers = ",".join(f"{j}=127.0.0.1:{p}" for j, p in ports.items() if j != i)
        log = (tmp_path / f"node{i}.log").open("wb")
        procs.append(subprocess.Popen(
            [str(Path(str(BUILD)) / "kvserver"), "--id", str(i), "--listen", f"127.0.0.1:{port}",
             "--data-dir", str(tmp_path / f"data{i}"), "--peers", peers],
            stdout=log, stderr=log))
    yield [f"127.0.0.1:{p}" for p in ports.values()]
    for p in procs:
        p.kill()
        p.wait()


def wait_for_leader(endpoints: list[str]) -> str:
    client = KvClient(endpoints, rpc_timeout=0.5)
    end = time.monotonic() + 20
    while time.monotonic() < end:
        for ep in endpoints:
            try:
                if client.status(ep).role == "leader":
                    return ep
            except KvError:
                pass
        time.sleep(0.3)
    raise AssertionError("no leader elected")


def test_put_get_delete_and_redirect_through_follower(cluster: list[str]) -> None:
    leader = wait_for_leader(cluster)
    follower = next(ep for ep in cluster if ep != leader)
    client = KvClient([follower], rpc_timeout=2, retry_deadline=15)  # must follow the NOT_LEADER hint
    client.put("greeting", "hello")
    assert client.get("greeting").value == b"hello"
    assert client.delete("greeting").existed
    assert not client.get("greeting").found


def test_sharded_routing_agrees_with_kvctl(tmp_path: Path) -> None:
    ports = free_ports(6)
    shards = [[f"127.0.0.1:{p}" for p in ports[:3]], [f"127.0.0.1:{p}" for p in ports[3:]]]
    procs = []
    for shard, endpoints in enumerate(shards):
        for i, endpoint in enumerate(endpoints, start=1):
            peers = ",".join(f"{j}=127.0.0.1:{p.split(':')[1]}" for j, p in enumerate(endpoints, start=1) if j != i)
            log = (tmp_path / f"s{shard}n{i}.log").open("wb")
            procs.append(subprocess.Popen(
                [str(Path(str(BUILD)) / "kvserver"), "--id", str(i), "--listen", endpoint,
                 "--data-dir", str(tmp_path / f"data{shard}{i}"), "--peers", peers,
                 "--shard-id", str(shard), "--shard-count", "2"],
                stdout=log, stderr=log))
    try:
        for endpoints in shards:
            wait_for_leader(endpoints)
        spec = ";".join(f"{i}={','.join(eps)}" for i, eps in enumerate(shards))
        with ShardedClient(spec, rpc_timeout=2, retry_deadline=15) as client:
            for i in range(50):
                client.put(f"key-{i}", f"value-{i}")
            for i in range(50):
                assert client.get(f"key-{i}").value == f"value-{i}".encode()
            client.put("caf\u00e9", "binary-ok")  # a key with bytes >= 0x80 routes the same in C++
            for shard in client.status():
                assert all(node.ok and node.shard_count == 2 for node in shard)
        for i in range(50):
            out = subprocess.run(
                [str(Path(str(BUILD)) / "kvctl"), "--shards", spec, "get", f"key-{i}"],
                capture_output=True, text=True, timeout=30, check=True)
            assert out.stdout == f"value-{i}\n"
        out = subprocess.run(
            [str(Path(str(BUILD)) / "kvctl"), "--shards", spec, "get", "caf\u00e9"],
            capture_output=True, text=True, timeout=30, check=True)
        assert out.stdout == "binary-ok\n"
    finally:
        for p in procs:
            p.kill()
            p.wait()


def start_two_shards(tmp_path: Path, token_file: Path) -> tuple[list[subprocess.Popen[bytes]], str]:
    ports = free_ports(6)
    shards = [[f"127.0.0.1:{p}" for p in ports[:3]], [f"127.0.0.1:{p}" for p in ports[3:]]]
    procs: list[subprocess.Popen[bytes]] = []
    logs = []
    try:
        for shard, endpoints in enumerate(shards):
            for i, endpoint in enumerate(endpoints, start=1):
                peers = ",".join(f"{j}=127.0.0.1:{p.split(':')[1]}" for j, p in enumerate(endpoints, start=1) if j != i)
                logs.append((tmp_path / f"s{shard}n{i}.log").open("wb"))
                procs.append(subprocess.Popen(
                    [str(Path(str(BUILD)) / "kvserver"), "--id", str(i), "--listen", endpoint,
                     "--data-dir", str(tmp_path / f"data{shard}{i}"), "--peers", peers,
                     "--shard-id", str(shard), "--shard-count", "2", "--admin-token-file", str(token_file)],
                    stdout=logs[-1], stderr=logs[-1]))
        for endpoints in shards:
            wait_for_leader(endpoints)
    except BaseException:
        for p in procs:
            p.kill()
            p.wait()
        raise
    finally:
        for log in logs:
            log.close()  # the children keep their own descriptors
    return procs, ";".join(f"{i}={','.join(eps)}" for i, eps in enumerate(shards))


def reshard(spec: str, token_file: Path, slots: str, src: int, dst: int) -> None:
    subprocess.run(
        [str(Path(str(BUILD)) / "kvctl"), "--shards", spec, "--timeout-ms", "2000", "--admin-token-file",
         str(token_file), "reshard", "--slots", slots, "--from", str(src), "--to", str(dst)],
        capture_output=True, text=True, timeout=120, check=True)


def moved(key: str) -> bool:
    return 96 <= slot_of(key.encode()) <= 127


@pytest.mark.parametrize("deleting", [False, True])
def test_acked_writes_and_deletes_survive_live_reshard(tmp_path: Path, deleting: bool) -> None:
    secrets_dir = tmp_path / "secrets"
    secrets_dir.mkdir(mode=0o700)
    token_file = secrets_dir / "admin_token"
    fd = os.open(token_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o400)
    with os.fdopen(fd, "w") as f:
        f.write(secrets.token_hex(16) + "\n")
    procs, spec = start_two_shards(tmp_path, token_file)
    live: dict[str, str] = {}
    deleted: set[str] = set()
    hot: dict[str, str] = {}  # last acked value of each rewritten key
    hot_maybe: dict[str, str] = {}  # a later overwrite that may have applied
    lock = threading.Lock()
    stop = threading.Event()
    moving = threading.Event()
    acked_during = [0]  # acked puts of moved-range keys inside the move window
    hot_keys = [k for k in (f"hot-{i}" for i in range(200)) if moved(k)][:6]
    try:
        with ShardedClient(spec, rpc_timeout=1, retry_deadline=20) as client:
            def writer(t: int) -> None:
                i = 0
                while not stop.is_set():
                    key, value = f"p{t}-{i}", f"v-{t}-{i}" + "x" * 200
                    i += 1
                    try:
                        client.put(key, value)
                    except KvError:
                        continue  # not acknowledged
                    with lock:
                        live[key] = value
                        acked_during[0] += moving.is_set() and moved(key)
                    if deleting and i % 2 == 0:
                        try:
                            client.delete(key)
                        except KvError:
                            with lock:
                                live.pop(key)  # outcome unknown
                            continue
                        with lock:
                            live.pop(key)
                            deleted.add(key)

            def rewriter() -> None:
                rounds = 0
                while not stop.is_set():
                    for key in hot_keys:
                        value = f"round-{rounds}"
                        try:
                            client.put(key, value)
                        except KvError:
                            with lock:
                                hot_maybe[key] = value
                            continue
                        with lock:
                            hot[key] = value
                            hot_maybe.pop(key, None)
                            acked_during[0] += moving.is_set()
                    rounds += 1

            threads = [threading.Thread(target=writer, args=(t,)) for t in range(4)]
            threads.append(threading.Thread(target=rewriter))
            for th in threads:
                th.start()
            time.sleep(0.5)
            moving.set()
            reshard(spec, token_file, "96-127", 0, 1)
            if not deleting:
                reshard(spec, token_file, "96-127", 1, 0)
            moving.clear()
            time.sleep(0.3)
            stop.set()
            for th in threads:
                th.join()
            assert acked_during[0] > 10  # the move overlapped writes to the moved slots
            assert len(live) > 100
            assert len(hot) == len(hot_keys)
            assert sum(moved(k) for k in live) > 0
            for key, value in live.items():
                assert client.get(key).value == value.encode()
            for key, value in hot.items():
                got = client.get(key).value
                assert got in (value.encode(), hot_maybe.get(key, value).encode())
            for key in deleted:
                assert not client.get(key).found
        # The former owner refuses a moved key. A single-shard client talks to one shard only.
        former = 0
        if not deleting:
            former = 1
        shard_eps = spec.split(";")[former].split("=")[1].split(",")
        probe = next(k for k in live if moved(k))
        with KvClient(shard_eps, rpc_timeout=1, retry_deadline=3) as single, pytest.raises(WrongShard):
            single.get(probe)
    finally:
        stop.set()
        for p in procs:
            p.kill()
            p.wait()
