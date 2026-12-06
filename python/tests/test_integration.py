"""Real 3-node cluster. Set KV_BUILD_DIR to a build directory containing kvserver."""
import os
import socket
import subprocess
import time
from collections.abc import Iterator
from pathlib import Path

import pytest
from kvclient import KvClient, KvError, ShardedClient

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
