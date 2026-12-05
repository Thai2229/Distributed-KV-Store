"""Real 3-node cluster. Set KV_BUILD_DIR to a build directory containing kvserver."""
import os
import socket
import subprocess
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

from kvclient import KvClient, KvError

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
