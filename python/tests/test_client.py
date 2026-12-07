"""Unit tests against an in-process fake KvService."""
import time
from collections.abc import Callable, Iterator
from concurrent import futures
from typing import Any

import grpc
import pytest
from kvclient import KvClient, KvError
from kvclient.client import kv_pb2, kv_pb2_grpc

Handler = Callable[[Any], Any]


class Fake(kv_pb2_grpc.KvServiceServicer):  # type: ignore[misc]
    """handler(request) may return a scripted response; None means behave normally."""

    def __init__(self) -> None:
        self.calls = 0
        self.data: dict[bytes, bytes] = {}
        self.handler: Handler | None = None
        self.status_response: Any = None  # scripted Status reply, None means the default one
        self.shard = (0, 0)  # (shard_id, shard_count) reported by Status; 0 = old server
        self.slot_map_calls = 0
        self.slot_map: list[tuple[int, int]] = []  # (owner, ver) per slot for GetSlotMap; empty = no usable table

    def _scripted(self, request: Any) -> Any:
        self.calls += 1
        if self.handler is None:
            return None
        return self.handler(request)

    def Put(self, request: Any, context: Any) -> Any:
        scripted = self._scripted(request)
        if scripted is not None:
            return scripted
        self.data[request.key] = request.value
        return kv_pb2.PutResponse(code=kv_pb2.OK)

    def Get(self, request: Any, context: Any) -> Any:
        scripted = self._scripted(request)
        if scripted is not None:
            return scripted
        value = self.data.get(request.key)
        return kv_pb2.GetResponse(code=kv_pb2.OK, found=value is not None, value=value or b"")

    def Delete(self, request: Any, context: Any) -> Any:
        scripted = self._scripted(request)
        if scripted is not None:
            return scripted
        existed = self.data.pop(request.key, None) is not None
        return kv_pb2.DeleteResponse(code=kv_pb2.OK, existed=existed)

    def GetSlotMap(self, request: Any, context: Any) -> Any:
        self.slot_map_calls += 1
        entries = [kv_pb2.SlotEntry(owner=o, ver=v) for o, v in self.slot_map]
        return kv_pb2.GetSlotMapResponse(code=kv_pb2.OK, initialized=True, slots=entries)

    def Status(self, request: Any, context: Any) -> Any:
        if self.status_response is not None:
            return self.status_response
        return kv_pb2.StatusResponse(code=kv_pb2.OK, node_id=7, role="leader", term=3, leader_id=7,
                                   shard_id=self.shard[0], shard_count=self.shard[1])


@pytest.fixture
def start() -> Iterator[Callable[[], tuple[Fake, str]]]:
    servers: list[grpc.Server] = []

    def make() -> tuple[Fake, str]:
        fake = Fake()
        server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
        kv_pb2_grpc.add_KvServiceServicer_to_server(fake, server)
        port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        servers.append(server)
        return fake, f"127.0.0.1:{port}"

    yield make
    for server in servers:
        server.stop(None)


def closed_port() -> str:
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=1))
    port = server.add_insecure_port("127.0.0.1:0")
    return f"127.0.0.1:{port}"  # never started, so connections are refused


def test_put_get_delete_status(start: Any) -> None:
    _, addr = start()
    client = KvClient([addr])
    client.put("k", "v")
    assert client.get("k").value == b"v"
    assert client.delete("k").existed
    assert not client.get("k").found
    assert not client.delete("k").existed
    info = client.status(addr)
    assert (info.node_id, info.role, info.term, info.leader_id) == (7, "leader", 3, 7)


def test_follows_redirect_and_remembers_leader(start: Any) -> None:
    follower, follower_addr = start()
    leader, leader_addr = start()
    follower.handler = lambda r: kv_pb2.PutResponse(code=kv_pb2.NOT_LEADER, leader_address=leader_addr)
    client = KvClient([follower_addr])
    client.put("k", "v")
    assert leader.data == {b"k": b"v"}
    assert follower.calls == 1
    client.put("k", "w")
    assert follower.calls == 1  # the last known leader is tried first


def test_retries_unavailable_then_succeeds(start: Any) -> None:
    fake, addr = start()
    fake.handler = lambda r: kv_pb2.GetResponse(code=kv_pb2.UNAVAILABLE) if fake.calls < 3 else None
    assert KvClient([addr], retry_deadline=5).get("k").retried
    assert fake.calls == 3


def test_retry_cap(start: Any) -> None:
    fake, addr = start()
    fake.handler = lambda r: kv_pb2.GetResponse(code=kv_pb2.UNAVAILABLE)
    client = KvClient([addr], retry_deadline=30, max_attempts=4)
    with pytest.raises(KvError, match="after retries"):
        client.get("k")
    assert fake.calls == 4


def test_deadline_bounds_total_time(start: Any) -> None:
    fake, addr = start()
    fake.handler = lambda r: time.sleep(0.5)
    client = KvClient([addr], rpc_timeout=0.1, retry_deadline=0.5, max_attempts=100)
    began = time.monotonic()
    with pytest.raises(KvError):
        client.put("k", "v")
    assert time.monotonic() - began < 2


def test_timeout_code_then_ok_is_flagged_retried(start: Any) -> None:
    fake, addr = start()
    fake.handler = lambda r: kv_pb2.PutResponse(code=kv_pb2.TIMEOUT) if fake.calls == 1 else None
    assert KvClient([addr], retry_deadline=5).put("k", "v").retried


def test_invalid_argument_is_not_retried(start: Any) -> None:
    fake, addr = start()
    fake.handler = lambda r: kv_pb2.PutResponse(code=kv_pb2.INVALID_ARGUMENT)
    with pytest.raises(KvError, match="invalid argument"):
        KvClient([addr]).put("k", "v")
    assert fake.calls == 1


def test_wrong_shard_is_not_retried(start: Any) -> None:
    fake, addr = start()
    fake.handler = lambda r: kv_pb2.PutResponse(code=kv_pb2.WRONG_SHARD)
    with pytest.raises(KvError, match="wrong shard.*shard map"):
        KvClient([addr]).put("k", "v")
    assert fake.calls == 1


def test_unreachable_endpoint_is_skipped(start: Any) -> None:
    fake, addr = start()
    KvClient([closed_port(), addr], retry_deadline=5).put("k", "v")
    assert fake.data == {b"k": b"v"}


def test_all_unreachable() -> None:
    client = KvClient([closed_port(), closed_port()], rpc_timeout=0.2, retry_deadline=0.5)
    with pytest.raises(KvError, match="endpoints tried"):
        client.get("k")
    with pytest.raises(KvError):
        client.status(closed_port())


def test_needs_endpoints() -> None:
    with pytest.raises(ValueError):
        KvClient([])


def redirect_to(hint: str) -> Handler:
    return lambda r: kv_pb2.GetResponse(code=kv_pb2.NOT_LEADER, leader_address=hint)


@pytest.mark.parametrize("hint", ["self", "a\x00b:1", "x" * 100_000, "host:0", "host:65536", "host:abc", ":80",
                                  "no port", "a b:80", "h" * 300 + ":80", "nocolon"])
def test_bad_hints_are_ignored(start: Any, hint: str) -> None:
    fake, addr = start()
    fake.handler = redirect_to(addr if hint == "self" else hint)
    client = KvClient([addr], rpc_timeout=0.2, retry_deadline=0.3, max_attempts=5)
    with pytest.raises(KvError):
        client.get("k")
    assert client._endpoints == [addr]


def test_hinted_endpoints_are_capped(start: Any) -> None:
    fake, addr = start()
    fake.handler = lambda r: kv_pb2.GetResponse(code=kv_pb2.NOT_LEADER, leader_address=f"127.0.0.1:{1000 + fake.calls}")
    client = KvClient([addr], rpc_timeout=0.2, retry_deadline=3, max_attempts=100)
    with pytest.raises(KvError):
        client.get("k")
    assert len(client._endpoints) == 1 + 16


def test_mutual_redirect_ends_at_deadline_without_hammering(start: Any) -> None:
    a, a_addr = start()
    b, b_addr = start()
    a.handler = redirect_to(b_addr)
    b.handler = redirect_to(a_addr)
    began = time.monotonic()
    with pytest.raises(KvError):
        KvClient([a_addr], rpc_timeout=0.2, retry_deadline=1, max_attempts=1000).get("k")
    assert time.monotonic() - began < 3
    assert a.calls + b.calls < 60


def test_error_message_truncates_endpoints() -> None:
    long = "h" * 500 + ":1"
    with pytest.raises(KvError) as exc:
        KvClient([long], rpc_timeout=0.1, retry_deadline=0.2, max_attempts=2).get("k")
    assert len(str(exc.value)) < 400


def test_context_manager_closes_channels(start: Any) -> None:
    _, addr = start()
    with KvClient([addr]) as client:
        client.put("k", "v")
    assert client._stubs == {}
