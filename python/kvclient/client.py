"""Python client for the KvService, mirroring the C++ kvstore::KvClient."""
import sys
import threading
import time
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import grpc

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "_gen"))
try:
    import kv_pb2
    import kv_pb2_grpc
except ImportError as e:
    raise ImportError("protobuf stubs missing: run `python gen_stubs.py` in the python/ directory") from e

MAX_HINTED_ENDPOINTS = 16  # same cap as the C++ client: further NOT_LEADER hints are ignored
MAX_HINT_LEN = 256


class KvError(Exception):
    """The operation failed: invalid argument, or no success before the retry limits ran out."""


class WrongShard(KvError):
    """The node does not own the key's slot; owner_shard/owner_ver is its hint (owner_ver 0: no hint)."""

    def __init__(self, message: str, owner_shard: int = 0, owner_ver: int = 0, retried: bool = False) -> None:
        super().__init__(message)
        self.retried = retried  # an earlier attempt of this call may have been applied
        self.owner_shard = owner_shard
        self.owner_ver = owner_ver


@dataclass(frozen=True)
class Result:
    found: bool = False  # get
    value: bytes = b""  # get
    existed: bool = False  # delete
    # An attempt that may have been applied (TIMEOUT, UNAVAILABLE or a deadline) was followed by another.
    retried: bool = False


@dataclass(frozen=True)
class StatusInfo:
    node_id: int
    role: str
    term: int
    leader_id: int  # -1 if unknown
    commit_index: int
    last_log_index: int
    shard_id: int = 0
    shard_count: int = 1  # StatusResponse sends 0 from a server older than sharding: one shard
    ok: bool = True
    error: str = ""
    metrics: dict[str, Any] = field(default_factory=dict)  # counters and gauges as ints, <op>_latency_buckets as lists of 6 ints


def _plausible(hint: str) -> bool:
    """host:port with a non-empty host, port 1..65535, no whitespace or control characters."""
    host, _, port = hint.rpartition(":")
    return (
        len(hint) <= MAX_HINT_LEN
        and hint.isprintable()
        and " " not in hint
        and bool(host)
        and port.isascii()
        and port.isdigit()
        and 1 <= int(port) <= 65535
    )


def _bytes(data: str | bytes) -> bytes:
    if isinstance(data, str):
        return data.encode()
    return data


class KvClient:
    """Thread-safe client. Tries endpoints in order, remembers the last leader, follows NOT_LEADER hints.

    UNAVAILABLE, TIMEOUT and transport errors move to the next endpoint with a 50ms..500ms doubling
    backoff until retry_deadline seconds have passed or max_attempts RPCs were made. INVALID_ARGUMENT
    and WRONG_SHARD (as WrongShard) raise KvError at once. MIGRATING retries the same node after a
    backoff; it is a definite non-application, so it does not set Result.retried.

    A put that raised KvError, or returned Result.retried, is indeterminate: after TIMEOUT or a
    deadline the write may still commit later. Delete retries are not exactly-once, so a retried
    delete that finds nothing (existed=False) may have been applied by an earlier attempt.
    """

    def __init__(
        self,
        endpoints: Sequence[str],
        rpc_timeout: float = 1.0,
        retry_deadline: float = 10.0,
        max_attempts: int = 50,
    ) -> None:
        if not endpoints:
            raise ValueError("KvClient needs at least one endpoint")
        self._rpc_timeout = rpc_timeout
        self._retry_deadline = retry_deadline
        self._max_attempts = max_attempts
        self._endpoints = list(endpoints)
        self._initial = len(self._endpoints)
        self._leader = ""
        self._lock = threading.Lock()
        self._stubs: dict[str, Any] = {}
        self._channels: list[grpc.Channel] = []

    def __enter__(self) -> "KvClient":  # noqa: PYI034 (typing.Self needs 3.11)
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        with self._lock:
            for channel in self._channels:
                channel.close()
            self._channels.clear()
            self._stubs.clear()

    def put(self, key: str | bytes, value: str | bytes) -> Result:
        """Store value. KvError (or retried=True) means the write is indeterminate, it may have committed."""
        return self._call("Put", kv_pb2.PutRequest(key=_bytes(key), value=_bytes(value)))

    def get(self, key: str | bytes) -> Result:
        """A missing key is not an error: found=False."""
        return self._call("Get", kv_pb2.GetRequest(key=_bytes(key)))

    def delete(self, key: str | bytes) -> Result:
        return self._call("Delete", kv_pb2.DeleteRequest(key=_bytes(key)))

    def status(self, endpoint: str) -> StatusInfo:
        """Ask exactly this node, no retry."""
        try:
            resp = self._stub(endpoint).Status(kv_pb2.StatusRequest(), timeout=self._rpc_timeout)
        except grpc.RpcError as e:
            raise KvError(f"{endpoint}: {e.details()}") from e
        if resp.code != kv_pb2.OK:
            raise KvError(f"{endpoint}: node returned an error code")
        metrics: dict[str, Any] = {}
        for field_ in kv_pb2.Metrics.DESCRIPTOR.fields:
            value = getattr(resp.metrics, field_.name)
            if field_.name.endswith("_buckets"):
                value = list(value) + [0] * (6 - len(value))
            metrics[field_.name] = value
        return StatusInfo(
            resp.node_id, resp.role, resp.term, resp.leader_id, resp.commit_index, resp.last_log_index,
            resp.shard_id, max(resp.shard_count, 1), metrics=metrics,
        )

    def get_slot_map(self, endpoint: str) -> list[tuple[int, int]]:
        """(owner, ver) per slot from exactly this node's local table, no retry."""
        try:
            resp = self._stub(endpoint).GetSlotMap(kv_pb2.GetSlotMapRequest(), timeout=self._rpc_timeout)
        except grpc.RpcError as e:
            raise KvError(f"{endpoint}: {e.details()}") from e
        if resp.code != kv_pb2.OK:
            raise KvError(f"{endpoint}: node returned an error code")
        return [(entry.owner, entry.ver) for entry in resp.slots]

    def _stub(self, endpoint: str) -> Any:
        with self._lock:
            if endpoint not in self._stubs:
                channel = grpc.insecure_channel(endpoint)
                self._channels.append(channel)
                self._stubs[endpoint] = kv_pb2_grpc.KvServiceStub(channel)
            return self._stubs[endpoint]

    def _call(self, method: str, request: Any) -> Result:
        with self._lock:
            endpoints = list(self._endpoints)
            index = 0
            if self._leader in endpoints:
                index = endpoints.index(self._leader)
        end = time.monotonic() + self._retry_deadline
        backoff = 0.05
        last_error = "no attempt made"
        tried: list[str] = []
        retried = False
        maybe_applied = False  # the last attempt may have reached a server
        redirects = 0
        failures_in_pass = 0
        for _ in range(self._max_attempts):
            if maybe_applied:
                retried = True
                maybe_applied = False
            endpoint = endpoints[index]
            if endpoint not in tried:
                tried.append(endpoint)
            timeout = max(min(self._rpc_timeout, end - time.monotonic()), 0.001)
            redirected = False
            sleep_first = False
            try:
                resp = getattr(self._stub(endpoint), method)(request, timeout=timeout)
            except grpc.RpcError as e:
                last_error = f"{endpoint[:64]}: {e.details()}"
                maybe_applied = e.code() == grpc.StatusCode.DEADLINE_EXCEEDED
                with self._lock:
                    if self._leader == endpoint:
                        self._leader = ""
            else:
                if resp.code == kv_pb2.OK:
                    with self._lock:
                        self._leader = endpoint
                    return Result(
                        found=getattr(resp, "found", False),
                        value=getattr(resp, "value", b""),
                        existed=getattr(resp, "existed", False),
                        retried=retried,
                    )
                if resp.code == kv_pb2.INVALID_ARGUMENT:
                    raise KvError(f"{endpoint}: invalid argument")
                if resp.code == kv_pb2.WRONG_SHARD:
                    raise WrongShard(
                        f"{endpoint}: wrong shard: this node does not own the key; "
                        "check that the client's shard map matches the cluster",
                        getattr(resp, "owner_shard", 0),
                        getattr(resp, "owner_ver", 0),
                        retried,
                    )
                if resp.code == kv_pb2.MIGRATING:
                    last_error = f"{endpoint[:64]}: slot migrating"
                    redirected = True  # same node again, not a failure of this node
                    sleep_first = True
                elif resp.code == kv_pb2.NOT_LEADER:
                    last_error = f"{endpoint[:64]}: not leader"
                    hint = resp.leader_address
                    # Hints are trusted (same trust domain); a hostile server could steer the client.
                    if (
                        _plausible(hint)
                        and hint != endpoint
                        and (hint in endpoints or len(endpoints) < self._initial + MAX_HINTED_ENDPOINTS)
                    ):
                        if hint not in endpoints:
                            endpoints.append(hint)
                            with self._lock:
                                if hint not in self._endpoints:
                                    self._endpoints.append(hint)
                        index = endpoints.index(hint)
                        redirected = True
                        redirects += 1
                        # 2nd+ redirect or an already tried target: back off, else mutual redirects spin.
                        sleep_first = redirects >= 2 or hint in tried
                else:
                    last_error = f"{endpoint[:64]}: timeout or unavailable"
                    maybe_applied = True
            if not redirected:
                redirects = 0
                index = (index + 1) % len(endpoints)
                failures_in_pass += 1
                if failures_in_pass >= len(endpoints):
                    failures_in_pass = 0
                    sleep_first = True
            now = time.monotonic()
            if now >= end:
                break
            if sleep_first:
                time.sleep(min(backoff, end - now))
                backoff = min(backoff * 2, 0.5)
        raise KvError(f"request failed after retries; last error: {last_error[:200]}; endpoints tried: {' '.join(t[:64] for t in tried)}")
