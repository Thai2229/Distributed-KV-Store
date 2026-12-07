"""Shard routing with a per-slot (owner, ver) cache, mirroring the C++ ShardMap and ShardedClient."""
import threading
import time
from collections.abc import Callable, Sequence

from .client import KvClient, KvError, Result, StatusInfo, WrongShard, _bytes

SLOTS = 256
MAX_SPEC_LENGTH = 4096
MAX_SHARDS = 64
MAX_ENDPOINTS_PER_SHARD = 16
MAX_REDIRECTS = 8  # WRONG_SHARD answers followed per operation
MAX_VER = 2**40  # larger versions in hints or tables are treated as hostile


def _valid_endpoint(endpoint: str) -> bool:
    """host:port, non-empty host, port 1..65535 in ASCII digits without leading zero, no bytes <= 0x20 or 0x7f."""
    host, colon, port = endpoint.partition(":")
    return (
        all(ord(c) > 0x20 and ord(c) != 0x7F for c in endpoint)
        and colon == ":"
        and bool(host)
        and port.isascii()
        and port.isdigit()
        and port[0] != "0"
        and len(port) <= 5
        and int(port) <= 65535
    )


def parse_shards(spec: str) -> list[list[str]]:
    """Parse "0=h:p,h:p;1=h:p" with the same strict rules as ShardMap::Parse. Raises ValueError."""
    segments = spec.split(";")
    if not spec or len(spec.encode("utf-8", "surrogateescape")) > MAX_SPEC_LENGTH or len(segments) > MAX_SHARDS:
        raise ValueError("invalid shard spec")
    seen: set[str] = set()
    shards: list[list[str]] = []
    for i, segment in enumerate(segments):
        shard_id, eq, rest = segment.partition("=")
        endpoints = rest.split(",")
        if (
            eq != "="
            or "=" in rest
            or shard_id != str(i)
            or len(endpoints) > MAX_ENDPOINTS_PER_SHARD
            or not all(_valid_endpoint(e) for e in endpoints)
            or seen.intersection(endpoints)
            or len(set(endpoints)) != len(endpoints)
        ):
            raise ValueError(f"invalid shard spec in segment {i}")
        seen.update(endpoints)
        shards.append(endpoints)
    return shards


def slot_of(key: bytes) -> int:
    """FNV-1a 64 over the key bytes, modulo 256."""
    h = 14695981039346656037
    for b in key:
        h = ((h ^ b) * 1099511628211) & 0xFFFFFFFFFFFFFFFF
    return h % SLOTS


def shard_of_slot(slot: int, count: int) -> int:
    return ((slot + 1) * count - 1) // SLOTS


def shard_of(key: bytes, count: int) -> int:
    return shard_of_slot(slot_of(key), count)


class ShardedClient:
    """One KvClient per shard; each call goes to the shard that owns the key's slot.

    The owner of each slot is cached with its version, starting from the static assignment. A
    WRONG_SHARD hint moves one slot if its version is newer; with no usable hint the tables are
    re-read with GetSlotMap. A write answered WRONG_SHARD or MIGRATING was not applied, so the
    retry is safe; timed-out writes stay indeterminate as in KvClient.
    """

    def __init__(
        self,
        shards: str | Sequence[Sequence[str]],
        rpc_timeout: float = 1.0,
        retry_deadline: float = 10.0,
    ) -> None:
        if isinstance(shards, str):
            shards = parse_shards(shards)
        if not shards or any(not endpoints for endpoints in shards):
            raise ValueError("ShardedClient needs endpoints for every shard")
        self._shards = [list(endpoints) for endpoints in shards]
        self._clients = [KvClient(endpoints, rpc_timeout, retry_deadline) for endpoints in self._shards]
        self._retry_deadline = retry_deadline
        self._lock = threading.Lock()
        self._owner = [shard_of_slot(slot, len(self._shards)) for slot in range(SLOTS)]
        self._ver = [0] * SLOTS

    def __enter__(self) -> "ShardedClient":  # noqa: PYI034
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        for client in self._clients:
            client.close()

    def _update(self, slot: int, owner: int, ver: int) -> bool:
        """Take (owner, ver) for this slot only if it is plausible and newer than the cache."""
        if owner >= len(self._clients) or ver > MAX_VER:
            return False
        with self._lock:
            if ver <= self._ver[slot]:
                return False
            self._owner[slot] = owner
            self._ver[slot] = ver
            return True

    def _refresh(self) -> None:
        """Merge every shard's local table per slot by highest ver; unreachable shards are skipped."""
        for client, endpoints in zip(self._clients, self._shards, strict=True):
            for endpoint in endpoints:
                try:
                    table = client.get_slot_map(endpoint)
                except KvError:
                    continue
                if len(table) == SLOTS:
                    for slot, (owner, ver) in enumerate(table):
                        self._update(slot, owner, ver)
                break

    def _route(self, key: str | bytes, op: Callable[[KvClient], Result]) -> Result:
        slot = slot_of(_bytes(key))
        end = time.monotonic() + self._retry_deadline
        for _ in range(MAX_REDIRECTS + 1):
            with self._lock:
                client = self._clients[self._owner[slot]]
            try:
                return op(client)
            except WrongShard as e:
                if time.monotonic() >= end:
                    raise
                if not self._update(slot, e.owner_shard, e.owner_ver):
                    self._refresh()
        raise KvError(f"too many redirects for slot {slot}: the shards disagree about its owner")

    def put(self, key: str | bytes, value: str | bytes) -> Result:
        return self._route(key, lambda c: c.put(key, value))

    def get(self, key: str | bytes) -> Result:
        return self._route(key, lambda c: c.get(key))

    def delete(self, key: str | bytes) -> Result:
        return self._route(key, lambda c: c.delete(key))

    def status(self) -> list[list[StatusInfo]]:
        """One list per shard, one entry per endpoint; an unreachable node has ok=False and error set."""
        all_status = []
        for client, endpoints in zip(self._clients, self._shards, strict=True):
            nodes = []
            for endpoint in endpoints:
                try:
                    nodes.append(client.status(endpoint))
                except KvError as e:
                    nodes.append(StatusInfo(0, "", 0, -1, 0, 0, ok=False, error=str(e)))
            all_status.append(nodes)
        return all_status
