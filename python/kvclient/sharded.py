"""Shard routing with a per-slot (owner, ver) cache, mirroring the C++ ShardMap and ShardedClient."""
import threading
import time
from collections.abc import Callable, Sequence
from dataclasses import replace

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
    WRONG_SHARD hint (owner other than the answering shard, 1 <= ver <= 2^40) moves one slot if its
    version is newer; a stale one is retried on the same shard after a 50..500 ms backoff. With no
    usable hint the answering shard's tables are re-read with GetSlotMap, once per call. A write answered WRONG_SHARD or MIGRATING was not applied, so the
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
        self._ver = [1] * SLOTS  # ver 1 = the static map; a hint with ver 1 can never correct it

    def __enter__(self) -> "ShardedClient":  # noqa: PYI034
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        for client in self._clients:
            client.close()

    def _learn(self, slot: int, asked: int, owner: int, ver: int) -> bool:
        """Take a validated hint if newer than the cache. True also if another thread already moved the slot."""
        with self._lock:
            if self._owner[slot] != asked:
                return True
            if ver <= self._ver[slot]:
                return False
            self._owner[slot] = owner
            self._ver[slot] = ver
            return True

    def _refresh(self, slot: int, shard: int, end: float) -> bool:
        """Merge the tables of the answering shard's nodes by highest ver; True if this slot's route changed."""
        best = [(0, 0)] * SLOTS
        for endpoint in self._shards[shard]:
            if time.monotonic() >= end:
                break
            try:
                table = self._clients[shard].get_slot_map(endpoint)
            except KvError:
                continue
            if len(table) != SLOTS or not all(o < len(self._clients) and 1 <= v <= MAX_VER for o, v in table):
                continue  # a node with a malformed table is skipped whole
            best = [max(old, new, key=lambda t: t[1]) for old, new in zip(best, table, strict=True)]
        with self._lock:
            before = (self._owner[slot], self._ver[slot])
            for i, (owner, ver) in enumerate(best):
                if ver > self._ver[i]:
                    self._owner[i] = owner
                    self._ver[i] = ver
            return (self._owner[slot], self._ver[slot]) != before

    def _route(self, key: str | bytes, op: Callable[[KvClient], Result]) -> Result:
        slot = slot_of(_bytes(key))
        end = time.monotonic() + self._retry_deadline
        backoff = 0.05
        retried = False
        refreshed = False
        for hop in range(MAX_REDIRECTS + 1):
            with self._lock:
                asked = self._owner[slot]
            try:
                result = op(self._clients[asked])
            except WrongShard as e:
                retried = retried or e.retried
                e.retried = retried
                now = time.monotonic()
                if hop >= MAX_REDIRECTS or now >= end:
                    raise
                if e.owner_shard < len(self._clients) and e.owner_shard != asked and 1 <= e.owner_ver <= MAX_VER:
                    if not self._learn(slot, asked, e.owner_shard, e.owner_ver):
                        # Stale hint from a lagging replica: ask the same shard again after a pause.
                        time.sleep(min(backoff, end - now))
                        backoff = min(backoff * 2, 0.5)
                    continue
                if refreshed or not self._refresh(slot, asked, end):
                    raise
                refreshed = True
            else:
                if retried:
                    return replace(result, retried=True)
                return result
        raise AssertionError("unreachable: the last hop re-raises")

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
