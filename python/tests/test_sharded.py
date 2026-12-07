"""ShardedClient, parse_shards and the --shards CLI against fake servers."""
import time
from concurrent import futures
from typing import Any

import pytest
from kvclient import ShardedClient, WrongShard
from kvclient.__main__ import main
from kvclient.client import KvClient, KvError, kv_pb2
from kvclient.sharded import (
    MAX_REDIRECTS,
    SLOTS,
    parse_shards,
    shard_of,
    shard_of_slot,
    slot_of,
)
from test_client import Fake, closed_port, start  # noqa: F401  (start is a fixture)

# Same table as RejectsMalformed in tests/shard_map_test.cpp, plus non-ASCII digits.
BAD = [
    "", "0=", "0=a:1;", ";0=a:1", "0=a:1;;1=b:2", "0=a:1,", "0=,a:1", "0=a:1,,b:2", "a:1",
    "0=[::1]:5000", "0=[2001:db8::1]:9000", "=a:1", "0a:1", "0=a:1=b:2", "1=a:1", "0=a:1;2=b:2",
    "1=a:1;0=b:2", "0=a:1;0=b:2", "00=a:1", "+0=a:1", "-0=a:1", "x=a:1", "0=a", "0=a:", "0=:1",
    "0=a:0", "0=a:65536", "0=a:99999999999999999999", "0=a:-1", "0=a:+1", "0=a:1x", "0=a:1:2",
    "0=a b:1", "0= a:1", "0=a:1 ", "0=a:1\n", "0=a\t:1", "0=a\0b:1", "0=a\x01:1", "0=a\x7f:1",
    "0=a:1,a:1", "0=a:1;1=a:1", "0=a:1,b:2;1=c:3,b:2", "0=a:01", "0=a:\u0661", "\u0660=a:1",
]


def spec_for(n: int) -> str:
    return ";".join(f"{i}=h{i}:{1000 + i}" for i in range(n))


def padded(n: int) -> str:
    return "0=" + "h" * (n - 4) + ":1"


@pytest.mark.parametrize("spec", BAD)
def test_parse_rejects_malformed(spec: str) -> None:
    with pytest.raises(ValueError):
        parse_shards(spec)


def test_parse_accepts_and_bounds() -> None:
    assert parse_shards("0=a:1,b:2,c:3;1=d:4,e:5,f:65535") == [["a:1", "b:2", "c:3"], ["d:4", "e:5", "f:65535"]]
    assert len(parse_shards(spec_for(64))) == 64
    assert len(parse_shards(padded(4096))) == 1
    for spec in (spec_for(65), padded(4097), "0=" + ",".join(f"h{i}:1" for i in range(17))):
        with pytest.raises(ValueError):
            parse_shards(spec)
    assert len(parse_shards("0=" + ",".join(f"h{i}:1" for i in range(16)))[0]) == 16
    # bytes >= 0x80 in a host are accepted, like the C++ parser (surrogate escapes are raw bytes)
    assert parse_shards("0=\u00e9:1,\u00e9:2") == [["\u00e9:1", "\u00e9:2"]]
    assert parse_shards("0=\udcffh:1") == [["\udcffh:1"]]


def test_slot_vectors_match_cpp() -> None:
    vectors = {b"": 37, b"a": 140, b"foo": 119, b"greeting": 246, b"k\xffz": 143, b"x" * 1024: 37}
    for key, slot in vectors.items():
        assert slot_of(key) == slot


def test_shard_of_matches_range_formula() -> None:
    for n in range(1, 65):
        for i in range(n):
            for slot in range(i * 256 // n, (i + 1) * 256 // n):
                assert shard_of_slot(slot, n) == i
    assert shard_of(b"greeting", 5) == shard_of_slot(246, 5)


def make_cluster(start: Any, n: int) -> tuple[list[Fake], str]:  # noqa: F811
    started = [start() for _ in range(n)]
    return [f for f, _ in started], ";".join(f"{i}={a}" for i, (_, a) in enumerate(started))


@pytest.mark.parametrize("n", [2, 3])
def test_routing_reaches_only_owner(start: Any, n: int) -> None:  # noqa: F811
    fakes, spec = make_cluster(start, n)
    with ShardedClient(spec, rpc_timeout=1) as client:
        for i in range(200):
            key = f"key-{i}".encode()
            client.put(key, b"v")
            assert client.get(key).value == b"v"
        for i in range(200):
            key = f"key-{i}".encode()
            for shard, fake in enumerate(fakes):
                assert (key in fake.data) == (shard == shard_of(key, n))
        assert client.delete(b"key-0").existed


def test_down_shard_fails_only_its_keys(start: Any) -> None:  # noqa: F811
    _, addr = start()
    with ShardedClient([[addr], [closed_port()]], rpc_timeout=0.1, retry_deadline=0.3) as client:
        for key in (f"k{i}".encode() for i in range(40)):
            if shard_of(key, 2) == 0:
                client.put(key, b"v")
            else:
                with pytest.raises(KvError):
                    client.put(key, b"v")


def test_wrong_shard_fails_fast_on_plain_client(start: Any) -> None:  # noqa: F811
    fake, addr = start()
    fake.handler = lambda r: kv_pb2.PutResponse(code=kv_pb2.WRONG_SHARD)
    with KvClient([addr]) as client, pytest.raises(KvError, match="wrong shard"):
        client.put(b"k", b"v")
    assert fake.calls == 1


def test_status_per_shard_with_dead_node(start: Any) -> None:  # noqa: F811
    fake, addr = start()
    fake.shard = (1, 0)
    with ShardedClient([[addr, closed_port()]], rpc_timeout=0.2) as client:
        (nodes,) = client.status()
    assert nodes[0].ok
    assert nodes[0].shard_id == 1
    assert nodes[0].shard_count == 1  # 0 from an old server means one shard
    assert not nodes[1].ok
    assert nodes[1].error


def test_empty_shard_rejected() -> None:
    with pytest.raises(ValueError):
        ShardedClient([[]])


def test_cli_routing_and_status(start: Any, capsys: Any) -> None:  # noqa: F811
    fakes, spec = make_cluster(start, 2)
    base = ["--shards", spec, "--timeout-ms", "300"]
    assert main([*base, "put", "greeting", "hi"]) == 0
    assert fakes[shard_of(b"greeting", 2)].data == {b"greeting": b"hi"}
    assert main([*base, "get", "nope"]) == 3
    capsys.readouterr()
    assert main([*base, "status"]) == 0
    out = capsys.readouterr().out.splitlines()
    assert [out[0], out[2]] == ["shard 0", "shard 1"]
    assert out[1].endswith(" shard=0/1")
    assert out[3].endswith(" shard=0/1")
    dead = f"{spec.split(';')[0]};1={closed_port()}"
    assert main(["--shards", dead, "--timeout-ms", "100", "status"]) == 1


@pytest.mark.parametrize(
    ("argv", "message"),
    [
        (["--endpoints", "a:1", "--shards", "0=a:1", "get", "k"], "both"),
        (["--shards", "0=a:1;2=b:1", "get", "k"], "invalid --shards"),
        (["--shards", "0=a:1", "--shards", "0=b:1", "get", "k"], "more than once"),
    ],
)
def test_cli_usage_errors(argv: list[str], message: str, capsys: Any) -> None:
    with pytest.raises(SystemExit) as exc:
        main(argv)
    assert exc.value.code == 2
    assert message in capsys.readouterr().err


# --- dynamic routing: hints, MIGRATING, GetSlotMap refresh ---

REPLY = {
    kv_pb2.PutRequest: kv_pb2.PutResponse,
    kv_pb2.GetRequest: kv_pb2.GetResponse,
    kv_pb2.DeleteRequest: kv_pb2.DeleteResponse,
}


def reply(request: Any, code: int, **fields: Any) -> Any:
    return REPLY[type(request)](code=code, **fields)


def wrong(owner: int, ver: int) -> Any:
    return lambda r: reply(r, kv_pb2.WRONG_SHARD, owner_shard=owner, owner_ver=ver)


def key_in_shard(shard: int, skip: int = 0) -> bytes:
    keys = [k for k in (f"key-{i}".encode() for i in range(500)) if shard_of(k, 2) == shard]
    return keys[skip]


def test_follows_hint_and_caches_slot(start: Any) -> None:  # noqa: F811
    fakes, spec = make_cluster(start, 2)
    fakes[0].handler = wrong(1, 2)
    key = key_in_shard(0)
    with ShardedClient(spec) as client:
        client.put(key, b"v")
        client.put(key, b"w")
        assert client.get(key).value == b"w"
    assert fakes[1].data == {key: b"w"}
    assert fakes[0].calls == 1  # the cache sends later calls straight to the new owner


def test_older_hint_is_ignored(start: Any) -> None:  # noqa: F811
    fakes, spec = make_cluster(start, 2)
    key = key_in_shard(0)
    fakes[0].handler = wrong(1, 5)
    with ShardedClient(spec) as client:
        client.put(key, b"v")
        fakes[1].handler = lambda r: wrong(0, 3)(r) if fakes[1].calls == 2 else None  # lagging follower
        client.put(key, b"w")
    assert fakes[1].data == {key: b"w"}
    assert fakes[0].calls == 1  # slot stayed on shard 1
    assert fakes[1].calls == 3  # stale hint: asked the same shard again, no GetSlotMap
    assert fakes[0].slot_map_calls == fakes[1].slot_map_calls == 0


@pytest.mark.parametrize("hint", [(99, 5), (1, 2**40 + 1), (1, 0), (0, 5)])
def test_hostile_hints_do_not_poison_other_slots(start: Any, hint: tuple[int, int]) -> None:  # noqa: F811
    fakes, spec = make_cluster(start, 2)
    victim, other = key_in_shard(0), key_in_shard(0, skip=1)
    assert slot_of(victim) != slot_of(other)
    fakes[0].handler = lambda r: wrong(*hint)(r) if r.key == victim else None
    with ShardedClient(spec, retry_deadline=2) as client:
        with pytest.raises(WrongShard, match="wrong shard"):
            client.put(victim, b"v")
        client.put(other, b"v")
    assert other in fakes[0].data
    assert not fakes[1].data
    assert fakes[1].slot_map_calls == 0  # refresh asks only the answering shard


def test_version_ceiling_is_accepted(start: Any) -> None:  # noqa: F811
    fakes, spec = make_cluster(start, 2)
    fakes[0].handler = wrong(1, 2**40)
    key = key_in_shard(0)
    with ShardedClient(spec) as client:
        client.put(key, b"v")
    assert fakes[1].data == {key: b"v"}


def test_stale_hint_backs_off_and_asks_same_shard_again(start: Any) -> None:  # noqa: F811
    fakes, spec = make_cluster(start, 2)
    fakes[0].handler = lambda r: wrong(1, 1)(r) if fakes[0].calls <= 2 else None  # ver 1 never beats the cache
    key = key_in_shard(0)
    began = time.monotonic()
    with ShardedClient(spec, retry_deadline=5) as client:
        client.put(key, b"v")
    assert time.monotonic() - began >= 0.14  # 50 ms then 100 ms
    assert fakes[0].data == {key: b"v"}
    assert fakes[0].calls == 3
    assert fakes[0].slot_map_calls == 0


def test_wrong_shard_keeps_retried_from_timed_out_attempt(start: Any) -> None:  # noqa: F811
    fakes, spec = make_cluster(start, 2)
    key = key_in_shard(0)

    def slow_then_wrong(r: Any) -> Any:
        if fakes[0].calls == 1:
            time.sleep(0.4)
            return None
        return wrong(1, 2)(r)

    fakes[0].handler = slow_then_wrong
    with ShardedClient(spec, rpc_timeout=0.1, retry_deadline=5) as client:
        assert client.delete(key).retried
        fakes[0].handler = lambda r: wrong(1, 3)(r)
        assert not client.delete(key).retried


def test_migrating_is_retried_on_same_shard(start: Any) -> None:  # noqa: F811
    fakes, spec = make_cluster(start, 2)
    key = key_in_shard(1)
    fakes[1].handler = lambda r: reply(r, kv_pb2.MIGRATING) if fakes[1].calls <= 2 else None
    with ShardedClient(spec, retry_deadline=5) as client:
        result = client.put(key, b"v")
    assert fakes[1].calls == 3
    assert not result.retried  # MIGRATING is a definite non-application
    assert fakes[1].data == {key: b"v"}


def test_migrating_stops_at_deadline(start: Any) -> None:  # noqa: F811
    fakes, spec = make_cluster(start, 2)
    fakes[0].handler = lambda r: reply(r, kv_pb2.MIGRATING)
    began = time.monotonic()
    with ShardedClient(spec, retry_deadline=0.5) as client, pytest.raises(KvError):
        client.get(key_in_shard(0))
    assert time.monotonic() - began < 3


def test_redirect_cap(start: Any) -> None:  # noqa: F811
    fakes, spec = make_cluster(start, 2)
    version = iter(range(2, 10_000))  # every hop is "newer": the shards disagree forever
    for shard, fake in enumerate(fakes):
        fake.handler = lambda r, s=shard: wrong(1 - s, next(version))(r)
    with ShardedClient(spec, retry_deadline=10) as client, pytest.raises(WrongShard, match="wrong shard"):
        client.put(key_in_shard(0), b"v")
    assert fakes[0].calls + fakes[1].calls == MAX_REDIRECTS + 1


def test_refresh_merges_nodes_of_answering_shard_by_highest_ver(start: Any) -> None:  # noqa: F811
    (a, addr_a), (b, addr_b), (c, addr_c) = start(), start(), start()
    spec = f"0={addr_a},{addr_b};1={addr_c}"
    key = key_in_shard(0)
    a.handler = lambda r: reply(r, kv_pb2.WRONG_SHARD)  # no usable hint
    a.slot_map = [(0, 2)] * SLOTS
    b.slot_map = [(1, 3)] * SLOTS
    c.slot_map = [(0, 9)] * SLOTS  # another shard is not asked
    with ShardedClient(spec) as client:
        client.put(key, b"v")
        client.put(key, b"w")
    assert c.data == {key: b"w"}
    assert a.calls == 1
    assert c.slot_map_calls == 0


def test_hint_naming_the_answering_shard_triggers_refresh(start: Any) -> None:  # noqa: F811
    fakes, spec = make_cluster(start, 2)
    key = key_in_shard(0)
    fakes[0].handler = wrong(0, 5)
    fakes[0].slot_map = [(1, 3)] * SLOTS
    with ShardedClient(spec) as client:
        client.put(key, b"v")
    assert fakes[1].data == {key: b"v"}
    assert fakes[0].slot_map_calls == 1


def test_invalid_slot_map_is_ignored(start: Any) -> None:  # noqa: F811
    fakes, spec = make_cluster(start, 2)
    fakes[0].handler = lambda r: reply(r, kv_pb2.WRONG_SHARD)
    for bad in ([(1, 3)] * 255, [(7, 3)] * SLOTS, [(1, 0)] * SLOTS, [(1, 2**40 + 1)] * SLOTS):
        fakes[0].slot_map = bad
        with ShardedClient(spec, retry_deadline=2) as client, pytest.raises(WrongShard):
            client.put(key_in_shard(0), b"v")
    assert fakes[0].calls == 4  # refreshed once per call, no retry on an unchanged route


def test_invalid_node_table_is_skipped_for_the_next_node(start: Any) -> None:  # noqa: F811
    (a, addr_a), (b, addr_b), (c, addr_c) = start(), start(), start()
    key = key_in_shard(0)
    a.handler = lambda r: reply(r, kv_pb2.WRONG_SHARD)
    a.slot_map = [(1, 3)] * 10
    b.slot_map = [(1, 3)] * SLOTS
    with ShardedClient(f"0={addr_a},{addr_b};1={addr_c}") as client:
        client.put(key, b"v")
    assert c.data == {key: b"v"}


def test_cache_is_thread_safe(start: Any) -> None:  # noqa: F811
    fakes, spec = make_cluster(start, 2)
    fakes[0].handler = wrong(1, 2)
    keys = [f"t-{i}".encode() for i in range(200)]
    with ShardedClient(spec) as client, futures.ThreadPoolExecutor(8) as pool:
        list(pool.map(lambda k: client.put(k, b"v"), keys))
        assert all(client.get(k).value == b"v" for k in keys)
    assert set(fakes[1].data) == set(keys)
    assert not fakes[0].data
