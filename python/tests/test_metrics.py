"""StatusInfo.metrics and `python -m kvclient metrics` against the in-process fake service."""
import re
from typing import Any

import pytest
from kvclient import KvClient
from kvclient.__main__ import main
from kvclient.client import kv_pb2
from test_client import closed_port, start  # noqa: F401  (start is a fixture)

COUNTERS = [
    "puts_ok", "gets_ok", "deletes_ok", "client_unavailable", "client_timeouts", "client_not_leader",
    "client_invalid", "client_wrong_shard", "client_migrating", "admin_calls_ok", "admin_calls_denied", "elections_started", "elections_won", "pre_votes_started",
    "snapshots_taken", "snapshots_failed", "snapshots_installed", "entries_applied", "snapshot_index",
    "last_applied", "log_entries", "store_keys", "store_bytes",
]
BOUNDS = ["1000", "5000", "20000", "100000", "500000", "inf"]
OPS = ["put", "get", "delete"]


def status_with_metrics(**fields: Any) -> Any:
    metrics_cls = getattr(kv_pb2, "Metrics", None)
    if metrics_cls is None:
        pytest.fail("proto/kv.proto has no Metrics message")
    return kv_pb2.StatusResponse(
        code=kv_pb2.OK, node_id=7, role="leader", term=3, leader_id=7, metrics=metrics_cls(**fields)
    )


def test_metrics_message_is_decoded_into_status_info(start: Any) -> None:  # noqa: F811
    fake, addr = start()
    fake.status_response = status_with_metrics(
        puts_ok=12, gets_ok=5, deletes_ok=2, client_not_leader=4, elections_won=1, snapshot_index=30,
        store_keys=9, store_bytes=1234,
        put_latency_buckets=[3, 4, 5, 0, 0, 0], put_latency_sum_us=45678, put_latency_count=12,
        get_latency_buckets=[5, 0, 0, 0, 0, 0], get_latency_sum_us=500, get_latency_count=5,
        delete_latency_buckets=[1, 1, 0, 0, 0, 0], delete_latency_sum_us=900, delete_latency_count=2,
    )
    info = KvClient([addr]).status(addr)
    assert (info.node_id, info.role, info.term) == (7, "leader", 3)  # existing fields unchanged
    assert hasattr(info, "metrics"), "StatusInfo has no metrics"
    m = info.metrics
    assert (m["puts_ok"], m["gets_ok"], m["deletes_ok"]) == (12, 5, 2)
    assert (m["client_not_leader"], m["elections_won"], m["snapshot_index"]) == (4, 1, 30)
    assert (m["store_keys"], m["store_bytes"]) == (9, 1234)
    assert m["put_latency_buckets"] == [3, 4, 5, 0, 0, 0]
    assert (m["put_latency_sum_us"], m["put_latency_count"]) == (45678, 12)
    assert len(m["get_latency_buckets"]) == len(m["delete_latency_buckets"]) == 6
    assert m["delete_latency_sum_us"] == 900
    assert all(isinstance(v, int) for k, v in m.items() if not k.endswith("_buckets"))
    assert all(isinstance(v, list) for k, v in m.items() if k.endswith("_buckets"))


def test_status_of_an_old_server_without_metrics_decodes_to_zeros(start: Any) -> None:  # noqa: F811
    _, addr = start()  # the default fake Status reply sets no metrics field
    info = KvClient([addr]).status(addr)
    assert (info.node_id, info.role) == (7, "leader")
    assert hasattr(info, "metrics"), "StatusInfo has no metrics"
    for name in COUNTERS:
        assert info.metrics[name] == 0, name
    for op in OPS:
        assert info.metrics[f"{op}_latency_buckets"] == [0] * 6, op
        assert info.metrics[f"{op}_latency_sum_us"] == 0
        assert info.metrics[f"{op}_latency_count"] == 0


def test_cli_metrics_prints_one_name_value_line_per_metric(start: Any, capsys: Any) -> None:  # noqa: F811
    fake, addr = start()
    fake.status_response = status_with_metrics(
        puts_ok=12, store_bytes=1234, put_latency_buckets=[3, 4, 5, 0, 0, 1], put_latency_sum_us=45678,
        put_latency_count=13,
    )
    assert main(["--endpoints", addr, "--timeout-ms", "300", "metrics"]) == 0
    out = capsys.readouterr().out
    lines = out.splitlines()
    assert lines, "no output"
    assert all(re.fullmatch(re.escape(addr) + r" [a-z_0-9]+=\d+", line) for line in lines), out
    values = {line.split(" ", 1)[1].split("=")[0]: int(line.rsplit("=", 1)[1]) for line in lines}
    assert values["puts_ok"] == 12
    assert values["store_bytes"] == 1234
    for name in COUNTERS:
        assert name in values, name
    for op in OPS:
        for bound in BOUNDS:
            assert f"{op}_latency_us_le_{bound}" in values, (op, bound)
        assert f"{op}_latency_sum_us" in values
        assert f"{op}_latency_count" in values
    assert [values[f"put_latency_us_le_{b}"] for b in BOUNDS] == [3, 4, 5, 0, 0, 1]
    assert values["put_latency_sum_us"] == 45678
    assert values["put_latency_count"] == 13
    assert f"{addr} puts_ok=12" in lines


def test_cli_metrics_on_an_old_server_prints_zeros(start: Any, capsys: Any) -> None:  # noqa: F811
    _, addr = start()
    assert main(["--endpoints", addr, "--timeout-ms", "300", "metrics"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert f"{addr} puts_ok=0" in lines
    assert f"{addr} put_latency_us_le_inf=0" in lines
    assert all(line.endswith("=0") for line in lines)


def test_cli_metrics_exit_codes(start: Any, capsys: Any) -> None:  # noqa: F811
    fake, addr = start()
    fake.status_response = status_with_metrics(puts_ok=1)
    dead = closed_port()
    assert main(["--endpoints", f"{addr},{dead}", "--timeout-ms", "300", "metrics"]) == 0
    captured = capsys.readouterr()
    assert f"{addr} puts_ok=1" in captured.out
    assert dead not in captured.out
    assert dead in captured.err
    assert main(["--endpoints", dead, "--timeout-ms", "100", "metrics"]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "no endpoint reachable" in captured.err


def test_cli_status_output_has_no_metrics(start: Any, capsys: Any) -> None:  # noqa: F811
    _, addr = start()
    assert main(["--endpoints", addr, "--timeout-ms", "300", "status"]) == 0
    out = capsys.readouterr().out
    assert out == f"{addr} node=7 role=leader term=3 leader=7 commit=0 last_log=0 shard=0/1\n"


def test_cli_metrics_takes_no_arguments() -> None:
    with pytest.raises(SystemExit) as exc:
        main(["--endpoints", "a:1", "metrics", "extra"])
    assert exc.value.code == 2
