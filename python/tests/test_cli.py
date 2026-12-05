from typing import Any

import pytest
from test_client import closed_port, start  # noqa: F401  (start is a fixture)

from kvclient.__main__ import main


def test_exit_codes(start: Any, capsys: Any) -> None:  # noqa: F811
    _, addr = start()
    base = ["--endpoints", addr, "--timeout-ms", "300"]
    assert main([*base, "put", "k", "v"]) == 0
    assert main([*base, "get", "k"]) == 0
    assert capsys.readouterr().out.splitlines()[-1] == "v"
    assert main([*base, "delete", "k"]) == 0
    assert main([*base, "get", "k"]) == 3
    assert main([*base, "status"]) == 0
    assert "role=leader" in capsys.readouterr().out


def test_unreachable_exits_1() -> None:
    base = ["--endpoints", closed_port(), "--timeout-ms", "100"]
    assert main([*base, "get", "k"]) == 1
    assert main([*base, "status"]) == 1


@pytest.mark.parametrize(
    "argv",
    [["get", "k"], ["--endpoints", "a:1"], ["--endpoints", "a:1", "put", "k"], ["--endpoints", ",", "get", "k"]],
)
def test_usage_exits_2(argv: list[str]) -> None:
    with pytest.raises(SystemExit) as exc:
        main(argv)
    assert exc.value.code == 2
