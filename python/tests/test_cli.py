import os
from typing import Any

import pytest
from kvclient.__main__ import main
from test_client import closed_port, start  # noqa: F401  (start is a fixture)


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


def test_non_utf8_argv_and_raw_get_output(start: Any, capfdbinary: Any) -> None:  # noqa: F811
    fake, addr = start()
    base = ["--endpoints", addr, "--timeout-ms", "300"]
    key = os.fsdecode(b"k\xff")  # what Python makes of non-UTF-8 argv bytes
    fake.data[b"k\xff"] = b"v\xfe\x80"
    capfdbinary.readouterr()
    assert main([*base, "get", key]) == 0
    assert capfdbinary.readouterr().out == b"v\xfe\x80\n"
    assert main([*base, "put", key, os.fsdecode(b"\xc3")]) == 0
    assert fake.data[b"k\xff"] == b"\xc3"


@pytest.mark.parametrize("argv", [["--endpoints", "a:1", "--endpoints", "b:1", "get", "k"],
                                  ["--endpoints", "a:1", "--timeout-ms", "5", "--timeout-ms", "6", "get", "k"],
                                  ["--endp", "a:1", "get", "k"]])
def test_repeated_or_abbreviated_options_exit_2(argv: list[str]) -> None:
    with pytest.raises(SystemExit) as exc:
        main(argv)
    assert exc.value.code == 2
