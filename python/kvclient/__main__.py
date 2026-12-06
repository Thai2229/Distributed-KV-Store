"""CLI: python -m kvclient --endpoints a,b,c put|get|delete|status|metrics. Exit codes match kvctl."""
import argparse
import os
import sys
from collections.abc import Sequence
from typing import Any

from .client import KvClient, KvError

BOUNDS = ["1000", "5000", "20000", "100000", "500000", "inf"]


class Once(argparse.Action):
    def __call__(self, parser: argparse.ArgumentParser, namespace: argparse.Namespace, values: Any,
                 option_string: str | None = None) -> None:
        if getattr(self, "seen", False):
            parser.error(f"{option_string} given more than once")
        self.seen = True
        setattr(namespace, self.dest, values)


class Parser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        self.print_usage(sys.stderr)
        self.exit(2, f"kvclient: {message}\n")


def build_parser() -> argparse.ArgumentParser:
    parser = Parser(prog="kvclient", allow_abbrev=False)
    parser.add_argument("--endpoints", action=Once, required=True, help="host:port,host:port,...")
    parser.add_argument("--timeout-ms", action=Once, type=int, default=1000)
    sub = parser.add_subparsers(dest="command", required=True)
    put = sub.add_parser("put")
    put.add_argument("key")
    put.add_argument("value")
    sub.add_parser("get").add_argument("key")
    sub.add_parser("delete").add_argument("key")
    sub.add_parser("status")
    sub.add_parser("metrics")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    endpoints = args.endpoints.split(",")
    if "" in endpoints or not 1 <= args.timeout_ms <= 600000:
        parser.error("invalid --endpoints or --timeout-ms")
    timeout = args.timeout_ms / 1000
    client = KvClient(endpoints, timeout, timeout * 5)
    if args.command in ("status", "metrics"):
        failures = 0
        for endpoint in endpoints:
            try:
                s = client.status(endpoint)
            except KvError as e:
                print(f"{endpoint} error: {e}", file=sys.stderr)
                failures += 1
                continue
            if args.command == "metrics":
                for name, value in s.metrics.items():
                    if isinstance(value, list):
                        for bound, count in zip(BOUNDS, value, strict=True):
                            print(f"{endpoint} {name.replace('_buckets', '_us_le_')}{bound}={count}")
                    else:
                        print(f"{endpoint} {name}={value}")
                continue
            print(f"{endpoint} node={s.node_id} role={s.role} term={s.term} leader={s.leader_id} "
                  f"commit={s.commit_index} last_log={s.last_log_index}")
        if failures == len(endpoints):
            print("kvclient: no endpoint reachable", file=sys.stderr)
            return 1
        return 0
    try:
        if args.command == "put":
            client.put(os.fsencode(args.key), os.fsencode(args.value))
            print("OK")
        elif args.command == "get":
            result = client.get(os.fsencode(args.key))
            if not result.found:
                print("(not found)", file=sys.stderr)
                return 3
            sys.stdout.flush()
            sys.stdout.buffer.write(result.value + b"\n")
            sys.stdout.buffer.flush()
        else:
            result = client.delete(os.fsencode(args.key))
            if result.existed:
                print("deleted")
            elif result.retried:
                print("not found (possibly deleted by an earlier attempt)")
            else:
                print("not found")
    except KvError as e:
        print(f"kvclient: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
