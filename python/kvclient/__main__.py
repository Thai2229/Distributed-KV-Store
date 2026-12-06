"""CLI: python -m kvclient (--endpoints a,b,c | --shards "0=a,b;1=c,d") put|get|delete|status|metrics. Exit codes match kvctl."""
import argparse
import os
import sys
from collections.abc import Sequence
from typing import Any

from .client import KvError, StatusInfo
from .sharded import ShardedClient, parse_shards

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
    parser.add_argument("--endpoints", action=Once, help="host:port,host:port,...")
    parser.add_argument("--shards", action=Once, help='"0=host:port,host:port;1=host:port,..."')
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


def print_status(endpoint: str, s: StatusInfo) -> int:
    """Print one node line (errors to stderr); returns 1 if the node failed."""
    if not s.ok:
        print(f"{endpoint} error: {s.error}", file=sys.stderr)
        return 1
    print(f"{endpoint} node={s.node_id} role={s.role} term={s.term} leader={s.leader_id} "
          f"commit={s.commit_index} last_log={s.last_log_index} shard={s.shard_id}/{s.shard_count}")
    return 0


def print_metrics(endpoint: str, s: StatusInfo) -> int:
    """Print one node's metrics, one name=value per line; returns 1 if the node failed."""
    if not s.ok:
        print(f"{endpoint} error: {s.error}", file=sys.stderr)
        return 1
    for name, value in s.metrics.items():
        if isinstance(value, list):
            for bound, count in zip(BOUNDS, value, strict=True):
                print(f"{endpoint} {name.replace('_buckets', '_us_le_')}{bound}={count}")
        else:
            print(f"{endpoint} {name}={value}")
    return 0


def print_node(command: str, endpoint: str, s: StatusInfo) -> int:
    if command == "metrics":
        return print_metrics(endpoint, s)
    return print_status(endpoint, s)


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.endpoints is not None and args.shards is not None:
        parser.error("--endpoints and --shards cannot be used both at once")
    if args.endpoints is None and args.shards is None:
        parser.error("--endpoints (or --shards) is required")
    if not 1 <= args.timeout_ms <= 600000:
        parser.error("invalid --timeout-ms")
    timeout = args.timeout_ms / 1000
    if args.shards is not None:
        try:
            shards = parse_shards(args.shards)
        except ValueError:
            parser.error('invalid --shards: expected "0=host:port,...;1=host:port,..." with '
                         "consecutive shard ids, 1 to 64 shards and no duplicate endpoints")
    else:
        endpoints = args.endpoints.split(",")
        if "" in endpoints:
            parser.error("invalid --endpoints")
        shards = [endpoints]  # one shard routes every key to it
    client = ShardedClient(shards, timeout, timeout * 5)
    if args.command in ("status", "metrics"):
        dead_shard = False
        failures = 0
        total = 0
        for shard, nodes in enumerate(client.status()):
            if args.shards is not None:
                print(f"shard {shard}")
            shard_failures = 0
            for endpoint, node in zip(shards[shard], nodes, strict=True):
                shard_failures += print_node(args.command, endpoint, node)
            failures += shard_failures
            total += len(nodes)
            dead_shard = dead_shard or shard_failures == len(nodes)
        # A shard with no reachable node must not look healthy.
        if failures == total or dead_shard:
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
