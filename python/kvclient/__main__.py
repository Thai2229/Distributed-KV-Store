"""CLI: python -m kvclient --endpoints a,b,c put|get|delete|status. Exit codes match kvctl."""
import argparse
import sys
from collections.abc import Sequence

from .client import KvClient, KvError


class Parser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        self.print_usage(sys.stderr)
        self.exit(2, f"kvclient: {message}\n")


def build_parser() -> argparse.ArgumentParser:
    parser = Parser(prog="kvclient")
    parser.add_argument("--endpoints", required=True, help="host:port,host:port,...")
    parser.add_argument("--timeout-ms", type=int, default=1000)
    sub = parser.add_subparsers(dest="command", required=True)
    put = sub.add_parser("put")
    put.add_argument("key")
    put.add_argument("value")
    sub.add_parser("get").add_argument("key")
    sub.add_parser("delete").add_argument("key")
    sub.add_parser("status")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    endpoints = args.endpoints.split(",")
    if "" in endpoints or not 1 <= args.timeout_ms <= 600000:
        parser.error("invalid --endpoints or --timeout-ms")
    timeout = args.timeout_ms / 1000
    client = KvClient(endpoints, timeout, timeout * 5)
    if args.command == "status":
        failures = 0
        for endpoint in endpoints:
            try:
                s = client.status(endpoint)
            except KvError as e:
                print(f"{endpoint} error: {e}", file=sys.stderr)
                failures += 1
                continue
            print(f"{endpoint} node={s.node_id} role={s.role} term={s.term} leader={s.leader_id} "
                  f"commit={s.commit_index} last_log={s.last_log_index}")
        if failures == len(endpoints):
            print("kvclient: no endpoint reachable", file=sys.stderr)
            return 1
        return 0
    try:
        if args.command == "put":
            client.put(args.key, args.value)
            print("OK")
        elif args.command == "get":
            result = client.get(args.key)
            if not result.found:
                print("(not found)", file=sys.stderr)
                return 3
            print(result.value.decode(errors="replace"))
        else:
            result = client.delete(args.key)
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
