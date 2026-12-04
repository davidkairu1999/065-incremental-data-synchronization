"""Fixed commands for owned source mutations and incremental replica synchronization."""

import argparse
import json
import sys

from .core import (
    SyncError,
    initialize_replica,
    initialize_source,
    mutate,
    reconcile,
    records,
    status,
    synchronize,
)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("init-source", "init-replica", "mutate", "sync", "status", "reconcile", "records"):
        command = commands.add_parser(name)
        if name == "records":
            command.add_argument("--db", required=True)
        else:
            command.add_argument("--source", required=True)
        if name in ("init-replica", "sync", "status", "reconcile"):
            command.add_argument("--replica", required=True)
        if name == "mutate":
            command.add_argument(
                "--operation", required=True, choices=("insert", "update", "delete")
            )
            command.add_argument("--id", required=True)
            command.add_argument("--name")
            command.add_argument("--amount-cents", type=int)
            command.add_argument("--fail-after-journal", action="store_true")
        if name == "sync":
            command.add_argument("--batch-size", type=int, default=100)
            command.add_argument("--fail-after", type=int)
    args = parser.parse_args(argv)
    try:
        if args.command == "init-source":
            result = initialize_source(args.source)
        elif args.command == "init-replica":
            result = initialize_replica(args.source, args.replica)
        elif args.command == "mutate":
            result = mutate(
                args.source,
                args.operation,
                args.id,
                args.name,
                args.amount_cents,
                args.fail_after_journal,
            )
        elif args.command == "sync":
            result = synchronize(args.source, args.replica, args.batch_size, args.fail_after)
        elif args.command == "status":
            result = status(args.source, args.replica)
        elif args.command == "reconcile":
            result = reconcile(args.source, args.replica)
        else:
            result = records(args.db)
    except SyncError as exc:
        print(json.dumps({"error": str(exc)}, sort_keys=True), file=sys.stderr)
        return 2
    print(json.dumps(result, indent=2, sort_keys=True))
    return 1 if args.command == "reconcile" and not result["equivalent"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
