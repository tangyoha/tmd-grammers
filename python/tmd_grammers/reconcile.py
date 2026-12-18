"""Offline delivery reconciliation. Never starts Telegram or retries a write."""
import argparse
import json
import sqlite3
from pathlib import Path
from .journal import Journal
from .protocol import UserError


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("--operation")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--confirmed", nargs="+", type=int, metavar="DESTINATION_ID")
    group.add_argument(
        "--verified-absent",
        action="store_true",
        help="Allow the next explicit run to retry after checking no member was sent",
    )
    args = parser.parse_args()
    if not args.database.is_file() or bool(args.operation) != bool(
        args.verified_absent or args.confirmed
    ):
        parser.error("Use an existing database and pair --operation with one decision")
    try:
        _run(args)
    except UserError as exc:
        parser.error(str(exc))
    except (OSError, sqlite3.Error) as exc:
        parser.error("Cannot use delivery journal (" + type(exc).__name__ + ")")


def _run(args):
    journal = Journal(args.database)
    try:
        if args.operation:
            journal.reconcile(
                args.operation,
                confirmed=args.confirmed,
                verified_absent=args.verified_absent,
            )
        for item in journal.unresolved():
            print(json.dumps(item))
    finally:
        journal.close()


if __name__ == "__main__":
    main()
