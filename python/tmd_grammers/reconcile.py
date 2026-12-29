"""Offline delivery reconciliation. Never starts Telegram or retries a write."""

import argparse
import json
import sqlite3
from contextlib import closing
from pathlib import Path

from .journal import Journal
from .protocol import UserError


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("database", type=Path)
    parser.add_argument("--operation")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--confirmed", nargs="+", type=int, metavar="DESTINATION_ID")
    group.add_argument(
        "--verified-absent",
        action="store_true",
        help="Allow the next explicit run to retry after checking no member was sent",
    )
    args = parser.parse_args(argv)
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
    # Opening a new Journal creates its tables. A mistyped path must never
    # initialize a different application database.
    uri = args.database.resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        if db.execute(
            "SELECT count(*) FROM sqlite_master WHERE type='table' "
            "AND name IN ('binding','deliveries','members')"
        ).fetchone() != (3,):
            raise UserError("invalid_journal")
    with closing(Journal(args.database)) as journal:
        if args.operation:
            journal.reconcile(
                args.operation,
                confirmed=args.confirmed,
                verified_absent=args.verified_absent,
            )
        for item in journal.unresolved():
            print(json.dumps(item))


if __name__ == "__main__":
    main()
