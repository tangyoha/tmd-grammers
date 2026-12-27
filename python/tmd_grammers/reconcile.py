"""Offline delivery reconciliation. Never starts Telegram or retries a write."""

import argparse
import json
import sqlite3
from contextlib import closing
from pathlib import Path

from .journal import _ON_ROUTE, Journal, _on_route
from .protocol import UserError


def inspect_delivery(db, account, source, target, message, *, topic=None, reply=None):
    """Read a member's history without acquiring a lease or creating a journal.

    Inspect again under Journal.recovery before making a decision. An absent
    member alone is not enough: a split retry may have parked its random ID.
    """
    if db.execute("SELECT account FROM binding WHERE slot=1").fetchone() != (
        str(account),
    ):
        return None
    route = {
        "source": str(source),
        "target": str(target),
        "topic": topic,
        "reply": reply,
    }
    matches = db.execute(
        f"SELECT d.operation,d.state,d.reason,d.mode {_ON_ROUTE}", _on_route(route, message)
    ).fetchall()
    parked = db.execute(
        "SELECT random_id FROM withdrawn WHERE source=? AND target=? "
        "AND (topic=? OR (topic=1 AND ?=0)) AND reply=? AND source_id=?",
        (str(source), str(target), topic or 0, topic or 0, reply or 0, message),
    ).fetchone()
    def recorded(table, column, value):
        # Offline inspection must also work before the first schema upgrade.
        return db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
        ).fetchone() and db.execute(
            f"SELECT 1 FROM {table} WHERE {column}=?", (value,)
        ).fetchone()

    flags = {}
    if not matches:
        if parked and not recorded("publish_parked", "random_id", parked[0]):
            flags["review"] = True
        return {
            **flags,
            "operation": None,
            "members": [message],
            "state": "withdrawn" if parked else "untracked",
            "reason": None,
            "conflict": bool(parked),
        }
    key, state, reason, mode = matches[0]
    missing_proof = mode == "forward" and (
        not recorded("publish_history", "operation", key)
        or not db.execute(
            "SELECT 1 FROM publish_history WHERE operation=? AND scope!=''", (key,)
        ).fetchone()
    )
    if state == "publishing" or recorded("publish_attempts", "operation", key):
        state = "pending"
        flags["active"] = True
    elif state in ("uncertain", "review", "unknown"):
        if state != "uncertain" or not recorded("publish_history", "operation", key):
            flags["review"] = True
        state = "unknown"
    elif state == "pending" or (
        state in ("ready", "rejected") and reason != "manually_verified_absent"
        and not recorded("publish_history", "operation", key)
    ):
        flags["review"] = True
    rows = db.execute(
        "SELECT source_id,remote_id FROM members WHERE operation=? ORDER BY position",
        (key,),
    ).fetchall()
    evidence = db.execute(
        "SELECT 1 FROM receipt_evidence WHERE operation=? LIMIT 1", (key,)
    ).fetchone()
    return {
        **flags,
        "operation": key,
        "members": [mid for mid, _ in rows],
        "state": state,
        "reason": reason,
        "conflict": bool(
            parked
            or missing_proof
            or flags.get("active")
            or len(matches) != 1
            or evidence
            or reason == "malformed"
            or any(remote is not None for _, remote in rows)
        ),
    }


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
