"""Durable user binding and send intents. Stores identifiers, never message bodies."""
import hashlib
import json
import os
import re
import secrets
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path

from .protocol import UserError, SendUnknown, decimal


def _digest(value):
    encoded = json.dumps(
        value,
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
    )
    return hashlib.sha256(encoded.encode()).hexdigest()


def _upload_fingerprint(payload):
    """Ignore only local paths, and only for content-addressed uploads."""
    if payload["mode"] != "upload":
        return None
    members = []
    for member in payload["members"]:
        file = member.get("file")
        if not (
            isinstance(file, dict)
            and isinstance(file.get("path"), str) and file["path"]
            and isinstance(file.get("sha256"), str)
            and re.fullmatch("[a-f0-9]{64}", file["sha256"])
            and member.get("media_id")
            and type(member.get("size")) is int and member["size"] >= 0
        ):
            return None
        members.append(dict(member, file={k: v for k, v in file.items() if k != "path"}))
    return _digest(dict(payload, members=members))


def _valid_ids(ids, n):
    if not isinstance(ids, list) or len(ids) != n:
        return False
    known = [i for i in ids if i is not None]
    return all(type(i) is int and 0 < i < 2**31 for i in known) and len(
        set(known)
    ) == len(known)


# One source message on one route. A legacy explicit General destination (1) aliases NULL.
_ON_ROUTE = (
    "FROM members m JOIN deliveries d ON d.operation=m.operation "
    "WHERE m.source_id=? AND d.source=? AND d.target=? "
    "AND (d.topic IS ? OR (d.topic=1 AND ? IS NULL)) AND d.reply IS ?"
)


def _on_route(payload, message_id):
    topic = payload.get("topic")
    return message_id, payload["source"], payload["target"], topic, topic, payload.get("reply")


class Journal:
    """Keep the app's write lease across worker restarts and offline recovery."""

    def __init__(self, path):
        self.path = Path(path)
        self._lease = None
        self._bound = False
        self.path.parent.mkdir(exist_ok=True, parents=True)
        self.db = sqlite3.connect(str(self.path), timeout=3, isolation_level=None)
        try:
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.execute("PRAGMA synchronous=FULL")
            self.db.execute("PRAGMA foreign_keys=ON")
            self.db.executescript(
                """
                CREATE TABLE IF NOT EXISTS binding(
                    slot INTEGER PRIMARY KEY CHECK(slot=1),account TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS app_binding(
                    slot INTEGER PRIMARY KEY CHECK(slot=1),digest TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS deliveries(
                    operation TEXT PRIMARY KEY,
                    fingerprint TEXT NOT NULL,source TEXT NOT NULL,target TEXT NOT NULL,
                    mode TEXT NOT NULL,topic INTEGER,reply INTEGER,
                    state TEXT NOT NULL,reason TEXT,updated INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS upload_fingerprints(
                    operation TEXT PRIMARY KEY REFERENCES deliveries(operation) ON DELETE CASCADE,
                    digest TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS members(
                    operation TEXT NOT NULL REFERENCES deliveries(operation),
                    position INTEGER NOT NULL,source_id INTEGER NOT NULL,
                    random_id TEXT NOT NULL UNIQUE,remote_id INTEGER,
                    PRIMARY KEY(operation,position));
                CREATE INDEX IF NOT EXISTS member_source ON members(source_id);
                CREATE TABLE IF NOT EXISTS receipt_evidence(
                    operation TEXT NOT NULL REFERENCES deliveries(operation),
                    remote_id INTEGER NOT NULL,PRIMARY KEY(operation,remote_id));
            """
            )
        except BaseException:
            self.db.close()
            raise

    def close(self):
        try:
            self.db.close()
        finally:
            if self._lease:
                self._lease.close()
                self._lease = None
            self._bound = False

    def _exclusive(self):
        if self._lease:
            return
        lease = self.path.with_name(self.path.name + ".lock").open("a+b")
        try:
            lease.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(lease.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            lease.close()
            raise UserError("journal_in_use") from None
        self._lease = lease

    @contextmanager
    def transaction(self):
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.db.execute("COMMIT")
        except BaseException:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK")
            raise

    @property
    def account(self):
        row = self.db.execute("SELECT account FROM binding WHERE slot=1").fetchone()
        return decimal(row[0], positive=True) if row else None

    @property
    def binding(self):
        row = self.db.execute("SELECT digest FROM app_binding WHERE slot=1").fetchone()
        return row[0] if row else None

    def bind(self, account, binding=None):
        value = decimal(str(account), positive=True)
        if binding is not None and (
            not isinstance(binding, str) or not re.fullmatch("[0-9a-f]{64}", binding)
        ):
            raise ValueError("invalid_binding")
        self._exclusive()
        with self.transaction():
            self.db.execute("INSERT OR IGNORE INTO binding VALUES(1,?)", (str(value),))
            if self.account != value:
                raise UserError("account_mismatch")
            if binding is not None:
                self.db.execute(
                    "INSERT OR IGNORE INTO app_binding VALUES(1,?)", (binding,)
                )
            if self.binding != binding:
                raise UserError("account_mismatch")
            if self._bound:
                return
            self.db.execute(
                "UPDATE deliveries SET state='unknown', reason=COALESCE(reason,'interrupted') WHERE state='pending'"
            )
        self._bound = True

    def _members(self, operation):
        return self.db.execute(
            "SELECT source_id,random_id,remote_id FROM members WHERE operation=? ORDER BY position",
            (operation,),
        ).fetchall()

    def matches_original(self, operation, payload):
        """Cleanup must never follow a confirmed receipt to a different path."""
        return self.db.execute(
            "SELECT 1 FROM deliveries WHERE operation=? AND fingerprint=? AND state='confirmed'",
            (operation, _digest(payload)),
        ).fetchone() is not None

    def _take_over(self, payload, source_ids):
        """Move the unconfirmed members of a retry out of their earlier requests.

        Returns their random IDs, so Telegram can still recognize a repeat. If
        one of those requests may have arrived, also returns the reason and the
        IDs from malformed receipts. Members outside the retry stay in their
        request, with its state.
        """
        random_ids, reasons, operations, evidence = {}, set(), set(), set()
        for message_id in source_ids:
            for key, state, reason, random_id in self.db.execute(
                f"SELECT d.operation,d.state,d.reason,m.random_id {_ON_ROUTE} "
                "AND m.remote_id IS NULL AND d.state IN ('ready','unknown','rejected')",
                _on_route(payload, message_id),
            ).fetchall():
                random_ids.setdefault(message_id, random_id)
                operations.add(key)
                if state == "unknown":
                    reasons.add(reason)
                self.db.execute("DELETE FROM members WHERE random_id=?", (random_id,))
        for key in operations:
            left = self._members(key)
            evidence.update(
                self.db.execute("SELECT remote_id FROM receipt_evidence WHERE operation=?", (key,))
            )
            self.db.execute("DELETE FROM upload_fingerprints WHERE operation=?", (key,))
            if any(remote is None for _, _, remote in left):
                # The request no longer matches its first selection. Receipts go by position.
                self.db.execute("UPDATE deliveries SET fingerprint='' WHERE operation=?", (key,))
                self.db.executemany(
                    "UPDATE members SET position=? WHERE random_id=?",
                    ((index, random_id) for index, (_, random_id, _) in enumerate(left)),
                )
                continue
            self.db.execute("DELETE FROM receipt_evidence WHERE operation=?", (key,))
            if left:
                self.db.execute(
                    "UPDATE deliveries SET state='confirmed',reason=NULL,fingerprint='' WHERE operation=?", (key,)
                )
            else:
                self.db.execute("DELETE FROM deliveries WHERE operation=?", (key,))
        # A malformed receipt proves that something arrived, so it cannot be ruled out by hand.
        reason = "malformed" if "malformed" in reasons else "unknown" if reasons else None
        return random_ids, reason, evidence

    def begin(self, payload, *, retry=False):
        account = self.account
        if account is None or not self._bound:
            raise UserError("account_not_bound")
        topic, reply = payload.get("topic"), payload.get("reply")
        if topic is not None and (type(topic) is not int or not 1 < topic < 2**31):
            raise ValueError("invalid_topic")
        if reply is not None and (type(reply) is not int or not 0 < reply < 2**31):
            raise ValueError("invalid_reply")
        members = payload["members"]
        if (
            not isinstance(members, list)
            or not 1 <= len(members) <= 10
            or any(
                not isinstance(m, dict)
                or "random_id" in m
                or type(m.get("message_id")) is not int
                or not 0 < m["message_id"] < 2**31
                for m in members
            )
        ):
            raise ValueError("invalid_delivery")
        source_ids = [m["message_id"] for m in members]
        group = members[0].get("group_id")
        if group is not None:
            decimal(group)
        if (
            source_ids != sorted(set(source_ids))
            or any(m.get("group_id") != group for m in members)
            or (len(members) > 1 and not group)
        ):
            raise ValueError("invalid_album")
        decimal(payload["source"])
        decimal(payload["target"])
        # Different media families in an album can be sent as disjoint sets.
        # An overlapping selection must never send a member a second time.
        key = _digest(
            [
                account,
                payload["source"],
                payload["target"],
                payload.get("topic"),
                payload.get("reply"),
                group,
                source_ids,
            ]
        )
        fingerprint = _digest(payload)
        upload = _upload_fingerprint(payload)
        now = int(time.time())
        with self.transaction():
            # A pending request holds the reason why an earlier one may have arrived.
            random_ids, earlier, evidence = self._take_over(payload, source_ids) if retry else ({}, None, ())
            row = self.db.execute(
                "SELECT fingerprint,state,reason FROM deliveries WHERE operation=?",
                (key,),
            ).fetchone()
            if row:
                if row[0] != fingerprint:
                    if row[1] != "confirmed" or not upload or not self.db.execute(
                        "SELECT 1 FROM upload_fingerprints WHERE operation=? AND digest=?",
                        (key, upload),
                    ).fetchone():
                        raise UserError("operation_payload_mismatch")
                elif upload:
                    # Backfill legacy rows only with proof of the exact old payload.
                    self.db.execute(
                        "INSERT OR IGNORE INTO upload_fingerprints VALUES(?,?)", (key, upload)
                    )
                stored = self._members(key)
                if [m["message_id"] for m in members] != [r[0] for r in stored]:
                    raise UserError("invalid_journal")
                if row[1] == "confirmed":
                    ids = [r[2] for r in stored]
                    if not _valid_ids(ids, len(members)) or None in ids:
                        raise UserError("invalid_receipt")
                    return key, None, ids
                if row[1] == "rejected":
                    raise UserError("send_rejected")
                if row[1] != "ready":
                    raise SendUnknown("send_unknown")
                self.db.execute(
                    "UPDATE deliveries SET state='pending',reason=NULL,updated=? WHERE operation=?",
                    (now, key),
                )
            else:
                for message_id in source_ids:
                    overlap = self.db.execute(
                        f"SELECT 1 {_ON_ROUTE} LIMIT 1", _on_route(payload, message_id)
                    ).fetchone()
                    if overlap:
                        raise UserError("operation_payload_mismatch")
                self.db.execute(
                    "INSERT INTO deliveries VALUES(?,?,?,?,?,?,?,'pending',?,?)",
                    (
                        key,
                        fingerprint,
                        payload["source"],
                        payload["target"],
                        payload["mode"],
                        payload.get("topic"),
                        payload.get("reply"),
                        earlier,
                        now,
                    ),
                )
                self.db.executemany(
                    "INSERT INTO receipt_evidence VALUES(?,?)", ((key, remote) for remote, in evidence)
                )
                if upload:
                    self.db.execute(
                        "INSERT INTO upload_fingerprints VALUES(?,?)", (key, upload)
                    )
                for index, m in enumerate(members):
                    self.db.execute(
                        "INSERT INTO members VALUES(?,?,?,?,NULL)",
                        (
                            key,
                            index,
                            m["message_id"],
                            random_ids.get(m["message_id"]) or str(secrets.randbelow(2**63 - 1) + 1),
                        ),
                    )
                stored = self._members(key)
            body = dict(
                payload,
                operation_id=key,
                members=[dict(m, random_id=row[1]) for m, row in zip(members, stored)],
            )
        return key, body, None

    def member_states(self, source, target, ids, *, topic=None, reply=None):
        """Map each source ID ever submitted on this route to its own state. Read only.

        A member with a receipt is confirmed, whatever happened to its album.
        """
        route = dict(source=str(source), target=str(target), topic=topic, reply=reply)
        found = {}
        for mid in ids:
            rows = self.db.execute(
                f"SELECT d.state,m.remote_id {_ON_ROUTE}", _on_route(route, mid)
            ).fetchall()
            if any(remote is not None for _, remote in rows):
                found[mid] = "confirmed"
            elif rows:
                found[mid] = rows[0][0]
        return found

    def _record(self, key, state, ids, reason):
        rows = self._members(key)
        if not rows or not _valid_ids(ids, len(rows)):
            raise UserError("invalid_receipt")
        for index, (remote, stored) in enumerate(zip(ids, rows)):
            if stored[2] is not None and stored[2] != remote:
                raise UserError("receipt_conflict")
            self.db.execute(
                "UPDATE members SET remote_id=? WHERE operation=? AND position=?",
                (remote, key, index),
            )
        self.db.execute(
            "UPDATE deliveries SET state=?,reason=?,updated=? WHERE operation=?",
            (state, reason, int(time.time()), key),
        )

    def finish(self, key, ids=None, rejected=False, retryable=False):
        """Record the outcome.

        A retry that was not sent or was rejected says nothing about an earlier
        request that may have arrived, so the members stay unknown.
        """
        with self.transaction():
            row = self.db.execute(
                "SELECT state,reason FROM deliveries WHERE operation=?", (key,)
            ).fetchone()
            if not row or row[0] != "pending":
                raise UserError("invalid_delivery_state")
            earlier = row[1]
            count = len(self._members(key))
            malformed = ids is not None and not _valid_ids(ids, count)
            if malformed:
                raw = ids if isinstance(ids, list) else []
                # Preserve evidence, but an invalid vector cannot prove which
                # source index a destination id belongs to.
                for i in raw[:10]:
                    if type(i) is int and 0 < i < 2**31:
                        self.db.execute(
                            "INSERT OR IGNORE INTO receipt_evidence VALUES(?,?)",
                            (key, i),
                        )
                ids = [None] * count
            elif ids is None:
                ids = [None] * count
            state = (
                "confirmed"
                if None not in ids
                else "rejected"
                if rejected and not any(ids)
                else "unknown"
            )
            if malformed:
                state = "unknown"
            elif retryable and not any(ids):
                state = "ready"
            if earlier and state in ("ready", "rejected"):
                state = "unknown"
            self._record(
                key,
                state,
                ids,
                "malformed" if malformed else None if state == "confirmed" else earlier or state,
            )
        return state

    def unresolved(self):
        rows = self.db.execute(
            "SELECT operation,state,source,target,topic,reply,updated FROM deliveries "
            "WHERE state!='confirmed' ORDER BY updated"
        ).fetchall()
        for key, state, source, target, topic, reply, updated in rows:
            yield dict(
                operation=key,
                evidence_ids=[
                    r[0]
                    for r in self.db.execute(
                        "SELECT remote_id FROM receipt_evidence WHERE operation=?",
                        (key,),
                    )
                ],
                state=state,
                source=source,
                target=target,
                topic=topic,
                reply=reply,
                updated=updated,
                messages=[
                    dict(source_id=s, remote_id=r, state="confirmed" if r else state)
                    for s, _, r in self._members(key)
                ],
            )

    def reconcile(self, key, *, confirmed=None, verified_absent=False):
        """Explicit offline reconciliation. Never sends, deletes or changes source cursors."""
        self._exclusive()
        with self.transaction():
            row = self.db.execute(
                "SELECT state,reason FROM deliveries WHERE operation=?", (key,)
            ).fetchone()
            if not row or (
                row[0] not in ("unknown", "rejected")
                and not (row[0] == "pending" and not self._bound)
            ):
                raise UserError("invalid_delivery_state")
            rows = self._members(key)
            if (
                verified_absent
                and confirmed is None
                and row[1] != "malformed"
                and all(x[2] is None for x in rows)
            ):
                self._record(
                    key, "ready", [None] * len(rows), "manually_verified_absent"
                )
            elif (
                not verified_absent
                and _valid_ids(confirmed, len(rows))
                and None not in confirmed
            ):
                self._record(key, "confirmed", confirmed, "manual_confirmation")
            else:
                raise UserError("receipt_conflict")
