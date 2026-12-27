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


def _place(payload):
    """The same route as a key, with an empty topic or reply as 0."""
    return payload["source"], payload["target"], payload.get("topic") or 0, payload.get("reply") or 0


def _on_route(payload, message_id):
    topic = payload.get("topic")
    return message_id, payload["source"], payload["target"], topic, topic, payload.get("reply")


class Journal:
    """Keep the app's write lease across worker restarts and offline recovery."""

    def __init__(self, path):
        self.path = Path(path)
        self._lease = None
        self._bound = False
        self.ticket_handler = None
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
                CREATE TABLE IF NOT EXISTS withdrawn(
                    source TEXT NOT NULL,target TEXT NOT NULL,
                    topic INTEGER NOT NULL,reply INTEGER NOT NULL,source_id INTEGER NOT NULL,
                    random_id TEXT NOT NULL UNIQUE,
                    PRIMARY KEY(source,target,topic,reply,source_id));
                CREATE TABLE IF NOT EXISTS publish_history(
                    operation TEXT PRIMARY KEY REFERENCES deliveries(operation) ON DELETE CASCADE,
                    scope TEXT NOT NULL,seal TEXT NOT NULL,
                    risks INTEGER NOT NULL CHECK(risks BETWEEN 0 AND 3),
                    guarded INTEGER NOT NULL CHECK(guarded IN (0,1)));
                CREATE TABLE IF NOT EXISTS publish_attempts(
                    ticket TEXT PRIMARY KEY,operation TEXT NOT NULL UNIQUE REFERENCES deliveries(operation),
                    phase TEXT NOT NULL CHECK(phase IN ('staging','linked')),
                    durable INTEGER NOT NULL CHECK(durable IN (0,1)),
                    replayable INTEGER NOT NULL CHECK(replayable IN (0,1)),seal TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS publish_acks(
                    ticket TEXT PRIMARY KEY,operation TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS publish_retained(
                    source TEXT NOT NULL,target TEXT NOT NULL,topic INTEGER NOT NULL,
                    reply INTEGER NOT NULL,source_id INTEGER NOT NULL,
                    PRIMARY KEY(source,target,topic,reply,source_id));
                CREATE TABLE IF NOT EXISTS publish_parked(
                    random_id TEXT PRIMARY KEY REFERENCES withdrawn(random_id) ON DELETE CASCADE);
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
            if binding is not None and self.binding is None:
                # Offline decisions may predate the first application binding.
                # Only migrate intact guards. Never re-seal a changed selection.
                verified = [
                    key for key, seal in self.db.execute(
                        "SELECT operation,seal FROM publish_history JOIN deliveries USING(operation) "
                        "WHERE scope='' AND guarded=1 AND risks=0 AND state='ready' "
                        "AND reason='manually_verified_absent'"
                    )
                    if self._seal(key, "") == seal
                ]
                self.db.execute("INSERT INTO app_binding VALUES(1,?)", (binding,))
                self.db.executemany(
                    "UPDATE publish_history SET seal=? WHERE operation=?",
                    ((self._seal(key, ""), key) for key in verified),
                )
            # Standalone callers may reopen by user ID. An existing pin
            # remains mandatory when checking the actual worker before I/O.
            if binding is not None and self.binding != binding:
                raise UserError("account_mismatch")
            if self._bound:
                return
            # Older writers could replace an ambiguous send with a later rejection.
            # Without its original proof even a legacy 'ready' is unsafe to replay.
            self.db.execute(
                "UPDATE deliveries SET state='review',reason=COALESCE(reason,'interrupted') "
                "WHERE state IN ('pending','unknown') OR (state IN ('ready','rejected','uncertain') "
                "AND (reason IS NOT 'manually_verified_absent' OR mode='forward') AND NOT EXISTS "
                "(SELECT 1 FROM publish_history h WHERE h.operation=deliveries.operation))"
            )
            for (key,) in self.db.execute(
                "SELECT operation FROM deliveries WHERE state='ready' "
                "AND reason='manually_verified_absent' AND NOT EXISTS "
                "(SELECT 1 FROM publish_history h WHERE h.operation=deliveries.operation)"
            ).fetchall():
                self._verified(key)
        self._bound = True

    def _verified(self, key):
        # A human can authorize an exact retry, but a deleted message may
        # still have a permanent random-ID mapping on the server.
        seal = self._seal(key, "")
        self.db.execute(
            "INSERT INTO publish_history VALUES(?,?,?,0,1) ON CONFLICT(operation) "
            "DO UPDATE SET risks=0,guarded=1",
            (key, "", seal),
        )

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

    def retain_untracked(self, source, target, ids, *, topic=None, reply=None):
        """Remember a manually cleared legacy task that had no delivery intent."""
        if not self._lease or not self.db.in_transaction:
            raise RuntimeError("recovery_transaction_required")
        self.db.executemany(
            "INSERT OR IGNORE INTO publish_retained VALUES(?,?,?,?,?)",
            ((str(source), str(target), topic or 0, reply or 0, mid) for mid in ids),
        )

    def _retained(self, key):
        return self.db.execute(
            "SELECT 1 FROM deliveries d JOIN members m USING(operation) "
            "JOIN publish_retained r ON r.source=d.source AND r.target=d.target "
            "AND r.topic=COALESCE(d.topic,0) AND r.reply=COALESCE(d.reply,0) "
            "AND r.source_id=m.source_id WHERE d.operation=? LIMIT 1", (key,),
        ).fetchone() is not None

    def _seal(self, key, scope):
        row = self.db.execute(
            "SELECT fingerprint,source,target,mode,topic,reply FROM deliveries WHERE operation=?",
            (key,),
        ).fetchone()
        members = self.db.execute(
            "SELECT position,source_id,random_id,remote_id FROM members WHERE operation=? ORDER BY position",
            (key,),
        ).fetchall()
        return _digest([self.account, self.binding, key, scope, row, members])

    def _withdraw(self, payload, source_ids):
        """Only a definitely unsent request can be reshaped or split."""
        operations = {
            row[0]
            for message_id in source_ids
            for row in self.db.execute(
                f"SELECT d.operation {_ON_ROUTE} AND d.state IN ('ready','rejected')",
                _on_route(payload, message_id),
            )
        }
        for key in operations:
            rows = self._members(key)
            if any(r[2] is not None for r in rows) or self.db.execute(
                "SELECT 1 FROM receipt_evidence WHERE operation=?", (key,)
            ).fetchone():
                raise UserError("receipt_conflict")
            history = self.db.execute(
                "SELECT scope,seal,risks,guarded FROM publish_history WHERE operation=?", (key,)
            ).fetchone()
            if history and history[3]:
                continue
            if history and (history[2] or history[1] != self._seal(key, history[0])):
                raise UserError("send_review")
            self.db.executemany(
                "INSERT INTO withdrawn VALUES(?,?,?,?,?,?)",
                ((*_place(payload), mid, rid) for mid, rid, _ in rows),
            )
            self.db.executemany(
                "INSERT INTO publish_parked VALUES(?)", ((rid,) for _, rid, _ in rows)
            )
            self.db.execute("DELETE FROM members WHERE operation=?", (key,))
            self.db.execute("DELETE FROM deliveries WHERE operation=?", (key,))

    def _random_id(self, payload, message_id):
        """Reuse the ID of a withdrawn request, once."""
        where = (
            "FROM withdrawn WHERE source=? AND target=? AND (topic=? OR (topic=1 AND ?=0)) "
            "AND reply=? AND source_id=?"
        )
        source, target, topic, reply = _place(payload)
        place = source, target, topic, topic, reply, message_id
        parked = self.db.execute(f"SELECT random_id {where}", place).fetchall()
        if len(parked) > 1:
            raise UserError("send_review")
        row = parked[0] if parked else None
        if not row:
            return str(secrets.randbelow(2**63 - 1) + 1)
        if not self.db.execute(
            "SELECT 1 FROM publish_parked WHERE random_id=?", row
        ).fetchone():
            # An old SDK may have parked a member of an unresolved album.
            raise UserError("send_review")
        self.db.execute(f"DELETE {where}", place)
        return row[0]

    def begin(self, payload, *, retry=False):
        with self.transaction():
            return self._begin(payload, retry=retry)

    def _begin(self, payload, *, retry=False, scope=None):
        """Register the intent inside the caller's dispatch transaction."""
        if not self.db.in_transaction:
            raise RuntimeError("delivery_transaction_required")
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
        if retry:
            self._withdraw(payload, source_ids)
            for mid in source_ids:
                overlaps = self.db.execute(
                    f"SELECT d.operation,d.state {_ON_ROUTE}", _on_route(payload, mid)
                )
                for op, state in overlaps:
                    if state in ("review", "unknown", "publishing") or (
                        state in ("uncertain", "ready", "rejected") and op != key
                    ):
                        raise UserError("send_review")
        row = self.db.execute(
            "SELECT fingerprint,state,reason FROM deliveries WHERE operation=?",
            (key,),
        ).fetchone()
        if row:
            retry_unknown = row[1] == "uncertain" and retry
            history = self.db.execute(
                "SELECT scope,seal,risks,guarded FROM publish_history WHERE operation=?", (key,)
            ).fetchone()
            guarded = row[1] in ("ready", "rejected") and history and history[3]
            stored = self._members(key)
            if (retry_unknown or guarded) and (
                not history or (history[0] and scope != history[0])
                or (payload["mode"] == "forward" and not history[0])
                or history[1] != self._seal(key, history[0])
                or (retry_unknown and (
                    not scope or not 0 < history[2] < 3 or len(members) != 1 or group is not None
                ))
                or row[0] != fingerprint or any(r[2] is not None for r in stored)
                or self.db.execute(
                    "SELECT 1 FROM receipt_evidence WHERE operation=?", (key,)
                ).fetchone()
            ):
                raise UserError("send_review")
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
            if source_ids != [r[0] for r in stored]:
                raise UserError("invalid_journal")
            if row[1] == "confirmed":
                ids = [r[2] for r in stored]
                if not _valid_ids(ids, len(members)) or None in ids:
                    raise UserError("invalid_receipt")
                return key, None, ids
            if row[1] == "rejected" and not (guarded and retry):
                raise UserError("send_rejected")
            if (row[1] != "ready" and not (retry_unknown or (guarded and retry))) or row[2] == "malformed":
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
                    None,
                    now,
                ),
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
                        self._random_id(payload, m["message_id"]),
                    ),
                )
            stored = self._members(key)
        body = dict(
            payload,
            operation_id=key,
            members=[dict(m, random_id=row[1]) for m, row in zip(members, stored)],
        )
        return key, body, None

    def hold_for_review(self, source, target, ids, *, topic=None, reply=None):
        """Retain prior uncertainty if current content or eligibility has changed."""
        if not self._bound:
            raise UserError("account_not_bound")
        route = {"source": str(source), "target": str(target), "topic": topic, "reply": reply}
        with self.transaction():
            self.db.executemany(
                "UPDATE deliveries SET state='review',reason='send_review' "
                "WHERE (state='uncertain' OR (state IN ('ready','rejected') AND operation IN "
                "(SELECT operation FROM publish_history WHERE guarded=1))) AND operation IN "
                f"(SELECT d.operation {_ON_ROUTE})",
                (_on_route(route, mid) for mid in ids),
            )

    def member_states(self, source, target, ids, *, topic=None, reply=None):
        """Map each source ID ever submitted on this route to its own state. Read only.

        A member with a receipt is confirmed, whatever happened to its album.
        """
        route = {"source": str(source), "target": str(target), "topic": topic, "reply": reply}
        found = {}
        for mid in ids:
            rows = self.db.execute(
                f"SELECT CASE WHEN d.state='publishing' AND d.reason='send_review' THEN 'review' ELSE d.state END,m.remote_id {_ON_ROUTE}", _on_route(route, mid)
            ).fetchall()
            if any(remote is not None for _, remote in rows):
                found[mid] = "confirmed"
            elif rows:
                state = rows[0][0]
                found[mid] = {
                    "publishing": "pending", "uncertain": "unknown", "unknown": "review",
                }.get(state, state)
            elif self.db.execute(
                "SELECT 1 FROM withdrawn w LEFT JOIN publish_parked p USING(random_id) "
                "WHERE source=? AND target=? AND (topic=? OR (topic=1 AND ?=0)) "
                "AND reply=? AND source_id=? AND p.random_id IS NULL",
                (str(source), str(target), topic or 0, topic or 0, reply or 0, mid),
            ).fetchone():
                found[mid] = "review"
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

    def _evidence(self, key, ids):
        # An invalid vector cannot assign a destination to a source member.
        raw = ids if isinstance(ids, list) else []
        for i in raw[:10]:
            if type(i) is int and 0 < i < 2**31:
                self.db.execute(
                    "INSERT OR IGNORE INTO receipt_evidence VALUES(?,?)", (key, i)
                )

    def finish(self, key, ids=None, rejected=False, retryable=False):
        with self.transaction():
            row = self.db.execute(
                "SELECT state,reason FROM deliveries WHERE operation=?", (key,)
            ).fetchone()
            if not row or row[0] != "pending":
                raise UserError("invalid_delivery_state")
            count = len(self._members(key))
            malformed = ids is not None and not _valid_ids(ids, count)
            if malformed:
                self._evidence(key, ids)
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
            # An unanswered retry cannot disprove an earlier malformed receipt.
            reason = "malformed" if malformed or row[1] == "malformed" else state
            self._record(key, state, ids, None if state == "confirmed" else reason)
        return state

    def unresolved(self):
        rows = self.db.execute(
            "SELECT operation,state,source,target,topic,reply,updated FROM deliveries "
            "WHERE state!='confirmed' ORDER BY updated"
        ).fetchall()
        for key, state, source, target, topic, reply, updated in rows:
            flags = {}
            if state == "publishing":
                flags["active"] = True
                state = "pending"
            if state in ("review", "uncertain", "unknown"):
                if state != "uncertain":
                    flags["review"] = True
                state = "unknown"
            yield dict(
                **flags,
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
        with self.recovery() as decide:
            decide(key, confirmed=confirmed, verified_absent=verified_absent)

    @contextmanager
    def recovery(self):
        """Hold the application lease and commit a decision with caller-owned progress."""
        self._exclusive()
        with self.transaction():
            yield self._reconcile

    def _reconcile(self, key, *, confirmed=None, verified_absent=False, stalled_ready=False):
        if not self._lease or not self.db.in_transaction:
            raise RuntimeError("recovery_transaction_required")
        row = self.db.execute(
            "SELECT state,reason FROM deliveries WHERE operation=?", (key,)
        ).fetchone()
        if not row or (
            row[0] not in ("unknown", "rejected", "uncertain", "review")
            and not (row[0] == "pending" and not self._bound)
            # A previous app could stop after recording a definite non-send
            # but before refunding its own counter. Only the app can check it.
            and not (stalled_ready and not self._bound and verified_absent and row == ("ready", "ready"))
        ):
            raise UserError("invalid_delivery_state")
        if self.db.execute(
            "SELECT 1 FROM publish_attempts WHERE operation=?", (key,)
        ).fetchone():
            raise UserError("receipt_conflict")
        if verified_absent and self.db.execute(
            "SELECT 1 FROM deliveries d LEFT JOIN publish_history h USING(operation) "
            "WHERE d.operation=? AND d.mode='forward' AND COALESCE(h.scope,'')=''",
            (key,),
        ).fetchone():
            raise UserError("receipt_conflict")
        rows = self._members(key)
        if (
            verified_absent
            and confirmed is None
            and row[1] != "malformed"
            and all(x[2] is None for x in rows)
            and not self.db.execute(
                "SELECT 1 FROM receipt_evidence WHERE operation=?", (key,)
            ).fetchone()
        ):
            self._record(
                key, "ready", [None] * len(rows), "manually_verified_absent"
            )
            self._verified(key)
        elif (
            not verified_absent
            and _valid_ids(confirmed, len(rows))
            and None not in confirmed
        ):
            self._record(key, "confirmed", confirmed, "manual_confirmation")
            self.db.execute("DELETE FROM publish_history WHERE operation=?", (key,))
        else:
            raise UserError("receipt_conflict")
