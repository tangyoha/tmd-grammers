"""Durable hand-off to one writer. Neither SQLite transaction spans an await."""

import asyncio
import re

from .client import DownloadCancelled
from .journal import _digest, _valid_ids
from .protocol import SendUnknown, UserError, checked_code

# The only definite outcomes of the final RPC in delivery_error(). Preflight
# errors have started=false and need no inference from an exception string.
_REJECTED = {"send_rejected", "caption_too_long", "text_too_long", "unauthorized"}
_RETRY = {"send_not_sent", "send_cancelled", "cancelled", "flood_wait"}


def _check(client, journal, connection):
    if connection is None or client._closed.is_set() or client._connection is not connection:
        raise UserError("send_not_sent")
    if (
        not journal._bound
        or journal.account != int(client.identity["id"])
        or journal.binding not in (None, client.binding)
        or connection.binding != client.binding
    ):
        raise UserError("account_mismatch")


def _attempt_seal(client, ticket, phase, durable, replayable, history):
    return _digest([client.binding, ticket, phase, durable, replayable, history])


def _read(client, journal, ticket, key):
    """Check the exact ticket, generation, selection and previous risk count."""
    row = journal.db.execute(
        "SELECT a.phase,a.durable,a.replayable,a.seal,h.scope,h.seal,h.risks,h.guarded "
        "FROM publish_attempts a JOIN publish_history h USING(operation) "
        "JOIN deliveries d USING(operation) WHERE a.ticket=? AND a.operation=? "
        "AND d.state='publishing'",
        (ticket, key),
    ).fetchone()
    if (
        not row
        or row[5] != journal._seal(key, row[4])
        or row[3] != _attempt_seal(client, ticket, *row[:3], row[4:])
    ):
        raise UserError("send_review")
    return row[0], row[1], row[2], row[4:]


def _stage(client, journal, ticket, key, scope, attempt, replayable):
    db = journal.db
    db.execute(
        "INSERT OR IGNORE INTO publish_history VALUES(?,?,?,0,0)",
        (key, scope, journal._seal(key, scope)),
    )
    history = db.execute(
        "SELECT scope,seal,risks,guarded FROM publish_history WHERE operation=?", (key,)
    ).fetchone()
    if (
        not history
        or history[2] >= 3
        or history[1] != journal._seal(key, history[0])
        or ((history[2] or history[3]) and history[0] and history[0] != scope)
    ):
        raise UserError("send_review")
    if history[0] != scope:
        history = (scope, journal._seal(key, scope), *history[2:])
        db.execute(
            "UPDATE publish_history SET scope=?,seal=? WHERE operation=?", (*history[:2], key)
        )
    durable = attempt.stage(db, ticket) if attempt is not None else False
    if type(durable) is not bool or (durable and journal.ticket_handler is None):
        raise UserError("missing_ticket_handler")
    db.execute("UPDATE deliveries SET state='publishing' WHERE operation=?", (key,))
    db.execute(
        "INSERT INTO publish_attempts VALUES(?,?,'staging',?,?,?)",
        (
            ticket,
            key,
            durable,
            replayable,
            _attempt_seal(client, ticket, "staging", int(durable), int(replayable), history),
        ),
    )


def _link(client, journal, ticket, key):
    phase, durable, replayable, history = _read(client, journal, ticket, key)
    if phase != "staging":
        raise UserError("invalid_delivery_state")
    journal.db.execute(
        "UPDATE publish_attempts SET phase='linked',seal=? WHERE ticket=?",
        (_attempt_seal(client, ticket, "linked", durable, replayable, history), ticket),
    )


def _validate(record, ticket, key, phase):
    if (
        not isinstance(record, dict)
        or record.get("ticket") != ticket
        or record.get("operation_id") != key
        or type(record.get("started")) is not bool
    ):
        raise UserError("send_review")
    state = record.get("state")
    if (
        state not in ("absent", "prepared", "armed", "error", "result")
        or (state == "absent" and phase != "staging")
        or (phase == "staging" and state not in ("absent", "prepared"))
        or (state != "error" and record["started"] != (state in ("armed", "result")))
        or ("ids" in record and state != "result")
        or ("error" in record and state != "error")
    ):
        raise UserError("send_review")
    return checked_code(record.get("error")) if state == "error" else None


def _settle(client, journal, ticket, key, record, receipt):
    """Commit the outcome, task accounting and ACK obligation exactly once."""
    db = journal.db
    with journal.transaction():
        phase, durable, replayable, history = _read(client, journal, ticket, key)
        risks = history[2]
        code = _validate(record, ticket, key, phase)
        rows = journal._members(key)
        result = record["state"] == "result"
        remote = record.get("ids")
        if receipt is not None and (
            not result
            or not isinstance(receipt, dict)
            or _digest(receipt.get("ids")) != _digest(remote)
        ):
            raise UserError("send_review")
        malformed = result and not _valid_ids(remote, len(rows))
        ids = remote if result and not malformed else [None] * len(rows)
        unknown = set()
        if None not in ids:
            state, reason = "confirmed", None
        elif record["started"] and code not in _REJECTED and code != "flood_wait":
            risks += 1
            unknown = {r[0] for r, dest in zip(rows, ids) if dest is None}
            state = "review" if malformed or not replayable or risks >= 3 else "uncertain"
            reason = "malformed" if malformed else code or "send_unknown"
            if malformed:
                journal._evidence(key, remote)
        elif risks:
            # A later rejection cannot disprove a previous publication.
            state, reason = "uncertain", code or "send_not_sent"
        else:
            state = "ready" if code is None or code in _RETRY else "rejected"
            reason = code or "send_not_sent"
        journal._record(key, state, ids, reason)
        if state == "confirmed":
            db.execute("DELETE FROM publish_history WHERE operation=?", (key,))
        else:
            db.execute("UPDATE publish_history SET risks=? WHERE operation=?", (risks, key))
        if durable:
            if journal.ticket_handler is None:
                raise UserError("missing_ticket_handler")
            journal.ticket_handler(db, ticket, unknown)
        db.execute("DELETE FROM publish_attempts WHERE ticket=?", (ticket,))
        db.execute("INSERT INTO publish_acks VALUES(?,?)", (ticket, key))
    return ids, unknown, code, state, bool(risks or history[3])


async def _control(client, op, ticket, key):
    return await client._call(
        {"op": op, "args": {"ticket": ticket, "operation_id": key}}, write=True
    )


async def _ack(client, journal, ticket, key):
    try:
        if await _control(client, "send_ack", ticket, key) is True:
            journal.db.execute(
                "DELETE FROM publish_acks WHERE ticket=? AND operation=?", (ticket, key)
            )
    except UserError:
        # The receipt is committed. A lost ACK is retried, never a send.
        pass


async def _collect(client, journal, ticket, key, *, receipt=None, attempt=None):
    try:
        _check(client, journal, await client._get())
        _read(client, journal, ticket, key)
        record = await _control(client, "send_status", ticket, key)
        _check(client, journal, client._connection)
        outcome = _settle(client, journal, ticket, key, record, receipt)
    except UserError as exc:
        if str(exc) in ("account_mismatch", "missing_ticket_handler"):
            raise
        # Keep the ticket intact. Neither an absent linked record nor an
        # unreadable outcome is evidence that a send did not happen.
        journal.db.execute(
            "UPDATE deliveries SET reason='send_review' WHERE operation=? AND state='publishing'",
            (key,),
        )
        raise UserError("send_review") from None
    if attempt is not None:
        attempt.settled(outcome[1])
    await _ack(client, journal, ticket, key)
    return outcome


async def recover(client, journal):
    """Only called with the client's write lock held and a bound journal."""
    _check(client, journal, await client._get())
    # The standalone SDK supports journal.bind(user_id). Pin the verified
    # worker before creating any ticket, so later app restarts see the same seal.
    if journal.binding is None:
        journal.bind(journal.account, client.binding)
    for ticket, key in journal.db.execute("SELECT ticket,operation FROM publish_acks").fetchall():
        await _ack(client, journal, ticket, key)
    for ticket, key in journal.db.execute(
        "SELECT ticket,operation FROM publish_attempts"
    ).fetchall():
        try:
            await _collect(client, journal, ticket, key)
        except UserError as exc:
            if str(exc) != "send_review":
                raise


async def publish(client, journal, payload, source_topic, retry, attempt, cancelled, progress):
    await recover(client, journal)
    connection = await client._get()
    # Forwarding sends no rendered text. Bind retries to what the source
    # actually contained, even if it was edited twice within one second.
    proofs = []
    if payload["mode"] == "forward":
        for item in payload["members"]:
            proof = item.pop("source_digest", None) if isinstance(item, dict) else None
            if proof is not None and (
                not isinstance(proof, str) or not re.fullmatch("[a-f0-9]{64}", proof)
            ):
                raise ValueError("invalid_delivery")
            proofs.append(proof)
    # An empty scope marks a forward whose original source cannot be proven.
    # Even a manual absence check cannot supply that missing evidence.
    scope = "" if None in proofs else _digest([client.binding, source_topic, proofs])
    key = ticket = ids = None
    staged = False

    def check():
        _check(client, journal, connection)
        if cancelled and cancelled():
            raise DownloadCancelled("cancelled")

    def prepare(encode):
        nonlocal key, ticket, ids, staged
        with journal.transaction():
            check()
            key, job, ids = journal._begin(payload, retry=retry, scope=scope)
            if job is None:
                return None
            if source_topic is not None:
                job["source_scope"] = {"id": source_topic, "forum": True}
            for member, proof in zip(job["members"], proofs):
                if proof is not None:
                    member["source_digest"] = proof
            replayable = (
                len(job["members"]) == 1
                and job["members"][0].get("group_id") is None
                and None not in proofs
            )
            connection.publish_serial += 1
            ticket = connection.epoch + format(connection.publish_serial, "032x")
            frame = encode({"op": "send_prepare", "args": {"ticket": ticket, "job": job}})
            _stage(client, journal, ticket, key, scope, attempt, replayable)
        staged = True
        return frame

    def link(encode):
        with journal.transaction():
            check()
            frame = encode({"op": "send", "args": {"ticket": ticket, "operation_id": key}})
            _link(client, journal, ticket, key)
            return frame

    check()
    receipt = failure = None
    try:
        prepared = await client._call(
            {"op": "send_prepare"},
            write=True,
            prepare=prepare,
            before_write=check,
            timeout=None,
            cancelled=cancelled,
        )
        if ids is not None:
            return key, ids, True, None
        if prepared is not True or not staged:
            raise UserError("send_not_sent")
        receipt = await client._call(
            {"op": "send"},
            write=True,
            prepare=link,
            before_write=check,
            cancelled=cancelled,
            progress=progress,
            timeout=None,
        )
    except (Exception, asyncio.CancelledError) as exc:
        if not staged:
            if isinstance(exc, UserError) and str(exc) == "send_review":
                journal.hold_for_review(
                    payload["source"],
                    payload["target"],
                    [m["message_id"] for m in payload["members"]],
                    topic=payload.get("topic"),
                    reply=payload.get("reply"),
                )
            raise
        failure = exc

    ids, unknown, code, state, guarded = await _collect(
        client, journal, ticket, key, receipt=receipt, attempt=attempt
    )
    if state == "confirmed":
        # A receipt recovered across a generation change, or after an earlier
        # unknown, proves delivery but cannot authorize deleting a newer file.
        direct = receipt is not None and not guarded and client._connection is connection
        return key, ids, False, connection if direct else None
    if isinstance(failure, asyncio.CancelledError):
        raise failure
    if unknown:
        raise SendUnknown("send_review" if state == "review" else "send_unknown")
    if code in ("send_cancelled", "cancelled"):
        raise DownloadCancelled("cancelled")
    if code:
        raise UserError(code)
    if failure is not None and not isinstance(failure, SendUnknown):
        raise failure
    raise UserError("send_not_sent")
