"""Durable hand-off to one writer. Neither SQLite transaction spans an await."""

import asyncio

from .client import DownloadCancelled
from .journal import _valid_ids
from .protocol import SendUnknown, UserError, _finish, checked_code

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
        or (phase == "staging" and state not in ("absent", "prepared"))
        or (state != "error" and record["started"] != (state in ("armed", "result")))
        or ("ids" in record and state != "result")
        or ("error" in record and state != "error")
    ):
        raise UserError("send_review")
    return checked_code(record.get("error")) if state == "error" else None


def _settle(journal, ticket, key, record):
    """Commit the outcome and the ACK obligation exactly once."""
    db = journal.db
    with journal.transaction():
        row = db.execute(
            "SELECT t.phase,t.updated=d.updated FROM publish_tickets t "
            "JOIN deliveries d USING(operation) WHERE t.ticket=?",
            (ticket,),
        ).fetchone()
        if not row:
            raise UserError("send_review")
        phase, current = row
        code = _validate(record, ticket, key, phase)
        count = len(journal._members(key))
        ids = record.get("ids")
        if not _valid_ids(ids, count):
            ids = [None] * count
        # A lost record cannot show whether a dispatched send ran.
        started = record["started"] or (record["state"] == "absent" and phase == "linked")
        if None not in ids:
            state = "confirmed"
        elif not current or (started and code not in _REJECTED and code != "flood_wait"):
            # Not current: after a downgrade, 0.7.0 may have sent this message again.
            state = "unknown"
        else:
            state = "ready" if code is None or code in _RETRY else "rejected"
        reason = code or ("send_unknown" if state == "unknown" else "send_not_sent")
        journal._record(key, state, ids, None if state == "confirmed" else reason)
        db.execute("DELETE FROM publish_tickets WHERE ticket=?", (ticket,))
        db.execute("INSERT INTO publish_acks VALUES(?,?)", (ticket, key))
    return ids, code, state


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


async def _collect(client, journal, ticket, key):
    try:
        _check(client, journal, await client._get())
        record = await _control(client, "send_status", ticket, key)
        _check(client, journal, client._connection)
        outcome = _settle(journal, ticket, key, record)
    except UserError as exc:
        if str(exc) == "account_mismatch":
            raise
        # Keep the ticket. An outcome that cannot be read now may be readable later.
        journal.db.execute(
            "UPDATE deliveries SET reason='send_review' WHERE operation=? AND state='pending'",
            (key,),
        )
        raise UserError("send_review") from None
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
        "SELECT ticket,operation FROM publish_tickets"
    ).fetchall():
        try:
            await _collect(client, journal, ticket, key)
        except UserError as exc:
            if str(exc) != "send_review":
                raise


async def publish(client, journal, payload, source_topic, retry, cancelled, progress):
    await recover(client, journal)
    connection = await client._get()
    key = ticket = ids = None
    staged = False

    def check():
        # A cancelled batch may have consumed the previous send's receipt.
        # It must not start another send in the same task.
        if asyncio.current_task().cancelling():
            raise asyncio.CancelledError
        _check(client, journal, connection)
        if cancelled and cancelled():
            raise DownloadCancelled("cancelled")

    def prepare(encode):
        nonlocal key, ticket, ids, staged
        with journal.transaction():
            check()
            key, job, ids = journal.begin(payload, retry=retry)
            if job is None:
                return None
            if source_topic is not None:
                job["source_scope"] = {"id": source_topic, "forum": True}
            connection.publish_serial += 1
            ticket = connection.epoch + format(connection.publish_serial, "032x")
            frame = encode({"op": "send_prepare", "args": {"ticket": ticket, "job": job}})
            journal.db.execute(
                "INSERT INTO publish_tickets SELECT ?,operation,'staging',updated FROM deliveries WHERE operation=?",
                (ticket, key),
            )
        staged = True
        return frame

    def link(encode):
        with journal.transaction():
            check()
            frame = encode({"op": "send", "args": {"ticket": ticket, "operation_id": key}})
            journal.db.execute("UPDATE publish_tickets SET phase='linked' WHERE ticket=?", (ticket,))
            return frame

    check()
    failure = None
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
            return key, ids, True
        if prepared is not True or not staged:
            raise UserError("send_not_sent")
        await client._call(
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
            raise
        failure = exc

    # Settle this ticket even when cancelled. Recovery of older tickets at
    # the start of publish stays cancellable before any new work is staged.
    outcome, interrupted = await _finish(
        _collect(client, journal, ticket, key)
    )
    ids, code, state = outcome
    if state == "confirmed":
        return key, ids, False
    if isinstance(failure, asyncio.CancelledError):
        raise failure
    if interrupted:
        raise asyncio.CancelledError
    if state == "unknown":
        raise SendUnknown("send_review")
    if code in ("send_cancelled", "cancelled"):
        raise DownloadCancelled("cancelled")
    if code:
        raise UserError(code)
    if failure is not None and not isinstance(failure, SendUnknown):
        raise failure
    raise UserError("send_not_sent")
