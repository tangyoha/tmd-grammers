"""Two-phase publication through the SDK and a separately restartable peer."""

import asyncio
import sqlite3
from contextlib import closing
from unittest.mock import patch

from test_journal import JournalCase, begin, member, payload
from tmd_grammers import DownloadCancelled, Journal, SendUnknown, UserError
from tmd_grammers.protocol import PipeLost


def upload(mid=9):
    item = dict(member(mid), file={"path": "clip.mp4", "sha256": "a" * 64})
    return dict(payload(), mode="upload", members=[item])


async def interrupt_settlement(peer, journal):
    """Fail the receipt transaction after the worker has saved its result."""
    journal.db.execute(
        "CREATE TRIGGER stop BEFORE INSERT ON publish_acks BEGIN SELECT RAISE(ABORT, 'disk'); END"
    )
    try:
        await peer.deliver(journal, **upload())
    finally:
        journal.db.execute("DROP TRIGGER stop")


class PublishTest(JournalCase):
    binding = "a" * 64

    def check_idle(self):
        self.assertEqual(self.calls("cleanup"), 0)
        self.assertFalse(self.db.in_transaction)
        self.assertEqual(self.db.execute("PRAGMA integrity_check").fetchone(), ("ok",))
        self.assertEqual(self.db.execute("PRAGMA foreign_key_check").fetchall(), [])
        for table in ("publish_tickets", "publish_acks"):
            self.assertEqual(self.db.execute(f"SELECT * FROM {table}").fetchall(), [])

    async def test_broken_pipe_allows_a_delayed_send_receipt_before_recovery(self):
        peer = self.client("late_receipt")
        await peer.start()
        connection = peer._connection
        data = await peer.deliver(
            self.journal, **upload(),
            progress=lambda _: connection._fail(PipeLost("pipe_lost")),
        )
        self.assertEqual(connection.proc.returncode, 0)
        self.assertEqual(data["ids"], [47])
        self.assertEqual(self.calls("send"), 1)
        self.check_idle()

    async def test_task_cancellation_during_prepare_never_dispatches_send(self):
        # Cancel while waiting for the worker's reply.
        peer = self.client("cancel_prepare")
        await peer.start()
        waiting = asyncio.Event()
        submit = peer._connection.submit

        async def submitted(*args, **kwargs):
            result = await submit(*args, **kwargs)
            waiting.set()
            return result

        with patch.object(peer._connection, "submit", submitted):
            sending = asyncio.create_task(
                peer.deliver(self.journal, **upload(8))
            )
            await asyncio.wait_for(waiting.wait(), 5)
            sending.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await asyncio.wait_for(sending, 5)
        await peer.close()

        # Also cancel after the reply arrives, while stdin is draining.
        with self.assertRaises(asyncio.CancelledError):
            await self.cancel_on_reply(self.client(), 9, "send_prepare")
        self.assertEqual(self.calls("send"), 0)
        self.assertEqual(self.journal.member_states(41, 93, [8, 9]), {8: "ready", 9: "ready"})
        self.check_idle()

    async def cancel_on_reply(self, peer, mid, op, *, batch=False):
        """Deliver cancellation while the reply is ready but drain is still blocked."""
        await peer.start()
        connection = peer._connection
        drain = connection.proc.stdin.drain
        waiting, release = asyncio.Event(), asyncio.Event()
        submit = connection.submit

        async def submitting(request, *args, **kwargs):
            if request["op"] == op:
                connection.proc.stdin.drain = slow_drain
            return await submit(request, *args, **kwargs)

        async def slow_drain():
            connection.proc.stdin.drain = drain
            if connection.pending:
                future, _ = next(iter(connection.pending.values()))
                await asyncio.shield(future)
            waiting.set()
            await release.wait()
            await drain()

        async def deliver():
            result = await peer.deliver(self.journal, **upload(mid))
            if batch:
                # The caller consumes the first receipt and moves to the next
                # message in the same task. Its cancellation is still pending.
                self.assertTrue(asyncio.current_task().cancelling())
                with self.assertRaises(asyncio.CancelledError):
                    await peer.deliver(self.journal, **upload(mid + 10))
            return result

        with patch.object(connection, "submit", submitting):
            sending = asyncio.create_task(deliver())
            try:
                await asyncio.wait_for(waiting.wait(), 5)
                sending.cancel()
            finally:
                release.set()
            return await asyncio.wait_for(sending, 5)

    async def test_cancel_old_control_reply_cannot_start_a_new_message(self):
        for mid, mode, op in ((9, "exit_ack", "send_ack"), (11, "wrong_ticket", "send_status")):
            with self.subTest(op=op):
                peer = self.client(mode)
                if mode == "exit_ack":
                    await peer.deliver(self.journal, **upload(mid))
                else:
                    with self.assertRaisesRegex(UserError, "send_review"):
                        await peer.deliver(self.journal, **upload(mid))
                await peer.close()
                fresh = self.client()
                sends, prepared = self.calls("send"), self.calls("send_prepare")
                with self.assertRaises(asyncio.CancelledError):
                    await self.cancel_on_reply(fresh, mid + 1, op)
                await fresh.recover_tickets(self.journal)
                self.assertEqual((self.calls("send"), self.calls("send_prepare")), (sends, prepared))
                self.assertEqual(self.journal.member_states(41, 93, [mid, mid + 1]), {mid: "confirmed"})
                self.check_idle()
                await fresh.close()

    async def test_cancel_while_settling_this_send_keeps_the_receipt(self):
        for mid, op in ((9, "send_status"), (10, "send_ack")):
            with self.subTest(op=op):
                peer = self.client()
                result = await self.cancel_on_reply(peer, mid, op, batch=True)
                self.assertEqual(result["ids"], [47])
                self.assertEqual(self.journal.member_states(41, 93, [mid]), {mid: "confirmed"})
                self.check_idle()
                await peer.close()

    async def test_one_cancellation_signal_during_prepare_stops_publication(self):
        peer = self.client("cancel_prepare")
        signalled = False

        def cancel_once():
            nonlocal signalled
            if not signalled and self.log.exists() and self.calls("send_prepare"):
                signalled = True
                return True
            return False

        with self.assertRaises(DownloadCancelled):
            await asyncio.wait_for(
                peer.deliver(self.journal, **upload(), cancelled=cancel_once), 5
            )
        self.assertTrue(signalled)
        self.assertEqual(self.calls("send"), 0)
        self.assertEqual(self.journal.member_states(41, 93, [9]), {9: "ready"})
        self.check_idle()

    async def test_task_cancellation_after_send_keeps_the_confirmation(self):
        peer = self.client("cancel_success")
        started = asyncio.Event()
        sending = asyncio.create_task(peer.deliver(
            self.journal, **upload(), progress=lambda _: started.set()
        ))
        await asyncio.wait_for(started.wait(), 5)
        sending.cancel()
        self.assertEqual((await asyncio.wait_for(sending, 5))["ids"], [47])
        self.assertEqual(self.journal.member_states(41, 93, [9]), {9: "confirmed"})
        self.check_idle()

    async def test_lost_terminal_and_preflight_responses_recover_without_debit(self):
        for mid, mode, error in (
            (8, "exit_prepared", "send_not_sent"),
            (9, "exit_preflight", "send_not_sent"),
            (10, "exit_rejected", "send_rejected"),
            (11, "exit_result", None),
        ):
            with self.subTest(mode=mode):
                peer = self.client(mode)
                n = self.calls("send") if mid > 8 else 0
                request = peer.deliver(self.journal, **upload(mid), cleanup=True)
                if error:
                    with self.assertRaisesRegex(UserError, error):
                        await request
                else:
                    data = await request
                    self.assertEqual(data["ids"], [47])
                    self.assertEqual(data["retained"], [mid])
                self.assertEqual(self.calls("send"), n + (mode != "exit_prepared"))
                self.check_idle()
                await peer.close()

    async def test_delayed_ack_never_replays_or_deletes(self):
        peer = self.client("exit_ack")
        result = await peer.deliver(self.journal, **upload(), cleanup=True)
        self.assertEqual(result["ids"], [47])
        self.assertEqual(result["retained"], [9])
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM publish_acks").fetchone(), (1,))
        await peer.close()
        fresh = self.client()
        for _ in range(2):
            await fresh.recover_tickets(self.journal)
        replay = await fresh.deliver(self.journal, **upload(), retry=True, cleanup=True)
        self.assertTrue(replay["duplicate"])
        self.assertEqual(self.calls("send"), 1)
        self.check_idle()

    async def test_linked_missing_or_mismatched_record_is_never_assumed_unsent(self):
        for mid, mode, state in ((1, "wrong_ticket", "pending"), (2, "missing_record", "unknown")):
            with self.subTest(mode=mode):
                peer = self.client(mode)
                with self.assertRaisesRegex(UserError, "send_review"):
                    await peer.deliver(self.journal, **upload(mid))
                self.assertEqual(self.journal.member_states(41, 93, [mid]), {mid: "review"})
                row = next(r for r in self.journal.unresolved() if r["messages"][0]["source_id"] == mid)
                self.assertEqual(row["state"], state)
                with self.assertRaisesRegex(UserError, "send_review"):
                    await peer.deliver(self.journal, **upload(mid), retry=True)
                self.assertEqual(self.calls("send"), mid)
                await peer.close()
        # The lost record leaves the decision to the owner. The other one is readable again.
        self.journal.reconcile(row["operation"], verified_absent=True)
        data = await self.client().deliver(self.journal, **upload(2), retry=True)
        self.assertFalse(data["duplicate"])
        self.assertEqual(self.journal.member_states(41, 93, [1, 2]), dict.fromkeys((1, 2), "confirmed"))
        self.assertEqual(self.calls("send"), 3)
        self.check_idle()

    async def test_saved_refusal_is_void_after_an_older_version_sent_again(self):
        peer = self.client("refused")
        with self.assertRaisesRegex(sqlite3.IntegrityError, "disk"):
            await interrupt_settlement(peer, self.journal)
        # 0.7.0 ignores the ticket and stamps the row when it sends.
        self.db.execute("UPDATE deliveries SET updated=updated+1")
        await peer.recover_tickets(self.journal)
        self.assertEqual(self.journal.member_states(41, 93, [9]), {9: "review"})
        self.check_idle()

    async def test_first_unknown_blocks_all_retries_until_verified_absent(self):
        first = self.client("error_send_unknown")
        with self.assertRaisesRegex(SendUnknown, "send_review"):
            await first.deliver(self.journal, **upload())
        stored = self.db.execute("SELECT random_id FROM members").fetchone()
        await first.close()
        peer = self.client()
        with self.assertRaisesRegex(UserError, "send_review"):
            await peer.deliver(self.journal, **upload(), retry=True)
        self.assertEqual(self.calls("send_prepare"), 1)
        self.journal.reconcile(next(self.journal.unresolved())["operation"], verified_absent=True)
        data = await peer.deliver(self.journal, **upload(), retry=True)
        self.assertEqual(data["ids"], [47])
        self.assertEqual(self.db.execute("SELECT random_id FROM members").fetchone(), stored)
        self.check_idle()

    async def test_proven_failures_remain_retryable_with_the_same_random_id(self):
        for mid, mode in enumerate(("refused", "error_flood_wait", "error_send_not_sent"), 1):
            first = self.client(mode)
            with self.assertRaises(UserError):
                await first.deliver(self.journal, **upload(mid))
            await first.close()
            sql = "SELECT random_id FROM members WHERE source_id=?"
            original = self.db.execute(sql, (mid,)).fetchone()
            peer = self.client()
            data = await peer.deliver(self.journal, **upload(mid), retry=True)
            self.assertEqual(data["ids"], [47])
            self.assertEqual(self.db.execute(sql, (mid,)).fetchone(), original)
            await peer.close()
        self.check_idle()

    async def test_rollback_unknown_settlement_then_collect_twice(self):
        peer = self.client("error_timeout")
        with self.assertRaisesRegex(sqlite3.IntegrityError, "disk"):
            await interrupt_settlement(peer, self.journal)
        self.assertEqual(self.calls("send_ack"), 0)
        self.assertEqual(self.db.execute("SELECT phase FROM publish_tickets").fetchone(), ("linked",))
        await asyncio.gather(*(peer.recover_tickets(self.journal) for _ in range(3)))
        self.assertEqual(self.calls("send_ack"), 1)
        self.assertEqual(self.calls("send"), 1)
        self.check_idle()

    async def test_upgrade_from_070_repeats_only_what_was_certainly_unsent(self):
        # 0.7.0 stored a flood wait as ready and a refusal as rejected.
        states = {1: "pending", 2: "unknown", 3: "ready", 4: "rejected"}
        jobs = {mid: dict(upload(mid), mode="forward", members=[dict(member(mid), text="")]) for mid in states}
        keys, randoms = {}, {}
        for mid, state in states.items():
            keys[mid], body, _ = begin(self.journal, jobs[mid])
            randoms[mid] = body["members"][0]["random_id"]
            self.db.execute("UPDATE deliveries SET state=? WHERE operation=?", (state, keys[mid]))
        self.journal.close()
        peer = self.client()
        with closing(Journal(self.path)) as fresh:
            fresh.bind(41, "a" * 64)
            self.assertEqual(
                fresh.member_states(41, 93, states), {1: "review", 2: "review", 3: "ready", 4: "rejected"}
            )
            for mid in (1, 2):
                with self.assertRaisesRegex(UserError, "send_review"):
                    await peer.deliver(fresh, **jobs[mid], retry=True)
                fresh.reconcile(keys[mid], verified_absent=True)
            for mid in states:
                self.assertEqual((await peer.deliver(fresh, **jobs[mid], retry=True))["ids"], [47])
                self.assertEqual(fresh._members(keys[mid]), [(mid, randoms[mid], 47)])
        self.assertEqual(self.calls("send"), 4)

    async def test_no_message_content_in_durable_tables(self):
        peer = self.client("wrong_ticket")
        with self.assertRaisesRegex(UserError, "send_review"):
            await peer.deliver(self.journal, **upload())
        material = "\n".join(self.db.iterdump())
        self.assertNotIn("fixture-secret-body", material)
        self.assertNotIn("clip.mp4", material)

    async def test_only_a_persisted_final_unauthorized_rejection_is_free(self):
        fatal = self.client("error_unauthorized")
        with self.assertRaisesRegex(UserError, "send_review"):
            await fatal.deliver(self.journal, **upload(), retry=True)
        await fatal.close()
        fresh = self.client()
        await fresh.recover_tickets(self.journal)
        await fresh.recover_tickets(self.journal)
        self.assertEqual(self.journal.member_states(41, 93, [9]), {9: "rejected"})
        self.check_idle()


class FirstBindingTest(JournalCase):
    async def test_first_send_binds_before_an_interrupted_ticket_can_exist(self):
        client = self.client("error_timeout")
        with self.assertRaisesRegex(sqlite3.IntegrityError, "disk"):
            await interrupt_settlement(client, self.journal)
        self.assertEqual(self.journal.binding, "a" * 64)
        await client.close()
        self.journal.close()
        with closing(Journal(self.path)) as restored:
            with self.assertRaisesRegex(UserError, "account_mismatch"):
                restored.bind(41, "b" * 64)
            # The worker still knows how this send ended. No guess may replace that.
            with self.assertRaisesRegex(UserError, "receipt_conflict"):
                restored.reconcile(next(restored.unresolved())["operation"], verified_absent=True)
            restored.bind(41, "a" * 64)
            self.assertTrue(next(restored.unresolved())["active"])
            other = self.client()
            await other.recover_tickets(restored)
            await other.recover_tickets(restored)
            self.assertEqual(restored.member_states(41, 93, [9]), {9: "review"})
            self.assertEqual(self.calls("send"), 1)
