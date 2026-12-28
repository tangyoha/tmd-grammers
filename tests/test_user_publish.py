"""Two-phase publication through the SDK and a separately restartable peer."""

import asyncio
import json
import sqlite3
from contextlib import closing
from unittest.mock import patch

from test_journal import Attempt, JournalCase, member, payload
from tmd_grammers import DownloadCancelled, Journal, SendUnknown, UserError
from tmd_grammers.protocol import PipeLost
from tmd_grammers.publish import _attempt_seal
from tmd_grammers.reconcile import inspect_delivery


def upload(mid=9):
    item = dict(member(mid), file={"path": "clip.mp4", "sha256": "a" * 64})
    return dict(payload(), mode="upload", members=[item])


async def interrupt_settlement(peer, journal, attempt=None):
    """Fail the receipt transaction after the worker has saved its result."""
    journal.db.execute(
        "CREATE TRIGGER stop BEFORE INSERT ON publish_acks BEGIN SELECT RAISE(ABORT, 'disk'); END"
    )
    try:
        await peer.deliver(journal, **upload(), attempt=attempt)
    finally:
        journal.db.execute("DROP TRIGGER stop")


class PublishTest(JournalCase):
    binding = "a" * 64

    def setUp(self):
        super().setUp()
        self.attempt = Attempt(self.journal)

    def check_idle(self):
        self.assertEqual(self.calls("cleanup"), 0)
        self.assertFalse(self.db.in_transaction)
        self.assertEqual(self.db.execute("PRAGMA integrity_check").fetchone(), ("ok",))
        self.assertEqual(self.db.execute("PRAGMA foreign_key_check").fetchall(), [])
        for table in ("publish_attempts", "publish_acks"):
            self.assertEqual(self.db.execute(f"SELECT * FROM {table}").fetchall(), [])

    async def test_broken_pipe_allows_a_delayed_send_receipt_before_recovery(self):
        peer = self.client("late_receipt")
        await peer.start()
        connection = peer._connection
        data = await peer.deliver(
            self.journal, **upload(), attempt=self.attempt,
            progress=lambda _: connection._fail(PipeLost("pipe_lost")),
        )
        self.assertEqual(connection.proc.returncode, 0)
        self.assertEqual(data["ids"], [47])
        self.assertEqual(self.calls("send"), 1)
        self.assertEqual(self.attempt.count, 0)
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
                peer.deliver(self.journal, **upload(8), attempt=self.attempt)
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
        self.assertEqual(self.attempt.count, 0)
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
            result = await peer.deliver(self.journal, **upload(mid), attempt=self.attempt)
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
                peer.deliver(self.journal, **upload(), cancelled=cancel_once, attempt=self.attempt), 5
            )
        self.assertTrue(signalled)
        self.assertEqual(self.calls("send"), 0)
        self.assertEqual(self.journal.member_states(41, 93, [9]), {9: "ready"})
        self.assertEqual(self.attempt.count, 0)
        self.check_idle()

    async def test_task_cancellation_after_send_keeps_the_confirmation(self):
        peer = self.client("cancel_success")
        started = asyncio.Event()
        sending = asyncio.create_task(peer.deliver(
            self.journal, **upload(), attempt=self.attempt, progress=lambda _: started.set()
        ))
        await asyncio.wait_for(started.wait(), 5)
        sending.cancel()
        self.assertEqual((await asyncio.wait_for(sending, 5))["ids"], [47])
        self.assertEqual(self.journal.member_states(41, 93, [9]), {9: "confirmed"})
        self.assertEqual(self.attempt.count, 0)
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
                request = peer.deliver(
                    self.journal, **upload(mid), cleanup=True, attempt=self.attempt
                )
                if error:
                    with self.assertRaisesRegex(UserError, error):
                        await request
                else:
                    data = await request
                    self.assertEqual(data["ids"], [47])
                    self.assertEqual(data["retained"], [mid])
                self.assertEqual(self.calls("send"), n + (mode != "exit_prepared"))
                self.assertEqual(self.attempt.count, 0)
                self.check_idle()
                await peer.close()

    async def test_delayed_ack_never_replays_or_deletes(self):
        peer = self.client("exit_ack")
        result = await peer.deliver(self.journal, **upload(), attempt=self.attempt, cleanup=True)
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
        for mid, mode in ((1, "wrong_ticket"), (2, "missing_record")):
            with self.subTest(mode=mode):
                peer = self.client(mode)
                with self.assertRaisesRegex(UserError, "send_review"):
                    await peer.deliver(
                        self.journal, **upload(mid), cleanup=True, attempt=self.attempt
                    )
                entry = inspect_delivery(self.db, 41, 41, 93, mid)
                self.assertTrue(entry["active"] and entry["conflict"])
                with self.assertRaises(UserError):
                    self.journal.reconcile(entry["operation"], verified_absent=True)
                with self.assertRaisesRegex(UserError, "send_review"):
                    await peer.deliver(self.journal, **upload(mid), retry=True, cleanup=True)
                self.assertEqual(self.calls("send"), mid)
                self.assertEqual(self.calls("cleanup"), 0)
                self.assertEqual(self.attempt.count, 0)
                await peer.close()
        unrelated = await self.client().deliver(self.journal, **upload(3))
        self.assertEqual(unrelated["ids"], [47])
        self.assertEqual(
            self.journal.member_states(41, 93, [1, 2, 3]),
            {1: "confirmed", 2: "review", 3: "confirmed"},
        )

    async def test_first_unknown_blocks_all_retries_until_verified_absent(self):
        first = self.client("error_send_unknown")
        with self.assertRaisesRegex(SendUnknown, "send_review"):
            await first.deliver(self.journal, **upload(), attempt=self.attempt)
        stored = self.db.execute("SELECT random_id FROM members").fetchone()
        await first.close()
        peer = self.client()
        for attempt in (self.attempt, None):
            with self.assertRaisesRegex(UserError, "send_review"):
                await peer.deliver(self.journal, **upload(), retry=True, attempt=attempt)
            self.assertEqual(self.journal.member_states(41, 93, [9]), {9: "review"})
            self.assertEqual(self.attempt.count, 1)
            self.assertEqual(self.calls("send_prepare"), 1)
        self.journal.reconcile(next(self.journal.unresolved())["operation"], verified_absent=True)
        data = await peer.deliver(
            self.journal, **upload(), retry=True, cleanup=True, attempt=self.attempt
        )
        self.assertEqual(data["retained"], [9])
        self.assertEqual(self.db.execute("SELECT random_id FROM members").fetchone(), stored)
        self.assertEqual(self.attempt.count, 1)
        other = await peer.deliver(self.journal, **dict(upload(), target="94"), cleanup=True)
        self.assertEqual(other["retained"], [9])
        self.check_idle()

    async def test_legacy_uncertain_requires_review_offline_and_after_restart(self):
        first = self.client("error_random_id_duplicate")
        with self.assertRaisesRegex(SendUnknown, "send_review"):
            await first.deliver(self.journal, **upload(), retry=True, attempt=self.attempt)
        self.assertEqual(self.attempt.count, 1)
        with self.assertRaisesRegex(UserError, "send_review"):
            await first.deliver(self.journal, **upload(), retry=True)
        self.check_idle()
        await first.close()
        # Simulate a 0.7.2 single with intact publish_history and one prior risk.
        self.db.execute("UPDATE deliveries SET state='uncertain'")
        self.assertTrue(inspect_delivery(self.db, 41, 41, 93, 9)["review"])
        self.assertTrue(next(self.journal.unresolved())["review"])
        self.assertEqual(self.journal.member_states(41, 93, [9]), {9: "review"})
        self.journal.close()
        with closing(Journal(self.path)) as j:
            j.bind(41, "a" * 64)
            self.assertEqual(j.member_states(41, 93, [9]), {9: "review"})
            peer = self.client()
            with self.assertRaisesRegex(UserError, "send_review"):
                await peer.deliver(j, **upload(), retry=True)
            self.assertEqual(self.calls("send_prepare"), 1)
            self.assertEqual(j.db.execute("SELECT n FROM attempts").fetchone(), (1,))
            j.reconcile(next(j.unresolved())["operation"], confirmed=[47])
            replay = await peer.deliver(j, **upload(), retry=True, cleanup=True)
            self.assertTrue(replay["duplicate"])
            self.assertEqual(replay["retained"], [9])
            self.assertEqual(self.calls("send"), 1)
            self.assertEqual(self.calls("cleanup"), 0)

    async def test_proven_failures_remain_retryable_with_the_same_random_id(self):
        for mid, mode in enumerate(("refused", "error_flood_wait", "error_send_not_sent"), 1):
            first = self.client(mode)
            with self.assertRaises(UserError):
                await first.deliver(self.journal, **upload(mid), attempt=self.attempt)
            await first.close()
            sql = "SELECT random_id FROM members WHERE source_id=?"
            original = self.db.execute(sql, (mid,)).fetchone()
            peer = self.client()
            data = await peer.deliver(self.journal, **upload(mid), retry=True, attempt=self.attempt)
            self.assertEqual(data["ids"], [47])
            self.assertEqual(self.db.execute(sql, (mid,)).fetchone(), original)
            self.assertEqual(self.attempt.count, 0)
            await peer.close()
        self.check_idle()

    async def test_recovering_legacy_retry_never_erases_an_earlier_unknown(self):
        peer = self.client("refused")
        with self.assertRaisesRegex(sqlite3.IntegrityError, "disk"):
            await interrupt_settlement(peer, self.journal, self.attempt)
        # Recreate the sealed 0.7.2 ticket of a second attempt interrupted
        # after Rust saved the rejection but before SQLite could commit it.
        self.db.execute("UPDATE attempts SET n=1")
        self.db.execute("UPDATE publish_history SET risks=1")
        history = self.db.execute("SELECT scope,seal,risks,guarded FROM publish_history").fetchone()
        seal = _attempt_seal(peer, self.attempt.ticket, "linked", 1, 1, history)
        self.db.execute("UPDATE publish_attempts SET replayable=1,seal=?", (seal,))
        await peer.close()
        fresh = self.client()
        await fresh.recover_tickets(self.journal)
        self.assertEqual(self.attempt.count, 1)
        self.assertEqual(self.journal.member_states(41, 93, [9]), {9: "review"})
        with self.assertRaisesRegex(UserError, "send_review"):
            await fresh.deliver(self.journal, **upload(), retry=True)
        self.assertEqual(self.calls("send"), 1)
        self.check_idle()

    async def test_verified_absence_still_requires_the_original_content_and_selection(self):
        peer = self.client("error_send_unknown")
        changes = [
            {"text": "edited"},
            {"entities": [{"type": "bold", "offset": 0, "length": 1}]},
            {"media_id": "document:89"},
            {"size": 43},
            {"edit_date": 11},
            {"file": {"path": "clip.mp4", "sha256": "b" * 64}},
            {"file": {"path": "other.mp4", "sha256": "a" * 64}},
            {"group_id": "33"},
            {"mode": "forward"},
            {"source_topic": 2},
            {"random": True},
        ]
        for mid, change in enumerate(changes, 1):
            with self.subTest(change=list(change)):
                job = upload(mid)
                with self.assertRaises(SendUnknown):
                    await peer.deliver(self.journal, **job, cleanup=True)
                # A send already in review stops before any content checks.
                # First authorize an exact retry, then challenge that guard.
                key = inspect_delivery(self.db, 41, 41, 93, mid)["operation"]
                self.journal.reconcile(key, verified_absent=True)
                original = self.journal._members(key)
                if "mode" in change or "source_topic" in change:
                    job.update(change)
                elif "random" in change:
                    self.db.execute("UPDATE members SET random_id='1' WHERE source_id=?", (mid,))
                else:
                    job["members"][0].update(change)
                with self.assertRaisesRegex(UserError, "send_review"):
                    await peer.deliver(self.journal, **job, retry=True, cleanup=True)
                self.assertEqual(self.journal.member_states(41, 93, [mid]), {mid: "review"})
                if "random" not in change:
                    self.assertEqual(self.journal._members(key), original)
                self.assertEqual(self.calls("send_prepare"), mid)
                self.assertEqual(self.calls("send"), mid)
        self.check_idle()

    async def test_corrupt_journal_binding_blocks_settlement_until_repaired(self):
        peer = self.client()
        original = peer._call

        async def corrupt(request, **options):
            result = await original(request, **options)
            if request["op"] == "send":
                self.db.execute("UPDATE deliveries SET fingerprint='tampered'")
            return result

        with patch.object(peer, "_call", corrupt), self.assertRaisesRegex(UserError, "send_review"):
            await peer.deliver(self.journal, **upload(), cleanup=True)
        self.assertEqual(self.calls("send_ack"), 0)
        self.assertEqual(self.calls("cleanup"), 0)
        self.assertEqual(self.calls("send"), 1)
        self.assertEqual(self.journal.member_states(41, 93, [9]), {9: "review"})

    async def test_rollback_unknown_settlement_then_collect_twice(self):
        peer = self.client("error_timeout")
        with self.assertRaisesRegex(sqlite3.IntegrityError, "disk"):
            await interrupt_settlement(peer, self.journal, self.attempt)
        self.assertEqual(self.attempt.count, 0)
        self.assertEqual(self.calls("send_ack"), 0)
        self.assertEqual(
            self.db.execute("SELECT phase FROM publish_attempts").fetchone(), ("linked",)
        )
        await asyncio.gather(*(peer.recover_tickets(self.journal) for _ in range(3)))
        self.assertEqual(self.attempt.count, 1)
        self.assertEqual(self.calls("send_ack"), 1)
        self.assertEqual(self.calls("send"), 1)
        self.check_idle()

    async def test_upgrade_freezes_unproven_history_without_clearing_counts(self):
        for mid, state in enumerate(("pending", "unknown", "ready", "rejected"), 1):
            key, _, _ = self.journal.begin(upload(mid))
            self.db.execute("UPDATE deliveries SET state=? WHERE operation=?", (state, key))
            self.assertTrue(inspect_delivery(self.db, 41, 41, 93, mid)["review"])
        self.db.execute("INSERT INTO withdrawn VALUES('41','93',1,0,5,'17')")
        self.journal.close()
        peer = self.client()
        with closing(Journal(self.path)) as fresh:
            fresh.bind(41, "a" * 64)
            self.assertEqual(
                fresh.member_states(41, 93, range(1, 6)), dict.fromkeys(range(1, 6), "review")
            )
            for mid in range(1, 6):
                with self.assertRaisesRegex(UserError, "send_review"):
                    await peer.deliver(fresh, **upload(mid), retry=True)
        self.assertEqual(self.calls("send_prepare"), 0)

    async def test_no_message_content_in_durable_tables_or_ticket_file(self):
        peer = self.client("wrong_ticket")
        with self.assertRaisesRegex(UserError, "send_review"):
            await peer.deliver(self.journal, **upload())
        (ticket,) = self.db.execute("SELECT ticket FROM publish_attempts").fetchone()
        for material in (
            json.dumps(json.loads((self.root / ticket).read_text())),
            "\n".join(self.db.iterdump()),
        ):
            self.assertNotIn("fixture-secret-body", material)
            self.assertNotIn("clip.mp4", material)

    async def test_only_a_persisted_final_unauthorized_rejection_is_free(self):
        fatal = self.client("error_unauthorized")
        with self.assertRaisesRegex(UserError, "send_review"):
            await fatal.deliver(self.journal, **upload(), retry=True, attempt=self.attempt)
        self.assertEqual(self.attempt.count, 0)
        await fatal.close()
        fresh = self.client()
        await fresh.recover_tickets(self.journal)
        await fresh.recover_tickets(self.journal)
        self.assertEqual(self.attempt.count, 0)
        self.assertEqual(self.journal.member_states(41, 93, [9]), {9: "rejected"})
        self.check_idle()


class RecoveryGuardsTest(JournalCase):
    async def test_first_app_binding_preserves_only_intact_offline_decisions(self):
        for i in (8, 9):
            key, _, _ = self.journal.begin(upload(i))
            self.journal.finish(key)
            self.journal.reconcile(key, verified_absent=True)
        self.db.execute("UPDATE members SET random_id='1' WHERE source_id=9")
        self.journal.close()
        with closing(Journal(self.path)) as journal:
            journal.bind(41, "a" * 64)
            user = self.client()
            with self.assertRaisesRegex(UserError, "send_review"):
                await user.deliver(journal, **upload(9), retry=True)
            self.assertEqual((await user.deliver(journal, **upload(8), retry=True))["ids"], [47])
            self.assertEqual(self.calls("send"), 1)

    async def test_grouped_single_is_not_a_standalone_retry(self):
        client = self.client("error_timeout")
        job = dict(payload(), members=[member(8, "77")])
        with self.assertRaises(SendUnknown):
            await client.deliver(self.journal, **job)
        self.assertEqual(self.journal.member_states(41, 93, [8]), {8: "review"})
        with self.assertRaisesRegex(UserError, "send_review"):
            await client.deliver(self.journal, **job, retry=True)
        self.assertEqual(self.calls("send"), 1)

    async def test_forward_requires_the_same_source_proof_even_when_timestamps_match(self):
        client = self.client("error_timeout")
        j = self.journal
        job = dict(payload(), mode="forward")
        item = job["members"][0]
        item.update(text="", edit_date=1700000000, source_digest="c" * 64)
        with self.assertRaises(SendUnknown):
            await client.deliver(j, **job, retry=True)
        tracked = inspect_delivery(j.db, 41, 41, 93, 9)["operation"]
        j.reconcile(tracked, verified_absent=True)
        item["source_digest"] = "d" * 64
        with self.assertRaisesRegex(UserError, "send_review"):
            await client.deliver(j, **job, retry=True)
        self.assertEqual(self.calls("send"), 1)

        item.update(message_id=10, source_digest=None)
        with self.assertRaises(SendUnknown):
            await client.deliver(j, **job)
        self.assertEqual(j.member_states(41, 93, [9, 10]), {9: "review", 10: "review"})
        # A missing proof, including a legacy forward, cannot be restored.
        j.reconcile(tracked, verified_absent=True)
        missing = inspect_delivery(j.db, 41, 41, 93, 10)["operation"]
        legacy = dict(payload(), mode="forward")
        legacy["members"][0].update(message_id=11, text="")
        old, _, _ = j.begin(legacy)
        j.finish(old)
        for mid in (10, 11):
            self.assertTrue(inspect_delivery(j.db, 41, 41, 93, mid)["conflict"])
        for key in (missing, old):
            with self.assertRaisesRegex(UserError, "receipt_conflict"):
                j.reconcile(key, verified_absent=True)
        j.reconcile(missing, confirmed=[5010])
        self.assertEqual(j.member_states(41, 93, [10]), {10: "confirmed"})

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
            restored.bind(41, "a" * 64)
            other = self.client()
            await other.recover_tickets(restored)
            await other.recover_tickets(restored)
            self.assertEqual(restored.member_states(41, 93, [9]), {9: "review"})
            self.assertEqual(restored.db.execute("SELECT risks FROM publish_history").fetchall(), [(1,)])
            self.assertEqual(self.calls("send"), 1)
