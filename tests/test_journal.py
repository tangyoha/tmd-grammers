"""Durable single-flight semantics for the independent Windows client."""
import asyncio
import io
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from tmd_grammers import Journal, UserClient, UserError, SendUnknown
from tmd_grammers.protocol import PipeLost
from tmd_grammers.reconcile import main as reconcile


def member(i=9, group=None):
    return dict(
        message_id=i,
        group_id=group,
        media_id="document:87",
        size=42,
        edit_date=None,
        text="fixture-secret-body",
        entities=[],
        file=None,
    )


def payload():
    return dict(
        source="41",
        target="93",
        mode="copy",
        topic=None,
        reply=None,
        members=[member()],
    )


class JournalTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.path = self.root / "delivery.db"
        self.log = self.root / "synthetic.log"
        self.journal = Journal(self.path)
        self.addCleanup(self.journal.close)
        self.journal.bind(41)

    def test_cli_will_not_reconcile_against_a_live_application(self):
        key, _, _ = self.journal.begin(payload())
        argv = ["reconcile", str(self.path), "--operation", key, "--verified-absent"]
        with patch.object(sys, "argv", argv), patch.object(
            sys, "stderr", io.StringIO()
        ) as err:
            with self.assertRaises(SystemExit) as failure:
                reconcile()
            self.assertEqual(failure.exception.code, 2)
            self.assertIn("journal_in_use", err.getvalue())
            self.assertNotIn(str(self.path), err.getvalue())
            self.assertNotIn("Traceback", err.getvalue())
        self.assertEqual(next(self.journal.unresolved())["state"], "pending")

    def test_a_request_proven_undelivered_can_be_replaced_by_a_changed_album(self):
        first = dict(payload(), members=[member(8, "7"), member(9, "7")])
        key, body, _ = self.journal.begin(first)
        random_ids = {m["message_id"]: m["random_id"] for m in body["members"]}
        grown = dict(payload(), members=[member(i, "7") for i in (8, 9, 10)])
        # Pending or unknown: some of it may have arrived, so nothing may overlap.
        for settle in (lambda: None, lambda: self.journal.finish(key)):
            settle()
            with self.assertRaisesRegex(UserError, "operation_payload_mismatch"):
                self.journal.begin(grown)
        self.journal.reconcile(key, verified_absent=True)
        new, body, _ = self.journal.begin(grown)
        self.assertNotEqual(new, key)
        # Telegram can still recognize a message if the verification was wrong.
        self.assertEqual({m["message_id"]: m["random_id"] for m in body["members"][:2]}, random_ids)
        self.assertEqual([item["operation"] for item in self.journal.unresolved()], [new])

    def test_a_replacement_never_drops_a_request_that_overlaps_a_confirmed_one(self):
        ready, _, _ = self.journal.begin(dict(payload(), members=[member(8, "7")]))
        self.journal.finish(ready, retryable=True)
        sent, _, _ = self.journal.begin(dict(payload(), members=[member(9, "7")]))
        self.journal.finish(sent, [61])
        with self.assertRaisesRegex(UserError, "operation_payload_mismatch"):
            self.journal.begin(dict(payload(), members=[member(8, "7"), member(9, "7")]))
        self.assertEqual([item["operation"] for item in self.journal.unresolved()], [ready])

    def test_a_split_replacement_keeps_every_random_id(self):
        first = dict(payload(), members=[member(8, "7"), member(9, "7")])
        key, body, _ = self.journal.begin(first)
        random_ids = {m["message_id"]: m["random_id"] for m in body["members"]}
        self.journal.finish(key, retryable=True)
        for mid in (8, 9):
            _, body, _ = self.journal.begin(dict(payload(), members=[member(mid, "7")]))
            self.assertEqual(body["members"][0]["random_id"], random_ids[mid])

    def test_a_ready_request_with_the_same_members_still_checks_its_fingerprint(self):
        key, _, _ = self.journal.begin(payload())
        self.journal.finish(key, retryable=True)
        with self.assertRaisesRegex(UserError, "operation_payload_mismatch"):
            self.journal.begin(dict(payload(), members=[dict(member(), text="edited")]))
        self.assertEqual(self.journal.begin(payload())[0], key)

    def test_a_ready_request_to_legacy_general_still_blocks_its_alias(self):
        key, _, _ = self.journal.begin(dict(payload(), topic=2))
        self.journal.finish(key, retryable=True)
        self.journal.db.execute("UPDATE deliveries SET topic=1")
        with self.assertRaisesRegex(UserError, "operation_payload_mismatch"):
            self.journal.begin(payload())

    def client(self, mode):
        client = UserClient(self.root, user_id=41)
        client._command = (
            sys.executable,
            str(Path(__file__).with_name("user_pipe.py")),
            mode,
            str(self.root),
        )
        self.addAsyncCleanup(client.close)
        return client

    async def test_scope_guard_does_not_change_the_operation_or_its_fingerprint(self):
        client = self.client("scope")
        with self.assertRaisesRegex(UserError, "send_not_sent"):
            await client.deliver(self.journal, **payload(), source_topic=41)
        row = next(self.journal.unresolved())
        self.assertEqual(row["state"], "ready")
        result = await client.deliver(self.journal, **payload())
        self.assertEqual(result["operation_id"], row["operation"])
        repeat = await client.deliver(self.journal, **payload(), source_topic=41)
        self.assertTrue(repeat["duplicate"])
        self.assertEqual(self.log.read_text().splitlines().count("send"), 2)

    def test_journal_only_accepts_canonical_destinations(self):
        for field, extra in (("topic", [1]), ("reply", [])):
            for value in [True, False, -1, 0, 2**31, 3.0, "5"] + extra:
                with self.subTest(field=field, value=value):
                    with self.assertRaisesRegex(ValueError, "invalid_" + field):
                        self.journal.begin(dict(payload(), **{field: value}))
        self.assertEqual(list(self.journal.unresolved()), [])
        self.journal.begin(dict(payload(), reply=1, topic=2))

    async def test_general_alias_blocks_legacy_overlap_and_never_sends_a_fake_reply(self):
        legacy = dict(payload(), topic=1)
        with self.assertRaisesRegex(ValueError, "invalid_topic"):
            self.journal.begin(legacy)
        # A pre-upgrade row must still block a canonical General destination.
        key = "a" * 64
        with self.journal.transaction():
            self.journal.db.execute(
                "INSERT INTO deliveries VALUES(?,?,?,?,?,1,NULL,'pending',NULL,0)",
                (key, "b" * 64, legacy["source"], legacy["target"], legacy["mode"]),
            )
            self.journal.db.execute(
                "INSERT INTO members VALUES(?,0,?,'71',NULL)",
                (key, legacy["members"][0]["message_id"]),
            )
        self.journal.finish(key, ids=[47])
        client = self.client("normal")
        with self.assertRaisesRegex(ValueError, "invalid_topic"):
            await client.deliver(self.journal, **legacy)
        with self.assertRaisesRegex(UserError, "operation_payload_mismatch"):
            await client.deliver(self.journal, **payload())
        self.assertNotIn("send", self.log.read_text().splitlines())

    async def test_same_request_is_single_flight_and_stable_across_restart(self):
        client = self.client("normal")
        receipts = await asyncio.gather(
            *(client.deliver(self.journal, **payload()) for _ in range(12))
        )
        self.assertEqual(sum(r["duplicate"] for r in receipts), 11)
        self.assertTrue(all(r["ids"] == [47] for r in receipts))
        await client.close()
        self.journal.close()
        other = self.client("normal")
        restarted = Journal(self.path)
        self.addCleanup(restarted.close)
        restarted.bind(41)
        self.assertTrue((await other.deliver(restarted, **payload()))["duplicate"])
        self.assertEqual(self.log.read_text().splitlines().count("send"), 1)
        self.assertEqual(list(restarted.unresolved()), [])
        for path in self.root.glob("delivery.db*"):
            if path.suffix == ".lock":
                self.assertEqual(path.stat().st_size, 0)
                continue
            self.assertNotIn(b"fixture-secret-body", path.read_bytes())
        with self.assertRaisesRegex(UserError, "account_mismatch"):
            restarted.bind(55)

    async def test_confirmed_upload_survives_rename_without_cleaning_new_file(self):
        client = self.client("normal")
        p = dict(payload(), mode="upload")
        m = p["members"][0]
        m["file"] = {"path": "Old/clip.mp4", "sha256": "0" * 64}
        first = await client.deliver(self.journal, **p)
        self.journal.close()
        self.journal = Journal(self.path)
        self.addCleanup(self.journal.close)
        self.journal.bind(41)
        m["file"]["path"] = "New/clip.mp4"
        result = await client.deliver(self.journal, **p, cleanup=True)
        self.assertTrue(result["duplicate"])
        self.assertEqual(result["ids"], first["ids"])
        self.assertEqual(result["retained"], [9])
        self.assertEqual(self.log.read_text().splitlines().count("send"), 1)
        self.assertNotIn("cleanup", self.log.read_text())
        for change in (
            {"text": "edited"}, {"media_id": "document:88"}, {"size": 43},
            {"file": {"path": "New/clip.mp4", "sha256": "1" * 64}},
        ):
            with self.assertRaisesRegex(UserError, "operation_payload_mismatch"):
                self.journal.begin(dict(p, members=[dict(m, **change)]))

    def test_relocation_requires_confirmation_and_a_known_fingerprint(self):
        p = dict(payload(), mode="upload")
        m = p["members"][0]
        m["file"] = {"path": "old/a", "sha256": "0" * 64}
        op, _, _ = self.journal.begin(p)
        m["file"]["path"] = "new/a"
        with self.assertRaisesRegex(UserError, "operation_payload_mismatch"):
            self.journal.begin(p)
        self.journal.finish(op, [12])
        # Simulate a pre-upgrade database with only the original full hash.
        self.journal.db.execute("DELETE FROM upload_fingerprints")
        with self.assertRaisesRegex(UserError, "operation_payload_mismatch"):
            self.journal.begin(p)
        m["file"]["path"] = "old/a"
        self.assertEqual(self.journal.begin(p), (op, None, [12]))
        m["file"]["path"] = "new/a"
        self.assertEqual(self.journal.begin(p), (op, None, [12]))

    async def test_receipt_before_cleanup_and_failed_cleanup_is_safe(self):
        client = self.client("normal")
        p = payload()
        p["mode"] = "upload"
        p["members"][0]["file"] = {"path": "clip.mp4", "sha256": "0" * 64}
        calls = []

        async def confirm(request, **options):
            calls.append(request["op"])
            if request["op"] == "send":
                self.assertEqual(next(self.journal.unresolved())["state"], "pending")
                return {"ids": [12]}
            self.assertEqual(list(self.journal.unresolved()), [])
            raise UserError("sha256_mismatch")

        client._call = confirm
        result = await client.deliver(self.journal, cleanup=True, **p)
        self.assertEqual(calls, ["send", "cleanup"])
        self.assertEqual(result["retained"], [9])
        self.assertEqual(result["ids"], [12])

    async def test_lost_response_is_frozen_even_when_the_source_is_edited(self):
        client = self.client("uncertain")
        with self.assertRaises(SendUnknown):
            await client.deliver(self.journal, **payload())
        with self.assertRaises(SendUnknown):
            await client.deliver(self.journal, **payload())
        p = payload()
        p["members"][0]["text"] = "different"
        with self.assertRaisesRegex(UserError, "operation_payload_mismatch"):
            await client.deliver(self.journal, **p)
        self.assertEqual(self.log.read_text().splitlines().count("send"), 1)
        record = next(self.journal.unresolved())
        self.assertEqual(record["state"], "unknown")
        self.journal.reconcile(record["operation"], confirmed=[77])
        self.assertEqual((await client.deliver(self.journal, **payload()))["ids"], [77])
        self.assertEqual(self.log.read_text().splitlines().count("send"), 1)

    async def test_partial_album_never_retries_or_deletes(self):
        client = self.client("partial")
        p = payload()
        p["members"] = [member(9, "551"), member(15, "551")]
        with self.assertRaises(SendUnknown):
            await client.deliver(self.journal, **p)
        row = next(self.journal.unresolved())
        self.assertEqual(
            [m["state"] for m in row["messages"]], ["confirmed", "unknown"]
        )
        with self.assertRaisesRegex(UserError, "receipt_conflict"):
            self.journal.reconcile(row["operation"], verified_absent=True)
        with self.assertRaisesRegex(UserError, "receipt_conflict"):
            self.journal.reconcile(row["operation"], confirmed=[49, 50])
        self.journal.reconcile(row["operation"], confirmed=[47, 50])
        self.assertEqual((await client.deliver(self.journal, **p))["ids"], [47, 50])
        self.assertNotIn("cleanup", self.log.read_text())

    async def test_rejected_write_remains_distinct(self):
        client = self.client("refused")
        with self.assertRaisesRegex(UserError, "send_rejected"):
            await client.deliver(self.journal, **payload())
        self.assertEqual(next(self.journal.unresolved())["state"], "rejected")
        self.assertEqual(self.log.read_text().splitlines().count("send"), 1)

    def test_crash_is_frozen_and_explicit_absence_reuses_the_random_id(self):
        key, body, _ = self.journal.begin(payload())
        old_random = body["members"][0]["random_id"]
        self.journal.close()
        again = Journal(self.path)
        self.addCleanup(again.close)
        again.bind(41)
        with self.assertRaises(SendUnknown):
            again.begin(payload())
        again.reconcile(key, verified_absent=True)
        key2, rearmed, _ = again.begin(payload())
        self.assertEqual(key, key2)
        self.assertEqual(rearmed["members"][0]["random_id"], old_random)

    def test_delivery_states_report_each_member_with_its_operation(self):
        body = payload()
        body["members"] = [member(8, "7"), member(9, "7")]
        key, _, _ = self.journal.begin(body)
        states = lambda *ids, **kw: self.journal.delivery_states(41, 93, ids, **kw)
        self.assertEqual(states(8, 10), {8: ("pending", frozenset({8, 9}))})
        self.journal.finish(key, [81, 82])
        self.assertEqual(states(9), {9: ("confirmed", frozenset({8, 9}))})
        self.assertEqual(states(9, topic=5), {})
        self.assertEqual(self.journal.delivery_states(41, 94, [9]), {})

    def test_lease_separates_a_crash_from_a_live_sender(self):
        key, _, _ = self.journal.begin(payload())
        self.journal.bind(41)
        current = Journal(self.path)
        self.addCleanup(current.close)
        with self.assertRaisesRegex(UserError, "journal_in_use"):
            current.reconcile(key, verified_absent=True)
        with self.assertRaisesRegex(UserError, "journal_in_use"):
            current.bind(41)
        self.assertEqual(next(current.unresolved())["state"], "pending")
        self.journal.close()
        current.reconcile(key, confirmed=[86])
        current.bind(41)
        self.assertEqual(current.begin(payload())[2], [86])

    def test_album_partitions_must_be_disjoint_and_canonical(self):
        p = payload()
        for bad in [
            [member(4, "8"), member(4, "8")],
            [member(4, "8"), member(5, "7")],
            [member(4, 8)],
            [member(6), member(7)],
            [member(5, "7"), member(4, "7")],
        ]:
            with self.assertRaises((UserError, ValueError)):
                self.journal.begin(dict(p, members=bad))
        for low in (1, 3):
            key, _, _ = self.journal.begin(
                dict(p, members=[member(low, "8"), member(low + 1, "8")])
            )
            self.journal.finish(key, [low + 10, low + 11])
        for overlap in [[member(1)], [member(2, "8"), member(3, "8")]]:
            with self.assertRaisesRegex(UserError, "operation_payload_mismatch"):
                self.journal.begin(dict(p, members=overlap))

    def test_malformed_partial_receipts_cannot_be_rearmed(self):
        key, _, _ = self.journal.begin(
            dict(payload(), members=[member(1, "8"), member(2, "8")])
        )
        self.assertEqual(self.journal.finish(key, [17]), "unknown")
        row = next(self.journal.unresolved())
        self.assertEqual(row["evidence_ids"], [17])
        self.assertEqual([x["remote_id"] for x in row["messages"]], [None, None])
        with self.assertRaisesRegex(UserError, "receipt_conflict"):
            self.journal.reconcile(key, verified_absent=True)
        self.journal.reconcile(key, confirmed=[18, 17])

    async def test_pre_dispatch_cancellation_and_flood_keep_same_intent(self):
        from tmd_grammers import DownloadCancelled

        client = self.client("slow")
        calls = iter([False, False, False, True])
        with self.assertRaises(DownloadCancelled):
            await client.deliver(
                self.journal, **payload(), cancelled=lambda: next(calls)
            )
        row = next(self.journal.unresolved())
        self.assertEqual(row["state"], "ready")
        self.assertNotIn("send", self.log.read_text().splitlines())
        with self.assertRaisesRegex(UserError, "flood_wait"):
            await client.deliver(self.journal, **payload())
        again = next(self.journal.unresolved())
        self.assertEqual(again["operation"], row["operation"])
        self.assertEqual(again["state"], "ready")
        result = await client.deliver(self.journal, **payload())
        self.assertEqual(result["ids"], [47])
        self.assertEqual(result["operation_id"], row["operation"])

    async def test_api_binding_and_nonfatal_preflight(self):
        client = self.client("transient")
        with self.assertRaisesRegex(UserError, "query_failed"):
            await client.start()
        await client.start()
        self.assertEqual(client.binding, "a" * 64)
        self.journal.close()
        current = Journal(self.path)
        self.addCleanup(current.close)
        current.bind(41, client.binding)
        other = self.client("changed_api")
        other._hello["expected_binding"] = current.binding
        with self.assertRaisesRegex(UserError, "account_mismatch"):
            await other.start()

    async def test_success_without_ids_does_not_authorize_a_replay(self):
        client = self.client("missing_receipt")
        with self.assertRaises(SendUnknown):
            await client.deliver(self.journal, **payload())
        row = next(self.journal.unresolved())
        self.assertEqual(row["state"], "unknown")
        with self.assertRaisesRegex(UserError, "receipt_conflict"):
            self.journal.reconcile(row["operation"], verified_absent=True)
        self.journal.reconcile(row["operation"], confirmed=[32])

    async def test_pipe_loss_while_waiting_for_writer_is_definitely_unsent(self):
        client = self.client("normal")
        await client.start()
        conn = client._connection
        async with conn.lock:
            task = asyncio.create_task(client.deliver(self.journal, **payload()))
            await asyncio.sleep(0)
            before = next(self.journal.unresolved())
            self.assertEqual(before["state"], "pending")
            conn._fail(PipeLost("closed"))
        with self.assertRaisesRegex(UserError, "^send_not_sent$") as failure:
            await task
        self.assertNotIsInstance(failure.exception, SendUnknown)
        self.assertEqual(next(self.journal.unresolved())["state"], "ready")
        self.assertNotIn("send", self.log.read_text().splitlines())
        result = await client.deliver(self.journal, **payload())
        self.assertEqual(result["operation_id"], before["operation"])
        self.assertEqual(self.log.read_text().splitlines().count("send"), 1)

    async def test_a_busy_error_after_submission_is_not_a_retry_signal(self):
        client = self.client("normal")

        async def mock_request(request, **options):
            options["before_write"]()
            raise UserError("busy")

        client._call = mock_request
        with self.assertRaises(SendUnknown):
            await client.deliver(self.journal, **payload())
        self.assertEqual(next(self.journal.unresolved())["state"], "unknown")

    async def test_cancelled_waiter_keeps_rejection_from_original_send(self):
        client = self.client("stop_send")
        started = asyncio.Event()
        sending = asyncio.create_task(
            client.deliver(self.journal, **payload(), progress=lambda _: started.set())
        )
        await asyncio.wait_for(started.wait(), 10)
        sending.cancel()
        with self.assertRaisesRegex(UserError, "send_rejected"):
            await asyncio.wait_for(sending, 5)
        self.assertEqual(next(self.journal.unresolved())["state"], "rejected")
