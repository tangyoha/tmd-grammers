"""Durable single-flight semantics for the independent Windows client."""
import asyncio
import io
import json
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from tmd_grammers import DownloadCancelled, Journal, UserClient, UserError, SendUnknown
from tmd_grammers import protocol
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


def begin(journal, job, **options):
    with journal.transaction():
        return journal.begin(job, **options)


def finish(journal, key, state, ids=None):
    """Store the outcome of a send."""
    ids = ids or [None] * len(journal._members(key))
    with journal.transaction():
        journal._record(key, state, ids, None if state == "confirmed" else state)


class JournalCase(unittest.IsolatedAsyncioTestCase):
    """A temporary journal and isolated subprocesses sharing its directory."""

    binding = None

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.path = self.root / "delivery.db"
        self.log = self.root / "synthetic.log"
        self.journal = Journal(self.path)
        self.addCleanup(self.journal.close)
        self.journal.bind(41, self.binding)
        self.db = self.journal.db

    def client(self, mode="normal"):
        client = UserClient(self.root, user_id=41)
        client._command = (
            sys.executable,
            str(Path(__file__).with_name("user_pipe.py")),
            mode,
            str(self.root),
        )
        self.addAsyncCleanup(client.close)
        return client

    def calls(self, op):
        return self.log.read_text().splitlines().count(op)


class JournalTests(JournalCase):
    def test_cli_will_not_reconcile_against_a_live_application(self):
        key, _, _ = begin(self.journal, payload())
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

    def test_cli_does_not_accept_abbreviated_decisions_or_initialize_a_wrong_file(self):
        key, _, _ = begin(self.journal, payload())
        self.journal.close()
        other = self.root / "other.db"
        other.touch()
        for argv in ([str(other), "--operation", key, "--verified-absent"], [str(self.path), "--operation", key, "--v"]):
            with patch.object(sys, "stderr", io.StringIO()), self.assertRaises(SystemExit):
                reconcile(argv)
        self.assertEqual(other.read_bytes(), b"")
        current = Journal(self.path)
        self.addCleanup(current.close)
        self.assertEqual(next(current.unresolved())["state"], "pending")

    def album(self, *ids, group="7", **extra):
        return dict(payload(), members=[dict(member(i, group), **extra) for i in ids])

    def test_only_a_proven_non_send_can_be_reshaped(self):
        for base, (state, ids) in enumerate(
            (("pending", None), ("unknown", None), ("unknown", [17, None]), ("rejected", None), ("ready", None)), 1
        ):
            with self.subTest(state=state, ids=ids):
                base *= 100
                key, body, _ = begin(self.journal, self.album(base, base + 1))
                random_ids = {m["message_id"]: m["random_id"] for m in body["members"]}
                if state != "pending":
                    finish(self.journal, key, state, ids)
                changed = self.album(base, base + 1, base + 2, group="8", text="edited")
                with self.assertRaisesRegex(UserError, "operation_payload_mismatch"):
                    begin(self.journal, changed)
                if state in ("pending", "unknown"):
                    with self.assertRaisesRegex(UserError, "send_review"):
                        begin(self.journal, changed, retry=True)
                    self.assertEqual({i: r for i, r, _ in self.journal._members(key)}, random_ids)
                    continue
                _, body, _ = begin(self.journal, changed, retry=True)
                self.assertEqual({m["message_id"]: m["random_id"] for m in body["members"][:2]}, random_ids)

    def test_a_split_retry_keeps_the_random_id_of_a_member_left_out(self):
        key, body, _ = begin(self.journal, self.album(8, 9))
        random_ids = {m["message_id"]: m["random_id"] for m in body["members"]}
        finish(self.journal, key, "rejected")
        for mid in (8, 9):
            _, body, _ = begin(self.journal, self.album(mid), retry=True)
            self.assertEqual(body["members"][0]["random_id"], random_ids[mid])

    def test_a_retry_never_repeats_a_confirmed_member(self):
        key, _, _ = begin(self.journal, self.album(8, 9))
        finish(self.journal, key, "unknown", [81, None])
        self.assertEqual(self.journal.member_states(41, 93, [8, 9]), {8: "confirmed", 9: "review"})
        for ids in ((8, 10), (9,), (8, 9)):
            with self.assertRaisesRegex(UserError, "send_review"):
                begin(self.journal, self.album(*ids), retry=True)
        self.journal.reconcile(key, confirmed=[81, 82])
        self.assertEqual(self.journal.member_states(41, 93, [8, 9, 10]), dict.fromkeys((8, 9), "confirmed"))
        self.assertEqual(begin(self.journal, self.album(8, 9), retry=True)[2], [81, 82])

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
        self.assertEqual(self.calls("send"), 2)

    def test_journal_only_accepts_canonical_destinations(self):
        for field, extra in (("topic", [1]), ("reply", [])):
            for value in [True, False, -1, 0, 2**31, 3.0, "5"] + extra:
                with self.subTest(field=field, value=value):
                    with self.assertRaisesRegex(ValueError, "invalid_" + field):
                        begin(self.journal, dict(payload(), **{field: value}))
        self.assertEqual(list(self.journal.unresolved()), [])
        begin(self.journal, dict(payload(), reply=1, topic=2))

    async def test_general_alias_blocks_legacy_overlap_and_never_sends_a_fake_reply(self):
        legacy = dict(payload(), topic=1)
        with self.assertRaisesRegex(ValueError, "invalid_topic"):
            begin(self.journal, legacy)
        # A pre-upgrade row must still block a canonical General destination.
        key = "a" * 64
        with self.journal.transaction():
            self.journal.db.execute(
                "INSERT INTO deliveries VALUES(?,?,?,?,?,1,NULL,'confirmed',NULL,0)",
                (key, "b" * 64, legacy["source"], legacy["target"], legacy["mode"]),
            )
            self.journal.db.execute(
                "INSERT INTO members VALUES(?,0,?,'71',47)",
                (key, legacy["members"][0]["message_id"]),
            )
        client = self.client()
        with self.assertRaisesRegex(ValueError, "invalid_topic"):
            await client.deliver(self.journal, **legacy)
        with self.assertRaisesRegex(UserError, "operation_payload_mismatch"):
            await client.deliver(self.journal, **payload())
        self.assertNotIn("send", self.log.read_text().splitlines())

    async def test_same_request_is_single_flight_and_stable_across_restart(self):
        client = self.client()
        receipts = await asyncio.gather(
            *(client.deliver(self.journal, **payload()) for _ in range(12))
        )
        self.assertEqual(sum(r["duplicate"] for r in receipts), 11)
        self.assertTrue(all(r["ids"] == [47] for r in receipts))
        await client.close()
        self.journal.close()
        other = self.client()
        restarted = Journal(self.path)
        self.addCleanup(restarted.close)
        restarted.bind(41)
        self.assertTrue((await other.deliver(restarted, **payload()))["duplicate"])
        self.assertEqual(self.calls("send"), 1)
        self.assertEqual(list(restarted.unresolved()), [])
        for path in self.root.glob("delivery.db*"):
            if path.suffix == ".lock":
                self.assertEqual(path.stat().st_size, 0)
                continue
            self.assertNotIn(b"fixture-secret-body", path.read_bytes())
        with self.assertRaisesRegex(UserError, "account_mismatch"):
            restarted.bind(55)

    async def test_confirmed_upload_survives_rename_without_cleaning_new_file(self):
        client = self.client()
        p = dict(payload(), mode="upload")
        m = p["members"][0]
        m["file"] = {"path": "Old/clip.mp4", "sha256": "0" * 64}
        for duplicate in (False, True):
            result = await client.deliver(self.journal, **p, cleanup=True)
            self.assertEqual(result["retained"], [9])
            self.assertEqual(result["ids"], [47])
            self.assertEqual(result["duplicate"], duplicate)
        self.assertEqual(list(self.journal.unresolved()), [])
        self.assertNotIn("cleanup", protocol.CAPS)
        self.journal.close()
        self.journal = Journal(self.path)
        self.addCleanup(self.journal.close)
        self.journal.bind(41)
        m["file"]["path"] = "New/clip.mp4"
        result = await client.deliver(self.journal, **p, cleanup=True)
        self.assertTrue(result["duplicate"])
        self.assertEqual(result["ids"], [47])
        self.assertEqual(result["retained"], [9])
        self.assertEqual(self.calls("send"), 1)
        self.assertNotIn("cleanup", self.log.read_text())
        for change in (
            {"text": "edited"}, {"media_id": "document:88"}, {"size": 43},
            {"file": {"path": "New/clip.mp4", "sha256": "1" * 64}},
        ):
            with self.assertRaisesRegex(UserError, "operation_payload_mismatch"):
                begin(self.journal, dict(p, members=[dict(m, **change)]))

    def test_relocation_requires_confirmation_and_a_known_fingerprint(self):
        p = dict(payload(), mode="upload")
        m = p["members"][0]
        m["file"] = {"path": "old/a", "sha256": "0" * 64}
        op, _, _ = begin(self.journal, p)
        m["file"]["path"] = "new/a"
        with self.assertRaisesRegex(UserError, "operation_payload_mismatch"):
            begin(self.journal, p)
        finish(self.journal, op, "confirmed", [12])
        # Simulate a pre-upgrade database with only the original full hash.
        self.journal.db.execute("DELETE FROM upload_fingerprints")
        with self.assertRaisesRegex(UserError, "operation_payload_mismatch"):
            begin(self.journal, p)
        m["file"]["path"] = "old/a"
        self.assertEqual(begin(self.journal, p), (op, None, [12]))
        m["file"]["path"] = "new/a"
        self.assertEqual(begin(self.journal, p), (op, None, [12]))

    async def test_lost_response_is_frozen_even_when_the_source_is_edited(self):
        client = self.client("uncertain")
        for _ in range(2):
            with self.assertRaises(SendUnknown):
                await client.deliver(self.journal, **payload())
        with self.assertRaisesRegex(UserError, "send_review"):
            await client.deliver(self.journal, **payload(), retry=True)
        self.assertEqual(self.journal.member_states(41, 93, [9]), {9: "review"})
        p = payload()
        p["members"][0]["text"] = "different"
        with self.assertRaisesRegex(UserError, "operation_payload_mismatch"):
            await client.deliver(self.journal, **p)
        self.assertEqual(self.calls("send"), 1)
        record = next(self.journal.unresolved())
        self.assertEqual(record["state"], "unknown")
        self.journal.reconcile(record["operation"], confirmed=[77])
        self.assertEqual((await client.deliver(self.journal, **payload()))["ids"], [77])
        self.assertEqual(self.calls("send"), 1)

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
        self.assertEqual(self.calls("send"), 1)

    def test_crash_is_frozen_and_explicit_absence_reuses_the_random_id(self):
        key, body, _ = begin(self.journal, payload())
        old_random = body["members"][0]["random_id"]
        self.journal.close()
        again = Journal(self.path)
        self.addCleanup(again.close)
        again.bind(41)
        with self.assertRaises(SendUnknown):
            begin(again, payload())
        again.reconcile(key, verified_absent=True)
        key2, rearmed, _ = begin(again, payload())
        self.assertEqual(key, key2)
        self.assertEqual(rearmed["members"][0]["random_id"], old_random)

    def test_member_states_answer_for_each_member_on_this_route(self):
        states = lambda *ids, target=93, **kw: self.journal.member_states(41, target, ids, **kw)
        key, _, _ = begin(self.journal, self.album(8, 9))
        self.assertEqual(states(8, 9, 10), {8: "pending", 9: "pending"})
        finish(self.journal, key, "unknown", [81, None])
        self.assertEqual(states(8, 9), {8: "confirmed", 9: "review"})
        self.assertEqual(states(8, topic=5), {})
        self.assertEqual(states(8, target=94), {})

    def test_lease_separates_a_crash_from_a_live_sender(self):
        key, _, _ = begin(self.journal, payload())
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
        self.assertEqual(begin(current, payload())[2], [86])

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
                begin(self.journal, dict(p, members=bad))
        for low in (1, 3):
            key, _, _ = begin(
                self.journal, dict(p, members=[member(low, "8"), member(low + 1, "8")])
            )
            finish(self.journal, key, "confirmed", [low + 10, low + 11])
        for overlap in [[member(1)], [member(2, "8"), member(3, "8")]]:
            with self.assertRaisesRegex(UserError, "operation_payload_mismatch"):
                begin(self.journal, dict(p, members=overlap))

    def test_unassigned_receipts_of_an_older_version_cannot_be_rearmed(self):
        for mid, evidence in ((1, [17]), (3, [])):
            with self.subTest(evidence=evidence):
                key, _, _ = begin(self.journal, self.album(mid, mid + 1))
                finish(self.journal, key, "unknown")
                self.db.execute("UPDATE deliveries SET reason='malformed' WHERE operation=?", (key,))
                self.db.executemany("INSERT INTO receipt_evidence VALUES(?,?)", [(key, i) for i in evidence])
                row = next(self.journal.unresolved())
                self.assertEqual((row["operation"], row["evidence_ids"]), (key, evidence))
                with self.assertRaisesRegex(UserError, "receipt_conflict"):
                    self.journal.reconcile(key, verified_absent=True)
                self.journal.reconcile(key, confirmed=[18, 17] if mid == 1 else [19, 20])

    async def test_cancellation_precedes_intent_and_flood_keeps_it(self):
        client = self.client("slow")
        await client.start()
        stop = asyncio.Event()
        async with client._connection.lock:
            task = asyncio.create_task(
                client.deliver(self.journal, **payload(), cancelled=stop.is_set)
            )
            await asyncio.sleep(0)
            stop.set()
        with self.assertRaises(DownloadCancelled):
            await task
        self.assertEqual(list(self.journal.unresolved()), [])
        self.assertNotIn("send", self.log.read_text().splitlines())
        with self.assertRaisesRegex(UserError, "flood_wait"):
            await client.deliver(self.journal, **payload())
        row = next(self.journal.unresolved())
        self.assertEqual(row["state"], "ready")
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

    async def test_pipe_loss_while_waiting_for_writer_is_definitely_unsent(self):
        client = self.client()
        await client.start()
        conn = client._connection
        async with conn.lock:
            task = asyncio.create_task(client.deliver(self.journal, **payload()))
            await asyncio.sleep(0)
            self.assertFalse(task.done())
            self.assertEqual(list(self.journal.unresolved()), [])
            conn._fail(PipeLost("closed"))
        with self.assertRaisesRegex(UserError, "^send_not_sent$") as failure:
            await task
        self.assertNotIsInstance(failure.exception, SendUnknown)
        self.assertEqual(list(self.journal.unresolved()), [])
        self.assertNotIn("send", self.log.read_text().splitlines())
        result = await client.deliver(self.journal, **payload())
        self.assertEqual(result["ids"], [47])
        self.assertEqual(self.calls("send"), 1)

    async def test_a_busy_error_after_submission_is_not_a_retry_signal(self):
        client = self.client()

        original = client._call

        async def mock_request(request, **options):
            response = await original(request, **options)
            if request["op"] == "send":
                raise UserError("busy")
            return response

        client._call = mock_request
        self.assertEqual((await client.deliver(self.journal, **payload()))["ids"], [47])
        self.assertEqual(self.calls("send"), 1)
        self.assertEqual(list(self.journal.unresolved()), [])

    async def test_cancelled_waiter_keeps_rejection_from_original_send(self):
        client = self.client("stop_send")
        started = asyncio.Event()
        sending = asyncio.create_task(
            client.deliver(
                self.journal,
                **payload(),
                progress=lambda _: started.set(),
            )
        )
        await asyncio.wait_for(started.wait(), 10)
        sending.cancel()
        with self.assertRaisesRegex(UserError, "send_rejected"):
            await asyncio.wait_for(sending, 5)
        self.assertEqual(next(self.journal.unresolved())["state"], "rejected")

    async def test_writer_rechecks_the_connection_and_account_before_reserving(self):
        client = self.client()
        await client.start()
        conn = client._connection
        for attr, value, code in (
            ("_connection", protocol.Connection(), "send_not_sent"),
            ("identity", {"id": "42"}, "account_mismatch"),
        ):
            async with conn.lock:
                task = asyncio.create_task(
                    client.deliver(self.journal, **payload())
                )
                await asyncio.sleep(0)
                self.assertTrue(client._writes.locked())
            with (
                patch.object(client, attr, value),
                self.assertRaisesRegex(UserError, code),
            ):
                await task
        self.assertEqual(list(self.journal.unresolved()), [])
        self.assertNotIn("send", self.log.read_text().splitlines())

    async def test_only_the_encoded_request_reserves_and_commit_precedes_write(self):
        client = self.client()
        await client.start()
        conn = client._connection
        conn.serial = 999
        observer = sqlite3.connect(self.path)
        self.addCleanup(observer.close)
        seen = []
        encode, write = protocol.encode, conn.proc.stdin.write

        def frame(data, limit):
            op = data["request"]["op"]
            if op in ("send_prepare", "send"):
                self.assertTrue(conn.lock.locked() and self.journal.db.in_transaction)
                self.assertEqual(data["epoch"], conn.epoch)
            if op == "send_prepare":
                self.assertEqual(data["id"], 1000)
                self.assertEqual(data["request"]["args"]["job"]["source_scope"]["id"], 42)
                self.assertIsNone(observer.execute("SELECT state FROM deliveries").fetchone())
            return encode(data, limit)

        def send(data):
            self.assertTrue(conn.lock.locked())
            self.assertIn(json.loads(data)["id"], conn.pending)
            self.assertFalse(self.journal.db.in_transaction)
            op = json.loads(data)["request"]["op"]
            if op in ("send_prepare", "send"):
                self.assertEqual(
                    observer.execute("SELECT state,phase FROM deliveries,publish_tickets").fetchone(),
                    ("pending", "staging" if op == "send_prepare" else "linked"),
                )
            if op == "send_ack":
                self.assertEqual(observer.execute("SELECT state FROM deliveries").fetchone(), ("confirmed",))
                self.assertEqual(observer.execute("SELECT COUNT(*) FROM publish_acks").fetchone(), (1,))
            seen.append(op)
            write(data)

        with (
            patch.object(protocol, "encode", frame),
            patch.object(conn.proc.stdin, "write", send),
        ):
            for duplicate in (False, True):
                result = await client.deliver(self.journal, **payload(), source_topic=42)
                self.assertEqual(result["duplicate"], duplicate)
        self.assertEqual(conn.serial, 1003)
        self.assertEqual(seen, ["send_prepare", "send", "send_status", "send_ack"])

    async def test_no_reservation_on_busy_or_oversize(self):
        client = self.client()
        await client.start()
        with (
            patch.object(client._connection, "pending", dict.fromkeys(range(16))),
            self.assertRaisesRegex(UserError, "^busy$"),
        ):
            await client.deliver(self.journal, **payload())
        large = payload()
        large["members"][0]["text"] = "a" * protocol.LIMIT
        with self.assertRaisesRegex(UserError, "^request_too_large$"):
            await client.deliver(self.journal, **large)
        self.assertEqual(list(self.journal.unresolved()), [])
        self.assertNotIn("send", self.log.read_text().splitlines())

    async def test_failed_reservation_restores_the_retry(self):
        client = self.client()
        key, _, _ = begin(self.journal, self.album(8, 9))
        finish(self.journal, key, "rejected")
        original = self.journal._members(key)
        self.db.execute(
            "CREATE TRIGGER full BEFORE INSERT ON publish_tickets BEGIN SELECT RAISE(ABORT, 'storage'); END"
        )
        with self.assertRaisesRegex(sqlite3.IntegrityError, "storage"):
            await client.deliver(self.journal, **self.album(8, 9), retry=True)
        self.assertFalse(self.db.in_transaction)
        self.assertEqual(self.journal._members(key), original)
        self.assertIsNone(self.db.execute("SELECT * FROM withdrawn").fetchone())
        self.assertNotIn("send", self.log.read_text().splitlines())

    async def test_only_a_started_send_without_an_answer_needs_a_review(self):
        for mid, (mode, error, state) in enumerate((
            ("error_flood_wait", UserError, "ready"),
            ("error_send_not_sent", UserError, "ready"),
            ("error_send_cancelled", DownloadCancelled, "ready"),
            ("refused", UserError, "rejected"),
            ("error_channel_private", UserError, "rejected"),
            ("error_missing_file", UserError, "rejected"),
            ("error_send_unknown", SendUnknown, "review"),
            ("error_timeout", SendUnknown, "review"),
            ("error_random_id_duplicate", SendUnknown, "review"),
            ("error_new_code", SendUnknown, "review"),
            ("missing_receipt", SendUnknown, "review"),
            ("global_flood", UserError, "review"),
        ), 1):
            with self.subTest(mode=mode):
                client = self.client(mode)
                with self.assertRaises(error) as caught:
                    await client.deliver(self.journal, **self.album(mid), retry=True)
                self.assertIs(type(caught.exception), error)
                self.assertEqual(self.journal.member_states(41, 93, [mid]), {mid: state})
                await client.close()
        # A broadcast stopped the last worker before it could answer. The next one can.
        for flag in ("active", "review"):
            row = next(r for r in self.journal.unresolved() if r["messages"][0]["source_id"] == mid)
            self.assertTrue(row[flag])
            await self.client().recover_tickets(self.journal)

    async def test_receipt_failure_cannot_lose_a_worker_result(self):
        client = self.client()
        self.journal.db.execute(
            "CREATE TRIGGER full BEFORE UPDATE OF state ON deliveries WHEN NEW.state='confirmed' "
            "BEGIN SELECT RAISE(ABORT, 'storage'); END"
        )
        with self.assertRaisesRegex(sqlite3.IntegrityError, "storage"):
            await client.deliver(self.journal, **payload())
        row = next(self.journal.unresolved())
        self.assertTrue(row["active"])
        self.assertIsNone(row["messages"][0]["remote_id"])
        self.journal.db.execute("DROP TRIGGER full")
        result = await client.deliver(self.journal, **payload())
        self.assertEqual(result["ids"], [47])
        self.assertTrue(result["duplicate"])
        self.assertEqual(self.calls("send"), 1)

    async def test_flood_on_a_heartbeat_does_not_refund_a_send(self):
        client = self.client("stop_send")
        await client.start()
        with (
            patch("tmd_grammers.user.time") as clock,
            patch.object(
                client._connection, "control", side_effect=UserError("flood_wait")
            ) as ping,
        ):
            clock.monotonic.side_effect = iter([0, 0, 0, 21, 22] + list(range(23, 123)))
            with self.assertRaises(SendUnknown):
                await asyncio.wait_for(
                    client.deliver(self.journal, **payload()), 5
                )
            ping.assert_awaited_once_with("ping")
        self.assertEqual(next(self.journal.unresolved())["state"], "unknown")

    async def test_cancelling_during_ping_cleanup_preserves_the_send_outcome(self):
        client = self.client()
        await client.start()

        async def during_cleanup(mid, code):
            final = asyncio.get_running_loop().create_future()

            original = client._connection.submit

            async def submit(request, progress, before_write, *, prepare):
                if request["op"] != "send":
                    return await original(request, progress, before_write, prepare=prepare)
                prepare(lambda request: request)
                before_write()
                return 99, final, False

            async def ping(op):
                path = self.root / self.db.execute("SELECT ticket FROM publish_tickets").fetchone()[0]
                record = json.loads(path.read_text())
                if code:
                    record.update(state="error", started=True, error=code)
                    final.set_exception(UserError(code))
                else:
                    record.update(state="result", started=True, ids=[47])
                    final.set_result({"ids": [47]})
                path.write_text(json.dumps(record))
                try:
                    await asyncio.Future()
                finally:
                    task.cancel()

            with (
                patch("tmd_grammers.user.time") as clock,
                patch.object(client._connection, "control", ping),
                patch.object(client._connection, "submit", submit),
            ):
                clock.monotonic.side_effect = iter([0, 0, 0, 21, 22] + list(range(23, 123)))
                task = asyncio.create_task(
                    client.deliver(self.journal, **self.album(mid))
                )
                if code:
                    with self.assertRaisesRegex(UserError, "^flood_wait$"):
                        await asyncio.wait_for(task, 5)
                else:
                    self.assertEqual((await asyncio.wait_for(task, 5))["ids"], [47])

        await during_cleanup(8, "flood_wait")
        await during_cleanup(9, None)
        self.assertEqual(
            self.journal.member_states(41, 93, [8, 9]), {8: "ready", 9: "confirmed"}
        )

    async def test_post_commit_error_is_not_a_worker_response(self):
        client = self.client()

        await client.start()
        original = client._connection.submit

        async def submit(request, progress, before_write, *, prepare):
            if request["op"] == "send":
                def before_write():
                    raise UserError("flood_wait")
            return await original(request, progress, before_write, prepare=prepare)

        with patch.object(client._connection, "submit", submit), self.assertRaisesRegex(UserError, "flood_wait"):
            await client.deliver(self.journal, **payload())
        self.assertEqual(next(self.journal.unresolved())["state"], "ready")
        self.assertNotIn("send", self.log.read_text().splitlines())
