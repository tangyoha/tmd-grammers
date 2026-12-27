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


class Attempt:
    """A caller-owned counter sharing the test journal's connection."""

    def __init__(self, journal):
        self.db = journal.db
        self.db.execute("CREATE TABLE attempts (n INTEGER)")
        self.db.execute("INSERT INTO attempts VALUES (0)")
        self.calls = []
        self.commits = []
        self.ticket = None
        journal.ticket_handler = self.collect

    def adjust(self, db, delta):
        if db is not self.db or not db.in_transaction:
            raise AssertionError("outside the journal transaction")
        (state,) = db.execute("SELECT state FROM deliveries").fetchone()
        self.calls.append((delta, state))
        db.execute("UPDATE attempts SET n = n + ?", (delta,))

    def stage(self, db, ticket):
        self.ticket = ticket
        self.adjust(db, 0)
        return True

    def collect(self, db, ticket, unknown):
        if ticket != self.ticket:
            raise AssertionError("wrong ticket")
        self.adjust(db, int(bool(unknown)))

    def settled(self, unknown):
        if self.db.in_transaction:
            raise AssertionError("uncommitted receipt")
        self.commits.append(unknown)

    @property
    def count(self):
        return self.db.execute("SELECT n FROM attempts").fetchone()[0]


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

    def album(self, *ids, group="7", **extra):
        return dict(payload(), members=[dict(member(i, group), **extra) for i in ids])

    def test_only_a_proven_non_send_can_be_reshaped(self):
        for settle in (dict(), dict(rejected=True), dict(retryable=True), dict(ids=[17])):
            with self.subTest(settle):
                base = 100 * (1 + len(list(self.journal.unresolved())))
                first = self.album(base, base + 1)
                key, body, _ = self.journal.begin(first)
                random_ids = {m["message_id"]: m["random_id"] for m in body["members"]}
                self.journal.finish(key, **settle)
                changed = self.album(base, base + 1, base + 2, group="8", text="edited")
                with self.assertRaisesRegex(UserError, "operation_payload_mismatch"):
                    self.journal.begin(changed)
                if not (settle.get("rejected") or settle.get("retryable")):
                    with self.assertRaisesRegex(UserError, "send_review"):
                        self.journal.begin(changed, retry=True)
                    self.assertEqual({i: r for i, r, _ in self.journal._members(key)}, random_ids)
                    continue
                _, body, _ = self.journal.begin(changed, retry=True)
                self.assertEqual({m["message_id"]: m["random_id"] for m in body["members"][:2]}, random_ids)

    def test_a_split_retry_keeps_the_random_id_of_a_member_left_out(self):
        key, body, _ = self.journal.begin(self.album(8, 9))
        random_ids = {m["message_id"]: m["random_id"] for m in body["members"]}
        self.journal.finish(key, rejected=True)
        for mid in (8, 9):
            _, body, _ = self.journal.begin(self.album(mid), retry=True)
            self.assertEqual(body["members"][0]["random_id"], random_ids[mid])

    def test_a_retry_never_repeats_a_confirmed_member(self):
        key, _, _ = self.journal.begin(self.album(8, 9))
        self.journal.finish(key, [81, None])
        self.assertEqual(self.journal.member_states(41, 93, [8, 9]), {8: "confirmed", 9: "review"})
        for ids in ((8, 10), (9,), (8, 9)):
            with self.assertRaisesRegex(UserError, "send_review"):
                self.journal.begin(self.album(*ids), retry=True)
        self.journal.reconcile(key, confirmed=[81, 82])
        self.assertEqual(self.journal.member_states(41, 93, [8, 9, 10]), dict.fromkeys((8, 9), "confirmed"))
        self.assertEqual(self.journal.begin(self.album(8, 9), retry=True)[2], [81, 82])

    def test_a_retry_does_not_interrupt_a_request_in_progress(self):
        self.journal.begin(payload())
        with self.assertRaises(SendUnknown):
            self.journal.begin(payload(), retry=True)

    async def test_deliver_repeats_an_unknown_send_only_on_request(self):
        client = self.client("uncertain")
        for retry, sends in ((False, 1), (False, 1), (True, 2)):
            with self.assertRaises(SendUnknown):
                await client.deliver(self.journal, **payload(), retry=retry)
            self.assertEqual(self.log.read_text().splitlines().count("send"), sends)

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

        original = client._call

        async def confirm(request, **options):
            calls.append(request["op"])
            if request["op"] == "cleanup":
                self.assertEqual(list(self.journal.unresolved()), [])
                raise UserError("sha256_mismatch")
            return await original(request, **options)

        client._call = confirm
        result = await client.deliver(self.journal, cleanup=True, **p)
        self.assertEqual(calls, ["send_prepare", "send", "send_status", "send_ack", "cleanup"])
        self.assertEqual(result["retained"], [9])
        self.assertEqual(result["ids"], [47])
        self.assertTrue((await client.deliver(self.journal, cleanup=True, **p))["duplicate"])
        self.assertEqual(calls.count("cleanup"), 1)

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
        attempt = Attempt(self.journal)
        p = payload()
        p["members"] = [member(9, "551"), member(15, "551")]
        with self.assertRaises(SendUnknown):
            await client.deliver(self.journal, **p, attempt=attempt)
        self.assertEqual(attempt.count, 1)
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

    def test_member_states_answer_for_each_member_on_this_route(self):
        states = lambda *ids, target=93, **kw: self.journal.member_states(41, target, ids, **kw)
        key, _, _ = self.journal.begin(self.album(8, 9))
        self.assertEqual(states(8, 9, 10), {8: "pending", 9: "pending"})
        self.journal.finish(key, [81, None])
        self.assertEqual(states(8, 9), {8: "confirmed", 9: "review"})
        self.assertEqual(states(8, topic=5), {})
        self.assertEqual(states(8, target=94), {})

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

    async def test_cancellation_precedes_intent_and_flood_keeps_it(self):
        client = self.client("slow")
        await client.start()
        stop = asyncio.Event()
        attempt = Attempt(self.journal)
        async with client._connection.lock:
            task = asyncio.create_task(
                client.deliver(
                    self.journal, **payload(), cancelled=stop.is_set, attempt=attempt
                )
            )
            await asyncio.sleep(0)
            stop.set()
        with self.assertRaises(DownloadCancelled):
            await task
        self.assertEqual(attempt.calls, [])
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

    async def test_success_without_ids_does_not_authorize_a_replay(self):
        client = self.client("missing_receipt")
        attempt = Attempt(self.journal)
        with self.assertRaises(SendUnknown):
            await client.deliver(self.journal, **payload(), attempt=attempt)
        self.assertEqual(attempt.count, 1)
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
        self.assertEqual(self.log.read_text().splitlines().count("send"), 1)

    async def test_a_busy_error_after_submission_is_not_a_retry_signal(self):
        client = self.client("normal")

        original = client._call

        async def mock_request(request, **options):
            response = await original(request, **options)
            if request["op"] == "send":
                raise UserError("busy")
            return response

        client._call = mock_request
        self.assertEqual((await client.deliver(self.journal, **payload()))["ids"], [47])
        self.assertEqual(self.log.read_text().splitlines().count("send"), 1)
        self.assertEqual(list(self.journal.unresolved()), [])

    async def test_cancelled_waiter_keeps_rejection_from_original_send(self):
        client = self.client("stop_send")
        attempt = Attempt(self.journal)
        started = asyncio.Event()
        sending = asyncio.create_task(
            client.deliver(
                self.journal,
                **payload(),
                progress=lambda _: started.set(),
                attempt=attempt,
            )
        )
        await asyncio.wait_for(started.wait(), 10)
        sending.cancel()
        with self.assertRaisesRegex(UserError, "send_rejected"):
            await asyncio.wait_for(sending, 5)
        self.assertEqual(attempt.calls, [(0, "pending"), (0, "rejected")])
        self.assertEqual(next(self.journal.unresolved())["state"], "rejected")

    async def test_writer_rechecks_the_connection_and_account_before_reserving(self):
        client = self.client("normal")
        await client.start()
        conn = client._connection
        attempt = Attempt(self.journal)
        for attr, value, code in (
            ("_connection", protocol.Connection(), "send_not_sent"),
            ("identity", {"id": "42"}, "account_mismatch"),
        ):
            async with conn.lock:
                task = asyncio.create_task(
                    client.deliver(self.journal, **payload(), attempt=attempt)
                )
                await asyncio.sleep(0)
                self.assertTrue(client._writes.locked())
            with (
                patch.object(client, attr, value),
                self.assertRaisesRegex(UserError, code),
            ):
                await task
        self.assertEqual(attempt.calls, [])
        self.assertEqual(list(self.journal.unresolved()), [])
        self.assertNotIn("send", self.log.read_text().splitlines())

    async def test_only_the_encoded_request_reserves_and_commit_precedes_write(self):
        client = self.client("normal")
        await client.start()
        conn = client._connection
        conn.serial = 999
        attempt = Attempt(self.journal)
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
                self.assertEqual(attempt.calls, [])
                self.assertIsNone(observer.execute("SELECT state FROM deliveries").fetchone())
            return encode(data, limit)

        def send(data):
            self.assertTrue(conn.lock.locked())
            self.assertIn(json.loads(data)["id"], conn.pending)
            self.assertFalse(self.journal.db.in_transaction)
            op = json.loads(data)["request"]["op"]
            if op in ("send_prepare", "send"):
                self.assertEqual(
                    observer.execute("SELECT state,n,phase FROM deliveries,attempts,publish_attempts").fetchone(),
                    ("publishing", 0, "staging" if op == "send_prepare" else "linked"),
                )
            if op == "send_ack":
                self.assertEqual(
                    observer.execute("SELECT state,n FROM deliveries,attempts").fetchone(), ("confirmed", 0)
                )
                self.assertEqual(observer.execute("SELECT COUNT(*) FROM publish_acks").fetchone(), (1,))
            seen.append(op)
            write(data)

        with (
            patch.object(protocol, "encode", frame),
            patch.object(conn.proc.stdin, "write", send),
        ):
            for duplicate in (False, True):
                result = await client.deliver(
                    self.journal, **payload(), source_topic=42, attempt=attempt
                )
                self.assertEqual(result["duplicate"], duplicate)
        self.assertEqual(conn.serial, 1003)
        self.assertEqual(seen, ["send_prepare", "send", "send_status", "send_ack"])
        self.assertEqual(attempt.calls, [(0, "pending"), (0, "confirmed")])
        self.assertEqual(attempt.commits, [set()])
        self.assertIs(UserClient.durable_publish_tickets, True)
        self.assertFalse(getattr(UserClient, "atomic_delivery_attempts", False))

    async def test_no_reservation_or_finish_on_busy_or_oversize(self):
        client = self.client("normal")
        await client.start()
        attempt = Attempt(self.journal)
        with patch.object(self.journal, "finish") as finish:
            with (
                patch.object(client._connection, "pending", dict.fromkeys(range(16))),
                self.assertRaisesRegex(UserError, "^busy$"),
            ):
                await client.deliver(self.journal, **payload(), attempt=attempt)
            large = payload()
            large["members"][0]["text"] = "a" * protocol.LIMIT
            with self.assertRaisesRegex(UserError, "^request_too_large$"):
                await client.deliver(self.journal, **large, attempt=attempt)
            finish.assert_not_called()
        self.assertEqual(attempt.calls, [])
        self.assertEqual(list(self.journal.unresolved()), [])
        self.assertNotIn("send", self.log.read_text().splitlines())

    async def test_failed_reservation_or_commit_restores_the_retry_and_evidence(self):
        client = self.client("normal")
        journal = self.journal
        key, _, _ = journal.begin(self.album(8, 9))
        journal.finish(key, rejected=True)
        proof, _, _ = journal.begin(self.album(10, 11))
        journal.finish(proof, [71])
        original = journal._members(key)
        attempt = Attempt(journal)
        journal.db.execute(
            "CREATE TABLE deferred (k TEXT REFERENCES deliveries(operation) "
            "DEFERRABLE INITIALLY DEFERRED)"
        )
        committed = []

        def stage(db, ticket):
            attempt.adjust(db, 1)
            if not defer:
                raise ValueError("reservation")
            db.execute("INSERT INTO deferred VALUES ('missing')")
            return True

        attempt.stage = stage
        attempt.settled = committed.append
        with patch.object(journal, "finish") as finish:
            for defer, error in ((False, ValueError), (True, sqlite3.IntegrityError)):
                with self.assertRaises(error):
                    await client.deliver(
                        journal, **self.album(8, 9), retry=True, attempt=attempt
                    )
                self.assertFalse(journal.db.in_transaction)
                self.assertEqual(journal._members(key), original)
                self.assertEqual([m for row in journal.unresolved() for m in row["evidence_ids"]], [71])
                self.assertIsNone(journal.db.execute("SELECT * FROM withdrawn").fetchone())
                self.assertEqual(attempt.count, 0)
            finish.assert_not_called()
        self.assertEqual(committed, [])
        self.assertNotIn("send", self.log.read_text().splitlines())

    async def test_only_durable_ambiguous_publications_charge(self):
        attempt = Attempt(self.journal)
        mid = 0
        for mode, error, state, total in (
            ("error_send_unknown", SendUnknown, "unknown", 1),
            ("error_flood_wait", UserError, "ready", 1),
            ("error_send_not_sent", UserError, "ready", 1),
            ("error_send_cancelled", DownloadCancelled, "ready", 1),
            ("refused", UserError, "rejected", 1),
            ("error_channel_private", UserError, "rejected", 1),
            ("error_wrong_message", UserError, "rejected", 1),
            ("error_invalid_queue_hash", UserError, "rejected", 1),
            ("error_read_queue_hash", UserError, "rejected", 1),
            ("error_rpc_bad_request", UserError, "rejected", 1),
            ("error_random", UserError, "rejected", 1),
            ("error_missing_file", UserError, "rejected", 1),
            ("error_timeout", SendUnknown, "unknown", 2),
            ("error_random_id_duplicate", SendUnknown, "unknown", 3),
            ("global_flood", UserError, "unknown", 4),
            ("error_new_code", SendUnknown, "unknown", 5),
            ("error_session", SendUnknown, "unknown", 6),
            ("error_rpc", SendUnknown, "unknown", 7),
            ("error_invalid_io", SendUnknown, "unknown", 8),
            ("error_dc_auth", SendUnknown, "unknown", 9),
        ):
            with self.subTest(mode=mode):
                client = self.client(mode)
                mid += 1
                attempt.calls.clear()
                with self.assertRaises(error) as caught:
                    await client.deliver(
                        self.journal, **dict(payload(), members=[member(mid)]), retry=True, attempt=attempt
                    )
                self.assertIs(type(caught.exception), error)
                if mode == "global_flood":
                    # A broadcast stops this generation. Only a fresh worker
                    # can inspect its ticket and tell us whether it was armed.
                    self.assertEqual(str(caught.exception), "send_review")
                    self.assertEqual(attempt.count, total - 1)
                    await client.close()
                    client = self.client("normal")
                    await client.recover_tickets(self.journal)
                self.assertEqual(self.journal.member_states(41, 93, [mid])[mid], state)
                self.assertEqual(attempt.count, total)
                if mode != "global_flood":
                    self.assertEqual(attempt.commits[-1], {mid} if state == "unknown" else set())
                await client.close()

    async def test_settlement_failure_rolls_back_and_restarts_only_accounting(self):
        client = self.client("refused")
        attempt = Attempt(self.journal)

        def fail(db, ticket, unknown):
            attempt.adjust(db, 1)
            raise ValueError("settle")

        self.journal.ticket_handler = fail
        with self.assertRaisesRegex(ValueError, "^settle$"):
            await client.deliver(self.journal, **payload(), attempt=attempt)
        self.assertEqual(attempt.count, 0)
        self.assertEqual(next(self.journal.unresolved())["state"], "pending")
        self.journal.ticket_handler = attempt.collect
        await client.recover_tickets(self.journal)
        self.assertEqual(next(self.journal.unresolved())["state"], "rejected")
        self.assertEqual(attempt.count, 0)
        self.assertEqual(self.log.read_text().splitlines().count("send"), 1)

    async def test_receipt_failure_cannot_lose_a_worker_result(self):
        client = self.client("normal")
        attempt = Attempt(self.journal)
        self.journal.db.execute(
            "CREATE TRIGGER full BEFORE UPDATE OF state ON deliveries WHEN NEW.state='confirmed' "
            "BEGIN SELECT RAISE(ABORT, 'storage'); END"
        )
        with self.assertRaisesRegex(sqlite3.IntegrityError, "storage"):
            await client.deliver(self.journal, **payload(), attempt=attempt)
        self.assertEqual(attempt.count, 0)
        row = next(self.journal.unresolved())
        self.assertTrue(row["active"])
        self.assertIsNone(row["messages"][0]["remote_id"])
        self.journal.db.execute("DROP TRIGGER full")
        result = await client.deliver(self.journal, **payload(), attempt=attempt)
        self.assertEqual(result["ids"], [47])
        self.assertTrue(result["duplicate"])
        self.assertEqual(self.log.read_text().splitlines().count("send"), 1)
        self.assertEqual(attempt.count, 0)

    async def test_flood_on_a_heartbeat_does_not_refund_a_send(self):
        client = self.client("stop_send")
        await client.start()
        attempt = Attempt(self.journal)
        with (
            patch("tmd_grammers.user.time") as clock,
            patch.object(
                client._connection, "control", side_effect=UserError("flood_wait")
            ) as ping,
        ):
            clock.monotonic.side_effect = iter([0, 0, 0, 21, 22] + list(range(23, 123)))
            with self.assertRaises(SendUnknown):
                await asyncio.wait_for(
                    client.deliver(self.journal, **payload(), attempt=attempt), 5
                )
            ping.assert_awaited_once_with("ping")
        self.assertEqual(attempt.count, 1)
        self.assertEqual(next(self.journal.unresolved())["state"], "unknown")

    async def test_cancelling_during_ping_cleanup_preserves_the_send_outcome(self):
        client = self.client("normal")
        await client.start()
        attempt = Attempt(self.journal)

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
                path = self.root / attempt.ticket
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
                    client.deliver(self.journal, **self.album(mid), attempt=attempt)
                )
                if code:
                    with self.assertRaisesRegex(UserError, "^flood_wait$"):
                        await asyncio.wait_for(task, 5)
                    self.assertEqual(attempt.count, 0)
                else:
                    self.assertEqual((await asyncio.wait_for(task, 5))["ids"], [47])

        await during_cleanup(8, "flood_wait")
        await during_cleanup(9, None)
        self.assertEqual(
            self.journal.member_states(41, 93, [8, 9]), {8: "ready", 9: "confirmed"}
        )

    async def test_post_commit_error_is_not_a_worker_response(self):
        client = self.client("normal")
        attempt = Attempt(self.journal)

        await client.start()
        original = client._connection.submit

        async def submit(request, progress, before_write, *, prepare):
            if request["op"] == "send":
                def before_write():
                    raise UserError("flood_wait")
            return await original(request, progress, before_write, prepare=prepare)

        with patch.object(client._connection, "submit", submit), self.assertRaisesRegex(UserError, "flood_wait"):
            await client.deliver(self.journal, **payload(), attempt=attempt)
        self.assertEqual(attempt.count, 0)
        self.assertEqual(next(self.journal.unresolved())["state"], "ready")
        self.assertNotIn("send", self.log.read_text().splitlines())
