"""The scheduler can inspect an intent and restore its own progress atomically."""

import io
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stderr
from pathlib import Path

from tmd_grammers import Journal, UserError
from tmd_grammers.reconcile import inspect_delivery, main


class RecoveryTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "user-v2.db"
        self.journal = Journal(self.path)
        self.addCleanup(self.journal.close)
        self.journal.bind(41)
        self.db = self.journal.db
        self.payload = {
            "source": "-40",
            "target": "-93",
            "mode": "copy",
            "topic": None,
            "reply": None,
            "members": [{"message_id": i, "group_id": "7"} for i in (8, 9)],
        }
        self.key, _, _ = self.journal.begin(self.payload)
        self.journal.finish(self.key)

    def test_offline_decision_and_caller_change_roll_back_together(self):
        other = Journal(self.path)
        self.addCleanup(other.close)
        with self.assertRaisesRegex(UserError, "journal_in_use"), other.recovery():
            self.fail("active application must own the lease")
        self.journal.close()
        with self.assertRaises(sqlite3.OperationalError), other.recovery() as decide:
            decide(self.key, verified_absent=True)
            other.db.execute("UPDATE missing SET value=0")
        self.assertEqual(next(other.unresolved())["state"], "unknown")
        with other.recovery() as decide:
            decide(self.key, verified_absent=True)
        self.assertEqual(next(other.unresolved())["state"], "ready")

    def test_inspection_is_scoped_and_does_not_disclose_random_ids(self):
        def read(**options):
            return inspect_delivery(self.db, 41, -40, -93, 8, **options)

        self.assertIsNone(inspect_delivery(self.db, 42, -40, -93, 8))
        self.assertEqual(read(reply=2)["state"], "untracked")
        self.assertEqual(read(topic=2)["state"], "untracked")
        self.db.execute("UPDATE deliveries SET topic=1")
        row = read()
        self.assertEqual(row["operation"], self.key)
        self.assertEqual(row["members"], [8, 9])
        self.assertNotIn("random", str(row))
        self.assertFalse(row["conflict"])
        self.db.execute("INSERT INTO receipt_evidence VALUES(?,70)", (self.key,))
        self.assertTrue(read()["conflict"])

    def test_withdrawn_member_is_not_an_orphan(self):
        one = dict(self.payload, members=self.payload["members"][:1])
        self.journal.reconcile(self.key, verified_absent=True)
        with self.assertRaisesRegex(UserError, "send_review"):
            self.journal.begin(one, retry=True)
        self.journal.begin(self.payload)
        self.journal.finish(self.key, [5008, 5009])
        # Simulate an unselected member parked by the earlier SDK.
        self.db.execute("INSERT INTO withdrawn VALUES('-40','-93',0,0,19,'77')")
        self.assertTrue(inspect_delivery(self.db, 41, -40, -93, 19)["review"])
        self.assertEqual(
            inspect_delivery(self.db, 41, -40, -93, 19)["state"], "withdrawn"
        )
        self.assertTrue(inspect_delivery(self.db, 41, -40, -93, 19)["conflict"])

    def test_malformed_evidence_survives_unknown_retries_and_crashes(self):
        self.journal.reconcile(self.key, verified_absent=True)
        self.journal.begin(self.payload, retry=True)
        self.journal.finish(self.key, [5008])
        original = self.journal._members(self.key)
        for replacement in (self.payload, dict(self.payload, mode="forward")):
            with self.assertRaisesRegex(UserError, "send_review"):
                self.journal.begin(replacement, retry=True)
            self.assertEqual(self.journal._members(self.key), original)
            self.assertEqual(next(self.journal.unresolved())["evidence_ids"], [5008])
            self.assertTrue(inspect_delivery(self.db, 41, -40, -93, 8)["conflict"])
        self.journal.close()
        current = Journal(self.path)
        self.addCleanup(current.close)
        current.bind(41)
        with self.assertRaisesRegex(UserError, "receipt_conflict"):
            current.reconcile(self.key, verified_absent=True)
        self.assertEqual(next(current.unresolved())["evidence_ids"], [5008])
        current.reconcile(self.key, confirmed=[5008, 5009])
        self.assertEqual(current.begin(self.payload)[2], [5008, 5009])

    def test_empty_malformed_receipt_is_not_lost_on_reopen(self):
        self.journal.reconcile(self.key, verified_absent=True)
        self.journal.begin(self.payload, retry=True)
        self.journal.finish(self.key, [])
        with self.assertRaisesRegex(UserError, "send_review"):
            self.journal.begin(self.payload, retry=True)
        self.journal.close()
        current = Journal(self.path)
        self.addCleanup(current.close)
        current.bind(41)
        with self.assertRaisesRegex(UserError, "receipt_conflict"):
            current.reconcile(self.key, verified_absent=True)
        self.assertFalse(next(current.unresolved())["evidence_ids"])

    def test_ambiguous_album_must_not_lose_evidence_by_splitting(self):
        self.journal.reconcile(self.key, verified_absent=True)
        self.journal.begin(self.payload, retry=True)
        self.journal.finish(self.key, [5008])
        original = self.journal._members(self.key)
        one = dict(self.payload, members=self.payload["members"][1:])
        with self.assertRaisesRegex(UserError, "send_review"):
            self.journal.begin(one, retry=True)
        self.assertEqual(self.journal._members(self.key), original)
        self.assertEqual(next(self.journal.unresolved())["evidence_ids"], [5008])
        self.assertIsNone(self.db.execute("SELECT * FROM withdrawn").fetchone())

    def test_later_partial_confirmation_keeps_proof_with_the_remaining_member(self):
        self.journal.reconcile(self.key, verified_absent=True)
        self.journal.begin(self.payload, retry=True)
        self.journal.finish(self.key, [5008, None])
        one = dict(self.payload, members=self.payload["members"][1:])
        with self.assertRaisesRegex(UserError, "send_review"):
            self.journal.begin(one, retry=True)
        self.assertEqual(
            self.journal.member_states(-40, -93, [8, 9]), {8: "confirmed", 9: "review"}
        )
        with self.assertRaisesRegex(UserError, "receipt_conflict"):
            self.journal.reconcile(self.key, verified_absent=True)
        self.journal.reconcile(self.key, confirmed=[5008, 5009])
        self.assertEqual(self.journal.begin(self.payload)[2], [5008, 5009])

    def test_cli_does_not_accept_abbreviated_decisions_or_initialize_a_wrong_file(self):
        self.journal.close()
        other = self.path.with_name("other.db")
        other.touch()
        with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            main([str(other), "--operation", self.key, "--verified-absent"])
        self.assertEqual(other.read_bytes(), b"")
        with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            main([str(self.path), "--operation", self.key, "--v"])
        current = Journal(self.path)
        self.addCleanup(current.close)
        self.assertEqual(next(current.unresolved())["state"], "unknown")
