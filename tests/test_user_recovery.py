"""The scheduler can inspect an intent and restore its own progress atomically."""

import sqlite3
import tempfile
import unittest
from pathlib import Path

from tmd_grammers import Journal, UserError
from tmd_grammers.reconcile import inspect_delivery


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
        self.journal.begin(one, retry=True)
        self.assertEqual(
            inspect_delivery(self.db, 41, -40, -93, 9)["state"], "withdrawn"
        )
        self.assertTrue(inspect_delivery(self.db, 41, -40, -93, 9)["conflict"])
