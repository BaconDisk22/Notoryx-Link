import sqlite3
import tempfile
import unittest
from pathlib import Path

from notoryx_link.core.outbound_queue import SQLiteOutboundQueue


class OutboundQueueRetryScheduleTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.database = Path(self.temp.name) / "queue.db"
        self.queue = SQLiteOutboundQueue(self.database)
        self.queue.enqueue("m-1", b"payload", created_at=1.0)

    def tearDown(self):
        self.temp.cleanup()

    def test_scheduled_item_is_not_claimed_before_available_at(self):
        claimed = self.queue.claim_next(now=2.0)
        self.assertIsNotNone(claimed)
        self.assertTrue(self.queue.schedule_retry("m-1", retry_at=10.0))
        self.assertIsNone(self.queue.claim_next(now=9.99))
        retry = self.queue.claim_next(now=10.0)
        self.assertIsNotNone(retry)
        self.assertEqual(retry.attempts, 2)

    def test_schedule_survives_reopening_database(self):
        claimed = self.queue.claim_next(now=2.0)
        self.assertIsNotNone(claimed)
        self.queue.schedule_retry("m-1", retry_at=25.0)
        reopened = SQLiteOutboundQueue(self.database)
        self.assertIsNone(reopened.claim_next(now=24.0))
        self.assertIsNotNone(reopened.claim_next(now=25.0))

    def test_immediate_release_remains_immediately_claimable(self):
        self.queue.claim_next(now=2.0)
        self.assertTrue(self.queue.release("m-1"))
        self.assertIsNotNone(self.queue.claim_next(now=3.0))

    def test_existing_queue_schema_is_migrated(self):
        legacy_db = Path(self.temp.name) / "legacy.db"
        with sqlite3.connect(legacy_db) as connection:
            connection.execute("""
                CREATE TABLE outbound_queue (
                    message_id TEXT PRIMARY KEY,
                    payload BLOB NOT NULL,
                    created_at REAL NOT NULL,
                    expires_at REAL,
                    status TEXT NOT NULL DEFAULT 'pending'
                        CHECK (status IN ('pending', 'inflight')),
                    lease_until REAL,
                    attempts INTEGER NOT NULL DEFAULT 0
                )
            """)
            connection.execute(
                "INSERT INTO outbound_queue(message_id, payload, created_at) "
                "VALUES ('legacy', ?, 1.0)", (sqlite3.Binary(b"old"),)
            )
        migrated = SQLiteOutboundQueue(legacy_db)
        item = migrated.claim_next(now=2.0)
        self.assertEqual(item.message_id, "legacy")


if __name__ == "__main__":
    unittest.main()
