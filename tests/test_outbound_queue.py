"""Tests for the SQLite outbound queue."""
import tempfile
import unittest
from pathlib import Path

from notoryx_link.core.outbound_queue import SQLiteOutboundQueue


class SQLiteOutboundQueueTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.database = Path(self.temp_dir.name) / "outbound.sqlite3"
        self.queue = SQLiteOutboundQueue(self.database)

    def tearDown(self):
        self.temp_dir.cleanup()

    def test_enqueue_is_idempotent_and_survives_reopen(self):
        self.assertTrue(self.queue.enqueue("m1", b"hello", created_at=1))
        self.assertFalse(self.queue.enqueue("m1", b"different", created_at=2))
        reopened = SQLiteOutboundQueue(self.database)
        self.assertEqual(reopened.count(), 1)
        item = reopened.claim_next(now=3)
        self.assertEqual(item.payload, b"hello")

    def test_claim_ack_lifecycle(self):
        self.queue.enqueue("m1", b"data", created_at=1)
        item = self.queue.claim_next(now=2, lease_seconds=10)
        self.assertEqual(item.message_id, "m1")
        self.assertEqual(item.attempts, 1)
        self.assertTrue(self.queue.ack("m1"))
        self.assertFalse(self.queue.ack("m1"))
        self.assertEqual(self.queue.count(), 0)

    def test_release_makes_item_available_again(self):
        self.queue.enqueue("m1", b"data", created_at=1)
        first = self.queue.claim_next(now=2)
        self.assertTrue(self.queue.release(first.message_id))
        second = self.queue.claim_next(now=3)
        self.assertEqual(second.attempts, 2)

    def test_expired_lease_is_reclaimed(self):
        self.queue.enqueue("m1", b"data", created_at=1)
        first = self.queue.claim_next(now=2, lease_seconds=2)
        second = self.queue.claim_next(now=5)
        self.assertEqual(first.message_id, second.message_id)
        self.assertEqual(second.attempts, 2)

    def test_expired_message_is_discarded(self):
        self.queue.enqueue("old", b"stale", created_at=1, expires_at=3)
        self.assertIsNone(self.queue.claim_next(now=3))
        self.assertEqual(self.queue.count(), 0)

    def test_fifo_order_is_stable(self):
        self.queue.enqueue("later", b"2", created_at=2)
        self.queue.enqueue("earlier", b"1", created_at=1)
        self.assertEqual(self.queue.claim_next(now=3).message_id, "earlier")
        self.assertEqual(self.queue.claim_next(now=3).message_id, "later")

    def test_invalid_input_is_rejected(self):
        with self.assertRaises(ValueError):
            self.queue.enqueue("", b"x", created_at=1)
        with self.assertRaises(TypeError):
            self.queue.enqueue("m", "not-bytes", created_at=1)
        with self.assertRaises(ValueError):
            self.queue.enqueue("m", b"x", created_at=2, expires_at=2)
        with self.assertRaises(ValueError):
            self.queue.claim_next(now=1, lease_seconds=0)


if __name__ == "__main__":
    unittest.main()
