"""Tests for queue maintenance: expiry, lease recovery, pruning and stats."""
import tempfile
import unittest
from pathlib import Path

from notoryx_link.core.outbound_queue import SQLiteOutboundQueue
from notoryx_link.core.queue_maintenance import QueueMaintenance


class QueueMaintenanceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.database = Path(self.temp.name) / "queue.db"
        self.queue = SQLiteOutboundQueue(self.database)

    def tearDown(self):
        self.temp.cleanup()

    def test_expired_pending_message_becomes_dead_letter(self):
        self.queue.enqueue("old", b"stale", created_at=1, expires_at=5)
        self.queue.enqueue("fresh", b"ok", created_at=1)
        report = QueueMaintenance(self.queue).run(now=5)
        self.assertEqual(report.expired, 1)
        self.assertEqual(self.queue.count(), 1)
        [dead] = self.queue.dead_letters()
        self.assertEqual(dead.message_id, "old")
        self.assertEqual(dead.payload, b"stale")
        self.assertIn("expired", dead.reason)

    def test_inflight_message_is_not_expired_while_lease_is_live(self):
        self.queue.enqueue("busy", b"x", created_at=1, expires_at=10)
        self.queue.claim_next(now=9, lease_seconds=30)
        report = QueueMaintenance(self.queue).run(now=11)
        self.assertEqual(report.expired, 0)
        self.assertEqual(report.stats.inflight, 1)
        report = QueueMaintenance(self.queue).run(now=40)
        self.assertEqual(report.expired, 1)
        self.assertEqual(self.queue.count(), 0)

    def test_stale_lease_is_recovered(self):
        self.queue.enqueue("m1", b"x", created_at=1)
        self.queue.claim_next(now=2, lease_seconds=5)
        report = QueueMaintenance(self.queue).run(now=8)
        self.assertEqual(report.recovered_leases, 1)
        self.assertEqual(report.stats.ready, 1)
        self.assertEqual(report.stats.inflight, 0)

    def test_old_dead_letters_are_purged_and_new_ones_kept(self):
        for name, failed_at in (("old", 10.0), ("new", 95.0)):
            self.queue.enqueue(name, b"x", created_at=1)
            item = self.queue.claim_next(now=2)
            self.queue.dead_letter(item.message_id, reason="gave up", failed_at=failed_at)
        maintenance = QueueMaintenance(self.queue, dead_letter_retention_seconds=50)
        report = maintenance.run(now=100)
        self.assertEqual(report.purged_dead_letters, 1)
        self.assertEqual([d.message_id for d in self.queue.dead_letters()], ["new"])

    def test_retention_none_keeps_dead_letters(self):
        self.queue.enqueue("m", b"x", created_at=1)
        self.queue.dead_letter(self.queue.claim_next(now=2).message_id, reason="r", failed_at=2)
        report = QueueMaintenance(self.queue, dead_letter_retention_seconds=None).run(now=10**9)
        self.assertEqual(report.purged_dead_letters, 0)
        self.assertEqual(report.stats.dead_letters, 1)

    def test_stats_split_ready_scheduled_and_age(self):
        self.queue.enqueue("ready", b"x", created_at=10)
        self.queue.enqueue("later", b"x", created_at=20)
        item = self.queue.claim_next(now=21)
        self.queue.schedule_retry(item.message_id, retry_at=100)
        stats = self.queue.stats(now=30)
        self.assertEqual((stats.ready, stats.scheduled, stats.inflight), (1, 1, 0))
        self.assertEqual(stats.total, 2)
        self.assertEqual(stats.oldest_age_seconds, 20)

    def test_empty_queue_stats(self):
        stats = self.queue.stats(now=5)
        self.assertEqual(stats.total, 0)
        self.assertIsNone(stats.oldest_age_seconds)

    def test_maintenance_survives_reopen(self):
        self.queue.enqueue("old", b"x", created_at=1, expires_at=2)
        QueueMaintenance(SQLiteOutboundQueue(self.database)).run(now=3)
        self.assertEqual(SQLiteOutboundQueue(self.database).dead_letter_count(), 1)

    def test_invalid_settings_rejected(self):
        with self.assertRaises(ValueError):
            QueueMaintenance(self.queue, dead_letter_retention_seconds=0)
        with self.assertRaises(ValueError):
            self.queue.dead_letters(limit=0)


if __name__ == "__main__":
    unittest.main()
