from datetime import datetime, timedelta, timezone
import tempfile
from pathlib import Path
import unittest

from notoryx_link.core.sqlite_deduplication import SQLiteMessageDeduplicator


NOW = datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc)


class SQLiteMessageDeduplicatorTests(unittest.TestCase):
    def test_accepts_new_id_and_rejects_duplicate(self):
        with tempfile.TemporaryDirectory() as directory:
            with SQLiteMessageDeduplicator(Path(directory) / "dedupe.db") as store:
                self.assertTrue(store.accept("msg-1", now=NOW))
                self.assertFalse(
                    store.accept("msg-1", now=NOW + timedelta(seconds=1))
                )

    def test_duplicate_survives_reopening_database(self):
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "dedupe.db"
            with SQLiteMessageDeduplicator(database) as first:
                self.assertTrue(first.accept("msg-1", now=NOW))
            with SQLiteMessageDeduplicator(database) as second:
                self.assertFalse(
                    second.accept("msg-1", now=NOW + timedelta(seconds=1))
                )

    def test_accepts_id_after_retention_expires(self):
        with tempfile.TemporaryDirectory() as directory:
            with SQLiteMessageDeduplicator(
                Path(directory) / "dedupe.db", retention_seconds=60
            ) as store:
                self.assertTrue(store.accept("msg-1", now=NOW))
                self.assertTrue(
                    store.accept("msg-1", now=NOW + timedelta(seconds=61))
                )

    def test_rejects_blank_id_and_naive_time(self):
        with tempfile.TemporaryDirectory() as directory:
            with SQLiteMessageDeduplicator(Path(directory) / "dedupe.db") as store:
                with self.assertRaises(ValueError):
                    store.accept(" ", now=NOW)
                with self.assertRaises(ValueError):
                    store.accept("msg-1", now=datetime(2026, 12, 5, 12, 0))


if __name__ == "__main__":
    unittest.main()
