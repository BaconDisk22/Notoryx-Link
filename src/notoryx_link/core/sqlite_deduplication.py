"""SQLite-backed durable message-ID deduplication."""

from __future__ import annotations

import sqlite3
from datetime import datetime
from pathlib import Path


class SQLiteMessageDeduplicator:
    """Persist accepted message IDs across process restarts.

    The database must be on storage shared by the workers that need a common
    deduplication boundary. SQLite is intended for a single-host deployment;
    distributed deployments should provide a database-backed implementation
    with equivalent atomic insert semantics.
    """

    def __init__(
        self,
        database: str | Path,
        *,
        retention_seconds: int = 86_400,
        timeout_seconds: float = 5.0,
    ) -> None:
        if retention_seconds <= 0:
            raise ValueError("retention_seconds must be positive")
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")
        self._retention_seconds = retention_seconds
        self._connection = sqlite3.connect(
            str(database), timeout=timeout_seconds, isolation_level=None
        )
        self._connection.execute("PRAGMA busy_timeout = 5000")
        self._connection.execute(
            """
            CREATE TABLE IF NOT EXISTS seen_messages (
                message_id TEXT PRIMARY KEY,
                first_seen REAL NOT NULL
            )
            """
        )

    def accept(self, message_id: str, *, now: datetime) -> bool:
        """Atomically record a new ID, returning False for an unexpired ID."""
        if not message_id.strip():
            raise ValueError("message_id must not be empty")
        if now.tzinfo is None or now.utcoffset() is None:
            raise ValueError("now must be timezone-aware")

        timestamp = now.timestamp()
        cutoff = timestamp - self._retention_seconds
        cursor = self._connection.cursor()
        try:
            cursor.execute("BEGIN IMMEDIATE")
            cursor.execute(
                "DELETE FROM seen_messages WHERE first_seen <= ?", (cutoff,)
            )
            cursor.execute(
                "INSERT OR IGNORE INTO seen_messages(message_id, first_seen) "
                "VALUES (?, ?)",
                (message_id, timestamp),
            )
            accepted = cursor.rowcount == 1
            cursor.execute("COMMIT")
            return accepted
        except Exception:
            if self._connection.in_transaction:
                cursor.execute("ROLLBACK")
            raise
        finally:
            cursor.close()

    def close(self) -> None:
        """Close the underlying SQLite connection."""
        self._connection.close()

    def __enter__(self) -> "SQLiteMessageDeduplicator":
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()
