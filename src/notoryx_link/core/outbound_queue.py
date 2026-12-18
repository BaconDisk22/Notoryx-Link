"""Durable SQLite outbound queue with leases, retry timing, and dead letters."""
from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import Optional


@dataclass(frozen=True)
class QueuedMessage:
    message_id: str
    payload: bytes
    created_at: float
    expires_at: Optional[float]
    attempts: int


@dataclass(frozen=True)
class DeadLetter:
    message_id: str
    payload: bytes
    created_at: float
    expires_at: Optional[float]
    attempts: int
    reason: str
    failed_at: float


@dataclass(frozen=True)
class QueueStats:
    ready: int
    scheduled: int
    inflight: int
    dead_letters: int
    oldest_age_seconds: Optional[float]

    @property
    def total(self) -> int:
        return self.ready + self.scheduled + self.inflight


class SQLiteOutboundQueue:
    """A single-host durable queue safe for concurrent SQLite connections."""

    def __init__(self, database: str | Path, *, timeout: float = 5.0) -> None:
        self.database = str(database)
        self.timeout = timeout
        with self._connect() as connection:
            connection.execute("""
                CREATE TABLE IF NOT EXISTS outbound_queue (
                    message_id TEXT PRIMARY KEY,
                    payload BLOB NOT NULL,
                    created_at REAL NOT NULL,
                    expires_at REAL,
                    status TEXT NOT NULL DEFAULT 'pending'
                        CHECK (status IN ('pending', 'inflight')),
                    lease_until REAL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    available_at REAL NOT NULL DEFAULT 0
                )
            """)
            columns = {
                row[1] for row in connection.execute(
                    "PRAGMA table_info(outbound_queue)"
                ).fetchall()
            }
            if "available_at" not in columns:
                connection.execute(
                    "ALTER TABLE outbound_queue ADD COLUMN "
                    "available_at REAL NOT NULL DEFAULT 0"
                )
            connection.execute("""
                CREATE INDEX IF NOT EXISTS idx_outbound_queue_order
                ON outbound_queue(status, available_at, created_at)
            """)
            connection.execute("""
                CREATE TABLE IF NOT EXISTS outbound_dead_letters (
                    message_id TEXT PRIMARY KEY,
                    payload BLOB NOT NULL,
                    created_at REAL NOT NULL,
                    expires_at REAL,
                    attempts INTEGER NOT NULL,
                    reason TEXT NOT NULL,
                    failed_at REAL NOT NULL
                )
            """)

    def enqueue(
        self, message_id: str, payload: bytes, *, created_at: float,
        expires_at: float | None = None,
    ) -> bool:
        if not message_id.strip():
            raise ValueError("message_id must not be empty")
        if not isinstance(payload, bytes):
            raise TypeError("payload must be bytes")
        if expires_at is not None and expires_at <= created_at:
            raise ValueError("expires_at must be later than created_at")
        with self._connect() as connection:
            cursor = connection.execute("""
                INSERT OR IGNORE INTO outbound_queue
                    (message_id, payload, created_at, expires_at, available_at)
                VALUES (?, ?, ?, ?, ?)
            """, (message_id, sqlite3.Binary(payload), created_at, expires_at, created_at))
            return cursor.rowcount == 1

    def claim_next(self, *, now: float, lease_seconds: float = 30.0) -> QueuedMessage | None:
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            connection.execute(
                "DELETE FROM outbound_queue WHERE expires_at IS NOT NULL AND expires_at <= ?",
                (now,),
            )
            connection.execute("""
                UPDATE outbound_queue
                SET status = 'pending', lease_until = NULL
                WHERE status = 'inflight' AND lease_until <= ?
            """, (now,))
            row = connection.execute("""
                SELECT message_id, payload, created_at, expires_at, attempts
                FROM outbound_queue
                WHERE status = 'pending' AND available_at <= ?
                ORDER BY available_at, created_at, message_id
                LIMIT 1
            """, (now,)).fetchone()
            if row is None:
                connection.commit()
                return None
            connection.execute("""
                UPDATE outbound_queue
                SET status = 'inflight', lease_until = ?, attempts = attempts + 1
                WHERE message_id = ?
            """, (now + lease_seconds, row[0]))
            connection.commit()
            return QueuedMessage(row[0], bytes(row[1]), row[2], row[3], row[4] + 1)

    def ack(self, message_id: str) -> bool:
        with self._connect() as connection:
            cursor = connection.execute(
                "DELETE FROM outbound_queue WHERE message_id = ? AND status = 'inflight'",
                (message_id,),
            )
            return cursor.rowcount == 1

    def release(self, message_id: str) -> bool:
        return self.schedule_retry(message_id, retry_at=0.0)

    def schedule_retry(self, message_id: str, *, retry_at: float) -> bool:
        with self._connect() as connection:
            cursor = connection.execute("""
                UPDATE outbound_queue
                SET status = 'pending', lease_until = NULL, available_at = ?
                WHERE message_id = ? AND status = 'inflight'
            """, (retry_at, message_id))
            return cursor.rowcount == 1

    def dead_letter(self, message_id: str, *, reason: str, failed_at: float) -> bool:
        if not reason.strip():
            raise ValueError("reason must not be empty")
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute("""
                SELECT payload, created_at, expires_at, attempts
                FROM outbound_queue WHERE message_id = ? AND status = 'inflight'
            """, (message_id,)).fetchone()
            if row is None:
                connection.commit()
                return False
            connection.execute("""
                INSERT OR REPLACE INTO outbound_dead_letters
                    (message_id, payload, created_at, expires_at, attempts, reason, failed_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            """, (message_id, row[0], row[1], row[2], row[3], reason, failed_at))
            connection.execute(
                "DELETE FROM outbound_queue WHERE message_id = ? AND status = 'inflight'",
                (message_id,),
            )
            connection.commit()
            return True

    def expire_due(self, *, now: float) -> int:
        """Move expired messages to dead letters instead of deleting them.

        Inflight items are only moved once their lease has run out, so a send
        that is still in progress is never pulled out from under its worker.
        """
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            where = """
                expires_at IS NOT NULL AND expires_at <= ?
                AND (status = 'pending' OR lease_until <= ?)
            """
            connection.execute(f"""
                INSERT OR REPLACE INTO outbound_dead_letters
                    (message_id, payload, created_at, expires_at, attempts, reason, failed_at)
                SELECT message_id, payload, created_at, expires_at, attempts,
                       'message expired before delivery', ?
                FROM outbound_queue WHERE {where}
            """, (now, now, now))
            cursor = connection.execute(
                f"DELETE FROM outbound_queue WHERE {where}", (now, now)
            )
            connection.commit()
            return cursor.rowcount

    def recover_expired_leases(self, *, now: float) -> int:
        """Return inflight items whose worker lease ran out to the pending state."""
        with self._connect() as connection:
            cursor = connection.execute("""
                UPDATE outbound_queue
                SET status = 'pending', lease_until = NULL
                WHERE status = 'inflight' AND lease_until <= ?
            """, (now,))
            return cursor.rowcount

    def purge_dead_letters(self, *, failed_before: float) -> int:
        """Delete dead letters that failed before the given time."""
        with self._connect() as connection:
            cursor = connection.execute(
                "DELETE FROM outbound_dead_letters WHERE failed_at < ?",
                (failed_before,),
            )
            return cursor.rowcount

    def dead_letters(self, *, limit: int = 100) -> list[DeadLetter]:
        """Return the most recent dead letters, newest first."""
        if limit <= 0:
            raise ValueError("limit must be positive")
        with self._connect() as connection:
            rows = connection.execute("""
                SELECT message_id, payload, created_at, expires_at, attempts, reason, failed_at
                FROM outbound_dead_letters
                ORDER BY failed_at DESC, message_id
                LIMIT ?
            """, (limit,)).fetchall()
        return [
            DeadLetter(r[0], bytes(r[1]), r[2], r[3], r[4], r[5], r[6]) for r in rows
        ]

    def stats(self, *, now: float) -> QueueStats:
        """Count queue items by state for health reporting."""
        with self._connect() as connection:
            row = connection.execute("""
                SELECT
                    COALESCE(SUM(status = 'pending' AND available_at <= ?), 0),
                    COALESCE(SUM(status = 'pending' AND available_at > ?), 0),
                    COALESCE(SUM(status = 'inflight'), 0),
                    MIN(created_at)
                FROM outbound_queue
            """, (now, now)).fetchone()
            dead = connection.execute(
                "SELECT COUNT(*) FROM outbound_dead_letters"
            ).fetchone()[0]
        oldest = row[3]
        return QueueStats(
            ready=int(row[0]),
            scheduled=int(row[1]),
            inflight=int(row[2]),
            dead_letters=int(dead),
            oldest_age_seconds=None if oldest is None else max(0.0, now - oldest),
        )

    def dead_letter_count(self) -> int:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT COUNT(*) FROM outbound_dead_letters"
            ).fetchone()
            return int(row[0])

    def count(self) -> int:
        with self._connect() as connection:
            row = connection.execute("SELECT COUNT(*) FROM outbound_queue").fetchone()
            return int(row[0])

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.database, timeout=self.timeout)
        connection.execute("PRAGMA busy_timeout = 5000")
        return connection
