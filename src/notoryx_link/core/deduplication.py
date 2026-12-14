"""Bounded, in-memory message-ID deduplication."""

from __future__ import annotations

from datetime import datetime
from threading import Lock


class MessageDeduplicator:
    """Accept each message ID once within a configurable retention window.

    This is process-local protection only. Production deployments will need
    durable, shared deduplication if multiple workers or restarts are used.
    """

    def __init__(self, retention_seconds: int = 86_400) -> None:
        if retention_seconds <= 0:
            raise ValueError("retention_seconds must be positive")
        self._retention_seconds = retention_seconds
        self._seen_at: dict[str, float] = {}
        self._lock = Lock()

    def accept(self, message_id: str, *, now: datetime) -> bool:
        """Return True for a new ID; False when it is still in the cache."""

        if not message_id.strip():
            raise ValueError("message_id must not be empty")
        if now.tzinfo is None or now.utcoffset() is None:
            raise ValueError("now must be timezone-aware")

        timestamp = now.timestamp()
        cutoff = timestamp - self._retention_seconds
        with self._lock:
            self._seen_at = {
                key: seen_at
                for key, seen_at in self._seen_at.items()
                if seen_at > cutoff
            }
            if message_id in self._seen_at:
                return False
            self._seen_at[message_id] = timestamp
            return True

    def __len__(self) -> int:
        with self._lock:
            return len(self._seen_at)
