"""Periodic upkeep for the durable outbound queue."""
from __future__ import annotations

from dataclasses import dataclass

from .outbound_queue import QueueStats, SQLiteOutboundQueue


@dataclass(frozen=True, slots=True)
class MaintenanceReport:
    expired: int
    recovered_leases: int
    purged_dead_letters: int
    stats: QueueStats


class QueueMaintenance:
    """Expire, recover and prune queue items in one safe pass.

    Each step is its own short SQLite transaction, so maintenance can run
    beside dispatch workers. Callers pass the clock value so it is testable.
    """

    def __init__(
        self,
        queue: SQLiteOutboundQueue,
        *,
        dead_letter_retention_seconds: float | None = 7 * 24 * 3600,
    ) -> None:
        if dead_letter_retention_seconds is not None and dead_letter_retention_seconds <= 0:
            raise ValueError("dead_letter_retention_seconds must be positive or None")
        self.queue = queue
        self.dead_letter_retention_seconds = dead_letter_retention_seconds

    def run(self, *, now: float) -> MaintenanceReport:
        expired = self.queue.expire_due(now=now)
        recovered = self.queue.recover_expired_leases(now=now)
        purged = 0
        if self.dead_letter_retention_seconds is not None:
            purged = self.queue.purge_dead_letters(
                failed_before=now - self.dead_letter_retention_seconds
            )
        return MaintenanceReport(
            expired=expired,
            recovered_leases=recovered,
            purged_dead_letters=purged,
            stats=self.queue.stats(now=now),
        )
