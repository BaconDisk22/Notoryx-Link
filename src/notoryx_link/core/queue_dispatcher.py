"""One-attempt orchestration for the durable outbound queue."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Awaitable, Callable, TypeVar

from .models import DeliveryReport, DeliveryState
from .outbound_queue import QueuedMessage, SQLiteOutboundQueue
from .retry_policy import RetryPolicy

T = TypeVar("T")

TERMINAL_STATES = frozenset({
    DeliveryState.TRANSPORT_ACCEPTED,
    DeliveryState.PROTOCOL_CONFIRMED,
    DeliveryState.REJECTED,
    DeliveryState.EXPIRED,
})


@dataclass(frozen=True, slots=True)
class DispatchOutcome:
    message_id: str
    attempts: int
    completed: bool
    report: DeliveryReport | None = None
    error: str | None = None
    retry_at: float | None = None
    dead_lettered: bool = False


class OutboundQueueDispatcher:
    """Claim and dispatch at most one durable queue item per call."""

    def __init__(
        self,
        queue: SQLiteOutboundQueue,
        *,
        decode: Callable[[bytes], T],
        dispatch: Callable[[T], Awaitable[DeliveryReport]],
        lease_seconds: float = 30.0,
        retry_policy: RetryPolicy | None = None,
    ) -> None:
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        self.queue = queue
        self.decode = decode
        self.dispatch = dispatch
        self.lease_seconds = lease_seconds
        self.retry_policy = retry_policy or RetryPolicy()

    async def dispatch_next(self, *, now: float) -> DispatchOutcome | None:
        item = self.queue.claim_next(now=now, lease_seconds=self.lease_seconds)
        if item is None:
            return None
        try:
            message = self.decode(item.payload)
            report = await self.dispatch(message)
        except asyncio.CancelledError:
            self.queue.release(item.message_id)
            raise
        except Exception as exc:
            return self._retry_or_dead_letter(
                item, now=now, reason=f"{type(exc).__name__}: {exc}"
            )

        if report.state in TERMINAL_STATES:
            completed = self.queue.ack(item.message_id)
            return DispatchOutcome(
                message_id=item.message_id,
                attempts=item.attempts,
                completed=completed,
                report=report,
                error=None if completed else "queue item was no longer inflight",
            )
        return self._retry_or_dead_letter(
            item, now=now, reason=report.detail or report.state.value, report=report
        )

    def _retry_or_dead_letter(
        self, item: QueuedMessage, *, now: float, reason: str,
        report: DeliveryReport | None = None,
    ) -> DispatchOutcome:
        plan = self.retry_policy.plan(
            attempts=item.attempts, now=now, expires_at=item.expires_at
        )
        if plan.retry_at is not None:
            scheduled = self.queue.schedule_retry(
                item.message_id, retry_at=plan.retry_at
            )
            return DispatchOutcome(
                message_id=item.message_id, attempts=item.attempts,
                completed=False, report=report,
                error=reason if scheduled else "queue item was no longer inflight",
                retry_at=plan.retry_at,
            )

        dead_reason = "message expired before retry" if plan.expired else (
            f"retry attempts exhausted: {reason}"
        )
        stored = self.queue.dead_letter(
            item.message_id, reason=dead_reason, failed_at=now
        )
        return DispatchOutcome(
            message_id=item.message_id, attempts=item.attempts,
            completed=stored, report=report,
            error=None if stored else "queue item was no longer inflight",
            dead_lettered=stored,
        )
