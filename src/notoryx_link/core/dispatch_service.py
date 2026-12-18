"""Background service that drains the durable outbound queue."""
from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from typing import Awaitable, Callable

from .queue_dispatcher import DispatchOutcome, OutboundQueueDispatcher
from .queue_maintenance import MaintenanceReport, QueueMaintenance


@dataclass(frozen=True, slots=True)
class TickReport:
    outcomes: tuple[DispatchOutcome, ...]
    maintenance: MaintenanceReport | None


@dataclass(slots=True)
class ServiceHealth:
    running: bool = False
    started_at: float | None = None
    last_tick_at: float | None = None
    last_maintenance: MaintenanceReport | None = None
    completed: int = 0
    retried: int = 0
    dead_lettered: int = 0
    tick_errors: int = 0
    consecutive_tick_errors: int = 0
    last_error: str | None = None
    recent_errors: list[str] = field(default_factory=list)


class DispatchService:
    """Run the dispatcher in a loop with batching, maintenance and backoff.

    One tick sends up to ``batch_size`` ready messages, then sleeps for
    ``idle_interval`` if the queue had nothing ready. Maintenance runs once
    per ``maintenance_interval``. An unexpected error in a tick is recorded
    and the loop backs off instead of stopping. ``stop()`` lets the message
    being sent finish; it only interrupts the idle sleep.
    """

    def __init__(
        self,
        dispatcher: OutboundQueueDispatcher,
        *,
        maintenance: QueueMaintenance | None = None,
        batch_size: int = 20,
        idle_interval: float = 1.0,
        maintenance_interval: float = 60.0,
        error_backoff_max: float = 60.0,
        clock: Callable[[], float] = time.time,
        sleep: Callable[[float], Awaitable[None]] | None = None,
    ) -> None:
        if batch_size < 1:
            raise ValueError("batch_size must be at least 1")
        if idle_interval <= 0 or maintenance_interval <= 0 or error_backoff_max <= 0:
            raise ValueError("intervals must be positive")
        self.dispatcher = dispatcher
        self.maintenance = maintenance
        self.batch_size = batch_size
        self.idle_interval = idle_interval
        self.maintenance_interval = maintenance_interval
        self.error_backoff_max = error_backoff_max
        self.clock = clock
        self._sleep = sleep
        self._next_maintenance_at: float | None = None
        self._stop = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self.health = ServiceHealth()

    async def run_once(self) -> TickReport:
        """Run one tick: maintenance if due, then up to one batch of sends."""
        now = self.clock()
        report = None
        if self.maintenance is not None and (
            self._next_maintenance_at is None or now >= self._next_maintenance_at
        ):
            report = self.maintenance.run(now=now)
            self.health.last_maintenance = report
            self._next_maintenance_at = now + self.maintenance_interval

        outcomes: list[DispatchOutcome] = []
        for _ in range(self.batch_size):
            if self._stop.is_set():
                break
            outcome = await self.dispatcher.dispatch_next(now=self.clock())
            if outcome is None:
                break
            outcomes.append(outcome)
            self._count(outcome)
        self.health.last_tick_at = self.clock()
        return TickReport(tuple(outcomes), report)

    async def run(self) -> None:
        """Loop until ``stop()`` is called."""
        self._stop.clear()
        self.health.running = True
        self.health.started_at = self.clock()
        try:
            while not self._stop.is_set():
                try:
                    tick = await self.run_once()
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # keep the service alive
                    self._record_error(exc)
                    delay = min(
                        self.idle_interval * (2 ** (self.health.consecutive_tick_errors - 1)),
                        self.error_backoff_max,
                    )
                    await self._idle(delay)
                    continue
                self.health.consecutive_tick_errors = 0
                if len(tick.outcomes) < self.batch_size:
                    await self._idle(self.idle_interval)
        finally:
            self.health.running = False

    def start(self) -> asyncio.Task[None]:
        """Start ``run()`` as a background task and return it."""
        if self._task is not None and not self._task.done():
            raise RuntimeError("service is already running")
        self._stop.clear()
        self._task = asyncio.create_task(self.run())
        return self._task

    async def stop(self, *, timeout: float | None = 30.0) -> None:
        """Ask the loop to stop and wait for the current send to finish."""
        self._stop.set()
        if self._task is None:
            return
        try:
            await asyncio.wait_for(asyncio.shield(self._task), timeout)
        except asyncio.TimeoutError:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None

    async def _idle(self, delay: float) -> None:
        if self._sleep is not None:
            await self._sleep(delay)
            return
        try:
            await asyncio.wait_for(self._stop.wait(), delay)
        except asyncio.TimeoutError:
            pass

    def _count(self, outcome: DispatchOutcome) -> None:
        if outcome.dead_lettered:
            self.health.dead_lettered += 1
        elif outcome.completed:
            self.health.completed += 1
        elif outcome.retry_at is not None:
            self.health.retried += 1

    def _record_error(self, exc: Exception) -> None:
        message = f"{type(exc).__name__}: {exc}"
        self.health.tick_errors += 1
        self.health.consecutive_tick_errors += 1
        self.health.last_error = message
        self.health.recent_errors.append(message)
        del self.health.recent_errors[:-10]
