"""Reconnect a protocol adapter after its transport drops."""
from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Awaitable, Callable

from notoryx_link.adapters.protocol import ProtocolAdapter
from notoryx_link.core.models import (
    AdapterCapabilities,
    DeliveryReport,
    DeliveryState,
    InboundMessage,
    MessageEnvelope,
    ProtocolName,
)

TRANSPORT_ERRORS: tuple[type[BaseException], ...] = (
    OSError,
    ConnectionError,
    EOFError,
    asyncio.TimeoutError,
)


@dataclass(slots=True)
class RecoveryHealth:
    connected: bool = False
    connects: int = 0
    drops: int = 0
    failed_connects: int = 0
    consecutive_failures: int = 0
    last_connected_at: float | None = None
    last_error: str | None = None
    next_attempt_at: float | None = None


class ReconnectingAdapter:
    """Wrap an adapter factory and rebuild the adapter when the link drops.

    Each reconnect calls ``factory()`` for a fresh adapter, so no stale
    serial client or ACK state survives a drop. While disconnected,
    ``send`` returns FAILED without raising, which lets the outbound queue
    schedule a retry. ``receive`` waits, reconnecting with capped
    exponential backoff, until a message arrives or the adapter is closed.
    Only errors in ``transport_errors`` count as a drop; anything else is
    a bug and is raised.
    """

    def __init__(
        self,
        factory: Callable[[], ProtocolAdapter],
        *,
        base_delay: float = 1.0,
        max_delay: float = 60.0,
        transport_errors: tuple[type[BaseException], ...] = TRANSPORT_ERRORS,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        if base_delay <= 0 or max_delay < base_delay:
            raise ValueError("delays must be positive and max_delay >= base_delay")
        self.factory = factory
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.transport_errors = transport_errors
        self.clock = clock
        self.sleep = sleep
        self._probe = factory()
        self._adapter: ProtocolAdapter | None = None
        self._closed = False
        self._lock = asyncio.Lock()
        self.health = RecoveryHealth()

    @property
    def protocol(self) -> ProtocolName:
        return self._probe.protocol

    @property
    def capabilities(self) -> AdapterCapabilities:
        return self._probe.capabilities

    @property
    def connected(self) -> bool:
        return self._adapter is not None

    async def connect(self) -> None:
        """Connect now, raising the transport error if it fails."""
        self._closed = False
        async with self._lock:
            if self._adapter is None:
                await self._connect_locked(raise_errors=True)

    async def ensure_connected(self) -> bool:
        """Try to connect if disconnected and the backoff delay has passed."""
        if self._closed:
            return False
        async with self._lock:
            if self._adapter is not None:
                return True
            due = self.health.next_attempt_at
            if due is not None and self.clock() < due:
                return False
            return await self._connect_locked(raise_errors=False)

    async def send(self, message: MessageEnvelope) -> DeliveryReport:
        if not await self.ensure_connected():
            return self._failed(
                "transport disconnected; reconnect pending"
                + (f" ({self.health.last_error})" if self.health.last_error else "")
            )
        adapter = self._adapter
        try:
            return await adapter.send(message)
        except self.transport_errors as exc:
            await self._drop(adapter, exc)
            return self._failed(f"transport dropped during send: {_describe(exc)}")

    async def receive(self) -> InboundMessage | None:
        while not self._closed:
            if not await self.ensure_connected():
                await self.sleep(self._wait_time())
                continue
            adapter = self._adapter
            try:
                return await adapter.receive()
            except self.transport_errors as exc:
                await self._drop(adapter, exc)
        return None

    async def close(self) -> None:
        self._closed = True
        async with self._lock:
            adapter, self._adapter = self._adapter, None
            self.health.connected = False
        if adapter is not None:
            await adapter.close()

    async def _connect_locked(self, *, raise_errors: bool) -> bool:
        adapter = self.factory()
        try:
            await adapter.connect()
        except self.transport_errors as exc:
            await _quiet_close(adapter)
            self.health.failed_connects += 1
            self.health.consecutive_failures += 1
            self.health.last_error = _describe(exc)
            self.health.next_attempt_at = self.clock() + self._backoff()
            if raise_errors:
                raise
            return False
        self._adapter = adapter
        self.health.connected = True
        self.health.connects += 1
        self.health.consecutive_failures = 0
        self.health.next_attempt_at = None
        self.health.last_connected_at = self.clock()
        return True

    async def _drop(self, adapter: ProtocolAdapter, exc: BaseException) -> None:
        async with self._lock:
            if self._adapter is adapter:
                self._adapter = None
                self.health.connected = False
                self.health.drops += 1
                self.health.last_error = _describe(exc)
                self.health.next_attempt_at = None  # first reconnect is immediate
        await _quiet_close(adapter)

    def _backoff(self) -> float:
        exponent = max(0, self.health.consecutive_failures - 1)
        return min(self.base_delay * (2 ** exponent), self.max_delay)

    def _wait_time(self) -> float:
        due = self.health.next_attempt_at
        if due is None:
            return self.base_delay
        return max(0.0, min(due - self.clock(), self.max_delay))

    def _failed(self, detail: str) -> DeliveryReport:
        return DeliveryReport(
            state=DeliveryState.FAILED,
            observed_at=datetime.now(timezone.utc),
            detail=detail,
        )


async def _quiet_close(adapter: ProtocolAdapter) -> None:
    try:
        await adapter.close()
    except Exception:
        pass


def _describe(exc: BaseException) -> str:
    text = str(exc)
    return f"{type(exc).__name__}: {text}" if text else type(exc).__name__
