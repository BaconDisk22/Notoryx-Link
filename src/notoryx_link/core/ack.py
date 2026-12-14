"""Concurrency-safe correlation of protocol ACK codes to pending sends.

The registry is transport-agnostic. Adapters register an expected ACK before
dispatching a command, then resolve it from the native ACK event stream.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Dict


class DuplicateAckCodeError(ValueError):
    """Raised when an ACK code is already pending and cannot be disambiguated."""


@dataclass(frozen=True)
class AckRegistration:
    """A handle for one pending acknowledgement."""

    code: bytes
    future: asyncio.Future[bytes]


class AckRegistry:
    """Correlate unique expected ACK codes with pending asynchronous sends.

    All methods must be called on the same asyncio event loop. Duplicate
    pending codes are rejected rather than risking delivery confirmation for
    the wrong message. A registration must be created before native dispatch
    to avoid losing a fast ACK.
    """

    def __init__(self) -> None:
        self._pending: Dict[bytes, AckRegistration] = {}

    @property
    def pending_count(self) -> int:
        return len(self._pending)

    def register(self, code: bytes) -> AckRegistration:
        normalized = _normalize_code(code)
        if normalized in self._pending:
            raise DuplicateAckCodeError(
                "ACK code is already pending; concurrent correlation is ambiguous"
            )
        loop = asyncio.get_running_loop()
        registration = AckRegistration(
            code=normalized,
            future=loop.create_future(),
        )
        self._pending[normalized] = registration
        registration.future.add_done_callback(
            lambda _future, ack_code=normalized: self._discard_if_current(
                ack_code, registration
            )
        )
        return registration

    def resolve(self, code: bytes) -> bool:
        """Resolve a pending registration; return False for unknown/late ACKs."""
        normalized = _normalize_code(code)
        registration = self._pending.get(normalized)
        if registration is None or registration.future.done():
            return False
        registration.future.set_result(normalized)
        return True

    def cancel(self, registration: AckRegistration) -> bool:
        """Cancel and remove a registration without confirming delivery."""
        current = self._pending.get(registration.code)
        if current is not registration:
            return False
        self._pending.pop(registration.code, None)
        if not registration.future.done():
            registration.future.cancel()
        return True

    async def wait(
        self, registration: AckRegistration, *, timeout: float
    ) -> bool:
        """Wait for a registered ACK; False means timeout, never confirmation."""
        if timeout <= 0:
            self.cancel(registration)
            return False
        try:
            await asyncio.wait_for(
                asyncio.shield(registration.future), timeout=timeout
            )
            self._discard_if_current(registration.code, registration)
            return True
        except asyncio.TimeoutError:
            self.cancel(registration)
            return False
        except asyncio.CancelledError:
            self.cancel(registration)
            raise

    def _discard_if_current(
        self, code: bytes, registration: AckRegistration
    ) -> None:
        if self._pending.get(code) is registration:
            self._pending.pop(code, None)


def _normalize_code(code: bytes) -> bytes:
    if not isinstance(code, bytes) or not code:
        raise ValueError("ACK code must be non-empty bytes")
    return code
