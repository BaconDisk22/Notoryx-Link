"""Asynchronous protocol adapter contract."""

from __future__ import annotations

from typing import Protocol

from notoryx_link.core.models import (
    DeliveryState,
    InboundMessage,
    MessageEnvelope,
    ProtocolName,
)


class ProtocolAdapter(Protocol):
    """A native adapter. Implementations must report only observable states."""

    @property
    def protocol(self) -> ProtocolName:
        """The native protocol implemented by this adapter."""
        ...

    async def connect(self) -> None:
        """Open the native device, broker, or Reticulum interface."""
        ...

    async def receive(self) -> InboundMessage | None:
        """Return a native inbound event without assuming a destination."""
        ...

    async def send(self, message: MessageEnvelope) -> DeliveryState:
        """Send through the native API and report the strongest observed state."""
        ...

    async def close(self) -> None:
        """Release transport and device resources."""
        ...
