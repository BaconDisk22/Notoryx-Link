"""Asynchronous protocol adapter contract."""

from __future__ import annotations

from typing import Protocol

from notoryx_link.core.models import (
    AdapterCapabilities,
    DeliveryReport,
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

    @property
    def capabilities(self) -> AdapterCapabilities:
        """Features implemented and verified by this adapter."""
        ...

    async def connect(self) -> None:
        """Open the native device, broker, or Reticulum interface."""
        ...

    async def receive(self) -> InboundMessage | None:
        """Return a native inbound event without assuming a destination."""
        ...

    async def send(self, message: MessageEnvelope) -> DeliveryReport:
        """Send through the native API and return evidence for the strongest observed state."""
        ...

    async def close(self) -> None:
        """Release transport and device resources."""
        ...
