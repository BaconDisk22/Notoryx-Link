"""Meshtastic radio adapter over USB serial.

Composes the serial lifecycle, text send and receive bridge into the
ProtocolAdapter contract. Requires the optional ``meshtastic`` extra
(GPL-3.0 licensed; installed separately, not bundled with NOTORYX LINK).

Destinations are explicit: ``node:!xxxxxxxx`` for a direct message or
``channel:0`` to ``channel:7``. Sends report transport acceptance only:
no Meshtastic ACK is requested or awaited.
"""
from __future__ import annotations

from importlib import import_module
from typing import Any

from notoryx_link.core.models import (
    AdapterCapabilities,
    DeliveryReport,
    InboundMessage,
    MessageEnvelope,
    ProtocolName,
)

from .meshtastic_events import ReceiveBridge
from .meshtastic_send import MAX_PAYLOAD_BYTES, send_text
from .meshtastic_serial import MeshtasticSerial

RECEIVE_TOPIC = "meshtastic.receive.text"
LOST_TOPIC = "meshtastic.connection.lost"


class MeshtasticAdapter:
    """Adapter for a Meshtastic radio connected over USB serial."""

    def __init__(
        self,
        serial_port: str,
        *,
        capacity: int = 256,
        interface_factory: Any | None = None,
        pubsub: Any | None = None,
    ) -> None:
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self.serial = MeshtasticSerial(serial_port, factory=interface_factory)
        self.capacity = capacity
        self._pub = pubsub
        self._bridge: ReceiveBridge | None = None

    @property
    def protocol(self) -> ProtocolName:
        return ProtocolName.MESHTASTIC

    @property
    def capabilities(self) -> AdapterCapabilities:
        return AdapterCapabilities(
            can_receive=True,
            can_send_direct=True,
            can_send_channel=True,
            supports_delivery_acknowledgement=False,
            max_payload_bytes=MAX_PAYLOAD_BYTES,
        )

    @property
    def dropped_messages(self) -> int:
        """Inbound messages dropped because the receive buffer was full."""
        return 0 if self._bridge is None else self._bridge.dropped

    async def connect(self) -> None:
        if self._bridge is not None:
            return
        if self._pub is None:
            try:
                self._pub = import_module("pubsub.pub")
            except ImportError as exc:
                raise RuntimeError(
                    "Install NOTORYX LINK with the meshtastic extra to use this adapter"
                ) from exc
        await self.serial.connect()
        bridge = ReceiveBridge(self.serial.interface, capacity=self.capacity)
        # Keep strong references: pypubsub holds listeners weakly.
        self._pub.subscribe(bridge.on_receive, RECEIVE_TOPIC)
        self._pub.subscribe(bridge.on_lost, LOST_TOPIC)
        self._bridge = bridge

    async def receive(self) -> InboundMessage:
        if self._bridge is None:
            raise RuntimeError("Meshtastic adapter is not connected")
        return await self._bridge.receive()

    async def send(self, message: MessageEnvelope) -> DeliveryReport:
        if self._bridge is not None and self._bridge.lost.is_set():
            # Raise so a ReconnectingAdapter rebuilds the connection.
            raise ConnectionError("Meshtastic connection lost")
        return await send_text(self.serial.interface, message)

    async def close(self) -> None:
        bridge, self._bridge = self._bridge, None
        if bridge is not None and self._pub is not None:
            for listener, topic in (
                (bridge.on_receive, RECEIVE_TOPIC), (bridge.on_lost, LOST_TOPIC)
            ):
                try:
                    self._pub.unsubscribe(listener, topic)
                except Exception:
                    pass
        await self.serial.close()
