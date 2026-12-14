"""MeshCore companion-radio adapter using the official meshcore Python package."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from importlib import import_module
from typing import Any

from notoryx_link.core.models import (
    AdapterCapabilities,
    DeliveryReport,
    DeliveryState,
    InboundMessage,
    MessageEnvelope,
    ProtocolName,
)


class MeshCoreAdapter:
    """Adapter for a MeshCore companion radio connected over USB serial.

    destination_address must use contact:<hex-public-key> or channel:<index>.
    The adapter reports transport/API acceptance only, never an unobserved ACK.
    """

    def __init__(
        self,
        serial_port: str,
        *,
        baudrate: int = 115200,
        client: Any | None = None,
        event_types: Any | None = None,
    ) -> None:
        if not serial_port.strip():
            raise ValueError("serial_port must not be empty")
        if baudrate <= 0:
            raise ValueError("baudrate must be positive")
        self.serial_port = serial_port
        self.baudrate = baudrate
        self._client = client
        self._event_types = event_types
        self._queue: asyncio.Queue[InboundMessage] = asyncio.Queue()
        self._subscriptions: list[Any] = []
        self._connected = False
        self._auto_fetch_started = False

    @property
    def protocol(self) -> ProtocolName:
        return ProtocolName.MESHCORE

    @property
    def capabilities(self) -> AdapterCapabilities:
        return AdapterCapabilities(
            can_receive=True,
            can_send_direct=True,
            can_send_channel=True,
            supports_delivery_acknowledgement=False,
            max_payload_bytes=None,
        )

    async def connect(self) -> None:
        if self._connected:
            return
        if self._client is None or self._event_types is None:
            try:
                native = import_module("meshcore")
            except ImportError as exc:
                raise RuntimeError(
                    "Install NOTORYX LINK with the meshcore extra to use this adapter"
                ) from exc
            self._event_types = native.EventType
            if self._client is None:
                self._client = await native.MeshCore.create_serial(
                    self.serial_port, self.baudrate
                )

        self._subscriptions = [
            self._client.subscribe(self._event_types.CONTACT_MSG_RECV, self._on_contact),
            self._client.subscribe(self._event_types.CHANNEL_MSG_RECV, self._on_channel),
        ]
        await self._client.start_auto_message_fetching()
        self._auto_fetch_started = True
        self._connected = True

    async def receive(self) -> InboundMessage:
        if not self._connected:
            raise RuntimeError("MeshCore adapter is not connected")
        return await self._queue.get()

    async def send(self, message: MessageEnvelope) -> DeliveryReport:
        now = datetime.now(timezone.utc)
        if message.destination_network is not ProtocolName.MESHCORE:
            return DeliveryReport(
                state=DeliveryState.REJECTED,
                observed_at=now,
                detail="destination network is not MeshCore",
            )
        if not self._connected:
            return DeliveryReport(
                state=DeliveryState.FAILED,
                observed_at=now,
                detail="MeshCore adapter is not connected",
            )
        if message.expires_at is not None and message.expires_at <= now:
            return DeliveryReport(
                state=DeliveryState.EXPIRED,
                observed_at=now,
                detail="message expired before native dispatch",
            )
        try:
            text = message.payload.decode("utf-8", errors="strict")
        except UnicodeDecodeError:
            return DeliveryReport(
                state=DeliveryState.REJECTED,
                observed_at=now,
                detail="MeshCore text commands require valid UTF-8 payloads",
            )

        address = message.destination_address or ""
        if address.startswith("contact:"):
            destination = address.removeprefix("contact:")
            if not destination or any(
                ch not in "0123456789abcdefABCDEF" for ch in destination
            ):
                return DeliveryReport(
                    state=DeliveryState.REJECTED,
                    observed_at=now,
                    detail="contact destination must contain a hexadecimal public key",
                )
            result = await self._client.commands.send_msg(destination, text)
        elif address.startswith("channel:"):
            raw_index = address.removeprefix("channel:")
            try:
                channel_index = int(raw_index)
            except ValueError:
                channel_index = -1
            if channel_index < 0:
                return DeliveryReport(
                    state=DeliveryState.REJECTED,
                    observed_at=now,
                    detail="channel destination must contain a non-negative index",
                )
            result = await self._client.commands.send_chan_msg(channel_index, text)
        else:
            return DeliveryReport(
                state=DeliveryState.REJECTED,
                observed_at=now,
                detail="destination_address must use contact:<public-key> or channel:<index>",
            )

        if result.type == self._event_types.ERROR:
            return DeliveryReport(
                state=DeliveryState.FAILED,
                observed_at=datetime.now(timezone.utc),
                detail=str(result.payload),
            )
        return DeliveryReport(
            state=DeliveryState.TRANSPORT_ACCEPTED,
            observed_at=datetime.now(timezone.utc),
            transport_accepted=True,
            detail=(
                "MeshCore command accepted; no correlated protocol ACK was awaited, "
                "so remote delivery is unconfirmed"
            ),
        )

    async def close(self) -> None:
        if self._client is None:
            self._connected = False
            return
        for subscription in self._subscriptions:
            self._client.unsubscribe(subscription)
        self._subscriptions.clear()
        if self._auto_fetch_started:
            await self._client.stop_auto_message_fetching()
            self._auto_fetch_started = False
        await self._client.disconnect()
        self._connected = False

    async def _on_contact(self, event: Any) -> None:
        payload = event.payload
        await self._queue.put(
            InboundMessage(
                source_protocol=ProtocolName.MESHCORE,
                payload=str(payload["text"]).encode("utf-8"),
                content_type="text/plain",
                received_at=datetime.now(timezone.utc),
                source_timestamp=_event_timestamp(payload.get("timestamp")),
                source_sender=_optional_string(payload.get("pubkey_prefix")),
                source_message_id=None,
            )
        )

    async def _on_channel(self, event: Any) -> None:
        payload = event.payload
        channel_index = payload.get("channel_idx")
        await self._queue.put(
            InboundMessage(
                source_protocol=ProtocolName.MESHCORE,
                payload=str(payload["text"]).encode("utf-8"),
                content_type="text/plain",
                received_at=datetime.now(timezone.utc),
                source_timestamp=_event_timestamp(payload.get("timestamp")),
                source_channel=str(channel_index) if channel_index is not None else None,
                source_message_id=None,
            )
        )


def _optional_string(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value)
    return text if text.strip() else None


def _event_timestamp(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            return None
        return value
    if isinstance(value, (int, float)):
        try:
            return datetime.fromtimestamp(value, tz=timezone.utc)
        except (OverflowError, OSError, ValueError):
            return None
    return None
