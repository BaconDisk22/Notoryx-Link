"""MeshCore adapter variant with per-direct-message ACK correlation.

ACK callbacks are subscribed before automatic fetching starts. Early ACKs are
briefly cached because the native expected ACK code is only returned by the
send command itself.
"""
from __future__ import annotations

import asyncio
from collections import OrderedDict
from datetime import datetime, timezone
from importlib import import_module
from typing import Any

from notoryx_link.adapters.meshcore import MeshCoreAdapter
from notoryx_link.core.ack import AckRegistry, DuplicateAckCodeError
from notoryx_link.core.models import (
    AdapterCapabilities,
    DeliveryReport,
    DeliveryState,
    MessageEnvelope,
    ProtocolName,
)


class MeshCoreAckAdapter(MeshCoreAdapter):
    """MeshCore adapter that confirms direct messages only after a matching ACK."""

    def __init__(self, serial_port: str, *, ack_timeout: float = 30.0, **kwargs: Any):
        if ack_timeout <= 0:
            raise ValueError("ack_timeout must be positive")
        super().__init__(serial_port, **kwargs)
        self.ack_timeout = ack_timeout
        self._ack_registry = AckRegistry()
        self._early_acks: OrderedDict[bytes, float] = OrderedDict()
        self._ack_subscription: Any | None = None

    @property
    def capabilities(self) -> AdapterCapabilities:
        base = super().capabilities
        return AdapterCapabilities(
            can_receive=base.can_receive,
            can_send_direct=base.can_send_direct,
            can_send_channel=base.can_send_channel,
            supports_delivery_acknowledgement=True,
            max_payload_bytes=base.max_payload_bytes,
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

        # Subscribe to ACKs before starting the message-fetch task. This closes
        # the early-event gap between native send completion and ACK registration.
        self._ack_subscription = self._client.subscribe(
            self._event_types.ACK, self._on_ack
        )
        self._subscriptions = [
            self._ack_subscription,
            self._client.subscribe(self._event_types.CONTACT_MSG_RECV, self._on_contact),
            self._client.subscribe(self._event_types.CHANNEL_MSG_RECV, self._on_channel),
        ]
        await self._client.start_auto_message_fetching()
        self._auto_fetch_started = True
        self._connected = True

    async def send(self, message: MessageEnvelope) -> DeliveryReport:
        address = message.destination_address or ""
        if not address.startswith("contact:"):
            # Channel send has no equivalent per-message ACK evidence here.
            return await super().send(message)

        now = datetime.now(timezone.utc)
        if message.destination_network is not ProtocolName.MESHCORE:
            return DeliveryReport(
                state=DeliveryState.REJECTED, observed_at=now,
                detail="destination network is not MeshCore",
            )
        if not self._connected:
            return DeliveryReport(
                state=DeliveryState.FAILED, observed_at=now,
                detail="MeshCore adapter is not connected",
            )
        if message.expires_at is not None and message.expires_at <= now:
            return DeliveryReport(
                state=DeliveryState.EXPIRED, observed_at=now,
                detail="message expired before native dispatch",
            )
        destination = address.removeprefix("contact:")
        if not destination or any(ch not in "0123456789abcdefABCDEF" for ch in destination):
            return DeliveryReport(
                state=DeliveryState.REJECTED, observed_at=now,
                detail="contact destination must contain a hexadecimal public key",
            )
        try:
            text = message.payload.decode("utf-8", errors="strict")
        except UnicodeDecodeError:
            return DeliveryReport(
                state=DeliveryState.REJECTED, observed_at=now,
                detail="MeshCore text commands require valid UTF-8 payloads",
            )

        result = await self._client.commands.send_msg(destination, text)
        if result.type == self._event_types.ERROR:
            return DeliveryReport(
                state=DeliveryState.FAILED, observed_at=datetime.now(timezone.utc),
                detail=str(result.payload),
            )

        raw_code = result.payload.get("expected_ack")
        try:
            code = _ack_code(raw_code)
        except (TypeError, ValueError):
            return DeliveryReport(
                state=DeliveryState.TRANSPORT_ACCEPTED,
                observed_at=datetime.now(timezone.utc),
                transport_accepted=True,
                detail="MeshCore accepted the send but returned no usable ACK code",
            )

        try:
            registration = self._ack_registry.register(code)
        except DuplicateAckCodeError:
            return DeliveryReport(
                state=DeliveryState.TRANSPORT_ACCEPTED,
                observed_at=datetime.now(timezone.utc),
                transport_accepted=True,
                detail="MeshCore accepted the send; duplicate pending ACK code prevents safe correlation",
            )

        # The ACK may have arrived while send_msg was returning its MSG_SENT event.
        loop = asyncio.get_running_loop()
        now_monotonic = loop.time()
        for cached_code, seen_at in list(self._early_acks.items()):
            if now_monotonic - seen_at > self.ack_timeout:
                self._early_acks.pop(cached_code, None)
        seen_at = self._early_acks.pop(code, None)
        if seen_at is not None and now_monotonic - seen_at <= self.ack_timeout:
            self._ack_registry.resolve(code)

        try:
            confirmed = await self._ack_registry.wait(
                registration, timeout=self.ack_timeout
            )
        except asyncio.CancelledError:
            raise

        observed = datetime.now(timezone.utc)
        if confirmed:
            return DeliveryReport(
                state=DeliveryState.PROTOCOL_CONFIRMED,
                observed_at=observed,
                transport_accepted=True,
                protocol_acknowledged=True,
                detail="Matching MeshCore ACK received for this direct message",
            )
        return DeliveryReport(
            state=DeliveryState.TRANSPORT_ACCEPTED,
            observed_at=observed,
            transport_accepted=True,
            detail="MeshCore accepted the send; matching protocol ACK timed out, delivery remains unconfirmed",
        )

    async def _on_ack(self, event: Any) -> None:
        try:
            code = _ack_code(event.payload.get("code"))
        except (AttributeError, TypeError, ValueError):
            return
        if self._ack_registry.resolve(code):
            return
        # Keep a bounded, short-lived cache for ACKs that race with send_msg returning.
        now = asyncio.get_running_loop().time()
        for cached_code, seen_at in list(self._early_acks.items()):
            if now - seen_at > self.ack_timeout:
                self._early_acks.pop(cached_code, None)
        self._early_acks[code] = now
        self._early_acks.move_to_end(code)
        while len(self._early_acks) > 128:
            self._early_acks.popitem(last=False)


def _ack_code(value: Any) -> bytes:
    if isinstance(value, bytes):
        code = value
    elif isinstance(value, str):
        code = bytes.fromhex(value)
    else:
        raise TypeError("ACK code must be bytes or hexadecimal text")
    if not code:
        raise ValueError("ACK code must not be empty")
    return code
