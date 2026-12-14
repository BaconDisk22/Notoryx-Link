"""Protocol-neutral domain models.

These models preserve protocol boundaries. They do not claim that native
identities, acknowledgements, encryption, or payload formats are equivalent.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum


class ProtocolName(StrEnum):
    MESHCORE = "meshcore"
    MESHTASTIC = "meshtastic"
    RETICULUM = "reticulum"


class DeliveryState(StrEnum):
    RECEIVED = "received"
    POLICY_ACCEPTED = "policy_accepted"
    QUEUED = "queued"
    DISPATCHED = "dispatched"
    TRANSPORT_ACCEPTED = "transport_accepted"
    PROTOCOL_CONFIRMED = "protocol_confirmed"
    EXPIRED = "expired"
    REJECTED = "rejected"
    FAILED = "failed"


@dataclass(frozen=True, slots=True)
class EncryptionContext:
    """What the gateway can safely assert about the received payload.

    None means unknown. A gateway must not infer plaintext access or
    end-to-end protection from an adapter's successful send operation.
    """

    payload_encrypted: bool | None = None
    gateway_can_read_payload: bool | None = None
    source_signature_verified: bool | None = None


@dataclass(frozen=True, slots=True)
class InboundMessage:
    """A native message event before the gateway chooses a destination.

    Native identifiers and sender/channel fields remain optional because
    protocols do not expose identical metadata. Missing values stay missing;
    adapters must never fabricate native provenance.
    """

    source_protocol: ProtocolName
    payload: bytes
    content_type: str
    received_at: datetime
    source_timestamp: datetime | None = None
    source_sender: str | None = None
    source_channel: str | None = None
    source_message_id: str | None = None
    security: EncryptionContext = EncryptionContext()

    def __post_init__(self) -> None:
        if not isinstance(self.payload, bytes):
            raise TypeError("payload must be bytes")
        if not self.content_type.strip():
            raise ValueError("content_type must not be empty")
        self._validate_aware_datetime(self.received_at, "received_at")
        if self.source_timestamp is not None:
            self._validate_aware_datetime(
                self.source_timestamp, "source_timestamp"
            )
        for field_name in (
            "source_sender",
            "source_channel",
            "source_message_id",
        ):
            value = getattr(self, field_name)
            if value is not None and not value.strip():
                raise ValueError(f"{field_name} must be None or non-empty")

    @staticmethod
    def _validate_aware_datetime(value: datetime, field_name: str) -> None:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError(f"{field_name} must be timezone-aware")


@dataclass(frozen=True, slots=True)
class MessageEnvelope:
    """A message plus explicit provenance and cross-network context."""

    message_id: str
    source_network: ProtocolName
    destination_network: ProtocolName
    payload: bytes
    content_type: str
    created_at: datetime
    expires_at: datetime | None = None
    source_message_id: str | None = None
    source_sender: str | None = None
    destination_address: str | None = None
    gateway_path: tuple[str, ...] = ()
    transformations: tuple[str, ...] = ()
    security: EncryptionContext = EncryptionContext()

    def __post_init__(self) -> None:
        if not self.message_id.strip():
            raise ValueError("message_id must not be empty")
        if not isinstance(self.payload, bytes):
            raise TypeError("payload must be bytes")
        if not self.content_type.strip():
            raise ValueError("content_type must not be empty")
        self._validate_aware_datetime(self.created_at, "created_at")
        if self.expires_at is not None:
            self._validate_aware_datetime(self.expires_at, "expires_at")
            if self.expires_at <= self.created_at:
                raise ValueError("expires_at must be later than created_at")
        if any(not hop.strip() for hop in self.gateway_path):
            raise ValueError("gateway_path entries must not be empty")

    @staticmethod
    def _validate_aware_datetime(value: datetime, field_name: str) -> None:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError(f"{field_name} must be timezone-aware")


@dataclass(frozen=True, slots=True)
class RouteDecision:
    allowed: bool
    reason: str
