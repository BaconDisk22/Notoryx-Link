"""Fail-closed routing policy evaluation."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from types import MappingProxyType
from typing import Mapping

from .models import MessageEnvelope, RouteDecision, ProtocolName


@dataclass(frozen=True, slots=True)
class RoutingPolicy:
    """Explicit allow-list and destination payload limits.

    An absent destination limit means the adapter must enforce its own
    verified native limit. This policy never invents a protocol payload cap.
    """

    allowed_routes: frozenset[tuple[ProtocolName, ProtocolName]]
    max_payload_bytes_by_destination: Mapping[ProtocolName, int] = field(
        default_factory=dict
    )
    allowed_content_types: frozenset[str] = frozenset({"text/plain"})
    require_gateway_readable_payload: bool = True

    def __post_init__(self) -> None:
        limits = dict(self.max_payload_bytes_by_destination)
        if any(limit < 0 for limit in limits.values()):
            raise ValueError("payload limits must be non-negative")
        object.__setattr__(
            self,
            "max_payload_bytes_by_destination",
            MappingProxyType(limits),
        )


def evaluate_route(
    message: MessageEnvelope,
    *,
    gateway_id: str,
    policy: RoutingPolicy,
    now: datetime,
) -> RouteDecision:
    """Return an explainable allow/deny decision without sending anything."""

    if not gateway_id.strip():
        return RouteDecision(False, "gateway_id must not be empty")
    if now.tzinfo is None or now.utcoffset() is None:
        return RouteDecision(False, "evaluation time must be timezone-aware")
    if message.source_network == message.destination_network:
        return RouteDecision(False, "same-network forwarding is not enabled")
    if (message.source_network, message.destination_network) not in policy.allowed_routes:
        return RouteDecision(False, "route is not explicitly allowed")
    if gateway_id in message.gateway_path:
        return RouteDecision(False, "gateway already appears in message path")
    if message.expires_at is not None and now >= message.expires_at:
        return RouteDecision(False, "message has expired")
    if message.content_type not in policy.allowed_content_types:
        return RouteDecision(False, "content type is not allowed")
    max_bytes = policy.max_payload_bytes_by_destination.get(
        message.destination_network
    )
    if max_bytes is not None and len(message.payload) > max_bytes:
        return RouteDecision(False, "payload exceeds configured destination limit")
    if (
        policy.require_gateway_readable_payload
        and message.security.gateway_can_read_payload is not True
    ):
        return RouteDecision(
            False,
            "gateway cannot verify that it can read and safely transform the payload",
        )
    return RouteDecision(True, "route explicitly allowed by policy")
