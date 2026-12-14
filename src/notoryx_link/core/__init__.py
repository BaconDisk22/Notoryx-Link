"""Core domain and routing primitives for NOTORYX LINK."""

from .models import (
    DeliveryState,
    EncryptionContext,
    InboundMessage,
    MessageEnvelope,
    ProtocolName,
    RouteDecision,
)
from .policy import RoutingPolicy, evaluate_route
from .deduplication import MessageDeduplicator

__all__ = [
    "DeliveryState",
    "EncryptionContext",
    "InboundMessage",
    "MessageEnvelope",
    "MessageDeduplicator",
    "ProtocolName",
    "RouteDecision",
    "RoutingPolicy",
    "evaluate_route",
]
