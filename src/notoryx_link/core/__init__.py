"""Core domain and routing primitives for NOTORYX LINK."""

from .models import (
    AdapterCapabilities,
    DeliveryReport,
    DeliveryState,
    EncryptionContext,
    InboundMessage,
    MessageEnvelope,
    ProtocolName,
    RouteDecision,
)
from .policy import RoutingPolicy, evaluate_route
from .deduplication import MessageDeduplicator
from .sqlite_deduplication import SQLiteMessageDeduplicator

__all__ = [
    "AdapterCapabilities",
    "DeliveryReport",
    "DeliveryState",
    "EncryptionContext",
    "InboundMessage",
    "MessageEnvelope",
    "MessageDeduplicator",
    "SQLiteMessageDeduplicator",
    "ProtocolName",
    "RouteDecision",
    "RoutingPolicy",
    "evaluate_route",
]
