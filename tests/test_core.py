from datetime import datetime, timedelta, timezone
import unittest

from notoryx_link.core import (
    EncryptionContext,
    InboundMessage,
    MessageDeduplicator,
    MessageEnvelope,
    ProtocolName,
    RoutingPolicy,
    evaluate_route,
)


NOW = datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc)


def make_message(**overrides):
    values = {
        "message_id": "gateway-msg-001",
        "source_network": ProtocolName.MESHCORE,
        "destination_network": ProtocolName.MESHTASTIC,
        "payload": b"hello mesh",
        "content_type": "text/plain",
        "created_at": NOW,
        "expires_at": NOW + timedelta(minutes=5),
        "gateway_path": (),
        "security": EncryptionContext(
            payload_encrypted=False,
            gateway_can_read_payload=True,
            source_signature_verified=None,
        ),
    }
    values.update(overrides)
    return MessageEnvelope(**values)


def make_policy(**overrides):
    values = {
        "allowed_routes": frozenset({
            (ProtocolName.MESHCORE, ProtocolName.MESHTASTIC)
        }),
        "max_payload_bytes_by_destination": {
            ProtocolName.MESHTASTIC: 100
        },
        "allowed_content_types": frozenset({"text/plain"}),
    }
    values.update(overrides)
    return RoutingPolicy(**values)


class InboundMessageTests(unittest.TestCase):
    def test_accepts_inbound_event_without_destination(self):
        message = InboundMessage(
            source_protocol=ProtocolName.MESHCORE,
            payload=b"hello",
            content_type="text/plain",
            received_at=NOW,
        )
        self.assertEqual(message.source_protocol, ProtocolName.MESHCORE)
        self.assertIsNone(message.source_sender)
        self.assertIsNone(message.source_channel)
        self.assertIsNone(message.source_message_id)

    def test_preserves_native_provenance_when_available(self):
        message = InboundMessage(
            source_protocol=ProtocolName.MESHTASTIC,
            payload=b"hello",
            content_type="text/plain",
            received_at=NOW,
            source_timestamp=NOW - timedelta(seconds=2),
            source_sender="!abcd1234",
            source_channel="LongFast",
            source_message_id="native-42",
        )
        self.assertEqual(message.source_sender, "!abcd1234")
        self.assertEqual(message.source_channel, "LongFast")
        self.assertEqual(message.source_message_id, "native-42")

    def test_rejects_naive_received_at(self):
        with self.assertRaises(ValueError):
            InboundMessage(
                source_protocol=ProtocolName.MESHCORE,
                payload=b"x",
                content_type="text/plain",
                received_at=datetime(2026, 12, 5, 12, 0),
            )

    def test_rejects_naive_source_timestamp(self):
        with self.assertRaises(ValueError):
            InboundMessage(
                source_protocol=ProtocolName.MESHCORE,
                payload=b"x",
                content_type="text/plain",
                received_at=NOW,
                source_timestamp=datetime(2026, 12, 5, 11, 59),
            )

    def test_rejects_non_bytes_payload(self):
        with self.assertRaises(TypeError):
            InboundMessage(
                source_protocol=ProtocolName.MESHCORE,
                payload="not bytes",
                content_type="text/plain",
                received_at=NOW,
            )

    def test_rejects_blank_native_identifier(self):
        with self.assertRaises(ValueError):
            InboundMessage(
                source_protocol=ProtocolName.MESHCORE,
                payload=b"x",
                content_type="text/plain",
                received_at=NOW,
                source_message_id=" ",
            )


class MessageEnvelopeTests(unittest.TestCase):
    def test_rejects_naive_created_at(self):
        with self.assertRaises(ValueError):
            make_message(created_at=datetime(2026, 12, 5, 12, 0))

    def test_rejects_expiry_before_creation(self):
        with self.assertRaises(ValueError):
            make_message(expires_at=NOW - timedelta(seconds=1))

    def test_rejects_non_bytes_payload(self):
        with self.assertRaises(TypeError):
            make_message(payload="not bytes")


class RoutingPolicyTests(unittest.TestCase):
    def test_allows_explicit_route_with_readable_payload(self):
        result = evaluate_route(
            make_message(), gateway_id="gw-a", policy=make_policy(), now=NOW
        )
        self.assertTrue(result.allowed)

    def test_denies_unlisted_route(self):
        result = evaluate_route(
            make_message(),
            gateway_id="gw-a",
            policy=make_policy(allowed_routes=frozenset()),
            now=NOW,
        )
        self.assertFalse(result.allowed)
        self.assertIn("not explicitly allowed", result.reason)

    def test_denies_same_network_forwarding(self):
        result = evaluate_route(
            make_message(destination_network=ProtocolName.MESHCORE),
            gateway_id="gw-a", policy=make_policy(), now=NOW,
        )
        self.assertFalse(result.allowed)

    def test_denies_gateway_loop(self):
        result = evaluate_route(
            make_message(gateway_path=("gw-a",)),
            gateway_id="gw-a", policy=make_policy(), now=NOW,
        )
        self.assertFalse(result.allowed)
        self.assertIn("already appears", result.reason)

    def test_denies_expired_message(self):
        result = evaluate_route(
            make_message(), gateway_id="gw-a", policy=make_policy(),
            now=NOW + timedelta(minutes=6),
        )
        self.assertFalse(result.allowed)
        self.assertEqual(result.reason, "message has expired")

    def test_denies_payload_over_destination_limit(self):
        result = evaluate_route(
            make_message(payload=b"x" * 101),
            gateway_id="gw-a", policy=make_policy(), now=NOW,
        )
        self.assertFalse(result.allowed)
        self.assertIn("payload exceeds", result.reason)

    def test_denies_unknown_encryption_visibility(self):
        result = evaluate_route(
            make_message(security=EncryptionContext()),
            gateway_id="gw-a", policy=make_policy(), now=NOW,
        )
        self.assertFalse(result.allowed)
        self.assertIn("cannot verify", result.reason)

    def test_denies_unapproved_content_type(self):
        result = evaluate_route(
            make_message(content_type="application/octet-stream"),
            gateway_id="gw-a", policy=make_policy(), now=NOW,
        )
        self.assertFalse(result.allowed)


class DeduplicationTests(unittest.TestCase):
    def test_accepts_first_occurrence_and_rejects_duplicate(self):
        deduplicator = MessageDeduplicator(retention_seconds=60)
        self.assertTrue(deduplicator.accept("id-1", now=NOW))
        self.assertFalse(deduplicator.accept("id-1", now=NOW + timedelta(seconds=1)))

    def test_accepts_id_after_retention_window(self):
        deduplicator = MessageDeduplicator(retention_seconds=60)
        self.assertTrue(deduplicator.accept("id-1", now=NOW))
        self.assertTrue(
            deduplicator.accept("id-1", now=NOW + timedelta(seconds=61))
        )

    def test_rejects_naive_time(self):
        deduplicator = MessageDeduplicator()
        with self.assertRaises(ValueError):
            deduplicator.accept("id-1", now=datetime(2026, 12, 5, 12, 0))


if __name__ == "__main__":
    unittest.main()
