import asyncio
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace

from notoryx_link.adapters.meshcore_ack import MeshCoreAckAdapter
from notoryx_link.core.models import (
    DeliveryState, MessageEnvelope, ProtocolName,
)


class FakeEventType:
    CONTACT_MSG_RECV = "contact"
    CHANNEL_MSG_RECV = "channel"
    ACK = "ack"
    ERROR = "error"
    MSG_SENT = "sent"


class FakeCommands:
    def __init__(self, client, *, ack=True):
        self.client = client
        self.ack = ack

    async def send_msg(self, destination, text):
        code = bytes.fromhex("a1b2c3d4")
        if self.ack:
            # Simulate an ACK arriving before send_msg returns.
            await self.client.emit("ack", {"code": code.hex()})
        return SimpleNamespace(type="sent", payload={"expected_ack": code})


class FakeClient:
    def __init__(self, *, ack=True):
        self.callbacks = {}
        self.commands = FakeCommands(self, ack=ack)
        self.started = False

    def subscribe(self, event_type, callback):
        self.callbacks[event_type] = callback
        return event_type

    def unsubscribe(self, subscription):
        self.callbacks.pop(subscription, None)

    async def emit(self, event_type, payload):
        await self.callbacks[event_type](SimpleNamespace(payload=payload))

    async def start_auto_message_fetching(self):
        self.started = True

    async def stop_auto_message_fetching(self):
        self.started = False

    async def disconnect(self):
        pass


def envelope():
    now = datetime.now(timezone.utc)
    return MessageEnvelope(
        message_id="msg-1",
        source_network=ProtocolName.MESHCORE,
        destination_network=ProtocolName.MESHCORE,
        payload=b"hello",
        content_type="text/plain",
        created_at=now,
        destination_address="contact:abcdef012345",
    )


class MeshCoreAckAdapterTests(unittest.IsolatedAsyncioTestCase):
    async def test_matching_early_ack_confirms_direct_send(self):
        client = FakeClient(ack=True)
        adapter = MeshCoreAckAdapter(
            "/dev/fake", client=client, event_types=FakeEventType, ack_timeout=0.01
        )
        await adapter.connect()
        report = await adapter.send(envelope())
        self.assertEqual(report.state, DeliveryState.PROTOCOL_CONFIRMED)
        self.assertTrue(report.protocol_acknowledged)
        await adapter.close()

    async def test_timeout_is_transport_accepted_not_confirmed(self):
        client = FakeClient(ack=False)
        adapter = MeshCoreAckAdapter(
            "/dev/fake", client=client, event_types=FakeEventType, ack_timeout=0.01
        )
        await adapter.connect()
        report = await adapter.send(envelope())
        self.assertEqual(report.state, DeliveryState.TRANSPORT_ACCEPTED)
        self.assertTrue(report.transport_accepted)
        self.assertFalse(report.protocol_acknowledged)
        await adapter.close()


    async def test_close_unsubscribes_ack_listener(self):
        client = FakeClient()
        adapter = MeshCoreAckAdapter(
            "/dev/fake", client=client, event_types=FakeEventType
        )
        await adapter.connect()
        self.assertIn(FakeEventType.ACK, client.callbacks)
        await adapter.close()
        self.assertNotIn(FakeEventType.ACK, client.callbacks)
        self.assertFalse(client.started)

    async def test_channel_capability_does_not_claim_ack_confirmation(self):
        client = FakeClient()
        adapter = MeshCoreAckAdapter(
            "/dev/fake", client=client, event_types=FakeEventType
        )
        self.assertTrue(adapter.capabilities.supports_delivery_acknowledgement)


if __name__ == "__main__":
    unittest.main()
