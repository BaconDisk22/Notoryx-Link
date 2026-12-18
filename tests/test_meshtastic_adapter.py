"""Tests for the composed Meshtastic adapter, using fake native parts."""
import asyncio
import threading
import unittest
from datetime import datetime, timezone

from notoryx_link.adapters.meshtastic import LOST_TOPIC, RECEIVE_TOPIC, MeshtasticAdapter
from notoryx_link.adapters.meshtastic_packets import decode_text_packet
from notoryx_link.adapters.recovery import ReconnectingAdapter
from notoryx_link.core.models import DeliveryState, MessageEnvelope, ProtocolName


class FakePub:
    def __init__(self):
        self.listeners = {}

    def subscribe(self, listener, topic):
        self.listeners.setdefault(topic, []).append(listener)

    def unsubscribe(self, listener, topic):
        self.listeners[topic].remove(listener)

    def send(self, topic, **kwargs):
        for listener in list(self.listeners.get(topic, [])):
            listener(**kwargs)


class FakeInterface:
    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.sent = []
        self.closed = False

    def sendText(self, text, **kwargs):
        self.sent.append((text, kwargs))
        return {"id": 1}

    def close(self):
        self.closed = True


def text_packet(text="hi", **extra):
    packet = {"decoded": {"portnum": "TEXT_MESSAGE_APP", "text": text}}
    packet.update(extra)
    return packet


def envelope(address="channel:1", payload=b"hello"):
    return MessageEnvelope(
        "m1", ProtocolName.MESHCORE, ProtocolName.MESHTASTIC, payload,
        "text/plain", datetime.now(timezone.utc), destination_address=address,
    )


class MeshtasticAdapterTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.pub = FakePub()
        self.interfaces = []

    def factory(self, **kwargs):
        interface = FakeInterface(**kwargs)
        self.interfaces.append(interface)
        return interface

    def adapter(self, **kwargs):
        return MeshtasticAdapter(
            "/dev/test", interface_factory=self.factory, pubsub=self.pub, **kwargs
        )

    async def test_contract_properties(self):
        adapter = self.adapter()
        self.assertIs(adapter.protocol, ProtocolName.MESHTASTIC)
        caps = adapter.capabilities
        self.assertTrue(caps.can_receive and caps.can_send_direct and caps.can_send_channel)
        self.assertFalse(caps.supports_delivery_acknowledgement)
        self.assertEqual(caps.max_payload_bytes, 233)

    async def test_connect_receive_send_close(self):
        adapter = self.adapter()
        await adapter.connect()
        await adapter.connect()  # idempotent
        self.assertEqual(len(self.interfaces), 1)
        interface = self.interfaces[0]
        self.assertEqual(interface.kwargs, {"devPath": "/dev/test"})

        self.pub.send(RECEIVE_TOPIC, packet=text_packet("hello"), interface=interface)
        message = await asyncio.wait_for(adapter.receive(), 1)
        self.assertEqual(message.payload, b"hello")

        report = await adapter.send(envelope("node:!0000abcd"))
        self.assertEqual(report.state, DeliveryState.TRANSPORT_ACCEPTED)
        self.assertEqual(interface.sent[0][1]["destinationId"], "!0000abcd")

        await adapter.close()
        self.assertTrue(interface.closed)
        self.assertEqual(self.pub.listeners[RECEIVE_TOPIC], [])
        self.assertEqual(self.pub.listeners[LOST_TOPIC], [])
        with self.assertRaises(RuntimeError):
            await adapter.receive()

    async def test_packets_from_other_interfaces_are_ignored(self):
        adapter = self.adapter()
        await adapter.connect()
        self.pub.send(RECEIVE_TOPIC, packet=text_packet("stray"), interface=FakeInterface())
        await asyncio.sleep(0)
        self.assertTrue(adapter._bridge.queue.empty())
        await adapter.close()

    async def test_callbacks_from_reader_thread(self):
        adapter = self.adapter()
        await adapter.connect()
        interface = self.interfaces[0]
        thread = threading.Thread(
            target=self.pub.send, args=(RECEIVE_TOPIC,),
            kwargs={"packet": text_packet("threaded"), "interface": interface},
        )
        thread.start()
        thread.join()
        message = await asyncio.wait_for(adapter.receive(), 1)
        self.assertEqual(message.payload, b"threaded")
        await adapter.close()

    async def test_lost_connection_drains_then_raises(self):
        adapter = self.adapter()
        await adapter.connect()
        interface = self.interfaces[0]
        self.pub.send(RECEIVE_TOPIC, packet=text_packet("last"), interface=interface)
        self.pub.send(LOST_TOPIC, interface=interface)
        await asyncio.sleep(0)
        self.assertEqual((await adapter.receive()).payload, b"last")
        with self.assertRaises(ConnectionError):
            await adapter.receive()
        with self.assertRaises(ConnectionError):
            await adapter.send(envelope())
        await adapter.close()

    async def test_lost_while_waiting_wakes_receive(self):
        adapter = self.adapter()
        await adapter.connect()
        waiting = asyncio.create_task(adapter.receive())
        await asyncio.sleep(0)
        self.pub.send(LOST_TOPIC, interface=self.interfaces[0])
        with self.assertRaises(ConnectionError):
            await asyncio.wait_for(waiting, 1)
        await adapter.close()

    async def test_reconnecting_wrapper_rebuilds_after_loss(self):
        wrapper = ReconnectingAdapter(
            lambda: MeshtasticAdapter("/dev/test", interface_factory=self.factory, pubsub=self.pub),
            base_delay=0.01,
        )
        await wrapper.connect()
        first = self.interfaces[0]
        self.pub.send(LOST_TOPIC, interface=first)
        await asyncio.sleep(0)
        report = await wrapper.send(envelope())
        self.assertEqual(report.state, DeliveryState.FAILED)
        self.assertTrue(first.closed)
        report = await wrapper.send(envelope())
        self.assertEqual(report.state, DeliveryState.TRANSPORT_ACCEPTED)
        self.assertEqual(len(self.interfaces), 2)
        self.assertEqual(wrapper.health.drops, 1)
        await wrapper.close()

    async def test_missing_extra_gives_clear_error(self):
        adapter = MeshtasticAdapter("/dev/test", interface_factory=self.factory)
        import sys
        saved = sys.modules.get("pubsub.pub"), sys.modules.get("pubsub")
        sys.modules["pubsub"] = None
        sys.modules["pubsub.pub"] = None
        try:
            with self.assertRaisesRegex(RuntimeError, "meshtastic extra"):
                await adapter.connect()
        finally:
            for name, mod in zip(("pubsub.pub", "pubsub"), saved):
                if mod is None:
                    sys.modules.pop(name, None)
                else:
                    sys.modules[name] = mod
        self.assertEqual(self.interfaces, [])

    async def test_invalid_capacity(self):
        with self.assertRaises(ValueError):
            self.adapter(capacity=0)


class PacketAndSendDetailTests(unittest.IsolatedAsyncioTestCase):
    def test_numeric_sender_when_id_is_unknown(self):
        message = decode_text_packet(text_packet(fromId=None, **{"from": 0x1234ABCD}))
        self.assertEqual(message.source_sender, "!1234abcd")

    def test_broadcast_without_channel_key_is_channel_zero(self):
        message = decode_text_packet(text_packet(toId="^all", to=0xFFFFFFFF))
        self.assertEqual(message.source_channel, "0")

    def test_direct_message_has_no_channel(self):
        message = decode_text_packet(text_packet(toId="!0000abcd", to=0xABCD))
        self.assertIsNone(message.source_channel)

    def test_rx_time_becomes_source_timestamp(self):
        message = decode_text_packet(text_packet(rxTime=1700000000))
        self.assertEqual(message.source_timestamp.year, 2023)
        self.assertIsNone(decode_text_packet(text_packet()).source_timestamp)

    async def test_oversize_payload_is_rejected_without_sending(self):
        interface = FakeInterface()
        adapter_send = __import__(
            "notoryx_link.adapters.meshtastic_send", fromlist=["send_text"]
        ).send_text
        report = await adapter_send(interface, envelope(payload=b"x" * 234))
        self.assertEqual(report.state, DeliveryState.REJECTED)
        self.assertIn("233", report.detail)
        self.assertEqual(interface.sent, [])
        report = await adapter_send(interface, envelope(payload=b"x" * 233))
        self.assertEqual(report.state, DeliveryState.TRANSPORT_ACCEPTED)

    async def test_rejections_explain_why(self):
        send = __import__(
            "notoryx_link.adapters.meshtastic_send", fromlist=["send_text"]
        ).send_text
        report = await send(FakeInterface(), envelope("broadcast"))
        self.assertIn("node:", report.detail)
        report = await send(FakeInterface(), envelope(payload=b"\xff"))
        self.assertIn("UTF-8", report.detail)


if __name__ == "__main__":
    unittest.main()
