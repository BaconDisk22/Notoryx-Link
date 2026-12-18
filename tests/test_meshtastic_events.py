import asyncio
import unittest
from notoryx_link.adapters.meshtastic_events import ReceiveBridge

class ReceiveTests(unittest.IsolatedAsyncioTestCase):
    async def test_filter_and_capacity(self):
        interface = object()
        bridge = ReceiveBridge(interface, capacity=1)
        packet = {"decoded":{"portnum":"TEXT_MESSAGE_APP","text":"hello"}}
        bridge.on_receive(packet, object())
        await asyncio.sleep(0)
        self.assertTrue(bridge.queue.empty())
        bridge.on_receive(packet, interface)
        bridge.on_receive(packet, interface)
        await asyncio.sleep(0)
        self.assertEqual((await bridge.receive()).payload,b"hello")
        self.assertEqual(bridge.dropped,1)
