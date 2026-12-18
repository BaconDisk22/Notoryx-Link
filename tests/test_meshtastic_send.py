import unittest
from datetime import datetime, timezone
from unittest.mock import Mock
from notoryx_link.adapters.meshtastic_send import send_text
from notoryx_link.core.models import MessageEnvelope, ProtocolName, DeliveryState

class SendTests(unittest.IsolatedAsyncioTestCase):
    async def test_send(self):
        interface = Mock()
        message = MessageEnvelope("id", ProtocolName.MESHCORE, ProtocolName.MESHTASTIC, b"hello", "text/plain", datetime.now(timezone.utc), destination_address="channel:2")
        result = await send_text(interface, message)
        interface.sendText.assert_called_once_with("hello", destinationId="^all", channelIndex=2, wantAck=False)
        self.assertEqual(result.state, DeliveryState.TRANSPORT_ACCEPTED)
        self.assertFalse(result.protocol_acknowledged)
        interface.sendText.side_effect = OSError()
        self.assertEqual((await send_text(interface,message)).state, DeliveryState.FAILED)
