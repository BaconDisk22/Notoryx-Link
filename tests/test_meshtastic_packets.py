import unittest
from notoryx_link.adapters.meshtastic_packets import decode_text_packet

class PacketTests(unittest.TestCase):
    def test_text(self):
        result = decode_text_packet({"fromId":"!12345678","id":12,"channel":0,"decoded":{"portnum":"TEXT_MESSAGE_APP","text":"hello"}})
        self.assertEqual(result.payload,b"hello")
        self.assertEqual(result.source_sender,"!12345678")
        self.assertEqual(result.source_channel,"0")
        self.assertEqual(result.source_message_id,"12")
        self.assertTrue(result.security.gateway_can_read_payload)
        self.assertIsNone(result.security.payload_encrypted)

    def test_unknown(self):
        self.assertIsNone(decode_text_packet({}))
        self.assertIsNone(decode_text_packet({"decoded":{"portnum":"POSITION_APP"}}))
