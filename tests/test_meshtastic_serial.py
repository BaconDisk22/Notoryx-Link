import unittest
from notoryx_link.adapters.meshtastic_serial import MeshtasticSerial

class SerialTests(unittest.IsolatedAsyncioTestCase):
    async def test_lifecycle(self):
        calls = []
        class Interface:
            def close(self):
                calls.append("close")
        def factory(**kwargs):
            calls.append(kwargs)
            return Interface()
        transport = MeshtasticSerial("/dev/test", factory=factory)
        await transport.connect()
        await transport.connect()
        await transport.close()
        await transport.close()
        self.assertEqual(calls,[{"devPath":"/dev/test"},"close"])
        self.assertIsNone(transport.interface)
