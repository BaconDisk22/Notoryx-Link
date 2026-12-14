import unittest

from notoryx_link.core.models import AdapterCapabilities


class AdapterCapabilitiesTests(unittest.TestCase):
    def test_defaults_to_no_claimed_capabilities(self):
        capabilities = AdapterCapabilities()
        self.assertFalse(capabilities.can_receive)
        self.assertFalse(capabilities.can_send_direct)
        self.assertFalse(capabilities.can_send_channel)
        self.assertFalse(capabilities.supports_delivery_acknowledgement)
        self.assertIsNone(capabilities.max_payload_bytes)

    def test_preserves_explicit_capabilities(self):
        capabilities = AdapterCapabilities(
            can_receive=True,
            can_send_direct=True,
            can_send_channel=False,
            supports_delivery_acknowledgement=True,
            max_payload_bytes=220,
        )
        self.assertTrue(capabilities.can_receive)
        self.assertTrue(capabilities.can_send_direct)
        self.assertFalse(capabilities.can_send_channel)
        self.assertEqual(capabilities.max_payload_bytes, 220)

    def test_rejects_non_positive_payload_limit(self):
        for value in (0, -1):
            with self.subTest(value=value), self.assertRaises(ValueError):
                AdapterCapabilities(max_payload_bytes=value)


if __name__ == "__main__":
    unittest.main()
