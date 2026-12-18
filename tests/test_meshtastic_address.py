import unittest
from notoryx_link.adapters.meshtastic_address import parse_destination

class AddressTests(unittest.TestCase):
    def test_valid(self):
        self.assertEqual(parse_destination("node:!1234abcd"),("!1234abcd",0))
        self.assertEqual(parse_destination("channel:7"),("^all",7))

    def test_invalid(self):
        for value in ("", "^all", "channel:-1", "channel:8", "node:!fffffffff"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                parse_destination(value)
