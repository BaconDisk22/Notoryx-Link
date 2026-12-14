"""Tests for asynchronous ACK correlation."""
import asyncio
import unittest

from notoryx_link.core.ack import AckRegistry, DuplicateAckCodeError


class AckRegistryTests(unittest.IsolatedAsyncioTestCase):
    async def test_ack_registered_before_dispatch_is_resolved(self):
        registry = AckRegistry()
        registration = registry.register(b"ack-1")
        self.assertTrue(registry.resolve(b"ack-1"))
        self.assertTrue(await registry.wait(registration, timeout=0.1))
        self.assertEqual(registry.pending_count, 0)

    async def test_concurrent_distinct_codes_resolve_independently(self):
        registry = AckRegistry()
        first = registry.register(b"first")
        second = registry.register(b"second")
        self.assertTrue(registry.resolve(b"second"))
        self.assertFalse(first.future.done())
        self.assertTrue(registry.resolve(b"first"))
        self.assertTrue(await registry.wait(first, timeout=0.1))
        self.assertTrue(await registry.wait(second, timeout=0.1))
        self.assertEqual(registry.pending_count, 0)

    async def test_duplicate_pending_code_is_rejected(self):
        registry = AckRegistry()
        first = registry.register(b"same")
        with self.assertRaises(DuplicateAckCodeError):
            registry.register(b"same")
        registry.cancel(first)

    async def test_unknown_and_late_ack_are_ignored(self):
        registry = AckRegistry()
        self.assertFalse(registry.resolve(b"unknown"))
        registration = registry.register(b"late")
        self.assertFalse(await registry.wait(registration, timeout=0.001))
        self.assertFalse(registry.resolve(b"late"))
        self.assertEqual(registry.pending_count, 0)

    async def test_cancelled_waiter_is_removed(self):
        registry = AckRegistry()
        registration = registry.register(b"cancel")
        task = asyncio.create_task(registry.wait(registration, timeout=10))
        await asyncio.sleep(0)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(registry.pending_count, 0)

    async def test_invalid_ack_codes_are_rejected(self):
        registry = AckRegistry()
        for value in (b"", None, "text"):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    registry.register(value)
                with self.assertRaises(ValueError):
                    registry.resolve(value)


if __name__ == "__main__":
    unittest.main()
