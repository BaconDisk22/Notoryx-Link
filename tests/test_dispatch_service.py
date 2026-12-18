"""Tests for the background dispatch service."""
import asyncio
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from notoryx_link.core.dispatch_service import DispatchService
from notoryx_link.core.models import DeliveryReport, DeliveryState
from notoryx_link.core.outbound_queue import SQLiteOutboundQueue
from notoryx_link.core.queue_dispatcher import OutboundQueueDispatcher
from notoryx_link.core.queue_maintenance import QueueMaintenance
from notoryx_link.core.retry_policy import RetryPolicy


def report(state):
    return DeliveryReport(
        state=state, observed_at=datetime.now(timezone.utc),
        transport_accepted=state is DeliveryState.TRANSPORT_ACCEPTED,
    )


class Clock:
    def __init__(self, now=100.0):
        self.now = now

    def __call__(self):
        return self.now


class DispatchServiceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.queue = SQLiteOutboundQueue(Path(self.temp.name) / "queue.db")
        self.clock = Clock()
        self.sent = []

    async def asyncTearDown(self):
        self.temp.cleanup()

    def service(self, dispatch=None, **kwargs):
        async def ok(message):
            self.sent.append(message)
            return report(DeliveryState.TRANSPORT_ACCEPTED)

        dispatcher = OutboundQueueDispatcher(
            self.queue, decode=lambda p: p, dispatch=dispatch or ok,
            retry_policy=kwargs.pop("retry_policy", RetryPolicy()),
        )
        return DispatchService(dispatcher, clock=self.clock, **kwargs)

    async def test_tick_sends_up_to_batch_size(self):
        for i in range(5):
            self.queue.enqueue(f"m{i}", f"{i}".encode(), created_at=i)
        service = self.service(batch_size=3)
        tick = await service.run_once()
        self.assertEqual(len(tick.outcomes), 3)
        self.assertEqual(self.sent, [b"0", b"1", b"2"])
        await service.run_once()
        self.assertEqual(len(self.sent), 5)
        self.assertEqual(service.health.completed, 5)
        self.assertEqual(self.queue.count(), 0)

    async def test_maintenance_runs_on_its_interval(self):
        self.queue.enqueue("old", b"x", created_at=1, expires_at=50)
        service = self.service(
            maintenance=QueueMaintenance(self.queue), maintenance_interval=60
        )
        first = await service.run_once()
        self.assertEqual(first.maintenance.expired, 1)
        self.clock.now += 30
        self.assertIsNone((await service.run_once()).maintenance)
        self.clock.now += 30
        self.assertIsNotNone((await service.run_once()).maintenance)
        self.assertEqual(self.queue.dead_letter_count(), 1)

    async def test_retries_and_dead_letters_are_counted(self):
        self.queue.enqueue("m", b"x", created_at=1)

        async def failing(message):
            return report(DeliveryState.FAILED)

        service = self.service(failing, retry_policy=RetryPolicy(max_attempts=2, base_delay=5))
        await service.run_once()
        self.assertEqual(service.health.retried, 1)
        self.clock.now += 5
        await service.run_once()
        self.assertEqual(service.health.dead_lettered, 1)
        self.assertEqual(self.queue.dead_letter_count(), 1)

    async def test_loop_survives_errors_and_backs_off(self):
        sleeps = []
        calls = {"n": 0}

        class Broken(OutboundQueueDispatcher):
            async def dispatch_next(inner, *, now):
                calls["n"] += 1
                if calls["n"] <= 3:
                    raise OSError("database is locked")
                service._stop.set()
                return None

        dispatcher = Broken(self.queue, decode=lambda p: p, dispatch=None)

        async def fake_sleep(delay):
            sleeps.append(delay)

        service = DispatchService(
            dispatcher, clock=self.clock, sleep=fake_sleep,
            idle_interval=1, error_backoff_max=3,
        )
        await asyncio.wait_for(service.run(), 2)
        self.assertEqual(sleeps[:3], [1, 2, 3])
        self.assertEqual(service.health.tick_errors, 3)
        self.assertEqual(service.health.consecutive_tick_errors, 0)
        self.assertIn("database is locked", service.health.last_error)
        self.assertFalse(service.health.running)

    async def test_start_stop_drains_in_real_time(self):
        self.queue.enqueue("a", b"a", created_at=1)
        service = self.service(idle_interval=0.01)
        service.clock = lambda: 1000.0
        task = service.start()
        for _ in range(100):
            if self.sent:
                break
            await asyncio.sleep(0.01)
        self.assertTrue(service.health.running)
        with self.assertRaises(RuntimeError):
            service.start()
        await service.stop(timeout=1)
        self.assertTrue(task.done())
        self.assertFalse(service.health.running)
        self.assertEqual(self.sent, [b"a"])

    async def test_stop_waits_for_inflight_send(self):
        self.queue.enqueue("slow", b"s", created_at=1)
        started, release = asyncio.Event(), asyncio.Event()

        async def slow(message):
            started.set()
            await release.wait()
            return report(DeliveryState.TRANSPORT_ACCEPTED)

        service = self.service(slow, idle_interval=0.01)
        service.start()
        await asyncio.wait_for(started.wait(), 1)
        stopper = asyncio.create_task(service.stop(timeout=1))
        await asyncio.sleep(0.02)
        self.assertFalse(stopper.done())
        release.set()
        await stopper
        self.assertEqual(self.queue.count(), 0)

    async def test_invalid_settings(self):
        with self.assertRaises(ValueError):
            self.service(batch_size=0)
        with self.assertRaises(ValueError):
            self.service(idle_interval=0)


if __name__ == "__main__":
    unittest.main()
