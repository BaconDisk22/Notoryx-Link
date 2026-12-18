"""Tests for reconnecting a protocol adapter after transport drops."""
import asyncio
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from notoryx_link.adapters.recovery import ReconnectingAdapter
from notoryx_link.core.dispatch_service import DispatchService
from notoryx_link.core.models import (
    AdapterCapabilities,
    DeliveryReport,
    DeliveryState,
    InboundMessage,
    MessageEnvelope,
    ProtocolName,
)
from notoryx_link.core.outbound_queue import SQLiteOutboundQueue
from notoryx_link.core.queue_dispatcher import OutboundQueueDispatcher
from notoryx_link.core.retry_policy import RetryPolicy

NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


def envelope(message_id="m1", text=b"hello"):
    return MessageEnvelope(
        message_id=message_id,
        source_network=ProtocolName.MESHTASTIC,
        destination_network=ProtocolName.MESHCORE,
        payload=text,
        content_type="text/plain",
        created_at=NOW,
        expires_at=NOW + timedelta(days=3650),
        destination_address="channel:0",
    )


class Link:
    """Shared state standing in for a radio that can be unplugged."""

    def __init__(self):
        self.up = True
        self.connect_attempts = 0
        self.sent = []
        self.inbox = asyncio.Queue()
        self.adapters = []


class FakeAdapter:
    def __init__(self, link):
        self.link = link
        self.closed = False
        link.adapters.append(self)

    @property
    def protocol(self):
        return ProtocolName.MESHCORE

    @property
    def capabilities(self):
        return AdapterCapabilities(can_receive=True, can_send_channel=True)

    async def connect(self):
        self.link.connect_attempts += 1
        if not self.link.up:
            raise OSError("device not found")

    async def send(self, message):
        if not self.link.up:
            raise ConnectionError("serial port closed")
        self.link.sent.append(message.message_id)
        return DeliveryReport(
            state=DeliveryState.TRANSPORT_ACCEPTED,
            observed_at=datetime.now(timezone.utc),
            transport_accepted=True,
        )

    async def receive(self):
        item = await self.link.inbox.get()
        if isinstance(item, BaseException):
            raise item
        return item

    async def close(self):
        self.closed = True


class Clock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


class ReconnectingAdapterTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.link = Link()
        self.clock = Clock()
        self.sleeps = []

    async def fake_sleep(self, delay):
        self.sleeps.append(delay)
        self.clock.now += delay
        await asyncio.sleep(0)

    def wrapper(self, **kwargs):
        return ReconnectingAdapter(
            lambda: FakeAdapter(self.link), clock=self.clock,
            sleep=self.fake_sleep, base_delay=1, max_delay=8, **kwargs,
        )

    async def test_passes_through_protocol_and_capabilities(self):
        adapter = self.wrapper()
        self.assertIs(adapter.protocol, ProtocolName.MESHCORE)
        self.assertTrue(adapter.capabilities.can_send_channel)
        self.assertFalse(adapter.connected)

    async def test_drop_during_send_reports_failed_then_recovers(self):
        adapter = self.wrapper()
        await adapter.connect()
        self.assertEqual((await adapter.send(envelope("a"))).state, DeliveryState.TRANSPORT_ACCEPTED)
        self.link.up = False
        report = await adapter.send(envelope("b"))
        self.assertEqual(report.state, DeliveryState.FAILED)
        self.assertIn("dropped", report.detail)
        self.assertFalse(adapter.connected)
        self.assertTrue(self.link.adapters[1].closed)
        self.link.up = True
        report = await adapter.send(envelope("c"))
        self.assertEqual(report.state, DeliveryState.TRANSPORT_ACCEPTED)
        self.assertEqual(self.link.sent, ["a", "c"])
        self.assertEqual(adapter.health.drops, 1)
        self.assertEqual(adapter.health.connects, 2)
        self.assertEqual(len(self.link.adapters), 3)  # probe + 2 connections

    async def test_failed_reconnects_back_off_exponentially(self):
        adapter = self.wrapper()
        self.link.up = False
        with self.assertRaises(OSError):
            await adapter.connect()
        self.assertEqual(adapter.health.next_attempt_at, 1)
        report = await adapter.send(envelope())
        self.assertEqual(report.state, DeliveryState.FAILED)
        self.assertIn("reconnect pending", report.detail)
        self.assertEqual(self.link.connect_attempts, 1)  # not due yet
        delays = []
        for _ in range(5):
            self.clock.now = adapter.health.next_attempt_at
            await adapter.send(envelope())
            delays.append(adapter.health.next_attempt_at - self.clock.now)
        self.assertEqual(delays, [2, 4, 8, 8, 8])
        self.assertEqual(adapter.health.failed_connects, 6)
        self.link.up = True
        self.clock.now = adapter.health.next_attempt_at
        self.assertEqual((await adapter.send(envelope())).state, DeliveryState.TRANSPORT_ACCEPTED)
        self.assertEqual(adapter.health.consecutive_failures, 0)

    async def test_receive_reconnects_and_keeps_waiting(self):
        adapter = self.wrapper()
        await adapter.connect()
        inbound = InboundMessage(
            source_protocol=ProtocolName.MESHCORE, payload=b"hi",
            content_type="text/plain", received_at=NOW,
        )
        self.link.up = False
        self.link.inbox.put_nowait(EOFError())

        async def replug():
            while len(self.sleeps) < 2:
                await asyncio.sleep(0)
            self.link.up = True
            self.link.inbox.put_nowait(inbound)

        plug = asyncio.create_task(replug())
        got = await asyncio.wait_for(adapter.receive(), 2)
        await plug
        self.assertEqual(got, inbound)
        self.assertEqual(adapter.health.drops, 1)
        self.assertGreaterEqual(adapter.health.failed_connects, 1)

    async def test_non_transport_errors_are_raised(self):
        class Buggy(FakeAdapter):
            async def send(self, message):
                raise KeyError("bug")

        adapter = ReconnectingAdapter(lambda: Buggy(self.link))
        await adapter.connect()
        with self.assertRaises(KeyError):
            await adapter.send(envelope())
        self.assertTrue(adapter.connected)

    async def test_close_stops_receive_and_reconnects(self):
        adapter = self.wrapper()
        self.link.up = False
        receiving = asyncio.create_task(adapter.receive())
        while not self.sleeps:
            await asyncio.sleep(0)
        await adapter.close()
        self.assertIsNone(await asyncio.wait_for(receiving, 1))
        self.assertFalse(await adapter.ensure_connected())

    async def test_invalid_delays(self):
        with self.assertRaises(ValueError):
            ReconnectingAdapter(lambda: FakeAdapter(self.link), base_delay=0)
        with self.assertRaises(ValueError):
            ReconnectingAdapter(lambda: FakeAdapter(self.link), base_delay=5, max_delay=1)


class EndToEndRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def test_queued_message_survives_unplugged_radio(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        link, clock = Link(), Clock()
        clock.now = 10.0
        messages = {"m1": envelope("m1"), "m2": envelope("m2")}
        queue = SQLiteOutboundQueue(Path(temp.name) / "queue.db")
        for mid in messages:
            queue.enqueue(mid, mid.encode(), created_at=1)

        async def no_sleep(delay):
            clock.now += delay

        adapter = ReconnectingAdapter(
            lambda: FakeAdapter(link), clock=clock, sleep=no_sleep, base_delay=1,
        )
        service = DispatchService(
            OutboundQueueDispatcher(
                queue, decode=lambda raw: messages[raw.decode()],
                dispatch=adapter.send,
                retry_policy=RetryPolicy(base_delay=2, max_attempts=5),
            ),
            clock=clock,
        )
        link.up = False
        await service.run_once()
        self.assertEqual(service.health.retried, 2)
        self.assertEqual(link.sent, [])
        link.up = True
        clock.now += 2
        await service.run_once()
        self.assertEqual(sorted(link.sent), ["m1", "m2"])
        self.assertEqual(queue.count(), 0)
        self.assertEqual(queue.dead_letter_count(), 0)
        self.assertEqual(service.health.completed, 2)


if __name__ == "__main__":
    unittest.main()
