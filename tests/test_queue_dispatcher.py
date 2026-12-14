import asyncio
import tempfile
import unittest
from pathlib import Path
from datetime import datetime, timezone

from notoryx_link.core.models import DeliveryReport, DeliveryState
from notoryx_link.core.outbound_queue import SQLiteOutboundQueue
from notoryx_link.core.queue_dispatcher import OutboundQueueDispatcher


def report(state):
    return DeliveryReport(
        state=state,
        observed_at=datetime.now(timezone.utc),
        transport_accepted=state in (
            DeliveryState.TRANSPORT_ACCEPTED, DeliveryState.PROTOCOL_CONFIRMED
        ),
        protocol_acknowledged=state is DeliveryState.PROTOCOL_CONFIRMED,
    )


class OutboundQueueDispatcherTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.queue = SQLiteOutboundQueue(Path(self.temp.name) / "queue.db")
        self.queue.enqueue("m-1", b"opaque", created_at=1.0)

    async def asyncTearDown(self):
        self.temp.cleanup()

    async def test_terminal_transport_acceptance_consumes_queue_item(self):
        async def dispatch(message):
            self.assertEqual(message, "decoded")
            return report(DeliveryState.TRANSPORT_ACCEPTED)

        worker = OutboundQueueDispatcher(
            self.queue, decode=lambda payload: "decoded", dispatch=dispatch
        )
        outcome = await worker.dispatch_next(now=2.0)
        self.assertTrue(outcome.completed)
        self.assertEqual(outcome.attempts, 1)
        self.assertEqual(self.queue.count(), 0)

    async def test_transient_failure_releases_for_later_attempt(self):
        async def dispatch(message):
            return report(DeliveryState.FAILED)

        worker = OutboundQueueDispatcher(
            self.queue, decode=lambda payload: payload, dispatch=dispatch
        )
        outcome = await worker.dispatch_next(now=2.0)
        self.assertFalse(outcome.completed)
        self.assertEqual(outcome.retry_at, 4.0)
        self.assertEqual(self.queue.count(), 1)
        retry = self.queue.claim_next(now=4.0)
        self.assertIsNotNone(retry)
        self.assertEqual(retry.attempts, 2)

    async def test_decode_exception_releases_item(self):
        async def dispatch(message):
            raise AssertionError("dispatch must not run")

        def decode(payload):
            raise ValueError("invalid stored envelope")

        worker = OutboundQueueDispatcher(self.queue, decode=decode, dispatch=dispatch)
        outcome = await worker.dispatch_next(now=2.0)
        self.assertFalse(outcome.completed)
        self.assertIn("invalid stored envelope", outcome.error)
        self.assertEqual(self.queue.count(), 1)

    async def test_empty_queue_returns_none(self):
        self.queue.claim_next(now=2.0)
        self.queue.ack("m-1")
        worker = OutboundQueueDispatcher(
            self.queue, decode=lambda payload: payload,
            dispatch=lambda message: asyncio.sleep(0, result=report(DeliveryState.FAILED))
        )
        self.assertIsNone(await worker.dispatch_next(now=3.0))


if __name__ == "__main__":
    unittest.main()
