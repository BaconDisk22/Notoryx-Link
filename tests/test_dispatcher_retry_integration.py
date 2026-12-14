import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from notoryx_link.core.models import DeliveryReport, DeliveryState
from notoryx_link.core.outbound_queue import SQLiteOutboundQueue
from notoryx_link.core.queue_dispatcher import OutboundQueueDispatcher
from notoryx_link.core.retry_policy import RetryPolicy


def failed_report():
    return DeliveryReport(
        state=DeliveryState.FAILED,
        observed_at=datetime.now(timezone.utc),
        detail="temporary transport failure",
    )


class DispatcherRetryIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.queue = SQLiteOutboundQueue(Path(self.temp.name) / "queue.db")
        self.queue.enqueue("retry-me", b"payload", created_at=1.0)

    async def asyncTearDown(self):
        self.temp.cleanup()

    async def test_transient_report_is_scheduled_using_retry_policy(self):
        async def dispatch(message):
            return failed_report()

        worker = OutboundQueueDispatcher(
            self.queue, decode=lambda payload: payload, dispatch=dispatch,
            retry_policy=RetryPolicy(base_delay=4, max_delay=10),
        )
        first = await worker.dispatch_next(now=2.0)
        self.assertEqual(first.retry_at, 6.0)
        self.assertFalse(first.completed)
        self.assertIsNone(await worker.dispatch_next(now=5.99))
        second = await worker.dispatch_next(now=6.0)
        self.assertEqual(second.attempts, 2)

    async def test_exhausted_message_is_moved_to_dead_letters(self):
        async def dispatch(message):
            return failed_report()

        worker = OutboundQueueDispatcher(
            self.queue, decode=lambda payload: payload, dispatch=dispatch,
            retry_policy=RetryPolicy(max_attempts=1),
        )
        outcome = await worker.dispatch_next(now=2.0)
        self.assertTrue(outcome.completed)
        self.assertTrue(outcome.dead_lettered)
        self.assertEqual(self.queue.count(), 0)
        self.assertEqual(self.queue.dead_letter_count(), 1)

    async def test_decode_error_uses_same_bounded_retry_path(self):
        async def dispatch(message):
            self.fail("dispatch must not run")

        worker = OutboundQueueDispatcher(
            self.queue, decode=lambda payload: (_ for _ in ()).throw(
                ValueError("bad envelope")
            ), dispatch=dispatch, retry_policy=RetryPolicy(max_attempts=1),
        )
        outcome = await worker.dispatch_next(now=2.0)
        self.assertTrue(outcome.dead_lettered)
        self.assertEqual(self.queue.dead_letter_count(), 1)


if __name__ == "__main__":
    unittest.main()
