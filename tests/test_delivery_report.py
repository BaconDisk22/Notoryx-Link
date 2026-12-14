from datetime import datetime, timezone
import unittest

from notoryx_link.core.models import DeliveryReport, DeliveryState


NOW = datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc)


class DeliveryReportTests(unittest.TestCase):
    def test_transport_acceptance_is_not_protocol_confirmation(self):
        report = DeliveryReport(
            state=DeliveryState.TRANSPORT_ACCEPTED,
            observed_at=NOW,
            transport_accepted=True,
            native_message_id="native-123",
        )
        self.assertTrue(report.transport_accepted)
        self.assertFalse(report.protocol_acknowledged)

    def test_protocol_confirmation_requires_acknowledgement(self):
        with self.assertRaises(ValueError):
            DeliveryReport(
                state=DeliveryState.PROTOCOL_CONFIRMED,
                observed_at=NOW,
                transport_accepted=True,
            )

    def test_protocol_acknowledgement_requires_confirmed_state(self):
        with self.assertRaises(ValueError):
            DeliveryReport(
                state=DeliveryState.DISPATCHED,
                observed_at=NOW,
                protocol_acknowledged=True,
            )

    def test_accepted_state_requires_transport_acceptance(self):
        with self.assertRaises(ValueError):
            DeliveryReport(
                state=DeliveryState.TRANSPORT_ACCEPTED,
                observed_at=NOW,
            )

    def test_rejects_naive_observation_time(self):
        with self.assertRaises(ValueError):
            DeliveryReport(
                state=DeliveryState.DISPATCHED,
                observed_at=datetime(2026, 12, 5, 12, 0),
            )

    def test_rejects_blank_native_message_id(self):
        with self.assertRaises(ValueError):
            DeliveryReport(
                state=DeliveryState.DISPATCHED,
                observed_at=NOW,
                native_message_id=" ",
            )


if __name__ == "__main__":
    unittest.main()
