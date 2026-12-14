import unittest

from notoryx_link.core.retry_policy import RetryPolicy


class RetryPolicyTests(unittest.TestCase):
    def test_exponential_delay_is_capped(self):
        policy = RetryPolicy(base_delay=2, max_delay=5)
        self.assertEqual(policy.plan(attempts=1, now=10).retry_at, 12)
        self.assertEqual(policy.plan(attempts=2, now=10).retry_at, 14)
        self.assertEqual(policy.plan(attempts=3, now=10).retry_at, 15)
        self.assertEqual(policy.plan(attempts=4, now=10).retry_at, 15)

    def test_attempt_limit_exhausts_without_retry(self):
        policy = RetryPolicy(max_attempts=3)
        plan = policy.plan(attempts=3, now=10)
        self.assertTrue(plan.exhausted)
        self.assertIsNone(plan.retry_at)

    def test_jitter_is_injected_and_bounded(self):
        policy = RetryPolicy(
            base_delay=10, max_delay=20, jitter_fraction=0.2,
            jitter=lambda: -0.5,
        )
        self.assertEqual(policy.plan(attempts=1, now=5).retry_at, 14)

    def test_retry_that_reaches_expiry_is_not_scheduled(self):
        policy = RetryPolicy(base_delay=10)
        plan = policy.plan(attempts=1, now=5, expires_at=15)
        self.assertTrue(plan.expired)
        self.assertIsNone(plan.retry_at)

    def test_already_expired_message_is_not_retried(self):
        plan = RetryPolicy().plan(attempts=1, now=20, expires_at=20)
        self.assertTrue(plan.expired)

    def test_invalid_jitter_sample_is_rejected(self):
        policy = RetryPolicy(jitter_fraction=0.5, jitter=lambda: 2)
        with self.assertRaises(ValueError):
            policy.plan(attempts=1, now=0)

    def test_invalid_configuration_is_rejected(self):
        with self.assertRaises(ValueError):
            RetryPolicy(max_attempts=0)
        with self.assertRaises(ValueError):
            RetryPolicy(base_delay=5, max_delay=2)


if __name__ == "__main__":
    unittest.main()
