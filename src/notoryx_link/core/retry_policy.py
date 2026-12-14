"""Bounded retry planning for transient outbound delivery failures.

This module is deliberately pure: persistence and scheduling are owned by the
queue, while callers inject jitter so tests and deployments can control it.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Callable


@dataclass(frozen=True, slots=True)
class RetryPlan:
    retry_at: float | None
    exhausted: bool
    expired: bool


class RetryPolicy:
    """Calculate capped exponential retry times without hidden randomness."""

    def __init__(
        self,
        *,
        max_attempts: int = 5,
        base_delay: float = 2.0,
        max_delay: float = 300.0,
        jitter_fraction: float = 0.0,
        jitter: Callable[[], float] | None = None,
    ) -> None:
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        if base_delay <= 0 or max_delay <= 0:
            raise ValueError("retry delays must be positive")
        if max_delay < base_delay:
            raise ValueError("max_delay must be at least base_delay")
        if not 0 <= jitter_fraction <= 1:
            raise ValueError("jitter_fraction must be between 0 and 1")
        self.max_attempts = max_attempts
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.jitter_fraction = jitter_fraction
        self.jitter = jitter or (lambda: 0.0)

    def plan(
        self,
        *,
        attempts: int,
        now: float,
        expires_at: float | None = None,
    ) -> RetryPlan:
        if attempts < 1:
            raise ValueError("attempts must be at least 1")
        if expires_at is not None and expires_at <= now:
            return RetryPlan(retry_at=None, exhausted=False, expired=True)
        if attempts >= self.max_attempts:
            return RetryPlan(retry_at=None, exhausted=True, expired=False)

        delay = min(self.base_delay * (2 ** (attempts - 1)), self.max_delay)
        if self.jitter_fraction:
            sample = self.jitter()
            if not -1.0 <= sample <= 1.0:
                raise ValueError("jitter sample must be between -1 and 1")
            delay *= 1.0 + sample * self.jitter_fraction
        retry_at = now + max(0.0, min(delay, self.max_delay))
        if expires_at is not None and retry_at >= expires_at:
            return RetryPlan(retry_at=None, exhausted=False, expired=True)
        return RetryPlan(retry_at=retry_at, exhausted=False, expired=False)
