"""Retry with full jitter and a circuit breaker, both driven by config."""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Callable, TypeVar

from .clock import Clock

T = TypeVar("T")


class RetryableError(Exception):
    """Transient failure: worth another attempt (timeout, 429, 5xx)."""


class FatalError(Exception):
    """Permanent failure: retrying cannot help (4xx other than 429, bad payload)."""


class CircuitOpenError(Exception):
    """The breaker is open: the call was refused without touching the network."""


@dataclass
class RetryPolicy:
    """Exponential backoff with full jitter.

    Full jitter (sleep uniform in [0, cap]) spreads retries from many clients
    instead of synchronising them on the same doubling schedule.
    """

    max_attempts: int
    base_s: float
    cap_s: float
    clock: Clock
    random_source: random.Random = field(default_factory=random.Random)

    def delay_for_attempt(self, attempt: int) -> float:
        ceiling = min(self.cap_s, self.base_s * (2 ** attempt))
        return self.random_source.uniform(0.0, ceiling)

    def run(self, operation: Callable[[], T], description: str = "operation") -> T:
        last_error: Exception | None = None
        for attempt in range(self.max_attempts):
            try:
                return operation()
            except RetryableError as exc:
                last_error = exc
                if attempt == self.max_attempts - 1:
                    break
                self.clock.sleep(self.delay_for_attempt(attempt))
        raise RetryableError(
            f"{description} failed after {self.max_attempts} attempts: {last_error}"
        ) from last_error


class CircuitBreaker:
    """Three states: closed, open, half-open.

    closed     calls pass; consecutive failures are counted.
    open       calls fail fast with CircuitOpenError until reset_timeout_s passes.
    half-open  a limited number of probe calls pass; a success closes the
               breaker, a failure reopens it for another full timeout.
    """

    def __init__(
        self,
        failure_threshold: int,
        reset_timeout_s: float,
        half_open_max_calls: int,
        clock: Clock,
    ) -> None:
        if failure_threshold < 1:
            raise ValueError("failure_threshold must be >= 1")
        self._threshold = failure_threshold
        self._reset_timeout_s = reset_timeout_s
        self._half_open_max_calls = half_open_max_calls
        self._clock = clock
        self._state = "closed"
        self._failures = 0
        self._opened_at = 0.0
        self._half_open_calls = 0

    @property
    def state(self) -> str:
        if self._state == "open" and self._clock.monotonic() - self._opened_at >= self._reset_timeout_s:
            return "half-open"
        return self._state

    def before_call(self) -> None:
        state = self.state
        if state == "open":
            remaining = self._reset_timeout_s - (self._clock.monotonic() - self._opened_at)
            raise CircuitOpenError(
                f"circuit open after {self._threshold} consecutive failures; "
                f"retry in {max(remaining, 0.0):.1f}s"
            )
        if state == "half-open":
            self._state = "half-open"
            if self._half_open_calls >= self._half_open_max_calls:
                raise CircuitOpenError(
                    "circuit half-open: probe budget exhausted, waiting for the probe result"
                )
            self._half_open_calls += 1

    def record_success(self) -> None:
        self._state = "closed"
        self._failures = 0
        self._half_open_calls = 0

    def record_failure(self) -> None:
        if self._state == "half-open":
            self._open()
            return
        self._failures += 1
        if self._failures >= self._threshold:
            self._open()

    def _open(self) -> None:
        self._state = "open"
        self._opened_at = self._clock.monotonic()
        self._half_open_calls = 0
        self._failures = self._threshold
