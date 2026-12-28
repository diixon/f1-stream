from __future__ import annotations

import random

import pytest

from f1stream.clock import FakeClock
from f1stream.resilience import (
    CircuitBreaker,
    CircuitOpenError,
    RetryPolicy,
    RetryableError,
)


def test_retry_gives_up_after_max_attempts_with_jitter_bounded_by_cap():
    clock = FakeClock()
    policy = RetryPolicy(
        max_attempts=4, base_s=0.5, cap_s=2.0, clock=clock, random_source=random.Random(7)
    )
    attempts = {"count": 0}

    def always_fails():
        attempts["count"] += 1
        raise RetryableError("503")

    with pytest.raises(RetryableError, match="after 4 attempts"):
        policy.run(always_fails, description="GET laps")
    assert attempts["count"] == 4
    assert len(clock.slept) == 3
    assert all(0.0 <= delay <= 2.0 for delay in clock.slept)
    assert clock.slept != sorted(clock.slept) or len(set(clock.slept)) == 3


def test_retry_stops_on_success():
    clock = FakeClock()
    policy = RetryPolicy(3, 0.1, 1.0, clock, random.Random(1))
    calls = {"count": 0}

    def flaky():
        calls["count"] += 1
        if calls["count"] < 3:
            raise RetryableError("timeout")
        return "ok"

    assert policy.run(flaky) == "ok"
    assert calls["count"] == 3


def test_breaker_opens_half_opens_and_closes():
    clock = FakeClock()
    breaker = CircuitBreaker(failure_threshold=2, reset_timeout_s=30.0, half_open_max_calls=1, clock=clock)

    breaker.before_call()
    breaker.record_failure()
    breaker.before_call()
    breaker.record_failure()
    assert breaker.state == "open"

    with pytest.raises(CircuitOpenError, match="circuit open"):
        breaker.before_call()

    clock.advance(31)
    assert breaker.state == "half-open"
    breaker.before_call()
    with pytest.raises(CircuitOpenError, match="probe budget"):
        breaker.before_call()
    breaker.record_success()
    assert breaker.state == "closed"

    breaker.before_call()
    breaker.record_failure()
    assert breaker.state == "closed", "one failure after recovery does not reopen"


def test_breaker_reopens_when_the_probe_fails():
    clock = FakeClock()
    breaker = CircuitBreaker(1, 10.0, 1, clock)
    breaker.before_call()
    breaker.record_failure()
    clock.advance(11)
    breaker.before_call()
    breaker.record_failure()
    assert breaker.state == "open"
    with pytest.raises(CircuitOpenError):
        breaker.before_call()
