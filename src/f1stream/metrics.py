"""Latency measurement and counters.

Percentiles are computed from the recorded samples, not estimated, and the
method is stated in the README so the numbers can be reproduced.
"""

from __future__ import annotations

import json
import threading
import time
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Iterator


def percentile(sorted_samples: list[float], quantile: float) -> float:
    """Linear interpolation between closest ranks, on already sorted samples."""
    if not sorted_samples:
        return 0.0
    if len(sorted_samples) == 1:
        return sorted_samples[0]
    position = (len(sorted_samples) - 1) * quantile
    lower = int(position)
    upper = min(lower + 1, len(sorted_samples) - 1)
    fraction = position - lower
    return sorted_samples[lower] + (sorted_samples[upper] - sorted_samples[lower]) * fraction


@dataclass(frozen=True)
class Stats:
    count: int
    p50_ms: float
    p95_ms: float
    p99_ms: float
    mean_ms: float
    max_ms: float

    def as_dict(self) -> dict[str, float | int]:
        return asdict(self)


class Timer:
    def __init__(self) -> None:
        self._samples_ms: list[float] = []
        self._lock = threading.Lock()

    def record(self, seconds: float) -> None:
        with self._lock:
            self._samples_ms.append(seconds * 1000.0)

    def snapshot(self) -> Stats:
        with self._lock:
            samples = sorted(self._samples_ms)
        if not samples:
            return Stats(count=0, p50_ms=0.0, p95_ms=0.0, p99_ms=0.0, mean_ms=0.0, max_ms=0.0)
        return Stats(
            count=len(samples),
            p50_ms=round(percentile(samples, 0.50), 3),
            p95_ms=round(percentile(samples, 0.95), 3),
            p99_ms=round(percentile(samples, 0.99), 3),
            mean_ms=round(sum(samples) / len(samples), 3),
            max_ms=round(samples[-1], 3),
        )


class MetricsRegistry:
    """Named counters and timers for one run."""

    def __init__(self) -> None:
        self._counters: dict[str, int] = {}
        self._timers: dict[str, Timer] = {}

    def increment(self, name: str, amount: int = 1) -> None:
        self._counters[name] = self._counters.get(name, 0) + amount

    def counter(self, name: str) -> int:
        return self._counters.get(name, 0)

    @contextmanager
    def time(self, name: str) -> Iterator[None]:
        started = time.perf_counter()
        try:
            yield
        finally:
            self.timer(name).record(time.perf_counter() - started)

    def timer(self, name: str) -> Timer:
        if name not in self._timers:
            self._timers[name] = Timer()
        return self._timers[name]

    def to_dict(self) -> dict[str, object]:
        return {
            "counters": dict(sorted(self._counters.items())),
            "timers": {name: timer.snapshot().as_dict() for name, timer in sorted(self._timers.items())},
        }

    def write(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(self.to_dict(), indent=2), encoding="utf-8")
