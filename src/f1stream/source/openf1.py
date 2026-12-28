"""OpenF1 HTTP client.

Every call goes through three guards, all configured rather than hardcoded:
a per-request timeout, a retry policy with full jitter for transient failures,
and a circuit breaker so a dead upstream stops costing a timeout per event.
"""

from __future__ import annotations

import json
import random
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime
from typing import Any, Iterator, Mapping

from ..clock import Clock
from ..config import SourceConfig
from ..metrics import MetricsRegistry
from ..resilience import CircuitBreaker, CircuitOpenError, FatalError, RetryPolicy, RetryableError

USER_AGENT = "f1stream/0.1 (portfolio pipeline)"


class OpenF1HTTPError(FatalError):
    def __init__(self, status: int, url: str, body: str) -> None:
        self.status = status
        self.url = url
        self.body = body
        super().__init__(f"OpenF1 returned HTTP {status} for {url}: {body[:200]}")


class OpenF1Client:
    def __init__(
        self,
        config: SourceConfig,
        clock: Clock,
        metrics: MetricsRegistry | None = None,
        random_source: random.Random | None = None,
        opener: Any | None = None,
    ) -> None:
        self._config = config
        self._clock = clock
        self._metrics = metrics or MetricsRegistry()
        self._opener = opener or urllib.request.urlopen
        self._retry = RetryPolicy(
            max_attempts=config.max_attempts,
            base_s=config.backoff_base_s,
            cap_s=config.backoff_cap_s,
            clock=clock,
            random_source=random_source or random.Random(),
        )
        self._breaker = CircuitBreaker(
            failure_threshold=config.breaker.failure_threshold,
            reset_timeout_s=config.breaker.reset_timeout_s,
            half_open_max_calls=config.breaker.half_open_max_calls,
            clock=clock,
        )

    @property
    def breaker_state(self) -> str:
        return self._breaker.state

    def url_for(self, endpoint: str, params: Mapping[str, Any] | None = None) -> str:
        path = self._config.endpoints[endpoint]
        base = f"{self._config.base_url}/{path}"
        query = {k: v for k, v in (params or {}).items() if v is not None}
        return f"{base}?{urllib.parse.urlencode(query)}" if query else base

    def _call_once(self, url: str) -> list[dict[str, Any]]:
        self._breaker.before_call()
        request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        try:
            with self._opener(request, timeout=self._config.request_timeout_s) as response:
                body = response.read().decode("utf-8")
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace")[:200]
            if exc.code == 429 or 500 <= exc.code < 600:
                self._breaker.record_failure()
                raise RetryableError(f"HTTP {exc.code} from {url}: {detail}") from exc
            self._breaker.record_failure()
            raise OpenF1HTTPError(exc.code, url, detail) from exc
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            self._breaker.record_failure()
            raise RetryableError(f"network error for {url}: {exc}") from exc
        self._breaker.record_success()
        payload = json.loads(body)
        if not isinstance(payload, list):
            raise FatalError(f"OpenF1 returned {type(payload).__name__} for {url}, expected a list")
        return payload

    def fetch(self, endpoint: str, params: Mapping[str, Any] | None = None) -> list[dict[str, Any]]:
        url = self.url_for(endpoint, params)
        with self._metrics.time(f"http.{endpoint}"):
            rows = self._retry.run(lambda: self._call_once(url), description=f"GET {endpoint}")
        self._metrics.increment(f"http.{endpoint}.rows", len(rows))
        return rows

    def latest_session(self) -> dict[str, Any]:
        rows = self.fetch("sessions", {"session_key": "latest"})
        if not rows:
            raise FatalError("OpenF1 has no session for session_key=latest")
        return rows[0]

    def events_since(
        self,
        endpoint: str,
        session_key: int,
        since: datetime | None = None,
    ) -> Iterator[dict[str, Any]]:
        """Yield raw rows for one endpoint, optionally only those newer than `since`."""
        params: dict[str, Any] = {"session_key": session_key}
        if since is not None:
            params["date>"] = since.astimezone().isoformat()
        for row in self.fetch(endpoint, params):
            yield row
