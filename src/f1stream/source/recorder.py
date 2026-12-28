"""Record a real session to JSONL fixtures.

The fixture keeps raw payloads exactly as OpenF1 sent them, including the
rows that fail validation. Replaying it therefore exercises the dead-letter
path with real data instead of a synthetic bad row.
"""

from __future__ import annotations

import gzip
import json
from datetime import datetime, timezone
from pathlib import Path

from .openf1 import OpenF1Client

RECORDED_ENDPOINTS = ("drivers", "laps", "position", "intervals", "pit")


class SessionRecorder:
    def __init__(self, client: OpenF1Client, out_dir: Path) -> None:
        self._client = client
        self._out_dir = Path(out_dir)

    def record(self, session_key: int) -> Path:
        self._out_dir.mkdir(parents=True, exist_ok=True)
        sessions = self._client.fetch("sessions", {"session_key": session_key})
        if not sessions:
            raise RuntimeError(
                f"OpenF1 has no session with session_key={session_key}; "
                "list sessions with /v1/sessions?year=YYYY"
            )
        session = sessions[0]
        sources: dict[str, dict[str, object]] = {}
        total = 0
        for endpoint in RECORDED_ENDPOINTS:
            rows = self._client.fetch(endpoint, {"session_key": session_key})
            file_name = f"{endpoint}.jsonl.gz"
            path = self._out_dir / file_name
            with gzip.open(path, "wt", encoding="utf-8") as handle:
                for row in rows:
                    handle.write(json.dumps(row, ensure_ascii=False) + "\n")
            sources[endpoint] = {
                "file": file_name,
                "rows": len(rows),
                "url": self._client.url_for(endpoint, {"session_key": session_key}),
            }
            total += len(rows)
        manifest = {
            "session_key": session_key,
            "session_name": session.get("session_name"),
            "circuit": session.get("circuit_short_name"),
            "date_start": session.get("date_start"),
            "recorded_at": datetime.now(timezone.utc).isoformat(),
            "total_rows": total,
            "sources": sources,
        }
        manifest_path = self._out_dir / "manifest.json"
        manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        return manifest_path
