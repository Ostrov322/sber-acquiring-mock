"""Append-only immutable JSONL FactStore with optional ephemeral CI mode."""

from __future__ import annotations

from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import threading
from typing import Any

from .models import FactEvent


class FactStore:
    """Persists domain events sequentially in an append-only JSONL file or in memory."""

    def __init__(self, data_dir: Path | None = None, ephemeral: bool = False) -> None:
        self.ephemeral = ephemeral or data_dir is None
        self.data_dir = data_dir
        self.events_path = None if self.ephemeral else Path(data_dir) / "events.jsonl"
        self._lock = threading.RLock()
        self._memory_events: list[FactEvent] = []
        self._seq = 0

        if not self.ephemeral and self.events_path is not None:
            self.events_path.parent.mkdir(parents=True, exist_ok=True)
            if not self.events_path.exists():
                self.events_path.touch()
            existing = self.load_all()
            self._seq = existing[-1].seq if existing else 0

    def load_all(self) -> list[FactEvent]:
        with self._lock:
            if self.ephemeral or self.events_path is None:
                return list(self._memory_events)
            if not self.events_path.exists():
                return []
            events: list[FactEvent] = []
            with self.events_path.open("r", encoding="utf-8") as handle:
                fcntl.flock(handle.fileno(), fcntl.LOCK_SH)
                try:
                    for raw_line in handle:
                        line = raw_line.strip()
                        if not line:
                            continue
                        obj = json.loads(line)
                        events.append(
                            FactEvent(
                                seq=int(obj["seq"]),
                                ts=str(obj["ts"]),
                                kind=str(obj["kind"]),
                                payload=dict(obj["payload"]),
                            )
                        )
                finally:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            return events

    def append(self, kind: str, payload: dict[str, Any]) -> FactEvent:
        with self._lock:
            self._seq += 1
            event = FactEvent(
                seq=self._seq,
                ts=datetime.now(timezone.utc).isoformat(),
                kind=kind,
                payload=payload,
            )
            if self.ephemeral or self.events_path is None:
                self._memory_events.append(event)
                return event

            record = {
                "seq": event.seq,
                "ts": event.ts,
                "kind": event.kind,
                "payload": event.payload,
            }
            line = json.dumps(record, ensure_ascii=False) + "\n"
            with self.events_path.open("a", encoding="utf-8") as handle:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
                try:
                    handle.write(line)
                    handle.flush()
                    os.fsync(handle.fileno())
                finally:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            return event

    def clear(self) -> None:
        with self._lock:
            self._seq = 0
            if self.ephemeral or self.events_path is None:
                self._memory_events.clear()
                return
            with self.events_path.open("w", encoding="utf-8") as handle:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
                try:
                    handle.truncate(0)
                    handle.flush()
                    os.fsync(handle.fileno())
                finally:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
