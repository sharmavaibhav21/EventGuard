"""Durable local disk spools for the dual writer.

S3Spool  - every accepted event is first appended to an on-disk "open" file for its
           event-time partition (dt/hr). Files are sealed into "ready/" after
           S3_FLUSH_SECONDS or S3_FLUSH_MAX_EVENTS, then uploaded and deleted.
           The S3 object key is fixed when the file is opened, so a retried upload
           overwrites the same object with the same bytes (idempotent).
           After a crash, recover() seals any leftover open files so nothing is lost.

KafkaSpool - Kafka sends that fail after the client's own retries are appended here
           and replayed oldest-first when Kafka is reachable again.
"""
from __future__ import annotations

import json
import os
import time
import uuid
from datetime import datetime, timezone

from producer.event_schema import parse_ts


def _fsync_close(fh) -> None:
    fh.flush()
    os.fsync(fh.fileno())
    fh.close()


class S3Spool:
    def __init__(self, root: str, prefix: str, producer_id: str,
                 flush_seconds: int, flush_max_events: int, clock=time.time):
        self.open_dir = os.path.join(root, "s3", "open")
        self.ready_dir = os.path.join(root, "s3", "ready")
        os.makedirs(self.open_dir, exist_ok=True)
        os.makedirs(self.ready_dir, exist_ok=True)
        self.prefix = prefix.strip("/")
        self.producer_id = producer_id
        self.flush_seconds = flush_seconds
        self.flush_max_events = flush_max_events
        self.clock = clock
        self._open = {}  # partition -> dict(fh, key, opened, count)
        self.partial_lines_dropped = 0

    # ---------- writing ----------
    def _partition(self, event: dict) -> str:
        t = parse_ts(event["event_time"])
        return f"dt={t:%Y-%m-%d}/hr={t:%H}"

    def append(self, event: dict, line: str) -> None:
        part = self._partition(event)
        f = self._open.get(part)
        if f is None:
            stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
            key = f"{self.prefix}/{part}/part-{self.producer_id}-{stamp}-{uuid.uuid4().hex[:8]}.jsonl"
            path = os.path.join(self.open_dir, key)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            f = {"fh": open(path, "a", encoding="utf-8"), "key": key,
                 "opened": self.clock(), "count": 0}
            self._open[part] = f
        f["fh"].write(line + "\n")
        f["count"] += 1
        if f["count"] >= self.flush_max_events:
            self._seal(part)

    def flush_os_buffers(self) -> None:
        """Push buffered lines to the OS so a producer crash loses nothing already written."""
        for f in self._open.values():
            f["fh"].flush()

    def _seal(self, part: str) -> None:
        f = self._open.pop(part)
        _fsync_close(f["fh"])
        src = os.path.join(self.open_dir, f["key"])
        dst = os.path.join(self.ready_dir, f["key"])
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        os.replace(src, dst)

    def rotate_due(self) -> None:
        now = self.clock()
        for part in [p for p, f in self._open.items() if now - f["opened"] >= self.flush_seconds]:
            self._seal(part)

    def seal_all(self) -> None:
        for part in list(self._open):
            self._seal(part)

    # ---------- recovery / upload ----------
    def recover(self) -> int:
        """Seal files left open by a crashed run. Drops only a torn (half-written) last line."""
        moved = 0
        for dirpath, _, files in os.walk(self.open_dir):
            for name in files:
                src = os.path.join(dirpath, name)
                with open(src, "rb") as fh:
                    data = fh.read()
                if data and not data.endswith(b"\n"):
                    data = data[: data.rfind(b"\n") + 1]
                    self.partial_lines_dropped += 1
                    with open(src, "wb") as fh:
                        fh.write(data)
                key = os.path.relpath(src, self.open_dir)
                dst = os.path.join(self.ready_dir, key)
                os.makedirs(os.path.dirname(dst), exist_ok=True)
                if data:
                    os.replace(src, dst)
                    moved += 1
                else:
                    os.remove(src)
        return moved

    def ready_files(self) -> list[tuple[str, str]]:
        """[(object_key, local_path)] oldest first."""
        out = []
        for dirpath, _, files in os.walk(self.ready_dir):
            for name in files:
                path = os.path.join(dirpath, name)
                out.append((os.path.relpath(path, self.ready_dir).replace(os.sep, "/"), path))
        out.sort(key=lambda kp: os.path.getmtime(kp[1]))
        return out

    def pending_events(self) -> int:
        n = sum(f["count"] for f in self._open.values())
        for _, path in self.ready_files():
            with open(path, "rb") as fh:
                n += sum(1 for _ in fh)
        return n


class KafkaSpool:
    def __init__(self, root: str, segment_max_lines: int = 1000):
        self.dir = os.path.join(root, "kafka")
        os.makedirs(self.dir, exist_ok=True)
        self.segment_max_lines = segment_max_lines
        self._fh = None
        self._lines = 0
        self._seq = 0
        self.torn_lines_skipped = 0

    def append(self, topic: str, key: str | None, value: str) -> None:
        if self._fh is None or self._lines >= self.segment_max_lines:
            self.rotate()
            self._seq += 1
            name = f"seg-{time.time_ns():020d}-{self._seq:06d}.jsonl"
            self._fh = open(os.path.join(self.dir, name), "a", encoding="utf-8")
        self._fh.write(json.dumps({"topic": topic, "key": key, "value": value}) + "\n")
        self._fh.flush()
        self._lines += 1

    def rotate(self) -> None:
        """Close the current segment so it can be replayed."""
        if self._fh is not None:
            _fsync_close(self._fh)
            self._fh = None
            self._lines = 0

    def segments(self) -> list[str]:
        return sorted(os.path.join(self.dir, n) for n in os.listdir(self.dir) if n.endswith(".jsonl"))

    def closed_segments(self) -> list[str]:
        current = self._fh.name if self._fh is not None else None
        return [p for p in self.segments() if p != current]

    def read(self, path: str):
        """Yield (topic, key, value). A line torn by a crash mid-write is skipped and
        counted instead of crashing the producer on every replay (the event is still in S3)."""
        with open(path, encoding="utf-8", errors="replace") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                    yield rec["topic"], rec["key"], rec["value"]
                except (ValueError, KeyError, TypeError):
                    self.torn_lines_skipped += 1

    def pending(self) -> int:
        total = 0
        for p in self.segments():
            with open(p, "rb") as fh:
                total += sum(1 for _ in fh)
        return total
