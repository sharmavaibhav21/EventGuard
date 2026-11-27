"""In-memory stand-ins for Kafka and S3 used by the producer tests."""
from __future__ import annotations


class FakeKafka:
    def __init__(self):
        self.down = False
        self.delivered = []  # (topic, key, value)
        self._pending = []  # (topic, key, value, cb)
        self.flush_calls = 0

    def produce(self, topic, key, value, on_result):
        self._pending.append((topic, key, value, on_result))

    def _drain(self):
        pending, self._pending = self._pending, []
        for topic, key, value, cb in pending:
            if self.down:
                cb(False, "broker unavailable")
            else:
                self.delivered.append((topic, key, value))
                cb(True, None)

    def poll(self, timeout=0):
        self._drain()

    def flush(self, timeout):
        self.flush_calls += 1
        self._drain()
        return 0


class FakeUploader:
    def __init__(self):
        self.down = False
        self.objects = {}  # key -> bytes
        self.put_calls = 0

    def put(self, key, path):
        self.put_calls += 1
        if self.down:
            raise ConnectionError("S3 unavailable")
        with open(path, "rb") as fh:
            self.objects[key] = fh.read()


class ManualClock:
    def __init__(self, t=1000.0):
        self.t = t

    def __call__(self):
        return self.t

    def advance(self, s):
        self.t += s
