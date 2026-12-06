import sqlite3
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from collector import collect, read_checkpoint, save_sqlite  # noqa: E402


class FakeResponse:
    def __init__(self, status_code, payload=None, headers=None):
        self.status_code = status_code
        self._payload = payload if payload is not None else []
        self.headers = headers or {}

    def json(self):
        if isinstance(self._payload, Exception):
            raise self._payload
        return self._payload


class ScriptedSession:
    """Returns queued responses in order and records the calls."""

    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def get(self, url, params=None, timeout=None):
        self.calls.append(dict(params or {}))
        if not self.responses:
            return FakeResponse(200, [])
        return self.responses.pop(0)


class CollectTests(unittest.TestCase):
    def test_stops_on_short_page(self):
        session = ScriptedSession([
            FakeResponse(200, [{"id": i} for i in range(50)]),
            FakeResponse(200, [{"id": i} for i in range(10)]),
        ])
        records, pages, _ = collect(session, "http://x", page_size=50)
        self.assertEqual(pages, 2)
        self.assertEqual(len(records), 60)

    def test_retries_then_succeeds(self):
        slept = []
        session = ScriptedSession([
            FakeResponse(500),
            FakeResponse(200, [{"id": 1}]),
        ])
        records, pages, _ = collect(session, "http://x", page_size=50, retries=3,
                                    sleep=lambda s: slept.append(s))
        self.assertEqual(pages, 1)
        self.assertEqual(len(records), 1)
        self.assertEqual(len(slept), 1)

    def test_retry_after_header_is_respected(self):
        slept = []
        session = ScriptedSession([
            FakeResponse(429, headers={"Retry-After": "7"}),
            FakeResponse(200, [{"id": 1}]),
        ])
        collect(session, "http://x", page_size=50, retries=2, sleep=lambda s: slept.append(s))
        self.assertEqual(slept[0], 7.0)

    def test_gives_up_after_retries(self):
        session = ScriptedSession([FakeResponse(503) for _ in range(10)])
        records, pages, _ = collect(session, "http://x", retries=2, sleep=lambda s: None)
        self.assertEqual(records, [])
        self.assertEqual(pages, 0)

    def test_non_retryable_error_stops(self):
        session = ScriptedSession([FakeResponse(404)])
        records, pages, _ = collect(session, "http://x", retries=3, sleep=lambda s: None)
        self.assertEqual(records, [])
        self.assertEqual(pages, 0)
        self.assertEqual(len(session.calls), 1)

    def test_nested_data_key_is_understood(self):
        session = ScriptedSession([FakeResponse(200, {"data": [{"id": 1}, {"id": 2}]})])
        records, pages, _ = collect(session, "http://x", page_size=50)
        self.assertEqual(len(records), 2)


class StorageTests(unittest.TestCase):
    def test_sqlite_rows_and_checkpoint(self):
        path = Path(self._testMethodName + ".db")
        records = [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]
        save_sqlite(path, records, checkpoint_url="http://x", last_page=4)
        connection = sqlite3.connect(path)
        count = connection.execute("SELECT COUNT(*) FROM records").fetchone()[0]
        connection.close()
        self.assertEqual(count, 2)
        self.assertEqual(read_checkpoint(path, "http://x"), 4)
        path.unlink()


if __name__ == "__main__":
    unittest.main()
