"""Offline tests for relay_sync.transport, including true process contention."""

import multiprocessing
from pathlib import Path
import tempfile
import traceback
import unittest
from unittest.mock import Mock, patch

import requests

from offlineDataManager.scripts.service.relay_sync import transport
from offlineDataManager.scripts.service.relay_sync.transport import Client, RelayError


URL = "https://example.invalid/relay"
TOKEN = "fake-test-value"
OK = {"code": 0, "data": {"fields": ["symbol"], "items": [["X"]], "has_more": False}}


def response(body=OK, status=200, headers=None):
    reply = Mock(status_code=status, headers=headers or {})
    reply.json.return_value = body
    return reply


def worker(directory):
    with patch.object(requests.Session, "post", return_value=response()):
        client = Client(URL, TOKEN, directory, daily_cap=3)
        try:
            client.fetch("daily", {})
            return "ok"
        except RelayError as exc:
            return exc.kind
        finally:
            client.close()


class TransportTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.directory = Path(tmp.name)
        self.now = 86400 * 20000 + 123
        self.enterContext(patch.object(transport, "time", side_effect=lambda: self.now))
        self.sleep = self.enterContext(patch.object(transport, "sleep", side_effect=self.advance))
        self.post = self.enterContext(patch.object(requests.Session, "post", return_value=response()))

    def client(self, **kwargs):
        client = Client(URL, TOKEN, self.directory, **kwargs)
        self.addCleanup(client.close)
        return client

    def advance(self, seconds):
        self.now += seconds

    def error(self, client, kind, name="daily"):
        with self.assertRaises(RelayError) as raised:
            client.fetch(name, {})
        self.assertEqual(raised.exception.kind, kind)
        self.assertIsNone(raised.exception.__context__)
        self.assertNotIn(TOKEN, str(raised.exception))

    def test_request_shape_and_empty(self):
        client = self.client()
        self.assertFalse(client._session.trust_env)
        self.assertEqual(
            client.fetch("daily", {"limit": 1}, fields="symbol"), (["symbol"], [["X"]], False)
        )
        self.post.assert_called_once_with(
            URL,
            json=dict(api_name="daily", params={"limit": 1}, fields="symbol", token=TOKEN),
            timeout=25,
            allow_redirects=False,
        )
        self.post.return_value = response({"code": "0", "data": {"fields": ["a"], "items": []}})
        self.assertEqual(client.fetch("empty", {}), (["a"], [], None))
        self.assertNotIn(TOKEN.encode(), (self.directory / "relay_quota.sqlite3").read_bytes())

    def test_invalid_responses(self):
        client = self.client()
        for body in (
            None,
            [],
            {},
            {"code": False, "data": OK["data"]},
            {"code": 0},
            {"code": 0, "data": None},
            {"code": 0, "data": {"fields": []}},
            {"code": 0, "data": {"items": []}},
            {"code": 0, "data": {"fields": ["a", "a"], "items": []}},
            {"code": 0, "data": {"fields": ["a"], "items": [[1, 2]]}},
            {"code": 0, "data": {**OK["data"], "has_more": "false"}},
        ):
            with self.subTest(body=body):
                self.post.return_value = response(body)
                self.error(client, "protocol")
        self.post.return_value = response()
        self.post.return_value.json.side_effect = ValueError(TOKEN)
        self.error(client, "protocol")
        self.post.return_value = response(status=307)
        self.error(client, "protocol")

    def test_business_codes_and_http_permissions(self):
        self.post.side_effect = [
            response({"code": 200, "msg": "参数不支持" + TOKEN}),
            response({"code": 403, "msg": TOKEN}),
            response(status=403),
            response(),
        ]
        self.error(self.client(), "invalid")
        self.error(self.client(), "permission")
        self.error(self.client(), "permission")
        self.error(self.client(), "permission", "tick")
        self.error(self.client(), "permission", "tick")
        self.assertEqual(self.post.call_count, 3)
        self.advance(3600)
        self.client().fetch("daily", {})

    def test_rate_and_budget_shared(self):
        self.post.side_effect = [
            response(status=429, headers={"Retry-After": "120"}),
            response({"code": -1, "msg": "每分钟最多访问10次"}),
            response({"code": -1, "msg": "每天最多访问100次"}),
            response(),
        ]
        self.error(self.client(), "rate")
        self.advance(119)
        self.error(self.client(), "rate", "other")
        self.assertEqual(self.post.call_count, 1)
        self.advance(1)
        self.error(self.client(), "rate")
        self.advance(60)
        self.error(self.client(), "budget")
        self.error(self.client(), "budget")
        self.advance(86400)
        self.client().fetch("daily", {})

    def test_minute_transient_retry_reserves_budget_and_respects_rate(self):
        client = self.client(minutes=True, rpm=180)
        self.post.side_effect = [response(status=503), response(), response(status=429)]
        assert client.fetch("stk_mins", {}, rpm=180)[1] == [["X"]]
        with client._transaction() as db:
            assert db.execute("SELECT count(*) FROM calls WHERE pool='minute'").fetchone()[0] == 2
            assert db.execute("SELECT rpm FROM auction_pace WHERE api='stk_mins'").fetchone()[0] == 30
        self.error(client, "rate", "stk_mins")
        assert self.post.call_count == 3

    def test_minute_failure_categories_do_not_store_response_or_request_text(self):
        client = self.client(minutes=True, rpm=180)
        failures = [
            (requests.ReadTimeout(TOKEN), "read_timeout"),
            (requests.ConnectTimeout(TOKEN), "connect_timeout"),
            (requests.ConnectionError(TOKEN), "connection"),
            (response(status=503), "http_5xx"),
            (response(status=408), "http_408"),
            (response({"code": 502, "msg": TOKEN}), "relay"),
            (requests.ReadTimeout(TOKEN), "read_timeout"),
        ]
        for failure, reason in failures:
            self.post.side_effect = [failure, response()]
            client.fetch("stk_mins", {"ts_code": "private"}, rpm=180)
            with client._transaction() as db:
                latest = db.execute(
                    "SELECT reason FROM minute_transient ORDER BY last_at DESC LIMIT 1"
                ).fetchone()
                assert latest == (reason,)
        with client._transaction() as db:
            rows = db.execute("SELECT * FROM minute_transient").fetchall()
            assert len(rows) == 6 and sum(r[3] for r in rows) == 7
            assert all(v not in repr(rows) for v in (TOKEN, URL, "private"))
            assert db.execute("SELECT count(*) FROM calls").fetchone() == (14,)

    def test_minute_transient_retry_stops_after_second_failure(self):
        client = self.client(minutes=True, rpm=180)
        self.post.side_effect = [requests.ConnectionError(TOKEN), response(status=503), response()]
        self.error(client, "transient", "etf_mins")
        assert self.post.call_count == 2

    def test_timeout_retries_and_global_breaker(self):
        self.post.side_effect = [requests.Timeout(TOKEN) for _ in range(3)] + [response()]
        self.error(self.client(), "transient")
        self.assertEqual([c.args[0] for c in self.sleep.call_args_list], [1, 2])
        self.error(self.client(), "transient", "other")
        self.assertEqual(self.post.call_count, 3)
        self.advance(60)
        self.client().fetch("daily", {})

    def test_count_retries_and_redact_errors(self):
        self.post.side_effect = [requests.Timeout(TOKEN), requests.ConnectionError(TOKEN)]
        try:
            self.client(daily_cap=2).fetch("daily", {})
        except RelayError as error:
            self.assertEqual(error.kind, "transient")
            self.assertNotIn(TOKEN, traceback.format_exc())
        else:
            self.fail("Expected a sanitized connection error")
        self.error(self.client(daily_cap=2), "budget", "other")
        self.assertEqual(self.post.call_count, 2)

    def test_independent_jobs_share_backoff_and_recover(self):
        self.post.side_effect = [
            response(status=503),
            response({"code": 500}),
            requests.exceptions.ChunkedEncodingError(TOKEN),
            response(),
        ]
        for name in ("a", "b", "c", "d"):
            self.error(self.client(), "transient", name)
        self.assertEqual(self.post.call_count, 3)
        self.assertEqual([c.args[0] for c in self.sleep.call_args_list], [1, 2])
        self.advance(60)
        self.assertEqual(self.client().fetch("d", {})[1], [["X"]])

    def test_fail_closed_on_unusable_state(self):
        (self.directory / "relay_quota.sqlite3").mkdir()
        with self.assertRaises(RelayError) as raised:
            self.client()
        self.assertEqual(raised.exception.kind, "state")
        self.post.assert_not_called()

    def test_sliding_windows_across_midnight_china(self):
        self.now = 86400 * 20000 + 16 * 3600 - 5
        self.client(daily_cap=1).fetch("daily", {}, rpm=1)
        self.error(self.client(daily_cap=1), "budget", "other")
        self.advance(5)
        self.client().fetch("other", {}, rpm=1)
        self.client().fetch("daily", {}, rpm=1)
        self.client(rpm=2).fetch("third", {})
        self.assertEqual([c.args[0] for c in self.sleep.call_args_list], [55, 5])

    def test_process_contention(self):
        with multiprocessing.get_context("spawn").Pool(4) as pool:
            outcomes = pool.map(worker, [self.directory] * 12, chunksize=1)
        self.assertCountEqual(outcomes, ["ok"] * 3 + ["budget"] * 9)

    def test_bad_input(self):
        for args in (dict(rpm=0), dict(daily_cap=-1), dict(timeout=float("nan"))):
            with self.assertRaises(RelayError):
                self.client(**args)
        for url in ("", "ftp://example.invalid", "https://user@example.invalid", URL + "?x=" + TOKEN):
            with self.assertRaises(RelayError):
                Client(url, TOKEN, self.directory)
        self.post.assert_not_called()


if __name__ == "__main__":
    unittest.main()
