from contextlib import closing
import io
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout, redirect_stderr
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.error import HTTPError, URLError

from market_intelligence.cli import main
from market_intelligence.news import latest_news, parse_feed, save_news
from market_intelligence.runner import (
    AlreadyRunning, attempt, collector_lock, collect, interval_from_env,
    read_state, recover_interrupted, retry_after, retry_delay, run, status,
)

ROOT = Path(__file__).resolve().parents[1]


class Clock:
    def __init__(self):
        self.value = datetime.fromisoformat("2020-11-04T00:00:00+00:00")

    def now(self):
        return self.value.isoformat()

    def advance(self, seconds):
        self.value += timedelta(seconds=seconds)


class RunnerTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.db = Path(temp.name) / "news.sqlite3"
        self.clock = Clock()
        self.payload = (ROOT / "tests/fixtures/sample.xml").read_bytes()
        self.fetch = Mock(return_value=self.payload)
        blocker = patch("urllib.request.OpenerDirector.open", side_effect=AssertionError("Network forbidden in tests"))
        blocker.start()
        self.addCleanup(blocker.stop)
        environment = patch.dict(os.environ, {"GMI_SEC_USER_AGENT": ""})
        environment.start()
        self.addCleanup(environment.stop)

    def attempt(self):
        with collector_lock(self.db):
            return attempt(self.db, 900, self.fetch, self.clock.now)

    def test_environment_interval_bounds(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(interval_from_env(), 900)
        for value in ("300", "1800", "86400"):
            with patch.dict(os.environ, {"GMI_INTERVAL_SECONDS": value}):
                self.assertEqual(interval_from_env(), int(value))
        for value in ("0", "299", "86401", "nan", "", "1.5"):
            with patch.dict(os.environ, {"GMI_INTERVAL_SECONDS": value}):
                with self.assertRaises(ValueError):
                    interval_from_env()

    def test_success_counts_and_persistent_wait(self):
        result = self.attempt()
        self.assertEqual((result["received"], result["inserted"], result["duplicates"]), (5, 4, 1))
        state = read_state(self.db)
        self.assertEqual(state["last_attempt_at"], self.clock.now())
        self.assertEqual(state["last_success_at"], self.clock.now())
        self.assertEqual(state["warning_count"], 3)
        self.assertIsNone(state["last_error"])
        self.assertEqual(self.attempt()["skipped"], "waiting")
        self.assertEqual(self.fetch.call_count, 1)
        self.clock.advance(900)
        self.assertEqual(self.attempt()["inserted"], 0)
        self.assertEqual(len(latest_news(self.db)), 4)

    def test_failure_backoff_and_recovery(self):
        self.attempt()
        previous = read_state(self.db)["last_success_at"]
        self.fetch.side_effect = URLError("secret-token / private proxy details")
        for count, delay in enumerate((900, 1800, 3600, 7200, 14400, 21600, 21600), 1):
            state = read_state(self.db)
            self.clock.value = datetime.fromisoformat(state["next_attempt_at"])
            result = self.attempt()
            self.assertEqual(result["consecutive_failures"], count)
            self.assertEqual((datetime.fromisoformat(result["next_attempt_at"]) - self.clock.value).total_seconds(), delay)
            state = read_state(self.db)
            self.assertEqual(state["last_success_at"], previous)
            self.assertEqual(state["received"], 0)
            self.assertNotIn("secret-token", json.dumps(state))
        self.fetch.side_effect = None
        self.clock.value = datetime.fromisoformat(state["next_attempt_at"])
        self.attempt()
        state = read_state(self.db)
        self.assertEqual(state["consecutive_failures"], 0)
        self.assertIsNone(state["last_error"])
        self.assertNotEqual(state["last_success_at"], previous)
        self.assertEqual(len(latest_news(self.db)), 4)
        self.assertEqual(retry_delay(86400, 1000000), 86400)

    def test_http_retry_after_and_redaction(self):
        self.fetch.side_effect = HTTPError("https://secret.invalid/?token=secret", 429,
                                           "<html>private error</html>", {"Retry-After": "7200"}, None)
        result = self.attempt()
        self.assertEqual(result["error"], "http_error_429")
        self.assertEqual(result["next_attempt_at"], "2020-11-04T02:00:00+00:00")
        self.assertNotIn("private", json.dumps(read_state(self.db)))
        error = HTTPError("", 503, "", {"Retry-After": "Wed, 04 Nov 2020 03:00:00 GMT"}, None)
        self.assertEqual(retry_after(error, self.clock.now()), 10800)
        error.headers = {"Retry-After": "broken"}
        self.assertEqual(retry_after(error, self.clock.now()), 0)

    def test_duplicate_process_lock_and_release(self):
        with collector_lock(self.db):
            with self.assertRaises(AlreadyRunning):
                collect(self.db, 900, self.fetch)
            # Independent Python process: no network code is invoked.
            code = "from market_intelligence.runner import collector_lock; import sys\nwith collector_lock(sys.argv[1]): pass"
            result = subprocess.run([sys.executable, "-c", code, str(self.db)], cwd=str(ROOT), capture_output=True, timeout=10)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(b"AlreadyRunning", result.stderr)
        with collector_lock(self.db):
            pass
        self.fetch.assert_not_called()

    def test_status_health(self):
        self.assertEqual(status(self.db, self.clock.now)["health"], "stopped")
        with collector_lock(self.db):
            self.assertEqual(status(self.db, self.clock.now)["health"], "starting")
            attempt(self.db, 900, self.fetch, self.clock.now)
            self.assertEqual(status(self.db, self.clock.now)["health"], "ok")
            self.clock.advance(1021)
            self.assertEqual(status(self.db, self.clock.now)["health"], "overdue")
            self.fetch.side_effect = URLError("private")
            attempt(self.db, 900, self.fetch, self.clock.now)
            self.assertEqual(status(self.db, self.clock.now)["health"], "retry_wait")
        self.assertFalse(status(self.db, self.clock.now)["running"])

    def test_interrupted_attempt_recovered_without_immediate_request(self):
        self.fetch.side_effect = KeyboardInterrupt
        with self.assertRaises(KeyboardInterrupt):
            self.attempt()
        self.assertEqual(status(self.db, self.clock.now)["health"], "interrupted")
        with collector_lock(self.db):
            recover_interrupted(self.db, 900, self.clock.now)
        state = read_state(self.db)
        self.assertEqual(state["consecutive_failures"], 1)
        self.assertEqual(state["last_error"], "interrupted")
        self.assertEqual(self.attempt()["skipped"], "waiting")
        self.assertEqual(self.fetch.call_count, 1)

    def test_atomic_rollback_if_interrupted_after_insert(self):
        old, _ = parse_feed(self.payload, self.clock.now())
        save_news(self.db, old[:1])
        from market_intelligence.news import insert_news

        def interrupted(connection, records):
            insert_news(connection, records)
            raise KeyboardInterrupt

        with patch("market_intelligence.runner.insert_news", side_effect=interrupted):
            with self.assertRaises(KeyboardInterrupt):
                self.attempt()
        self.assertEqual(len(latest_news(self.db)), 1)
        self.assertIsNone(read_state(self.db)["last_success_at"])
        with closing(sqlite3.connect(str(self.db))) as connection, connection:
            self.assertEqual(connection.execute("PRAGMA integrity_check").fetchone()[0], "ok")

    def test_process_crash_rolls_back_and_releases_lock(self):
        old, _ = parse_feed(self.payload, self.clock.now())
        save_news(self.db, old[:1])
        # Exit during an uncommitted write, bypassing Python cleanup entirely.
        code = """import os, sys, sqlite3
from market_intelligence.runner import collector_lock
with collector_lock(sys.argv[1]):
    c = sqlite3.connect(sys.argv[1])
    c.execute('DELETE FROM news')
    os._exit(7)
"""
        result = subprocess.run([sys.executable, "-c", code, str(self.db)], cwd=str(ROOT), capture_output=True, timeout=10)
        self.assertEqual(result.returncode, 7)
        self.assertEqual(len(latest_news(self.db)), 1)
        with collector_lock(self.db):
            pass
        with closing(sqlite3.connect(str(self.db))) as connection, connection:
            self.assertEqual(connection.execute("PRAGMA integrity_check").fetchone()[0], "ok")

    def test_run_loop_retries_then_stops_offline(self):
        self.fetch.side_effect = [URLError("offline"), self.payload]
        sleeps, output = [], []

        def sleep(seconds):
            sleeps.append(seconds)
            if self.fetch.call_count >= 2:
                raise KeyboardInterrupt
            self.clock.advance(seconds)

        with self.assertRaises(KeyboardInterrupt):
            run(self.db, 900, self.fetch, sleep, self.clock.now, output.append)
        self.assertEqual(self.fetch.call_count, 2)
        self.assertEqual(sum(sleeps[:-1]), 900)
        self.assertTrue(all(seconds <= 30 for seconds in sleeps))
        self.assertEqual(output[-1]["inserted"], 4)
        self.assertFalse(status(self.db, self.clock.now)["running"])

    def test_cli_errors_do_not_print_private_data(self):
        with patch("market_intelligence.cli.fetch_feed", side_effect=URLError("SECRET_VALUE")), redirect_stdout(io.StringIO()) as out:
            self.assertEqual(main(["--db", str(self.db), "collect"]), 1)
        self.assertNotIn("SECRET_VALUE", out.getvalue())
        with redirect_stdout(io.StringIO()) as out:
            self.assertEqual(main(["--db", str(self.db), "status"]), 0)
        self.assertEqual(json.loads(out.getvalue())["sources"]["FED"]["consecutive_failures"], 1)
        with collector_lock(self.db), redirect_stderr(io.StringIO()) as err:
            self.assertEqual(main(["--db", str(self.db), "run"]), 1)
        self.assertIn("collector_already_running", err.getvalue())
        with patch("market_intelligence.cli.run_sources", side_effect=KeyboardInterrupt), redirect_stderr(io.StringIO()):
            self.assertEqual(main(["--db", str(self.db), "run"]), 130)


if __name__ == "__main__":
    unittest.main()
