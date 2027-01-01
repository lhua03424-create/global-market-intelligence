from contextlib import closing
import hashlib
import io
import json
import os
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from threading import Event, Thread
from unittest.mock import patch
from urllib.error import URLError

from market_intelligence.cli import main
from market_intelligence.news import connect, latest_news, parse_feed, save_news, utc_now
from market_intelligence.runner import (
    collect_sources, collector_lock, read_state, run_sources, status_sources,
)
from market_intelligence.sources import SOURCES

FIXTURES = Path(__file__).parent / "fixtures"
NOW = "2020-11-08T00:00:00+00:00"


class SourceTests(unittest.TestCase):
    def setUp(self):
        # Existing post-acceptance source tests use a fake gate only in temporary stores.
        gate = patch('market_intelligence.bls_validation.gate', return_value={'automatic_allowed':True})
        gate.start(); self.addCleanup(gate.stop)
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.db = Path(directory.name) / "news.sqlite3"
        self.payloads = {"FED": (FIXTURES / "sample.xml").read_bytes(),
                         "BLS_EMPLOYMENT": (FIXTURES / "bls.xml").read_bytes(),
                         "EIA": (FIXTURES / "eia.xml").read_bytes()}
        blocker = patch("urllib.request.OpenerDirector.open", side_effect=AssertionError("Network forbidden"))
        blocker.start()
        self.addCleanup(blocker.stop)
        environment = patch.dict(os.environ, {"GMI_SEC_USER_AGENT": ""})
        environment.start()
        self.addCleanup(environment.stop)

    def test_registry_metadata_and_publication_rules(self):
        for code in self.payloads:
            rows, warnings = parse_feed(self.payloads[code], NOW, code)
            self.assertTrue(rows)
            for row in rows:
                self.assertEqual(row["source_code"], code)
                self.assertEqual(row["country_region"], "US")
                self.assertEqual(row["source_name"], SOURCES[code].name)
                self.assertEqual(row["category"], SOURCES[code].category)
            self.assertTrue(warnings)
        rows, _ = parse_feed(self.payloads["EIA"], NOW, "EIA")
        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[0]["published_at"], "2020-11-03T14:00:00+00:00")
        self.assertIsNone(rows[1]["published_at"])
        self.assertIsNone(rows[2]["published_at"])
        self.assertEqual(rows[2]["published_at_raw"], "2020-11-03")

    def test_atom_updated_is_not_publication(self):
        rows, _ = parse_feed((FIXTURES / "bls_atom.xml").read_bytes(), NOW, "BLS_EMPLOYMENT")
        self.assertEqual(rows[0]["published_at"], "2020-11-06T13:30:00+00:00")
        self.assertTrue(rows[0]["url"].endswith("a.htm"))
        self.assertIsNone(rows[1]["published_at"])
        self.assertIsNone(rows[1]["published_at_raw"])

    def test_eia_declared_latin1_encoding_and_xml_safety(self):
        payload = self.payloads["EIA"].replace(b'encoding="UTF-8"', b'encoding="ISO-8859-1"')
        payload = payload.replace(b"TEST ONLY energy", "TEST ONLY Espa\u00f1a energy".encode("iso-8859-1"))
        rows, _ = parse_feed(payload, NOW, "EIA")
        self.assertIn("Espa\u00f1a", rows[0]["title"])
        for unsafe in (payload.replace(b"<rss", b"<!DOCTYPE rss><rss", 1),
                       payload.decode("iso-8859-1").encode("utf-16"),
                       payload.replace(b"ISO-8859-1", b"unknown-encoding")):
            with self.assertRaises(ValueError):
                parse_feed(unsafe, NOW, "EIA")

    def test_recurring_bls_link_and_dedup(self):
        rows, _ = parse_feed(self.payloads["BLS_EMPLOYMENT"], NOW, "BLS_EMPLOYMENT")
        self.assertEqual(rows[0]["url"], rows[1]["url"])
        self.assertNotEqual(rows[0]["id"], rows[1]["id"])
        self.assertEqual(rows[1]["id"], rows[2]["id"])
        self.assertEqual(save_news(self.db, rows), 3)
        self.assertEqual(save_news(self.db, rows), 0)

    def test_phase_two_database_and_status_migration(self):
        old, _ = parse_feed(self.payloads["FED"], NOW)
        original = old[0]
        old_fields = ("id", "title", "url", "source_name", "source_feed_url", "source_guid",
                      "published_at", "published_at_raw", "fetched_at")
        with closing(sqlite3.connect(str(self.db))) as connection, connection:
            connection.execute("""CREATE TABLE news (id TEXT PRIMARY KEY, title TEXT NOT NULL,
                url TEXT NOT NULL UNIQUE, source_name TEXT NOT NULL, source_feed_url TEXT NOT NULL,
                source_guid TEXT, published_at TEXT, published_at_raw TEXT, fetched_at TEXT NOT NULL)""")
            connection.execute("INSERT INTO news VALUES (?,?,?,?,?,?,?,?,?)", tuple(original[key] for key in old_fields))
            connection.execute("""CREATE TABLE collector_state(singleton INTEGER PRIMARY KEY,
                last_attempt_at TEXT, last_success_at TEXT, received INTEGER, inserted INTEGER,
                duplicates INTEGER, warning_count INTEGER, last_error TEXT, consecutive_failures INTEGER,
                next_attempt_at TEXT, in_progress INTEGER)""")
            connection.execute("INSERT INTO collector_state VALUES (1,?,?,20,0,20,0,NULL,0,?,0)", (NOW, NOW, NOW))
        for _ in range(2):
            state = status_sources(self.db, lambda: NOW)
            row = latest_news(self.db)[0]
            for key in old_fields:
                self.assertEqual(row[key], original[key])
            self.assertEqual(row["id"], hashlib.sha256(row["url"].encode()).hexdigest())
            self.assertEqual(row["source_code"], "FED")
            self.assertEqual(state["sources"]["FED"]["last_success_at"], NOW)
            self.assertIsNone(state["sources"]["BLS_EMPLOYMENT"]["last_success_at"])
        self.assertEqual(save_news(self.db, [original]), 0)

    def test_failure_isolation_all_sources_and_counts(self):
        def fetch(code):
            if code == "BLS_EMPLOYMENT":
                raise URLError("private proxy password")
            return self.payloads[code]
        result = collect_sources(self.db, 900, ('FED','BLS_EMPLOYMENT','EIA','SEC'), fetch=fetch, now=lambda: NOW)
        self.assertEqual(result["sources"]["BLS_EMPLOYMENT"]["error"], "network_or_io_error")
        self.assertEqual(result["sources"]["FED"]["inserted"], 4)
        self.assertEqual(result["sources"]["EIA"]["inserted"], 3)
        states = status_sources(self.db, lambda: NOW)["sources"]
        self.assertEqual(states["BLS_EMPLOYMENT"]["consecutive_failures"], 1)
        self.assertEqual(states["FED"]["consecutive_failures"], 0)
        self.assertEqual(states["EIA"]["news_count"], 3)
        self.assertIsNone(states["BLS_EMPLOYMENT"]["last_success_at"])
        self.assertNotIn("password", json.dumps(states))

    def test_waiting_source_does_not_skip_others(self):
        collect_sources(self.db, 900, ("FED",), fetch=self.payloads.__getitem__, now=lambda: NOW)
        result = collect_sources(self.db, 900, ('FED','BLS_EMPLOYMENT','EIA','SEC'), fetch=self.payloads.__getitem__, now=lambda: NOW)
        self.assertEqual(result["sources"]["FED"]["skipped"], "waiting")
        self.assertEqual(result["sources"]["BLS_EMPLOYMENT"]["inserted"], 3)
        self.assertEqual(result["sources"]["EIA"]["inserted"], 3)

    def test_slow_source_does_not_block_other_commits(self):
        entered, release, eia_saved, stop = Event(), Event(), Event(), Event()
        errors = []

        def fetch(code):
            if code == "BLS_EMPLOYMENT":
                entered.set()
                if not release.wait(5):
                    raise AssertionError("Test failed to release BLS_EMPLOYMENT")
                raise URLError("offline")
            return self.payloads[code]

        def emit(result):
            if result.get("source_code") == "EIA":
                eia_saved.set()

        def run():
            try:
                run_sources(self.db, 900, ('FED','BLS_EMPLOYMENT','EIA','SEC'), fetch=fetch, emit=emit, stop=stop)
            except BaseException as error:
                errors.append(error)

        thread = Thread(target=run)
        thread.start()
        try:
            self.assertTrue(entered.wait(5))
            self.assertTrue(eia_saved.wait(5))
            self.assertEqual(len(latest_news(self.db, source_code="EIA")), 3)
            self.assertIsNone(read_state(self.db, "BLS_EMPLOYMENT")["last_success_at"])
        finally:
            stop.set()
            release.set()
            thread.join(10)
        self.assertFalse(thread.is_alive())
        self.assertEqual(errors, [])
        with collector_lock(self.db):
            pass

    def test_stale_file_allows_repeated_startup(self):
        lock_path = Path(str(self.db.resolve()) + ".collector.lock")
        lock_path.write_bytes(b"0")
        stop = Event()
        stop.set()
        for _ in range(2):
            output = []
            run_sources(self.db, 900, fetch=lambda code: self.fail("No network expected"), emit=output.append, stop=stop)
            self.assertEqual(output[0]["status"], "running")
            self.assertFalse(status_sources(self.db)["running"])

    def test_cli_all_sources_and_filter(self):
        def fetch(code):
            if code in self.payloads:
                return self.payloads[code]
            if code.startswith('GDELT_'):
                from market_intelligence.discovery import Payload
                return Payload(None,stream=code)
            suffix = 'html' if SOURCES[code].format == 'html' else 'xml'
            return (FIXTURES / (code.lower()+'.'+suffix)).read_bytes()
        with patch("market_intelligence.cli.fetch_feed", side_effect=fetch), redirect_stdout(io.StringIO()) as out:
            self.assertEqual(main(["--db", str(self.db), "collect"]), 1)  # OPEC explicitly blocked
        self.assertEqual(set(json.loads(out.getvalue())["sources"]), set(SOURCES))
        with redirect_stdout(io.StringIO()) as out:
            self.assertEqual(main(["--db", str(self.db), "latest", "--source", "BLS_EMPLOYMENT"]), 0)
        self.assertTrue(all(row["source_code"] == "BLS_EMPLOYMENT" for row in json.loads(out.getvalue())))

    def test_selected_source_status_does_not_claim_all_are_running(self):
        entered, release, stop = Event(), Event(), Event()
        errors = []

        def fetch(code):
            entered.set()
            if not release.wait(5):
                raise AssertionError("Test fetch not released")
            return self.payloads[code]

        def work():
            try:
                run_sources(self.db, 900, ("BLS_EMPLOYMENT",), fetch=fetch, emit=lambda value: None, stop=stop)
            except BaseException as error:
                errors.append(error)

        thread = Thread(target=work)
        thread.start()
        try:
            self.assertTrue(entered.wait(5))
            states = status_sources(self.db)["sources"]
            self.assertTrue(states["BLS_EMPLOYMENT"]["running"])
            self.assertFalse(states["FED"]["running"])
            self.assertFalse(states["EIA"]["running"])
        finally:
            stop.set()
            release.set()
            thread.join(10)
        self.assertFalse(thread.is_alive())
        self.assertEqual(errors, [])


if __name__ == "__main__":
    unittest.main()
