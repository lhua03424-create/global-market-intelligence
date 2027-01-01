from contextlib import closing
import io
import json
import os
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch, MagicMock
from urllib.error import HTTPError

from market_intelligence import sec
from market_intelligence.cli import main
from market_intelligence.news import fetch_feed, latest_news, parse_feed, save_news, urlopen
from market_intelligence.runner import collect_sources, status_sources, state_connection

FIXTURES = Path(__file__).parent / "fixtures"
NOW = "2020-11-07T00:00:00+00:00"
# Reserved example domain, used only with mocked transport. Never sent to SEC.
TEST_AGENT = "GlobalMarketIntelligence/0.4 offline-test@example.invalid"


class SecTests(unittest.TestCase):
    def setUp(self):
        # Existing post-acceptance source tests use a fake gate only in temporary stores.
        gate = patch('market_intelligence.bls_validation.gate', return_value={'automatic_allowed':True})
        gate.start(); self.addCleanup(gate.stop)
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.db = Path(directory.name) / "news.sqlite3"
        self.payload = (FIXTURES / "sec.xml").read_bytes()
        for guard in (patch.dict(os.environ, {"GMI_SEC_USER_AGENT": ""}),
                      patch("urllib.request.OpenerDirector.open", side_effect=AssertionError("Real network forbidden"))):
            guard.start()
            self.addCleanup(guard.stop)

    def test_required_agent_validation_no_disclosure(self):
        for value in ("", "somebody@example.invalid", "GlobalMarketIntelligence", "GlobalMarketIntelligence contact@example.invalid\r\nX-Test: 1"):
            with patch.dict(os.environ, {"GMI_SEC_USER_AGENT": value}):
                self.assertFalse(sec.configured())
                with self.assertRaises(sec.NotConfigured) as error:
                    fetch_feed("SEC")
                self.assertNotIn("@", str(error.exception))
        with patch.dict(os.environ, {"GMI_SEC_USER_AGENT": TEST_AGENT}):
            self.assertTrue(sec.configured())

    def test_not_configured_does_not_request_or_count(self):
        fetch = Mock(side_effect=AssertionError("No request allowed"))
        result = collect_sources(self.db, 900, ("SEC",), fetch=fetch, now=lambda: NOW)
        self.assertEqual(result["sources"]["SEC"]["status"], "NOT_CONFIGURED")
        fetch.assert_not_called()
        state = status_sources(self.db)["sources"]["SEC"]
        self.assertEqual(state["status"], "NOT_CONFIGURED")
        self.assertIsNone(state["last_attempt_at"])
        self.assertEqual(state["request_count"], 0)
        self.assertEqual(state["consecutive_failures"], 0)

    def test_only_requested_forms_and_structured_fields(self):
        rows, warnings = parse_feed(self.payload, NOW, "SEC")
        self.assertEqual(len(rows), 6)
        self.assertEqual({row["form_type"] for row in rows}, sec.FORMS)
        self.assertEqual(rows[0]["company_name"], "TEST ONLY COMPANY A")
        self.assertEqual(rows[0]["cik"], "0000000001")
        self.assertEqual(rows[0]["form_type"], "8-K")
        self.assertEqual(rows[0]["filing_date"], "2020-11-06")
        self.assertEqual(rows[0]["acceptance_datetime"], "20201106083000")
        self.assertIsNone(rows[0]["acceptance_datetime_utc"])
        self.assertEqual(rows[2]["acceptance_datetime_utc"], "2020-11-06T13:30:00+00:00")
        for field in ("company_name", "cik", "filing_date", "url", "published_at"):
            self.assertIsNone(rows[2][field])
        self.assertTrue(warnings)
        self.assertEqual(rows[0]["fetched_at"], NOW)

    def test_accession_dedup_and_legacy_compatibility(self):
        legacy, _ = parse_feed((FIXTURES / "sample.xml").read_bytes(), NOW)
        save_news(self.db, legacy)
        before = latest_news(self.db, source_code="FED")
        rows, _ = parse_feed(self.payload, NOW, "SEC")
        self.assertEqual(save_news(self.db, rows), 5)
        self.assertEqual(save_news(self.db, rows), 0)
        self.assertEqual(latest_news(self.db, source_code="FED"), before)
        self.assertEqual(len(latest_news(self.db, source_code="SEC")), 5)
        self.assertEqual(len(latest_news(self.db)), 9)

    def test_single_metadata_request_and_agent_header(self):
        response = MagicMock()
        response.__enter__.return_value = response
        response.geturl.return_value = sec.FEED_URL
        response.read.return_value = self.payload
        current = MagicMock()
        current.__enter__.return_value = current
        current.geturl.return_value = sec.CURRENT_URL
        current.read.return_value = (FIXTURES / 'sec_current.xml').read_bytes()
        with patch.dict(os.environ, {"GMI_SEC_USER_AGENT": TEST_AGENT}), patch("market_intelligence.news.urlopen", side_effect=[response, current]) as transport:
            result = collect_sources(self.db, 300, ("SEC",), now=lambda: NOW)
            self.assertEqual(result["sources"]["SEC"]["inserted"], 9)
            self.assertEqual(result["sources"]["SEC"]["status"], "AVAILABLE")
            self.assertEqual(transport.call_count, 2)
            request = transport.call_args_list[0].args[0]
            self.assertEqual(request.full_url, sec.FEED_URL)
            self.assertEqual(request.get_header("User-agent"), TEST_AGENT)
            self.assertEqual(transport.call_args.kwargs["timeout"], 30)
            repeated = collect_sources(self.db, 300, ("SEC",), now=lambda: "2020-11-07T00:05:00+00:00")
            self.assertEqual(repeated["sources"]["SEC"]["skipped"], "waiting")
            self.assertEqual(transport.call_count, 2)
            state = status_sources(self.db)["sources"]["SEC"]
            self.assertEqual(state["request_count"], 2)
            self.assertNotIn(TEST_AGENT, json.dumps(state))

    def test_bls_403_is_unavailable_and_waits_a_day(self):
        fetch = Mock(side_effect=HTTPError("", 403, "private response", {}, None))
        collect_sources(self.db, 900, ("BLS_EMPLOYMENT",), fetch=fetch, now=lambda: NOW)
        state = status_sources(self.db)["sources"]["BLS_EMPLOYMENT"]
        self.assertEqual(state["status"], "UNAVAILABLE")
        self.assertEqual(state["next_attempt_at"], "2020-11-08T00:00:00+00:00")
        collect_sources(self.db, 900, ("BLS_EMPLOYMENT",), fetch=fetch, now=lambda: "2020-11-07T12:00:00+00:00")
        fetch.assert_called_once()
        connection = state_connection(self.db)
        with connection:
            connection.execute("UPDATE source_state SET next_attempt_at=? WHERE source_code='BLS_EMPLOYMENT'", (NOW,))
        connection.close()
        self.assertEqual(status_sources(self.db)["sources"]["BLS_EMPLOYMENT"]["next_attempt_at"], "2020-11-08T00:00:00+00:00")

    def test_sec_failure_does_not_block_existing_sources(self):
        payloads = {"FED": "sample.xml", "BLS_EMPLOYMENT": "bls.xml", "EIA": "eia.xml"}
        def fetch(code):
            if code in sec.FEEDS:
                raise HTTPError("", 403, "private contact and error page", {}, None)
            return (FIXTURES / payloads[code]).read_bytes()
        with patch.dict(os.environ, {"GMI_SEC_USER_AGENT": TEST_AGENT}):
            result = collect_sources(self.db, 900, ('FED','BLS_EMPLOYMENT','EIA','SEC'), fetch=fetch, now=lambda: NOW)
            self.assertEqual(result["sources"]["SEC"]["error"], "http_error_403")
            for code in payloads:
                self.assertGreater(result["sources"][code]["inserted"], 0)
            self.assertEqual(status_sources(self.db)["sources"]["SEC"]["status"], "UNAVAILABLE")

    def test_empty_matching_set_is_success_not_failure(self):
        payload = b"<rss><channel><title>TEST ONLY EMPTY</title></channel></rss>"
        with patch.dict(os.environ, {"GMI_SEC_USER_AGENT": TEST_AGENT}):
            result = collect_sources(self.db, 900, ("SEC",), fetch=lambda code: payload if code == "SEC_XBRL" else b'<feed xmlns="http://www.w3.org/2005/Atom"/>', now=lambda: NOW)
            self.assertEqual(result["sources"]["SEC"]["received"], 0)
            self.assertEqual(status_sources(self.db)["sources"]["SEC"]["last_success_at"], NOW)

    def test_no_proxy_and_no_redirect_following(self):
        with patch("market_intelligence.news.build_opener") as builder:
            urlopen(Mock(), 30)
            handlers = builder.call_args.args
            self.assertEqual(handlers[0].proxies, {})
            with self.assertRaises(HTTPError):
                request = Mock(full_url=sec.FEED_URL)
                handlers[1].redirect_request(request, None, 302, "", {}, "https://example.invalid/")

    def test_sec_cli_not_configured_and_filter(self):
        with redirect_stdout(io.StringIO()) as output:
            self.assertEqual(main(["--db", str(self.db), "collect", "--source", "SEC"]), 0)
        self.assertIn("NOT_CONFIGURED", output.getvalue())
        with redirect_stdout(io.StringIO()) as output:
            self.assertEqual(main(["--db", str(self.db), "latest", "--source", "SEC"]), 0)
        self.assertEqual(json.loads(output.getvalue()), [])

    def test_sec_transaction_rolls_back(self):
        from market_intelligence.news import insert_news
        def interrupted(connection, records):
            insert_news(connection, records)
            raise KeyboardInterrupt
        with patch.dict(os.environ, {"GMI_SEC_USER_AGENT": TEST_AGENT}), patch("market_intelligence.runner.insert_news", side_effect=interrupted):
            with self.assertRaises(KeyboardInterrupt):
                collect_sources(self.db, 900, ("SEC",), fetch=lambda code: self.payload, now=lambda: NOW)
        self.assertEqual(latest_news(self.db, source_code="SEC"), [])
        self.assertIsNone(status_sources(self.db)["sources"]["SEC"]["last_success_at"])
        with closing(sqlite3.connect(str(self.db))) as connection, connection:
            self.assertEqual(connection.execute("PRAGMA integrity_check").fetchone()[0], "ok")


if __name__ == "__main__":
    unittest.main()
