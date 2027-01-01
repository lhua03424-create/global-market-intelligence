import io
import os
import tempfile
import unittest
from contextlib import redirect_stdout, redirect_stderr
from pathlib import Path
from unittest.mock import patch, MagicMock
from urllib.error import URLError
import xml.etree.ElementTree as ET

from market_intelligence.cli import main
from market_intelligence.news import fetch_feed, latest_news, parse_feed, save_news, FEED_URL, MAX_BYTES

FIXTURE = Path(__file__).parent / "fixtures" / "sample.xml"
FETCHED = "2020-11-04T00:00:00+00:00"  # Synthetic test clock only.


class NewsTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.db = Path(self.temp.name) / "news.sqlite3"
        self.payload = FIXTURE.read_bytes()
        blocker = patch("urllib.request.OpenerDirector.open", side_effect=AssertionError("Network forbidden in tests"))
        blocker.start()
        self.addCleanup(blocker.stop)
        environment = patch.dict(os.environ, {"GMI_SEC_USER_AGENT": ""})
        environment.start()
        self.addCleanup(environment.stop)

    def test_fields_dates_and_invalid_item(self):
        records, warnings = parse_feed(self.payload, FETCHED)
        self.assertEqual(len(records), 5)
        self.assertEqual(len(warnings), 3)
        self.assertEqual(records[0]["published_at"], "2020-11-02T19:00:00+00:00")
        self.assertEqual(records[0]["fetched_at"], FETCHED)
        self.assertEqual(records[0]["source_guid"], "test-a")
        self.assertTrue(records[0]["source_name"])
        self.assertEqual(len(records[0]["id"]), 64)
        self.assertIsNone(records[3]["published_at"])
        self.assertEqual(records[4]["published_at_raw"], "not-a-date")

    def test_persistence_dedup_and_order(self):
        records, _ = parse_feed(self.payload, FETCHED)
        self.assertEqual(save_news(self.db, records), 4)
        newer, _ = parse_feed(self.payload, "2020-11-05T00:00:00+00:00")
        self.assertEqual(save_news(self.db, newer), 0)
        result = latest_news(self.db, 2)
        self.assertEqual([r["title"] for r in result], ["TEST ONLY B", "TEST ONLY A"])
        self.assertEqual(result[0]["fetched_at"], FETCHED)

    def test_empty_database_and_invalid_limit(self):
        self.assertEqual(latest_news(self.db), [])
        for limit in (0, -1, 1001):
            with self.assertRaises(ValueError):
                latest_news(self.db, limit)

    def test_bad_xml_and_unknown_timezone(self):
        for payload in (b"<broken", b"<html/>", b'<!DOCTYPE rss><rss/>'):
            with self.assertRaises((ValueError, ET.ParseError)):
                parse_feed(payload, FETCHED)
        payload = self.payload.replace(b"Mon, 02 Nov 2020 14:00:00 -0500", b"Mon, 02 Nov 2020 14:00:00")
        records, _ = parse_feed(payload, FETCHED)
        self.assertIsNone(records[0]["published_at"])

    def test_cli_collect_and_latest_offline(self):
        with patch("market_intelligence.cli.fetch_feed", return_value=self.payload), redirect_stdout(io.StringIO()) as out:
            self.assertEqual(main(["--db", str(self.db), "collect", "--source", "FED"]), 0)
            self.assertIn('"inserted": 4', out.getvalue())
        with redirect_stdout(io.StringIO()) as out:
            self.assertEqual(main(["--db", str(self.db), "latest", "--limit", "1"]), 0)
            self.assertIn("TEST ONLY B", out.getvalue())

    def test_network_failure_preserves_data(self):
        records, _ = parse_feed(self.payload, FETCHED)
        save_news(self.db, records)
        with patch("market_intelligence.cli.fetch_feed", side_effect=URLError("offline")), redirect_stderr(io.StringIO()), redirect_stdout(io.StringIO()):
            self.assertEqual(main(["--db", str(self.db), "collect"]), 1)
        self.assertEqual(len(latest_news(self.db)), 4)

    def test_empty_feed_rejected_without_news(self):
        with patch("market_intelligence.cli.fetch_feed", return_value=b"<rss><channel/></rss>"), redirect_stderr(io.StringIO()), redirect_stdout(io.StringIO()):
            self.assertEqual(main(["--db", str(self.db), "collect"]), 1)
        self.assertEqual(latest_news(self.db), [])

    def test_fetch_timeout_size_and_final_url(self):
        response = MagicMock()
        response.__enter__.return_value = response
        response.geturl.return_value = FEED_URL
        response.read.return_value = self.payload
        with patch("market_intelligence.news.urlopen", return_value=response) as opener:
            self.assertEqual(fetch_feed(), self.payload)
            self.assertEqual(opener.call_args.kwargs["timeout"], 30)
            response.read.assert_called_once_with(MAX_BYTES + 1)
            response.read.return_value = b"x" * (MAX_BYTES + 1)
            with self.assertRaises(ValueError):
                fetch_feed()
            response.geturl.return_value = "https://example.invalid/feed"
            with self.assertRaises(ValueError):
                fetch_feed()


if __name__ == "__main__":
    unittest.main()
