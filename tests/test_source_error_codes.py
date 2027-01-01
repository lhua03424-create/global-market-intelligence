"""Offline checks that a failed source keeps a diagnosable reason code.

The state database stores only the code, never page content, so a code that
covers several different faults makes the next attempt undiagnosable.
"""
import unittest

from market_intelligence import list_pages, news, runner
from market_intelligence.sources import SOURCES


def source(code):
    return SOURCES[code]


class ErrorCodeTests(unittest.TestCase):
    def test_disabled_source_reports_blocked_not_configuration(self):
        # OPEC and BLS carry disabled_reason; parsing them must not look like a
        # broken feed, which is what a generic ValueError used to report.
        for code in ('OPEC', 'BLS'):
            with self.assertRaises(news.BlockedSource) as caught:
                news.parse_feed(b'<rss><channel/></rss>', '2026-12-09T00:00:00+00:00', code)
            self.assertEqual(runner.safe_error(caught.exception), 'blocked_by_upstream')

    def test_missing_container_and_missing_links_are_distinct(self):
        empty = b'<html><body><p>no list here</p></body></html>'
        with self.assertRaises(list_pages.ListingError) as caught:
            list_pages.parse(empty, '2026-12-09T00:00:00+00:00', source('TREASURY'))
        self.assertEqual(caught.exception.code, 'listing_structure_missing')

        # Containers exist but the item links no longer match the URL pattern.
        page = b'<html><body><div class="views-row"><a href="/news/press-releases/">x</a></div></body></html>'
        with self.assertRaises(list_pages.ListingError) as caught:
            list_pages.parse(page, '2026-12-09T00:00:00+00:00', source('TREASURY'))
        self.assertEqual(caught.exception.code, 'listing_links_missing')
        self.assertEqual(runner.safe_error(caught.exception), 'listing_links_missing')

    def test_malformed_feed_still_reports_configuration(self):
        import xml.etree.ElementTree as ET
        with self.assertRaises((ValueError, ET.ParseError)) as caught:
            news.parse_feed(b'<rss><channel><item>', '2026-12-09T00:00:00+00:00', 'FED')
        self.assertEqual(runner.safe_error(caught.exception), 'invalid_feed_or_configuration')

    def test_every_code_is_a_plain_lowercase_token(self):
        import re
        for error in (news.BlockedSource('BLS'), list_pages.ListingError('listing_structure_missing', 'x')):
            code = runner.safe_error(error)
            self.assertRegex(code, re.compile(r'\A[a-z0-9_]{1,64}\Z'))

    def test_a_code_that_is_not_a_token_falls_back(self):
        class Bad(list_pages.ListingError):
            pass
        bad = Bad('x', 'message')
        bad.code = 'has spaces'
        self.assertEqual(runner.safe_error(bad), 'invalid_feed_or_configuration')


if __name__ == '__main__':
    unittest.main()
