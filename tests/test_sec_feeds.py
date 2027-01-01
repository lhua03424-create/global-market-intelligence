import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch, Mock
from urllib.error import HTTPError
from market_intelligence import sec
from market_intelligence.news import latest_news, save_news
from market_intelligence.runner import collect_sources, status_sources, state_connection

FIXTURES = Path(__file__).parent / 'fixtures'
NOW = '2020-11-07T00:00:00+00:00'


class DualFeedTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.db = Path(temp.name) / 'news.sqlite3'
        for guard in (patch.dict(os.environ, {'GMI_SEC_USER_AGENT': 'GlobalMarketIntelligence offline@example.invalid'}),
                      patch('urllib.request.OpenerDirector.open', side_effect=AssertionError('Network forbidden'))):
            guard.start()
            self.addCleanup(guard.stop)

    def fetch(self, code):
        return (FIXTURES / ('sec_current.xml' if code == 'SEC_CURRENT' else 'sec.xml')).read_bytes()

    def test_current_fields_no_title_or_timezone_inference(self):
        rows, warnings = sec.parse_current(self.fetch('SEC_CURRENT'), NOW)
        self.assertEqual({r['form_type'] for r in rows}, sec.FORMS)
        self.assertEqual(rows[0]['filing_date'], '2020-11-06')
        self.assertEqual(rows[0]['cik'], '0000000001')
        self.assertEqual(rows[0]['form_type'], '8-K')
        self.assertTrue(warnings)
        for row in rows:
            for key in ('acceptance_datetime', 'acceptance_datetime_utc', 'company_name', 'published_at'):
                self.assertIsNone(row[key])

    def test_cross_feed_dedup_discovery_and_restart(self):
        result = collect_sources(self.db, 300, ('SEC',), fetch=self.fetch, now=lambda: NOW)['sources']['SEC']
        self.assertEqual(result['status'], 'AVAILABLE')
        self.assertEqual(result['inserted'], 9)
        self.assertEqual(result['duplicates'], 2)
        rows = latest_news(self.db, source_code='SEC')
        shared = next(r for r in rows if r['accession_number'] == '0000000001-20-000001')
        self.assertEqual(shared['discovered_feeds'], ['SEC_CURRENT', 'SEC_XBRL'])
        fetch = Mock(side_effect=AssertionError('too soon'))
        collect_sources(self.db, 300, ('SEC',), fetch=fetch, now=lambda: NOW)
        fetch.assert_not_called()
        result = collect_sources(self.db, 900, ('SEC',), fetch=self.fetch, now=lambda: '2020-11-07T00:16:00+00:00')['sources']['SEC']
        self.assertEqual(result['inserted'], 0)
        self.assertEqual(result['duplicates'], 11)

    def test_either_feed_failure_is_partial_and_cooldown_independent(self):
        for failed in sec.FEEDS:
            db = self.db.with_name(failed + '.sqlite3')
            calls = []
            def fetch(code):
                calls.append(code)
                if code == failed:
                    raise HTTPError('', 403, 'SECRET ERROR PAGE', {}, None)
                return self.fetch(code)
            result = collect_sources(db, 900, ('SEC',), fetch=fetch, now=lambda: NOW)['sources']['SEC']
            self.assertEqual(result['status'], 'PARTIAL')
            self.assertGreater(result['inserted'], 0)
            state = status_sources(db)['sources']['SEC']
            self.assertEqual(state['status'], 'PARTIAL')
            self.assertEqual(state['feeds'][failed]['next_attempt_at'], '2020-11-08T00:00:00+00:00')
            self.assertNotIn('SECRET', str(state))
            calls.clear()
            collect_sources(db, 900, ('SEC',), fetch=fetch, now=lambda: '2020-11-07T00:16:00+00:00')
            self.assertEqual(calls, [code for code in sec.FEEDS if code != failed])

    def test_existing_discoveries_and_transaction_rollback(self):
        rows, _ = sec.parse(self.fetch('SEC_XBRL'), NOW)
        save_news(self.db, rows)
        connection = state_connection(self.db)
        before = connection.execute('select count(*) from sec_discoveries').fetchone()[0]
        try:
            with connection:
                sec.insert(connection, sec.parse_current(self.fetch('SEC_CURRENT'), NOW)[0])
                raise RuntimeError('interrupted')
        except RuntimeError:
            pass
        self.assertEqual(connection.execute('select count(*) from sec_discoveries').fetchone()[0], before)
        self.assertEqual(connection.execute('pragma integrity_check').fetchone()[0], 'ok')
        connection.close()

    def test_unsafe_xml_rejected(self):
        for payload in (b'<!DOCTYPE x><feed/>', b'<feed/>', b'\x00'):
            with self.assertRaises(ValueError):
                sec.parse_current(payload, NOW)

    def test_current_first_later_xbrl_fills_missing_without_duplicate(self):
        current, _ = sec.parse_current(self.fetch('SEC_CURRENT'), NOW)
        save_news(self.db, current)
        xbrl, _ = sec.parse(self.fetch('SEC_XBRL'), NOW)
        self.assertEqual(save_news(self.db, xbrl), 4)
        shared = next(row for row in latest_news(self.db, source_code='SEC') if row['accession_number'] == current[0]['accession_number'])
        self.assertEqual(shared['company_name'], 'TEST ONLY COMPANY A')
        self.assertEqual(shared['discovered_feeds'], ['SEC_CURRENT', 'SEC_XBRL'])

    def test_legacy_schedule_migration_preserves_cooldown(self):
        conn = state_connection(self.db)
        with conn:
            conn.execute("DELETE FROM schema_migrations WHERE name='sec_dual_feed'")
            conn.execute("UPDATE source_state SET last_error='http_error_403', last_attempt_at=?, next_attempt_at='2020-11-08T00:00:00+00:00', request_count=7 WHERE source_code='SEC'", (NOW,))
        conn.close()
        fetch = Mock(side_effect=lambda code: self.fetch(code))
        collect_sources(self.db, 900, ('SEC',), fetch=fetch, now=lambda: NOW)
        self.assertEqual([call.args[0] for call in fetch.call_args_list], ['SEC_CURRENT'])
        self.assertEqual(status_sources(self.db)['sources']['SEC']['feeds']['SEC_XBRL']['request_count'], 7)
