import json
import os
import ssl
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.error import HTTPError, URLError
from market_intelligence import revisions
from market_intelligence.news import connect, fetch_feed, latest_news, parse_feed, save_news, tls_context
from market_intelligence.runner import collect_sources, status_sources, safe_error
from market_intelligence.sources import SOURCES, NEW_SOURCES

FIXTURES = Path(__file__).parent / 'fixtures'
NOW = '2020-11-07T00:00:00+00:00'
LATER = '2020-11-08T00:00:00+00:00'


def sample(code):
    suffix = 'html' if SOURCES[code].format == 'html' else 'xml'
    return (FIXTURES / (code.lower()+'.'+suffix)).read_bytes()


class Phase6Tests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.db = Path(temp.name) / 'news.sqlite3'
        for guard in (patch('urllib.request.OpenerDirector.open', side_effect=AssertionError('Real network forbidden')),
                      patch.dict(os.environ, {'GMI_SEC_USER_AGENT': ''})):
            guard.start()
            self.addCleanup(guard.stop)

    def test_seven_registry_entries_and_six_parsers(self):
        self.assertEqual(len(NEW_SOURCES), 7)
        for code in NEW_SOURCES:
            if code == 'OPEC':
                with self.assertRaises(ValueError):
                    parse_feed((FIXTURES/'opec_blocked.html').read_bytes(), NOW, code)
                continue
            rows, _ = parse_feed(sample(code), NOW, code)
            self.assertTrue(rows)
            for row in rows:
                for field in ('id','title','url','source_name','source_code','country_region','category','fetched_at'):
                    self.assertTrue(row[field])
                self.assertEqual(row['country_region'], SOURCES[code].country_region)
                self.assertEqual(row['fetched_at'], NOW)
            if SOURCES[code].format == 'html':
                self.assertIsNone(rows[0]['published_at'])
                self.assertTrue(rows[0]['published_at_raw'])
            else:
                self.assertEqual(rows[0]['published_at'], '2020-11-06T00:00:00+00:00')
                self.assertIsNone(rows[1]['published_at'])

    def test_first_duplicate_update_withdrawal_all_active_new_sources(self):
        for code in NEW_SOURCES:
            if code == 'OPEC':
                continue
            rows, _ = parse_feed(sample(code), NOW, code)
            original = rows[0]
            self.assertEqual(save_news(self.db, [original]), 1)
            repeated = dict(original, fetched_at=LATER)
            count = save_news(self.db, [repeated])
            self.assertEqual((count, count.revised, count.withdrawn), (0,0,0))
            changed = dict(repeated, title='Updated metadata')
            self.assertEqual(save_news(self.db, [changed]).revised, 1)
            withdrawn = dict(changed, withdrawal_evidence='[WITHDRAWN]')
            self.assertEqual(save_news(self.db, [withdrawn]).withdrawn, 1)
            self.assertEqual(save_news(self.db, [withdrawn]).withdrawn, 0)
            row = next(r for r in latest_news(self.db, source_code=code) if r['id'] == original['id'])
            self.assertEqual(row['first_seen_at'], NOW)
            self.assertEqual(row['last_seen_at'], LATER)
            self.assertEqual(row['record_status'], 'withdrawn')
            conn = connect(self.db)
            history = revisions.history(conn, row['id'])
            conn.close()
            self.assertEqual([v['change_type'] for v in history], ['first_seen','updated','withdrawn'])
            self.assertEqual(history[0]['snapshot']['title'], original['title'])

    def test_explicit_label_and_absence_are_distinct(self):
        rows,_ = parse_feed(sample('BOJ'), NOW, 'BOJ')
        save_news(self.db, rows)
        save_news(self.db, [dict(rows[0],fetched_at=LATER)])
        self.assertTrue(all(r['record_status']=='active' for r in latest_news(self.db)))
        marked,_ = parse_feed(sample('BOJ').replace(b'TEST ONLY announcement', b'[WITHDRAWN] TEST ONLY announcement'), LATER, 'BOJ')
        self.assertEqual(save_news(self.db, marked).withdrawn, 1)

    def test_metadata_summary_change_is_revision(self):
        rows,_ = parse_feed(sample('BEA'),NOW,'BEA')
        save_news(self.db,rows)
        changed,_ = parse_feed(sample('BEA').replace(b'original metadata',b'corrected metadata'),LATER,'BEA')
        result=save_news(self.db,changed)
        self.assertEqual((result,result.revised), (0,1))

    def test_blocked_opec_zero_network_and_visible_reason(self):
        fetch=Mock(side_effect=AssertionError('OPEC must not request'))
        result=collect_sources(self.db,900,('OPEC',),fetch=fetch,now=lambda:NOW)
        fetch.assert_not_called()
        state=status_sources(self.db)['sources']['OPEC']
        self.assertEqual(state['health'],'blocked_by_upstream')
        self.assertEqual(state['status'],'UNAVAILABLE')
        self.assertEqual(state['request_count'],0)
        self.assertIsNone(state['next_attempt_at'])
        with self.assertRaises(ValueError): fetch_feed('OPEC')

    def test_failure_isolation_status_and_per_source_minimum(self):
        def fetch(code):
            if code=='TREASURY': raise URLError(TimeoutError())
            return sample(code)
        result=collect_sources(self.db,300,NEW_SOURCES,fetch=fetch,now=lambda:NOW)['sources']
        self.assertEqual(result['TREASURY']['error'],'request_timeout')
        for code in ('OFAC','CFTC','ECB','BOJ','BEA'):
            self.assertGreater(result[code]['inserted'],0)
        states=status_sources(self.db)['sources']
        self.assertEqual(states['TREASURY']['status'],'UNAVAILABLE')
        self.assertEqual(states['OFAC']['next_attempt_at'],'2020-11-07T00:30:00+00:00')
        self.assertEqual(states['BEA']['next_attempt_at'],'2020-11-07T00:17:00+00:00')
        for field in ('last_attempt_at','last_success_at','health','last_error','consecutive_failures','next_attempt_at'):
            self.assertIn(field,states['TREASURY'])

    def test_403_429_backoff_restart_and_redacted_errors(self):
        for code,status,expected in [('OFAC',403,'2020-11-08T00:00:00+00:00'),('ECB',429,'2020-11-07T02:00:00+00:00')]:
            fetch=Mock(side_effect=HTTPError('',status,'PRIVATE PAGE',{'Retry-After':'7200'},None))
            collect_sources(self.db,900,(code,),fetch=fetch,now=lambda:NOW)
            state=status_sources(self.db)['sources'][code]
            self.assertEqual(state['next_attempt_at'],expected)
            self.assertEqual(state['http_status'],status)
            self.assertNotIn('PRIVATE',json.dumps(state))
            collect_sources(self.db,900,(code,),fetch=fetch,now=lambda:NOW)
            fetch.assert_called_once()

    def test_transaction_rollback_versions_and_news(self):
        conn=connect(self.db)
        rows,_=parse_feed(sample('ECB'),NOW,'ECB')
        with self.assertRaises(RuntimeError):
            with conn:
                revisions.insert(conn,rows)
                raise RuntimeError('interrupted')
        for table in ('news','news_tracking','news_versions'):
            self.assertEqual(conn.execute('SELECT count(*) FROM '+table).fetchone()[0],0)
        self.assertEqual(conn.execute('pragma integrity_check').fetchone()[0],'ok')
        conn.close()

    def test_html_error_page_is_not_success(self):
        for code in ('TREASURY','OFAC','CFTC'):
            with self.assertRaises(ValueError): parse_feed(b'<html>Access denied</html>',NOW,code)

    def test_tls_is_verified_and_failure_is_safe(self):
        context=tls_context()
        self.assertEqual(context.verify_mode,ssl.CERT_REQUIRED)
        self.assertTrue(context.check_hostname)
        self.assertEqual(safe_error(URLError(ssl.SSLCertVerificationError())), 'tls_certificate_verification_failed')

    def test_revision_counters_do_not_count_as_duplicates(self):
        collect_sources(self.db,900,('BOJ',),fetch=lambda c:sample(c),now=lambda:NOW)
        changed=sample('BOJ').replace(b'TEST ONLY announcement',b'[WITHDRAWN] TEST ONLY announcement')
        result=collect_sources(self.db,900,('BOJ',),fetch=lambda c:changed,now=lambda:LATER)['sources']['BOJ']
        self.assertEqual((result['received'],result['inserted'],result['duplicates'],result['withdrawn']),(2,0,1,1))

    def test_repeated_link_in_one_snapshot_does_not_churn_history(self):
        rows,_=parse_feed(sample('BOJ'),NOW,'BOJ')
        repeated=[rows[0],dict(rows[0],title='Older entry for same URL')]
        self.assertEqual(save_news(self.db,repeated),1)
        result=save_news(self.db,repeated)
        self.assertEqual((result,result.revised),(0,0))
        self.assertEqual(latest_news(self.db)[0]['revision_count'],0)

    def test_treasury_stops_after_three_persisted_failures(self):
        fetch=Mock(side_effect=URLError(TimeoutError()))
        for day in (7,8,9,10):
            collect_sources(self.db,900,('TREASURY',),fetch=fetch,now=lambda day=day:'2020-11-{:02d}T00:00:00+00:00'.format(day))
        self.assertEqual(fetch.call_count,3)
        state=status_sources(self.db)['sources']['TREASURY']
        self.assertEqual(state['health'],'retry_exhausted')
        self.assertIsNone(state['next_attempt_at'])
