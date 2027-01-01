import io
import json
import unittest
from unittest.mock import Mock,patch
import test_ecb_evidence
from market_intelligence import ecb_mpd as m,ecb_evidence as e,candidates
from market_intelligence.news import save_news
from market_intelligence.cli import main
from contextlib import redirect_stdout

class DiscoveryTests(unittest.TestCase):
    setUp=test_ecb_evidence.ECBEvidenceTests.setUp
    clock=test_ecb_evidence.ECBEvidenceTests.clock
    sleep=test_ecb_evidence.ECBEvidenceTests.sleep
    def listing(self):return (test_ecb_evidence.FIXTURES/'ecb_mpd_list.html').read_bytes()

    def test_exact_english_filters_and_dedup(self):
        p=m.parse_list(self.listing())
        self.assertEqual(p['discovered_count'],2);self.assertEqual(p['excluded_count'],5);self.assertEqual(p['duplicates'],1)
        self.assertEqual(p['records'][0]['publication_date'],'2024-12-12')
        self.assertIsNone(p['records'][0]['published_at'])

    def test_order_and_missing_date(self):
        import re
        data=self.listing();blocks=re.findall(b'<dt>.*?</dd>',data,re.S)
        reordered=b'<dl>'+b''.join(reversed(blocks))+b'</dl>'
        self.assertEqual(m.parse_list(data)['records'],m.parse_list(reordered)['records'])
        p=m.parse_list(data.replace(b'12 December 2024',b'Unknown date'))
        self.assertEqual(p['status'],'PARTIAL')
        self.assertTrue(any(r['publication_date'] is None for r in p['records']))

    def test_structure_and_no_pagination(self):
        with self.assertRaises(ValueError):m.parse_list(b'<html><a href="next">More</a></html>')
        self.assertEqual(m.parse_list(self.listing())['discovered_count'],2)

    def test_observed_lazy_structure_and_explicit_snippet(self):
        data=(test_ecb_evidence.FIXTURES/'ecb_mpd_lazy.html').read_bytes()
        self.assertEqual(m.parse_list(data)['status'],'PARTIAL')
        m.discover(self.db,fetcher=Mock(return_value=data),clock=self.clock)
        url=m.current_snippet(self.db,self.clock())
        self.assertEqual(url,'https://www.ecb.europa.eu/press/govcdec/mopo/2026/html/index_include.en.html')
        self.sleep(10)
        client=Mock(return_value=self.listing().replace(b'<dl>',b'').replace(b'</dl>',b''))
        r=m.discover(self.db,fetcher=client,clock=self.clock,current_year=True)
        self.assertEqual(r['inserted'],2);client.assert_called_once_with(url)

    def test_mid_stays_disabled_even_with_explicit_category(self):
        p=m.inspect_mid((test_ecb_evidence.FIXTURES/'ecb_mid.xml').read_bytes())
        self.assertEqual(p['explicit_category_matches'],1);self.assertEqual(p['received_count'],2)
        self.assertEqual(p['status'],'UNSUPPORTED');self.assertEqual(p['inserted'],0)
        observed=m.inspect_mid((test_ecb_evidence.FIXTURES/'ecb_mid_other.xml').read_bytes())
        self.assertEqual(observed['explicit_category_matches'],0)
        self.assertEqual(observed['status'],'UNSUPPORTED')

    def test_separate_store_and_original_url_no_duplicate_event(self):
        before=self.db.read_bytes()
        r=m.discover(self.db,fetcher=Mock(return_value=self.listing()),clock=self.clock)
        self.assertEqual(r['inserted'],2);self.assertEqual(before,self.db.read_bytes())
        rows=candidates.read_records(self.db)
        self.assertEqual(sum(m.canonical(x['url'])==m.canonical(self.row['url']) for x in rows),1)
        self.assertTrue(next(x for x in rows if x['id']==self.row['id'])['ecb_discovery_reference'])
        self.assertEqual(len([r for r in e.existing(self.db) if e.supported(r)]),2)
        self.assertEqual(len(candidates.build(rows,test_ecb_evidence.NOW)[0]),2)

    def test_plan_zero_requests_and_persisted_backoff(self):
        with redirect_stdout(io.StringIO()):self.assertEqual(main(['--db',str(self.db),'ecb-discover','--plan']),0)
        self.assertFalse(m.db_path(self.db).exists())
        client=Mock(return_value=self.listing());m.discover(self.db,fetcher=client,clock=self.clock)
        self.assertEqual(m.discover(self.db,fetcher=client,clock=self.clock)['status'],'BACKOFF')
        self.assertEqual(client.call_count,1)
        self.sleep(1800)
        self.assertEqual(m.discover(self.db,fetcher=client,clock=self.clock)['duplicates'],3)

    def test_denial_stops_future_requests(self):
        from urllib.error import HTTPError
        client=Mock(side_effect=HTTPError(m.LIST_URL,403,'secret',{},io.BytesIO(b'secret')))
        r=m.discover(self.db,fetcher=client,clock=self.clock)
        self.assertEqual(r['http_status'],403);self.sleep(1800)
        self.assertEqual(m.discover(self.db,fetcher=client,clock=self.clock)['status'],'BLOCKED_BY_UPSTREAM')
        self.assertEqual(client.call_count,1)

    def test_corrupt_optional_store_does_not_stop_existing_candidates(self):
        m.db_path(self.db).write_bytes(b'not a database')
        rows=candidates.read_records(self.db)
        self.assertEqual(rows[0]['ecb_discovery_status'],'discovery_store_unavailable')
        self.assertEqual(len(candidates.build(rows,test_ecb_evidence.NOW)[0]),1)
