import copy
import io
import json
import tempfile
import unittest
from pathlib import Path
from datetime import datetime,timedelta
from unittest.mock import Mock,patch
from urllib.error import HTTPError
from market_intelligence import ecb_evidence as e,candidates,analysis
from market_intelligence.news import save_news
from market_intelligence.ofac_transport import NetworkFailure

FIXTURES=Path(__file__).parent/'fixtures'
URL='https://www.ecb.europa.eu/press/pr/date/2024/html/ecb.mp241212~testonly.en.html'
NOW='2026-11-25T04:00:00+00:00'


class ECBEvidenceTests(unittest.TestCase):
    def setUp(self):
        directory=tempfile.TemporaryDirectory();self.addCleanup(directory.cleanup)
        self.db=Path(directory.name)/'news.sqlite3'
        self.row=dict(id='ecb-test',title=e.TITLE,url=URL,source_code='ECB',source_name='TEST ONLY ECB',
            source_feed_url='https://www.ecb.europa.eu/rss/press.html',source_guid=None,
            published_at=NOW,published_at_raw=None,fetched_at=NOW,country_region='EURO_AREA',category='central_bank')
        save_news(self.db,[self.row]);self.payload=(FIXTURES/'ecb_decision_maintain.html').read_bytes()
        self.at=datetime.fromisoformat(NOW)
        blocker=patch('urllib.request.OpenerDirector.open',side_effect=AssertionError('No network'))
        blocker.start();self.addCleanup(blocker.stop)
    def clock(self):return self.at.isoformat()
    def sleep(self,seconds):self.at+=timedelta(seconds=seconds)
    def refresh(self,client=None,**kwargs):return e.refresh(self.db,fetcher=client or Mock(return_value=self.payload),clock=self.clock,sleeper=self.sleep,**kwargs)

    def test_three_rates_maintain_citations_and_unknowns(self):
        p=e.parse(self.payload,URL);d=p['evidence']
        self.assertEqual([d['rates'][k]['value'] for k in e.RATE_NAMES],[2,2.15,2.4])
        for r in d['rates'].values():
            self.assertEqual(r['action'],'maintain');self.assertEqual(r['unit'],'percent')
            self.assertIsNone(r['basis_points']);self.assertIsNone(r['effective_date'])
            self.assertEqual(r['citations'][0]['url'],URL)
        self.assertIsNone(d['vote']);self.assertIsNone(d['meeting_date'])
        self.assertTrue(d['APP']);self.assertTrue(d['PEPP']);self.assertTrue(d['inflation_assessment'])
        self.assertEqual(p['status'],'PARTIAL')

    def test_lower_explicit_bp_effective(self):
        d=e.parse((FIXTURES/'ecb_decision_lower.html').read_bytes(),URL)['evidence']
        for r in d['rates'].values():
            self.assertEqual(r['action'],'decrease');self.assertEqual(r['basis_points'],25)
            self.assertEqual(r['effective_date'],'2024-12-18')

    def test_distinct_actions(self):
        d=e.parse((FIXTURES/'ecb_decision_mixed.html').read_bytes(),URL)['evidence']
        self.assertEqual([d['rates'][k]['action'] for k in e.RATE_NAMES],['decrease','maintain','increase'])

    def test_times_dst_and_missing(self):
        self.assertEqual(e.official_time('2026-01-28','14:15 CET')['utc'],'2026-01-28T13:15:00+00:00')
        self.assertEqual(e.official_time('2026-10-28','14:15 CET')['utc'],'2026-10-28T13:15:00+00:00')
        self.assertEqual(e.official_time('2026-07-28','14:15 CEST')['utc'],'2026-07-28T12:15:00+00:00')
        self.assertIsNone(e.official_time('2026-07-28','14:15 CET')['utc'])
        self.assertIsNone(e.official_time('2026-03-29','02:30 CET')['utc'])
        d=e.parse(self.payload.replace(b'<p>14:15 CET</p>',b''),URL)['evidence']
        self.assertIsNone(d['official_time']['utc'])

    def test_template_and_scope(self):
        with self.assertRaises(ValueError):e.parse(self.payload.replace(b'article',b'main'),URL)
        self.assertEqual(e.parse(self.payload.replace(e.TITLE.encode(),b'Press conference'),URL)['status'],e.UNSUPPORTED)
        self.assertFalse(e.supported(dict(self.row,title='Speech')))
        for url in (URL.replace('https','http'),URL+'?x=1',URL.replace('www.ecb.europa.eu','evil.invalid')):self.assertFalse(e.valid_url(url))

    def test_duplicate_nonmaterial_and_revision(self):
        self.assertEqual(self.refresh()['inserted'],1);self.sleep(1800)
        changed=self.payload.replace(b'Test navigation',b'Other navigation').replace(b'Cookie test text',b'Other cookie').replace(b'Governing Council',b'Governing   Council')
        self.assertEqual(self.refresh(Mock(return_value=changed))['duplicates'],1);self.sleep(1800)
        changed=self.payload.replace(b'2.00%',b'1.75%')
        self.assertEqual(self.refresh(Mock(return_value=changed))['revised'],1)
        versions=e.read(self.db)['versions'];self.assertEqual(len(versions),2)
        self.assertEqual(versions[0]['first_fetched_at'],versions[1]['first_fetched_at'])

    def test_stable_order(self):
        import re
        parts=re.findall(b'<p>.*?</p>',self.payload)
        changed=self.payload
        for i,p in enumerate(parts):changed=changed.replace(p,('TOKEN%d'%i).encode())
        for i,p in enumerate(reversed(parts)):changed=changed.replace(('TOKEN%d'%i).encode(),p)
        self.assertEqual(e.parse(changed,URL)['evidence_input_hash'],e.parse(self.payload,URL)['evidence_input_hash'])

    def test_no_forecast_as_action(self):
        d=e.parse(self.payload.replace(b'decided to keep',b'expects it may keep'),URL)['evidence']
        for r in d['rates'].values():self.assertIsNone(r['value']);self.assertEqual(r['action'],'unknown')

    def test_plan_zero_network_and_original_unchanged(self):
        save_news(self.db,[dict(self.row,id='other',title='Speech',url=URL+'x')])
        before=self.db.read_bytes();p=e.plan(self.db,5,self.clock())
        self.assertEqual(p['unsupported_count'],1);self.assertFalse(e.db_path(self.db).exists())
        self.refresh();self.assertEqual(before,self.db.read_bytes())

    def test_retry_and_restart_backoff(self):
        client=Mock(side_effect=NetworkFailure('connect_timeout','connect'))
        self.assertEqual(self.refresh(client,max_requests=1)['request_count'],1)
        self.assertEqual(self.refresh(client)['request_count'],0)
        self.sleep(30)
        self.assertEqual(self.refresh(client)['request_count'],2)
        self.assertEqual(client.call_count,3)
        self.assertEqual(self.refresh(client)['request_count'],0)

    def test_denials_and_certificate_stop(self):
        for error in (HTTPError(URL,403,'secret',{},io.BytesIO(b'secret')),HTTPError(URL,429,'secret',{},io.BytesIO(b'secret')),NetworkFailure('certificate_invalid','tls_handshake')):
            with self.subTest(error=type(error).__name__):
                target=e.db_path(self.db)
                if target.exists():target.unlink()
                client=Mock(side_effect=error);r=self.refresh(client)
                self.assertEqual(r['request_count'],1);self.assertEqual(self.refresh(client)['request_count'],0)
                self.assertNotIn('secret',json.dumps(e.read(self.db)))

    def test_candidate_attachment_available_for_ai_projection(self):
        before=candidates.build(candidates.read_records(self.db),NOW)[0][0]
        ai_before=analysis.prepare(before)
        self.refresh()
        after=candidates.build(candidates.read_records(self.db),NOW)[0][0]
        self.assertTrue(after['evidence'][0]['ecb_evidence'])
        self.assertTrue(after['evidence_input_hash'])
        self.assertNotIn('ecb_official_evidence',ai_before)
        self.assertIn('ecb_official_evidence',analysis.prepare(after))
        self.assertTrue(after['evidence'][0]['ecb_enhanced_references'])

    def test_group_action_and_negative_rates(self):
        data=self.payload.replace(b'<p>The Governing Council decided',b'<p>The Governing Council decided to lower the three key ECB interest rates by 25 basis points.</p><p>The Governing Council decided',1)
        # Remove the conflicting maintain wording in the rate-value sentence.
        data=data.replace(b'decided to keep the interest rates',b'announced the interest rates').replace(b'unchanged at',b'at').replace(b'2.00%',b'-0.50%')
        d=e.parse(data,URL)['evidence']
        self.assertEqual(d['rates']['deposit_facility']['value'],-0.5)
        for r in d['rates'].values():self.assertEqual(r['action'],'decrease');self.assertEqual(r['basis_points'],25)

    def test_lock_and_parse_failure(self):
        from market_intelligence.runner import collector_lock,AlreadyRunning
        with collector_lock(e.db_path(self.db)):
            with self.assertRaises(AlreadyRunning):self.refresh()
        report=self.refresh(Mock(return_value=b'<html>Changed template</html>'))
        self.assertEqual(report['failed_count'],1)
        self.assertEqual(report['results'][0]['error_type'],'page_parse_error')
        self.assertEqual(report['results'][0]['http_status'],200)

    def test_synthetic_main_template(self):
        for day,values,action in [('20261029',[2.5,2.65,2.9],'maintain'),('20260910',[2.5,2.65,2.9],'increase'),('20260723',[2.25,2.4,2.65],'maintain')]:
            data=(FIXTURES/('ecb_template_'+day+'.html')).read_bytes()
            d=e.parse(data,URL)['evidence']
            self.assertEqual([r['value'] for r in d['rates'].values()],values)
            self.assertTrue(all(r['action']==action for r in d['rates'].values()))
            self.assertIsNone(d['official_time']['utc'])
            self.assertIsNone(d['vote']);self.assertTrue(d['APP']);self.assertTrue(d['PEPP'])
            self.assertFalse(any('Reproduction is permitted' in p for p in d['statement_body']))
            if action=='increase':
                self.assertTrue(all(r['basis_points']==25 and r['effective_date']=='2026-09-16' for r in d['rates'].values()))

    def test_reparse_preserves_failed_request_and_ai_input_boundary(self):
        # Simulate the original parser rejecting the returned body, then replay locally.
        payload=(FIXTURES/'ecb_template_20261029.html').read_bytes()
        with patch.object(e,'parse',side_effect=ValueError('old template')):
            self.refresh(Mock(return_value=payload))
        requests=copy.deepcopy(e.read(self.db)['requests'])
        result=e.reparse_response(self.db,URL,payload)
        self.assertEqual(result['request_count'],0);self.assertEqual(result['change'],'inserted')
        self.assertEqual(e.read(self.db)['requests'],requests)
        self.assertEqual(e.reparse_response(self.db,URL,payload)['change'],'duplicates')
