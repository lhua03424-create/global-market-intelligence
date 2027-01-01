import copy
import io
import json
import tempfile
import unittest
from pathlib import Path
from datetime import datetime,timedelta
from unittest.mock import Mock,patch
from urllib.error import HTTPError
from market_intelligence import fed_evidence as f,candidates,analysis
from market_intelligence.news import save_news
from market_intelligence.ofac_transport import NetworkFailure

FIXTURES=Path(__file__).parent/'fixtures'
URL='https://www.federalreserve.gov/newsevents/pressreleases/monetary20250129a.htm'
NOW='2026-11-25T04:00:00+00:00'


class FedEvidenceTests(unittest.TestCase):
    def setUp(self):
        directory=tempfile.TemporaryDirectory();self.addCleanup(directory.cleanup)
        self.db=Path(directory.name)/'news.sqlite3'
        self.row=dict(id='fed-test',title=f.TITLE,url=URL,source_code='FED',source_name='TEST ONLY FED',
            source_feed_url='https://www.federalreserve.gov/feeds/press_all.xml',source_guid=None,
            published_at=NOW,published_at_raw=None,fetched_at=NOW,country_region='US',category='central_bank')
        save_news(self.db,[self.row]);self.payload=(FIXTURES/'fed_statement_maintain.html').read_bytes()
        self.at=datetime.fromisoformat(NOW)
        blocker=patch('urllib.request.OpenerDirector.open',side_effect=AssertionError('No network'))
        blocker.start();self.addCleanup(blocker.stop)
    def clock(self):return self.at.isoformat()
    def sleep(self,seconds):self.at+=timedelta(seconds=seconds)
    def run_refresh(self,client=None,**kwargs):return f.refresh(self.db,fetcher=client or Mock(return_value=self.payload),clock=self.clock,sleeper=self.sleep,**kwargs)

    def test_explicit_maintain_rates_citations_policy_and_votes(self):
        p=f.parse(self.payload,URL);e=p['evidence']
        self.assertEqual(e['target_range']['lower'],4.25);self.assertEqual(e['target_range']['upper'],4.5)
        self.assertEqual(e['rate_action'],'maintain');self.assertEqual(e['release_timezone'],'EST')
        self.assertEqual(e['vote']['for_members'],['Test Alpha','Test Beta','Test Gamma'])
        self.assertEqual(e['vote']['result'],'no_dissent_reported');self.assertTrue(e['balance_sheet_policy'])
        self.assertEqual(e['implementation_note_links'],[URL.replace('a.htm','a1.htm')])
        self.assertEqual(e['target_range']['citation']['url'],URL)

    def test_raise_and_lower_dissent_and_effective_date(self):
        up=f.parse((FIXTURES/'fed_statement_raise.html').read_bytes(),URL)['evidence']
        down=f.parse((FIXTURES/'fed_statement_lower.html').read_bytes(),URL)['evidence']
        self.assertEqual((up['rate_action'],up['target_range']['lower']),('increase',5.25))
        self.assertEqual(up['effective_time']['date'],'2023-07-27')
        self.assertEqual((down['rate_action'],down['target_range']['upper']),('decrease',5))
        self.assertEqual(down['vote']['against_members'],['Test Gamma'])
        self.assertEqual(down['vote']['result'],'dissent')

    def test_missing_time_no_inferred_meeting_and_no_expected_action(self):
        data=(FIXTURES/'fed_statement_raise.html').read_bytes().replace(b'For release at 2:00 p.m. EDT',b'For immediate release')
        # No inferred action for a conditional expectation.
        data=data.replace(b'The Committee decided to raise',b'The Committee expects to raise')
        e=f.parse(data,URL)['evidence']
        self.assertIsNone(e['release_timezone']);self.assertIsNone(e['meeting_date'])
        self.assertEqual(e['rate_action'],'unknown')
        self.assertIsNone(e['target_range'])

    def test_dissent_in_separate_paragraph(self):
        data=(FIXTURES/'fed_statement_lower.html').read_bytes().replace(b'. Voting against',b'.</p><p>Voting against')
        vote=f.parse(data,URL)['evidence']['vote']
        self.assertEqual(vote['result'],'dissent');self.assertEqual(vote['against_members'],['Test Gamma'])

    def test_template_change_and_unsupported_document(self):
        with self.assertRaises(ValueError):f.parse(self.payload.replace(b'id="article"',b'id="different"'),URL)
        self.assertEqual(f.parse(self.payload.replace(f.TITLE.encode(),b'Minutes of the FOMC'),URL)['status'],f.UNSUPPORTED)
        self.assertFalse(f.supported(dict(self.row,title='Federal Reserve announces approval')))
        for value in (URL.replace('https','http'),URL+'?x=1',URL.replace('www.federalreserve.gov','evil.invalid')):
            self.assertFalse(f.valid_url(value))

    def test_duplicate_revision_first_time_and_nonmaterial_changes(self):
        first=self.run_refresh();self.assertEqual(first['inserted'],1)
        self.sleep(1800)
        variant=self.payload.replace(b'Navigation must not enter evidence',b'changed navigation').replace(b'The Committee',b'The   Committee')
        self.assertEqual(self.run_refresh(Mock(return_value=variant))['duplicates'],1)
        self.sleep(1800)
        revised=self.payload.replace(b'4-1/4 to 4-1/2',b'4 to 4-1/4')
        self.assertEqual(self.run_refresh(Mock(return_value=revised))['revised'],1)
        versions=f.read(self.db)['versions'];self.assertEqual(len(versions),2)
        self.assertEqual(versions[0]['first_fetched_at'],versions[1]['first_fetched_at'])

    def test_body_sorting_stable(self):
        a=b'<p>The Committee will continue reducing its holdings of Treasury securities and agency mortgage-backed securities.</p>'
        b=b'<p>Voting for the monetary policy action were Test Alpha, Chair; Test Beta, Vice Chair; and Test Gamma.</p>'
        data=self.payload.replace(a,b'PLACEHOLDER').replace(b,a).replace(b'PLACEHOLDER',b)
        self.assertEqual(f.parse(data,URL)['evidence_input_hash'],f.parse(self.payload,URL)['evidence_input_hash'])

    def test_plan_no_writes_unsupported_no_requests(self):
        save_news(self.db,[dict(self.row,id='other',title='Minutes of the FOMC',url=URL.replace('a.htm','b.htm'))])
        before=self.db.read_bytes();plan=f.plan(self.db,5,self.clock())
        self.assertEqual(plan['unsupported_count'],1);self.assertFalse(f.db_path(self.db).exists())
        report=self.run_refresh();self.assertEqual(report['request_count'],1);self.assertEqual(report['unsupported_count'],1)
        self.assertEqual(before,self.db.read_bytes())

    def test_retry_persisted_limit_and_restart(self):
        client=Mock(side_effect=NetworkFailure('connect_timeout','connect'))
        self.assertEqual(self.run_refresh(client,max_requests=1)['request_count'],1)
        self.assertEqual(self.run_refresh(client)['request_count'],0)
        self.sleep(30)
        self.assertEqual(self.run_refresh(client)['request_count'],2)
        self.sleep(100000)
        self.assertEqual(self.run_refresh(client)['request_count'],0)

    def test_http_and_certificate_block_immediately(self):
        for code in (403,429):
            with self.subTest(code=code):
                path=Path(self.db.parent)/(str(code)+'.sqlite3');save_news(path,[self.row])
                client=Mock(side_effect=HTTPError(URL,code,'private',{},io.BytesIO(b'private')))
                result=f.refresh(path,fetcher=client,clock=self.clock,sleeper=self.sleep)
                self.assertEqual(result['request_count'],1)
                self.assertEqual(f.refresh(path,fetcher=client,clock=self.clock,sleeper=self.sleep)['request_count'],0)
                self.assertNotIn('private',json.dumps(f.read(path)))
        client=Mock(side_effect=NetworkFailure('certificate_chain_error','tls_handshake'))
        self.assertEqual(self.run_refresh(client)['request_count'],1)
        self.assertEqual(self.run_refresh(client)['request_count'],0)

    def test_candidate_attaches_and_ai_input_uses_bounded_projection(self):
        before=analysis.prepare(candidates.build(candidates.read_records(self.db),NOW)[0][0])
        self.run_refresh()
        event=candidates.build(candidates.read_records(self.db),NOW)[0][0]
        self.assertIn('fed_evidence',event['evidence'][0]);self.assertIn('evidence_input_hash',event)
        prepared=analysis.prepare(event)
        self.assertIn('fed_official_evidence',prepared)
        self.assertEqual(prepared['sources'][-1]['url'],before['sources'][0]['url'])

    def test_interruption_reserves_request(self):
        with self.assertRaises(KeyboardInterrupt):self.run_refresh(Mock(side_effect=KeyboardInterrupt()))
        self.assertEqual(self.run_refresh()['request_count'],0)
        self.assertEqual(f.read(self.db)['requests'][0]['status'],'IN_PROGRESS')

    def test_synthetic_count_template_and_unknown_supporters(self):
        data=(FIXTURES/'fed_statement_template_20261028.html').read_bytes()
        e=f.parse(data,URL)['evidence']
        self.assertEqual((e['vote']['for_count'],e['vote']['against_count']),(10,2))
        self.assertEqual(e['vote']['against_members'],['Test Delta','Test Echo'])
        self.assertIsNone(e['vote']['for_members']);self.assertIsNone(e['meeting_date'])
        self.assertEqual(e['release_time'],'2:00 p.m.');self.assertEqual(e['release_timezone'],'EDT');self.assertEqual(e['rate_action'],'maintain')
        self.assertEqual((e['target_range']['lower'],e['target_range']['upper']),(3.75,4.0))
        self.assertTrue(e['balance_sheet_policy'])

    def test_parser_correction_preserves_original_official_version(self):
        parsed=f.parse(self.payload,URL);old=copy.deepcopy(parsed)
        old['evidence']['vote']['for_members']=None;old['evidence_input_hash']=f.digest(old['evidence'])
        conn=f.connect(f.db_path(self.db))
        try:
            with conn:f.save(conn,self.row,old,NOW)
            with conn:self.assertEqual(f.save(conn,self.row,parsed,NOW),'duplicates')
        finally:conn.close()
        result=f.read(self.db)
        self.assertEqual(len(result['versions']),1);self.assertEqual(len(result['corrections']),1)
        self.assertIsNone(result['versions'][0]['snapshot']['evidence']['vote']['for_members'])
        self.assertTrue(result['effective_versions'][0]['snapshot']['evidence']['vote']['for_members'])

    def test_voting_and_policy_changes_create_versions(self):
        self.run_refresh();self.sleep(1800)
        self.run_refresh(Mock(return_value=self.payload.replace(b'Test Gamma',b'Test Delta')));self.sleep(1800)
        self.run_refresh(Mock(return_value=self.payload.replace(b'continue reducing',b'stop reducing')))
        self.assertEqual(len(f.read(self.db)['versions']),3)

    def test_explicit_zero_dissent_count(self):
        data=(FIXTURES/'fed_statement_template_20261028.html').read_bytes()
        data=data.replace('10 \u2013 2'.encode(),b'12 - 0')
        # Remove dissent paragraph from synthetic variant; retain explicit count.
        import re
        data=re.sub(b'<p>Voting against.*?</p>',b'',data)
        self.assertEqual(f.parse(data,URL)['evidence']['vote']['result'],'unanimous')

    def test_unclosed_official_release_paragraph_ignores_share_menu(self):
        data=(FIXTURES/'fed_statement_template_20261028.html').read_bytes()
        malformed=data.replace(b'2:00 p.m. EDT</p>',b'2:00 p.m. EDT<ul><li>Share</li></ul>')
        self.assertEqual(f.parse(data,URL),f.parse(malformed,URL))

    def test_offline_reparse_preserves_requests_and_is_idempotent(self):
        self.run_refresh();before=f.read(self.db)
        result=f.reparse_cached(self.db,URL,self.payload)
        self.assertEqual(result['request_count'],0);self.assertEqual(result['parser_corrections'],0)
        self.assertEqual(before['requests'],f.read(self.db)['requests'])
        self.assertEqual(before['versions'],f.read(self.db)['versions'])
