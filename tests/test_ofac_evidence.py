import copy
import hashlib
import io
import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch, Mock
from urllib.error import HTTPError

from market_intelligence import ofac_evidence as o, candidates, analysis
from market_intelligence.news import connect, save_news

FIXTURES = Path(__file__).parent/'fixtures'
URL = 'https://ofac.treasury.gov/recent-actions/20261124'
NOW = '2026-11-24T00:00:00+00:00'


class OfacEvidenceTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory(); self.addCleanup(folder.cleanup)
        self.db = Path(folder.name)/'news.sqlite3'
        self.payload = (FIXTURES/'ofac_detail_actions.html').read_bytes()
        self.row = dict(id='ofac-test',title='TEST ONLY sanctions actions',url=URL,source_code='OFAC',
            source_name='TEST ONLY OFAC',source_feed_url='https://ofac.treasury.gov/recent-actions',
            source_guid=None,published_at=None,published_at_raw=None,fetched_at=NOW,country_region='US',category='sanctions')
        save_news(self.db,[self.row])
        self.at = datetime.fromisoformat(NOW)
        blocker=patch('urllib.request.OpenerDirector.open', side_effect=AssertionError('Network forbidden'))
        blocker.start(); self.addCleanup(blocker.stop)

    def clock(self): return self.at.isoformat()
    def sleep(self, seconds): self.at += timedelta(seconds=seconds)
    def run_collect(self, fetcher=None):
        return o.collect(self.db,fetcher=fetcher or (lambda url:self.payload),clock=self.clock,sleeper=self.sleep)

    def test_actions_fields_and_provenance(self):
        result=o.parse(self.payload,URL)
        self.assertEqual(result['parse_status'],'PARSED')
        ev=result['evidence']; self.assertEqual(ev['action_date'],'2026-11-24')
        self.assertEqual(ev['sanctions_programs'],['TEST-PROGRAM'])
        self.assertEqual({r['action'] for r in ev['objects']},{'added','removed','modified'})
        self.assertEqual({r['object_type'] for r in ev['objects']},{'individual','entity','vessel','aircraft'})
        person=next(r for r in ev['objects'] if r['object_type']=='individual')
        self.assertEqual(person['name'],'EXAMPLE, Person')
        self.assertEqual(person['aliases'],['SAMPLE, Person'])
        self.assertEqual(person['addresses'],['1 Test Street'])
        self.assertTrue(all(r['source_url']==URL for r in ev['objects']))

    def test_empty_and_unknown_structure(self):
        result=o.parse((FIXTURES/'ofac_detail_empty.html').read_bytes(),URL)
        self.assertEqual(result['parse_status'],'PARTIAL')
        self.assertIsNone(result['evidence']['action_date'])
        self.assertIsNone(result['evidence']['sanctions_programs'])
        self.assertEqual(result['evidence']['objects'],[])
        with self.assertRaisesRegex(ValueError,'structure'): o.parse((FIXTURES/'ofac_detail_bad.html').read_bytes(),URL)
        self.assertFalse(o.valid_url('https://ofac.treasury.gov.evil.invalid/recent-actions/20261124'))
        for url in ('http://ofac.treasury.gov/recent-actions/20261124',URL+'?url=evil',URL+'#test'):
            with self.assertRaises(ValueError): o.parse(self.payload,url)

    def test_repeated_fetch_revision_and_raw_unchanged(self):
        before=hashlib.sha256(self.db.read_bytes()).hexdigest()
        first=self.run_collect(); self.assertEqual(first['inserted'],1)
        self.assertEqual(self.run_collect()['request_count'],0)
        self.sleep(1801)
        self.payload=self.payload.replace(b'counter 1',b'counter 200').replace(b'nav>TEST ONLY menu',b'nav>new menu')
        self.assertEqual(self.run_collect()['duplicates'],1)
        self.sleep(1801)
        self.payload=self.payload.replace(b'TEST-123',b'TEST-999')
        self.assertEqual(self.run_collect()['revised'],1)
        versions=o.read(self.db)['versions']
        self.assertEqual([v['version'] for v in versions],[1,2])
        self.assertEqual(versions[0]['first_fetched_at'],versions[1]['first_fetched_at'])
        self.assertEqual(hashlib.sha256(self.db.read_bytes()).hexdigest(),before)

    def test_order_and_whitespace_do_not_revise(self):
        first=o.parse(self.payload,URL)
        # Move entire action groups; meaning remains attached to each entry.
        text=self.payload.decode(); start=text.index('<p>The following'); end=text.index('</div>',start)
        chunks=text[start:end].split('<p>The following')[1:]
        changed=text[:start]+''.join('<p>The following'+c for c in reversed(chunks))+text[end:]
        second=o.parse(changed.replace('; ', ';  ').encode(),URL)
        self.assertEqual(first['evidence_input_hash'],second['evidence_input_hash'])
        self.assertEqual(first['body_content_hash'],second['body_content_hash'])

    def test_candidate_and_future_ai_input_only_changes_for_evidence(self):
        raw=candidates.read_records(self.db)
        original=candidates.build(raw,NOW)[0][0]
        original_ai=analysis.prepare(original)
        self.run_collect()
        enhanced=candidates.build(candidates.read_records(self.db),NOW)[0][0]
        self.assertEqual(enhanced['candidate_id'],original['candidate_id'])
        self.assertEqual(enhanced['evidence'][0]['url'],URL)
        self.assertNotEqual(enhanced['evidence_input_hash'],original['evidence_input_hash'])
        prepared=analysis.prepare(enhanced)
        self.assertNotEqual(prepared,original_ai)
        self.assertTrue(any(s['input_table']=='ofac_evidence' for s in prepared['sources']))
        self.sleep(1801); self.run_collect()
        again=candidates.build(candidates.read_records(self.db),self.clock())[0][0]
        self.assertEqual(enhanced['evidence_input_hash'],again['evidence_input_hash'])
        self.assertEqual(prepared,analysis.prepare(again))
        self.sleep(1801); self.payload=self.payload.replace(b'TEST-123',b'TEST-888'); self.run_collect()
        revised=candidates.build(candidates.read_records(self.db),self.clock())[0][0]
        self.assertNotEqual(prepared,analysis.prepare(revised))

    def test_blocked_or_rate_limited_stops_all_and_preserves_error_privacy(self):
        for code in (403,429):
            with self.subTest(code=code):
                path=Path(self.db.parent)/('case'+str(code)+'.sqlite3')
                save_news(path,[self.row,dict(self.row,id='two',url=URL+'-1')])
                stream=io.BytesIO(b'private upstream error body')
                client=Mock(side_effect=HTTPError(URL,code,'secret',{'Retry-After':'7200'},stream))
                report=o.collect(path,fetcher=client,clock=self.clock,sleeper=self.sleep)
                self.assertEqual(report['request_count'],1)
                self.assertTrue(stream.closed)
                self.assertNotIn('secret',json.dumps(o.read(path)))
                self.assertEqual(o.collect(path,fetcher=client,clock=self.clock,sleeper=self.sleep)['request_count'],0)

    def test_unclassified_network_failure_is_not_retried_and_isolated(self):
        second=dict(self.row,id='second',url=URL+'-1'); save_news(self.db,[second])
        def fetch(url):
            if url.endswith('-1'): raise TimeoutError('sensitive')
            return self.payload
        report=self.run_collect(fetch)
        self.assertEqual((report['request_count'],report['inserted']),(2,1))
        self.assertGreaterEqual((self.at-datetime.fromisoformat(NOW)).total_seconds(),10)
        for i in range(2): self.sleep(20000); self.run_collect(fetch)
        self.sleep(20000)
        report=self.run_collect(fetch)
        self.assertTrue(any(r.get('error_type')=='network_error' for r in report['results']))
        self.assertNotIn('sensitive',json.dumps(o.read(self.db)))

    def test_bad_page_keeps_old_evidence(self):
        self.run_collect(); self.sleep(1801)
        self.payload=(FIXTURES/'ofac_detail_bad.html').read_bytes()
        self.assertEqual(self.run_collect()['parsed_count'],0)
        self.assertEqual(len(o.read(self.db)['versions']),1)
        self.assertEqual(o.read(self.db)['states'][0]['status'],'UNAVAILABLE')

    def test_transport_timeout_no_redirect_verified_context(self):
        response=Mock(); response.geturl.return_value=URL; response.status=200
        response.headers={'Content-Type':'text/html'}; response.read.return_value=self.payload
        response.__enter__=Mock(return_value=response); response.__exit__=Mock(return_value=False)
        with patch.object(o,'urlopen',return_value=response) as opener:
            self.assertEqual(o.fetch(URL),self.payload)
            self.assertEqual(opener.call_args.kwargs['timeout'],30)
            self.assertEqual(opener.call_args.args[0].full_url,URL)

    def test_atomic_version_rollback(self):
        conn=o.connect(o.db_path(self.db))
        try:
            with self.assertRaises(RuntimeError):
                with conn:
                    o.save(conn,self.row,o.parse(self.payload,URL),NOW)
                    raise RuntimeError('test')
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM evidence_versions').fetchone()[0],0)
        finally: conn.close()

    def test_modified_before_after_and_no_inferred_country(self):
        page=b'''<h1>TEST ONLY updates</h1><div class="field--name-body">
        <p>The following changes have been made to OFAC's SDN List:</p>
        <p>From:</p><p>TEST NAME; Address: Exampleland [TEST].</p>
        <p>To:</p><p>TEST NAME; Address: New Exampleland [TEST].</p></div>'''
        result=o.parse(page,URL)['evidence']['objects']
        self.assertEqual({r['record_phase'] for r in result},{'prior','current'})
        self.assertTrue(all(r['object_type']=='unknown' and r['countries_regions'] is None for r in result))

    def test_limits_and_unrelated_sources(self):
        with self.assertRaises(ValueError): o.collect(self.db,limit=4,fetcher=Mock())
        save_news(self.db,[dict(self.row,id='fed-test',source_code='FED',url='https://www.federalreserve.gov/test')])
        client=Mock(return_value=self.payload)
        self.run_collect(client)
        client.assert_called_once_with(URL)
        rows=candidates.read_records(self.db)
        self.assertNotIn('ofac_evidence',next(r for r in rows if r['source_code']=='FED'))

    def test_soft_block_stops_run(self):
        save_news(self.db,[dict(self.row,id='two',url=URL+'-1')])
        client=Mock(return_value=b'<h1>Access Denied</h1>')
        report=self.run_collect(client)
        self.assertEqual(report['request_count'],1)
        self.assertEqual(report['stop_reason'],'blocked_by_upstream')

    def test_exact_official_quote_is_valid_future_ai_evidence(self):
        from market_intelligence.ai_schema import validate
        self.run_collect()
        event=candidates.build(candidates.read_records(self.db),NOW)[0][0]
        payload=analysis.prepare(event)
        source=next(s for s in payload['sources'] if s['input_table']=='ofac_evidence' and 'Passport' in s['title'])
        template=(FIXTURES/'analysis_response.json').read_text(encoding='utf-8')
        result=json.loads(template.replace('SOURCE_ID',source['source_id']).replace('SOURCE_TITLE',source['title']))
        validate(result,payload)

    def test_observed_drupal_structure_double_breaks_and_native_name(self):
        payload=(FIXTURES/'ofac_detail_drupal.html').read_bytes()
        result=o.parse(payload,URL)
        self.assertEqual(result['parse_status'],'PARSED')
        self.assertEqual(len(result['evidence']['objects']),2)
        first=next(r for r in result['evidence']['objects'] if r['name']=='EXAMPLE, First')
        self.assertEqual(first['addresses'],['Test City, Exampleland'])
        self.assertEqual(first['identifiers'][0]['value'],'TEST-1 (Exampleland)')
        self.assertNotIn('banner',' '.join(result['evidence']['official_explanation']))
        second=next(r for r in result['evidence']['objects'] if r['name']=='SAMPLE, Second')
        self.assertIsNone(second['countries_regions'])
        self.assertEqual(second['aliases'],['SAMPLE, Alias'])

    def test_corrupt_optional_store_does_not_block_other_sources(self):
        save_news(self.db,[dict(self.row,id='fed-test',source_code='FED',url='https://www.federalreserve.gov/test')])
        o.db_path(self.db).write_bytes(b'not a database')
        rows=candidates.read_records(self.db)
        self.assertEqual(len(rows),2)
        self.assertEqual(next(r for r in rows if r['source_code']=='OFAC')['ofac_evidence_error'],'evidence_store_unavailable')

    def test_offline_reparse_preserves_request_audit_and_fetch_time(self):
        self.payload=(FIXTURES/'ofac_detail_bad.html').read_bytes()
        self.run_collect()
        before=o.read(self.db)['requests']
        result=o.reparse_saved(self.db,URL,(FIXTURES/'ofac_detail_drupal.html').read_bytes())
        self.assertEqual(result['request_count'],0)
        self.assertEqual(result['change'],'inserted')
        after=o.read(self.db)
        self.assertEqual(before,after['requests'])
        self.assertEqual(after['versions'][0]['first_fetched_at'],before[0]['completed_at'])
        self.assertEqual(after['reparses'][0]['request_id'],before[0]['id'])

    def test_reparse_without_http_success_rejected(self):
        with self.assertRaises(ValueError):
            o.reparse_saved(self.db,URL,self.payload)

    def test_existing_list_restriction_prevents_detail_request(self):
        conn=sqlite3.connect(str(self.db))
        try:
            with conn:
                conn.execute('CREATE TABLE source_state(source_code TEXT,http_status INTEGER)')
                conn.execute("INSERT INTO source_state VALUES ('OFAC',403)")
        finally: conn.close()
        client=Mock()
        self.assertEqual(self.run_collect(client)['request_count'],0)
        client.assert_not_called()

    def test_windows_legacy_console_preserves_native_script_as_json_escapes(self):
        from market_intelligence.cli import main
        self.payload=self.payload.replace(b'TEST ONLY sanctions actions','TEST ONLY 制裁 مثال'.encode('utf-8'))
        self.run_collect()
        buffer=io.BytesIO()
        stream=io.TextIOWrapper(buffer,encoding='ascii')
        with patch('sys.stdout',stream):
            self.assertEqual(main(['--db',str(self.db),'ofac-evidence']),0)
        stream.flush()
        result=json.loads(buffer.getvalue().decode('ascii'))
        self.assertEqual(result['versions'][0]['snapshot']['evidence']['official_title'],'TEST ONLY 制裁 مثال')
        stream.close()
