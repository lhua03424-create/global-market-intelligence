"""TEST ONLY: synthetic local data; every report test forbids network access."""
from contextlib import closing
import copy
import json
import sqlite3
import tempfile
import unittest
import io
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

from market_intelligence import report_builder as r, analysis, candidates

CUTOFF='2026-11-27T22:00:00+08:00'

def candidate(identity='test', published='2026-11-27T12:00:00+00:00', status='confirmed'):
    return dict(candidate_id=identity,title='TEST ONLY 测试',priority=80,categories=['monetary_policy'],
        asset_classes=['gold'],evidence_status=status,countries_regions=['US'],rule_version='test',
        evidence=[dict(input_table='news',record_id=identity,title='TEST ONLY 测试',url='https://www.federalreserve.gov/test',
            source_code='FED',source_name='TEST ONLY',evidence_type='official evidence',published_at=published)])

def data(events=None):
    return dict(events=events or [],records={},official={},ai=[],wpsr={},health={},source_states=[],batch=None,invalid=0)

def report(d):return r.assemble(d,CUTOFF,24,'2026-11-27T14:00:00+00:00')

class ReportTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name)
        self.p=patch.object(r,'DATA_DIR',self.root);self.p.start();self.addCleanup(self.p.stop)
        self.guard=r.offline_guard();self.guard.__enter__();self.addCleanup(self.guard.__exit__,None,None,None)

    def test_window_edges(self):
        p=report(data([candidate('start','2026-11-26T14:00:00Z'),candidate('end','2026-11-27T14:00:00Z'),candidate('before','2026-11-26T13:59:59Z')]))
        self.assertEqual(p['key_event_ids'],['start']);self.assertEqual(p['statistics']['outside_window'],2)

    def test_explicit_timezone(self):
        for value in ('2026-11-27','2026-11-27T22:00:00','bad'):
            with self.assertRaises(ValueError):r.window(value,24)

    def test_dst_display(self):
        t=r.publication({'published_at':'2026-10-28T14:00:00-04:00'}, {})
        self.assertEqual(t['shanghai'],'2026-10-29T02:00:00+08:00');self.assertEqual(t['source_timezone'],'UTC-04:00')

    def test_date_only(self):
        d=data([candidate()]);d['records'][('news','test')]={'published_at':'2026-11-27T00:00:00Z','published_at_raw':'2026-11-27'}
        p=report(d);self.assertEqual(p['statistics']['included'],0);self.assertEqual(p['statistics']['date_only'],1)

    def test_fetch_not_publication(self):
        d=data([candidate(published=None)]);d['records'][('news','test')]={'fetched_at':CUTOFF}
        self.assertEqual(report(d)['statistics']['unknown_time'],1)

    def test_filing_date_distinct(self):
        t=r.publication({}, {'filing_date':'2026-11-27'})
        self.assertIsNone(t['utc']);self.assertIsNone(t['publication_date']);self.assertEqual(t['event_dates']['filing_date'],'2026-11-27')

    def test_partitions(self):
        p=report(data([candidate('a'),candidate('b',status='conflicting'),candidate('c',status='unverified')]))
        self.assertEqual(p['statistics']['included'],2);self.assertEqual(p['statistics']['unverified'],1)
        self.assertTrue(next(e for e in p['events'] if e['candidate_id']=='b')['has_conflict'])

    def test_gdelt_never_confirmed(self):
        c=candidate();c['evidence'][0]['source_code']='GDELT'
        e=report(data([c]))['events'][0];self.assertEqual(e['evidence_status'],'unverified');self.assertFalse(e['currently_eligible'])

    def ai_data(self,status='SUCCESS'):
        c=candidate();d=data([c]);payload=analysis.prepare(c)
        saved={'assets':{k:{'direction':'unknown','confidence':'low','transmission_mechanism_zh':'TEST ONLY 假设'} for k in r.ASSETS}}
        d['ai']=[dict(candidate_id='test',status=status,input_hash=candidates.digest(payload),prompt_version=analysis.prompt_version(payload),schema_version=analysis.schema_version(payload),cache_key=analysis.cache_identity(payload,'test-model'),model_id='test-model',analysis_version=1,called_at=CUTOFF,analysis=json.dumps(saved))]
        return d

    def test_success_six_assets(self):
        a=report(self.ai_data())['events'][0]['analysis'];self.assertEqual(a['status'],'SUCCESS');self.assertEqual(set(a['assets']),set(r.ASSETS))

    def test_failed_not_success(self):self.assertEqual(report(self.ai_data('FAILED'))['statistics']['analysis_available'],0)

    def test_unknown_outcome_not_success(self):self.assertEqual(report(self.ai_data('UNKNOWN_OUTCOME'))['statistics']['analysis_available'],0)

    def test_stale_hidden(self):
        d=self.ai_data();d['ai'][0]['input_hash']='old'
        a=report(d)['events'][0]['analysis'];self.assertTrue(a['stale']);self.assertIsNone(a['assets'])

    def test_old_prompt_hidden(self):
        d=self.ai_data();d['ai'][0]['prompt_version']='old';self.assertEqual(report(d)['statistics']['analysis_available'],0)

    def test_refs_dedup_preserve_ids(self):
        refs=[dict(candidate(x)['evidence'][0],source_id=x) for x in ('a','b')]
        links,omitted=r.references(refs);self.assertEqual(len(links),1);self.assertEqual(links[0]['source_ids'],['a','b']);self.assertEqual(omitted,0)

    def test_supplemental_reference(self):
        ref=candidate()['evidence'][0];ref['references']=['https://www.federalreserve.gov/other']
        self.assertEqual(len(r.references([ref])[0]),2)

    def test_bad_link_marked(self):
        self.assertEqual(r.link_status('http://example.invalid'),'non_https');self.assertEqual(r.link_status(None),'missing')

    def test_markdown_escaped(self):
        c=candidate();c['title']='<script>alert(1)</script> [x](bad) |'
        text=r.markdown(report(data([c])));self.assertNotIn('<script>',text);self.assertIn('&lt;script&gt;',text);self.assertIn('https://www.federalreserve.gov/test',text)

    def test_stable_sort_hash(self):
        d=data([candidate('b'),candidate('a')]);p=report(d);d['events'].reverse()
        self.assertEqual(p['report_content_hash'],report(d)['report_content_hash']);self.assertEqual(p['key_event_ids'],['a','b'])

    def test_generation_fetch_not_hash(self):
        d=data([candidate()]);d['records'][('news','test')]={'fetched_at':'2026-11-26T00:00:00Z'}
        p=report(d);d['records'][('news','test')]['fetched_at']=CUTOFF
        q=r.assemble(d,CUTOFF,24,'later');self.assertEqual(p['report_content_hash'],q['report_content_hash'])

    def test_content_version_changes_hash(self):
        d=data([candidate()]);old=report(d)['report_content_hash'];d['events'][0]['title']='changed'
        self.assertNotEqual(old,report(d)['report_content_hash'])
        with patch.object(r,'VERSION','new'):self.assertNotEqual(old,report(data([candidate()]))['report_content_hash'])

    def test_duplicate_candidate(self):
        self.assertEqual(report(data([candidate(),candidate()]))['statistics']['duplicate_candidate'],1)

    def test_limits(self):
        d=data([candidate(str(i)) for i in range(110)]);d['events'][0]['title']='x'*10000
        p=report(d);self.assertLessEqual(len(p['events']),100);self.assertLessEqual(len(p['key_event_ids']),15)
        self.assertLess(len(r.markdown(p).encode()),r.MAX_BYTES)

    def test_reference_cap(self):
        refs=[dict(candidate(str(i))['evidence'][0],url='https://example.invalid/'+str(i)) for i in range(40)]
        links,omitted=r.references(refs);self.assertEqual((len(links),omitted),(30,10))

    def test_verified_energy_only(self):
        d=data();cell={'value':'10','unit':'percent'}
        fields={k:{'measurement_verified':verified,'cells':{'Current':cell,'Previous':cell,'Change':{'value':None}},'recomputation_check':{'derived_check':'0'}} for k,verified in [('verified',True),('unknown',False)]}
        d['wpsr']={'versions':[{'id':1,'snapshot':json.dumps({'data_url':'https://example.invalid/table','fields':fields,'warnings':['change_mismatch:TEST ONLY']})}]}
        e=r.energy(d);self.assertEqual(len(e['rows']),1);self.assertEqual(e['status'],'PARTIAL');self.assertIsNone(e['rows'][0]['cells']['Change']['value']);self.assertTrue(e['warnings'])

    def test_empty_local_databases(self):
        p=r.build(CUTOFF);self.assertEqual(p['statistics']['included'],0);self.assertEqual(p['database_status']['news.sqlite3']['status'],'MISSING')

    def test_corrupt_database_degrades(self):
        (self.root/'news.fed-evidence.sqlite3').write_bytes(b'TEST ONLY not SQLite')
        self.assertEqual(r.build(CUTOFF)['database_status']['news.fed-evidence.sqlite3']['status'],'UNAVAILABLE')

    def test_invalid_evidence_snapshot_degrades(self):
        with closing(sqlite3.connect(self.root/'news.fed-evidence.sqlite3')) as c, c:
            c.execute('CREATE TABLE versions(url TEXT, version INTEGER, snapshot TEXT)')
            c.execute("INSERT INTO versions VALUES ('https://example.invalid',1,'{}')")
        self.assertEqual(r.build(CUTOFF)['invalid_snapshots'],1)

    def test_readonly_bytes_unchanged(self):
        path=self.root/'news.sqlite3'
        with closing(sqlite3.connect(path)) as c, c:c.execute('CREATE TABLE news(id TEXT)');c.execute("INSERT INTO news VALUES ('TEST ONLY')")
        before=path.read_bytes();r.build(CUTOFF);self.assertEqual(before,path.read_bytes())

    def test_external_path_rejected(self):
        with self.assertRaises(ValueError):r.read_tables('../external.sqlite3',{}, {})

    def test_no_api_configuration(self):
        with patch.object(analysis,'config',side_effect=AssertionError('key read')),patch.object(analysis.ResponsesClient,'__init__',side_effect=AssertionError('API')):
            self.assertEqual(r.build(CUTOFF)['metadata']['openai_requests'],0)

    def test_network_guard(self):
        import socket
        with self.assertRaises(RuntimeError):socket.create_connection(('example.invalid',443))

    def test_cli_json_and_markdown_offline(self):
        from market_intelligence.cli import main
        for format_name in ('json','markdown'):
            output=io.StringIO()
            with redirect_stdout(output):
                code=main(['--db',str(self.root/'news.sqlite3'),'report-preview','--cutoff',CUTOFF,'--format',format_name])
            self.assertEqual(code,0)
            self.assertIn('report_content_hash' if format_name=='json' else '# ',output.getvalue())
