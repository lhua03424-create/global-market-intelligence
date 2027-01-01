"""TEST ONLY numeric identity values; all tests block network and model access."""
import copy
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from market_intelligence import reference_urls as u, report_builder as rb, report_analysis as ra
from market_intelligence import report_compaction as rc, pipeline, report_url_correction as correction
from test_report_analysis import fixture, SID

URL='https://www.eia.gov/todayinenergy/detail.php?id=12345'

class URLTests(unittest.TestCase):
    def setUp(self):self.guard=rb.offline_guard();self.guard.__enter__()
    def tearDown(self):self.guard.__exit__(None,None,None)
    def test_identity_preserved(self):self.assertEqual(u.canonical(URL,'EIA',True),URL)
    def test_tracking_only_removed(self):self.assertEqual(u.canonical(URL+'&utm_source=abc&fbclid=xyz','EIA',True),URL)
    def test_order_stable(self):self.assertEqual(u.canonical(URL.replace('?id=','?gclid=abc&id=')+'#top'),URL)
    def test_idempotence(self):self.assertEqual(u.canonical(u.canonical(URL)),URL)
    def test_duplicate(self):self.assertIsNone(u.canonical(URL+'&id=12345'))
    def test_empty(self):self.assertIsNone(u.canonical(URL.replace('12345','')))
    def test_long(self):self.assertIsNone(u.canonical(URL.replace('12345','1'*300)))
    def test_bad_encoding(self):
        for tail in ('%ZZ','%FF','%31%32%33%34%35','12+45','1234a'):
            self.assertIsNone(u.canonical(URL.replace('12345',tail)))
    def test_encoded_key(self):self.assertIsNone(u.canonical(URL.replace('id=','%69d=')))
    def test_unknown(self):self.assertIsNone(u.canonical(URL+'&other=2'))
    def test_sensitive(self):
        for key in ('signature','token','expires','X-Amz-Signature'):
            x=u.inspect(URL+'&'+key+'=secret')
            self.assertIsNone(x['canonical_url']);self.assertIsNone(x['original_url'])
            self.assertNotIn('secret',json.dumps(x))
    def test_other_official(self):self.assertIsNone(u.canonical('https://www.federalreserve.gov/test?id=12345','FED',True))
    def test_source_mismatch(self):self.assertIsNone(u.canonical(URL,'FED',True))
    def test_no_credentials(self):self.assertIsNone(u.canonical(URL.replace('www.eia','user:pass@www.eia')))
    def test_https_required(self):self.assertIsNone(u.canonical(URL.replace('https:','http:')))
    def test_controls(self):
        for s in ('\n','\t','%0A','%00'):self.assertIsNone(u.canonical(URL+s))
    def test_parameter_bounds(self):self.assertIsNone(u.canonical(URL+'&'+'&'.join('utm_'+str(i)+'=x' for i in range(17))))
    def test_host_whitelist(self):self.assertIsNone(u.canonical(URL.replace('www.eia.gov','evil.eia.gov'),'EIA',True))
    def test_missing_identity(self):self.assertIsNone(u.canonical(URL.split('?')[0]))
    def test_original_untouched(self):
        original=URL+'&utm_source=example#top';result=u.inspect(original)
        self.assertEqual(result['original_url'],original);self.assertEqual(result['canonical_url'],URL)
    def test_pipeline_does_not_strip_identity(self):self.assertEqual(pipeline.clean_delivery(URL),URL)
    def test_pipeline_rejects_sensitive_not_base(self):self.assertEqual(pipeline.clean_delivery(URL+'&token=secret'),'[URL_REJECTED]')
    def test_markdown_uses_same_policy(self):
        ref={'url':URL,'official':True,'source_names':['EIA']}
        self.assertIn('id=12345',rb.ref_md(ref));ref['url']+='&expires=1'
        self.assertNotIn('expires',rb.ref_md(ref));self.assertNotIn('detail.php',rb.ref_md(ref))
    def eia_report(self):
        r=fixture();e=r['events'][0];e['publication']['source_code']='EIA'
        e['fact_summary'][0]['source_code']='EIA';e['references'][0]['url']=URL
        return r
    def test_analysis_compaction_shared(self):
        r=self.eia_report();before=copy.deepcopy(r)
        self.assertTrue(ra.official_url(URL,'EIA'));self.assertTrue(rc.link(URL))
        p=ra.describe(ra.construct(r));self.assertEqual(p['input']['citations'][0]['url'],URL)
        self.assertEqual(r,before)
    def test_generation_projection_shared(self):
        refs,_=rb.references([{'url':URL,'source_code':'EIA','evidence_type':'official evidence','record_id':'x','input_table':'news'}])
        self.assertEqual(refs[0]['url'],URL);self.assertEqual(refs[0]['url_audits'][0]['rule_version'],u.VERSION)
    def test_reference_exists(self):
        p=ra.describe(ra.construct(self.eia_report()))['input']
        ids={x['source_id'] for x in p['citations']}
        for e in p['sections']['confirmed_facts']:self.assertTrue(set(e['source_ids'])<=ids)
    def old_and_rows(self):
        old=self.eia_report();old['metadata']['candidate_batch_id']='b'*64
        old['events'][0]['references'][0]['url']=URL.split('?')[0]
        rows=[{'candidate_id':'test_candidate','evidence':[{'input_table':'news','record_id':'TEST_ONLY','url':URL,'source_code':'EIA'}]}]
        return old,rows
    def test_correction_preserves_snapshot(self):
        old,rows=self.old_and_rows();before=copy.deepcopy(old)
        new,audit=correction.project(old,rows)
        self.assertEqual(old,before);self.assertEqual(new['metadata']['cutoff'],old['metadata']['cutoff'])
        self.assertEqual(new['metadata']['candidate_batch_id'],old['metadata']['candidate_batch_id'])
        self.assertEqual(new['events'][0]['references'][0]['url'],URL)
        self.assertEqual(new['events'][0]['source_ids'],[SID]);self.assertEqual(len(new['events']),len(old['events']))
        self.assertEqual(new['metadata']['supersedes_report_id'],old['metadata']['report_id'])
        self.assertEqual(correction.project(old,rows)[0],new)
    def test_missing_original_stops(self):
        old,rows=self.old_and_rows();rows[0]['evidence'][0]['url']=URL.split('?')[0]
        with self.assertRaisesRegex(ValueError,'unrecoverable'):correction.project(old,rows)
    def test_ambiguous_stops(self):
        old,rows=self.old_and_rows();rows[0]['evidence'].append(dict(rows[0]['evidence'][0],url=URL.replace('12345','23456')))
        with self.assertRaisesRegex(ValueError,'ambiguous'):correction.project(old,rows)
    def test_immutable_publish_no_db_write(self):
        with tempfile.TemporaryDirectory() as d,patch.object(rb,'DATA_DIR',Path(d)),patch.object(rb,'markdown',return_value='TEST ONLY Markdown'):
            root=Path(d);old,rows=self.old_and_rows();rid=old['metadata']['report_id']
            old['report_content_hash']=rb.digest(rb.semantic({k:v for k,v in old.items() if k!='report_content_hash'}))
            folder=root/'reports'/'history'/rid;folder.mkdir(parents=True)
            original=json.dumps(old).encode();(folder/'report.json').write_bytes(original)
            c=sqlite3.connect(root/'news.candidates.sqlite3');c.execute('CREATE TABLE candidate_results(batch_id,snapshot)')
            c.execute('INSERT INTO candidate_results VALUES(?,?)',('b'*64,json.dumps(rows[0])));c.commit();c.close()
            c=sqlite3.connect(root/'news.sqlite3');c.execute('CREATE TABLE news(id,url)');c.execute('INSERT INTO news VALUES(?,?)',('TEST_ONLY',URL));c.commit();c.close()
            before={p.name:p.read_bytes() for p in root.glob('*.sqlite3')}
            a=correction.correct(rid);b=correction.correct(rid);self.assertEqual(a,b)
            self.assertEqual((folder/'report.json').read_bytes(),original)
            self.assertEqual(before,{p.name:p.read_bytes() for p in root.glob('*.sqlite3')})
            self.assertFalse((root/'reports'/'current.json').exists())
            self.assertEqual(a['network_requests'],0)
