"""TEST ONLY synthetic HTML and fake network; no publisher content."""
from contextlib import closing
import copy
import hashlib
import io
import json
import socket
import sqlite3
import ssl
import tempfile
import unittest
from contextlib import ExitStack,redirect_stdout
from pathlib import Path
from unittest.mock import patch

from market_intelligence import article_evidence as a,report_builder as r,cli
from tests.test_report_builder import candidate,data,report

URL='https://wtop.com/test-only'
def row(url=URL,identity='test'):
    return dict(candidate_id=identity,title='TEST ONLY central bank policy decision',url=url,
        gdelt_publication_utc='2026-11-29T10:00:00+00:00',media_domain='wtop.com',registered_domain=a.domain(url),
        evidence_status='unverified',blocked_domain=a.blocked(url),source_kind='discovery',verification_status='unverified')

def page(title=None,date='2026-11-29T10:00:00Z',canonical=URL,extra='',paragraphs=True):
    title=title or row()['title']
    ld={'@type':'NewsArticle','headline':title,'datePublished':date,'dateModified':'2026-11-29T11:00:00Z',
        'publisher':{'name':'TEST ONLY','url':'https://wtop.com/'},'author':{'name':'TEST ONLY author'}}
    return ('<html lang="en"><head><title>'+title+'</title><meta property="og:title" content="'+title+'">'
        +'<link rel="canonical" href="'+canonical+'"><script type="application/ld+json">'+json.dumps(ld)+'</script></head>'
        +'<body><article>'+('<p>'+'TEST ONLY synthetic policy evidence. '*10+'</p>')*2*paragraphs+extra+'</article></body></html>').encode()

def response(url=URL,code=200,body=None,location=None):
    body=page() if body is None else body
    return dict(http_status=code,content_type='text/html',final_url=url,location=location,bytes=len(body),
                sha256=hashlib.sha256(body).hexdigest(),body=body)


class ArticleTests(unittest.TestCase):
    def setUp(self):
        self.stack=ExitStack();self.addCleanup(self.stack.close)
        self.root=Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.stack.enter_context(patch.object(a,'DATA_DIR',self.root))
        self.stack.enter_context(r.offline_guard())

    def scope(self,rows=None):return {'rows':rows or [row()],'report_id':a.REPORT_ID}
    def run_refresh(self,fetch,rows=None):
        with patch.object(a,'plan',return_value=self.scope(rows)):return a.refresh(fetch)
    def parse(self,**kwargs):return a.parse_page(page(**kwargs),URL,row())

    def test_normal_html_jsonld_locations(self):
        x=self.parse();self.assertEqual(x['status'],'SOURCE_OPENED_METADATA_MATCH')
        self.assertEqual(x['page_publication_utc'],'2026-11-29T10:00:00+00:00')
        self.assertEqual(x['time_difference_seconds'],0)
        self.assertEqual(x['metadata']['language']['value'],'en')
        self.assertIn('jsonld[0].headline',x['metadata']['jsonld'][0]['headline']['location'])
        self.assertEqual(x['paragraph_count'],2)

    def test_title_mismatch(self):self.assertEqual(self.parse(title='TEST ONLY football tournament')['status'],'SOURCE_OPENED_METADATA_MISMATCH')
    def test_canonical_mismatch(self):self.assertFalse(self.parse(canonical='https://wtop.com/different')['canonical_match'])
    def test_canonical_www_upgrade(self):self.assertTrue(a.equivalent_url('http://www.wtop.com/test-only/',URL))
    def test_canonical_query_clean(self):self.assertEqual(self.parse(canonical=URL+'?sig=TEST_ONLY')['metadata']['canonical'][0]['value'],URL)
    def test_title_normalization_threshold(self):
        self.assertEqual(a.normalized('TEST—ＯＮＬＹ  POLICY!'),'test only policy');self.assertEqual(a.TITLE_THRESHOLD,.88)
    def test_page_time_no_zone(self):
        x=self.parse(date='2026-11-29T10:00:00');self.assertIsNone(x['page_publication_utc']);self.assertIsNone(x['time_difference_seconds'])
    def test_time_invalid(self):self.assertEqual(a.page_time('2026-02-30T10:00:00Z')['status'],'INVALID')
    def test_time_date_only(self):self.assertIsNone(a.page_time('2026-11-29')['utc'])
    def test_time_offset(self):self.assertEqual(a.page_time('2026-11-29T05:00:00-05:00')['utc'],'2026-11-29T10:00:00+00:00')
    def test_time_mismatch_both_preserved(self):
        x=self.parse(date='2026-11-29T09:00:00Z');self.assertEqual(x['time_difference_seconds'],-3600);self.assertEqual(x['status'],'SOURCE_OPENED_METADATA_MISMATCH')
    def test_time_conflicting(self):
        x=self.parse(extra='<meta property="article:published_time" content="2026-11-29T08:00:00Z">')
        self.assertIsNone(x['page_publication_utc']);self.assertIn('conflicting_page_publication_times',x['warnings'])
    def test_no_gdelt_fallback(self):self.assertIsNone(self.parse(date='')['page_publication_utc'])
    def test_paywall_drops_excerpts(self):
        x=self.parse(extra='<p>Subscribe to continue reading this article</p>');self.assertEqual(x['status'],'PAYWALL_OR_SCRIPT_ONLY');self.assertEqual(x['excerpts'],[])
    def test_jsonld_paywall(self):
        body=page().replace(b'"@type": "NewsArticle"',b'"isAccessibleForFree":false,"@type":"NewsArticle"')
        self.assertEqual(a.parse_page(body,URL,row())['status'],'PAYWALL_OR_SCRIPT_ONLY')
    def test_script_only(self):self.assertEqual(self.parse(paragraphs=False)['status'],'PAYWALL_OR_SCRIPT_ONLY')
    def test_insufficient(self):self.assertEqual(a.parse_page(b'<title>TEST ONLY</title>',URL,row())['paragraph_count'],0)
    def test_excerpts_bounded(self):
        x=self.parse(extra=('<p>'+'TEST ONLY '*100+'</p>')*10);self.assertEqual(len(x['excerpts']),3);self.assertLessEqual(sum(len(e['text']) for e in x['excerpts']),720)
    def test_external_entities_not_loaded(self):
        x=a.parse_page(b'<!DOCTYPE html SYSTEM "https://example.invalid/secret"><title>TEST ONLY</title>',URL,row())
        self.assertEqual(x['paragraph_count'],0)
    def test_jsonld_duplicate_key(self):
        x=self.parse(extra='<script type="application/ld+json">{"x":1,"x":2}</script>');self.assertIn('jsonld_invalid_or_excessive',x['warnings'])
    def test_same_registered_domain_redirect(self):self.assertEqual(a.redirect_target(URL,'https://news.wtop.com/test',URL),'https://news.wtop.com/test')
    def test_cross_domain_redirect(self):
        for target in ('https://wtop.com.evil.invalid/test','http://wtop.com/test','https://fox5atlanta.com/test','https://user:pass@wtop.com/test'):
            with self.assertRaises(ValueError):a.redirect_target(URL,target,URL)
    def test_login_redirect(self):
        with self.assertRaisesRegex(ValueError,'access_gate'):a.redirect_target(URL,'/login',URL)
    def test_two_redirects_stop(self):
        calls=[]
        def fetch(url):calls.append(url);return response(url,302,location='/next'+str(len(calls)))
        x=self.run_refresh(fetch);self.assertEqual(len(calls),2);self.assertEqual(x['results'][0]['warnings'],['redirect_limit'])
    def test_signed_query_only_memory(self):
        def fetch(url):return response(url,302,location='/next?sig=TEST_ONLY_SECRET') if url==URL else response(url)
        self.run_refresh(fetch)
        self.assertNotIn(b'TEST_ONLY_SECRET',a.db_path().read_bytes())
    def test_forbidden_domain_zero(self):
        fetch=unittest.mock.Mock();x=self.run_refresh(fetch,[row('https://reuters.com/test')]);fetch.assert_not_called();self.assertEqual(x['results'][0]['status'],'BLOCKED_DOMAIN')
    def test_403_domain_stops(self):
        fetch=unittest.mock.Mock(side_effect=lambda url:response(url,403))
        x=self.run_refresh(fetch,[row(),row('https://wtop.com/second','second')]);self.assertEqual(fetch.call_count,1);self.assertEqual(x['http_exchanges'],1)
    def test_429_domain_stops(self):
        fetch=unittest.mock.Mock(side_effect=lambda url:response(url,429))
        x=self.run_refresh(fetch,[row(),row('https://wtop.com/second','second')]);self.assertEqual(fetch.call_count,1)
    def test_timeout_no_retry(self):
        fetch=unittest.mock.Mock(side_effect=TimeoutError());x=self.run_refresh(fetch);self.assertEqual(fetch.call_count,1);self.assertEqual(x['results'][0]['warnings'],['timeout'])
    def test_tls_no_retry(self):
        x=self.run_refresh(unittest.mock.Mock(side_effect=ssl.SSLCertVerificationError()));self.assertEqual(x['results'][0]['warnings'],['tls_certificate_error'])
    def test_content_error_stops(self):
        for error in ('response_too_large','unsupported_content_type_or_download'):
            x=self.run_refresh(lambda url:dict(response(url),error=error),[row(URL+'/'+error,error)])
            self.assertEqual(x['results'][0]['warnings'],[error])
    def test_duplicate_idempotent_history(self):
        fetch=unittest.mock.Mock(side_effect=lambda url:response(url));self.run_refresh(fetch);before=a.db_path().read_bytes()
        x=self.run_refresh(fetch);self.assertEqual(x['duplicates'],1);self.assertEqual(x['http_exchanges'],0)
        self.assertEqual(fetch.call_count,1);self.assertEqual(before,a.db_path().read_bytes())
    def test_unknown_outcome_preserved(self):
        with closing(sqlite3.connect(a.db_path())) as c, c:
            a.schema(c);c.execute('INSERT INTO attempts VALUES (?,?,?,?,?)',(a.digest([a.REPORT_ID,'test',URL]),a.REPORT_ID,'test',URL,a.now()))
        self.assertEqual(a.view()['rows'][0]['status'],'UNKNOWN_OUTCOME');self.assertEqual(self.run_refresh(unittest.mock.Mock())['http_exchanges'],0)
    def test_unverified_never_upgraded(self):
        self.run_refresh(lambda url:response(url));x=a.view()['rows'][0]
        self.assertEqual(x['verification_status'],'unverified');self.assertEqual(x['source_kind'],'discovery')
    def test_corrupt_store_degrades(self):
        a.db_path().write_bytes(b'corrupt TEST ONLY');self.assertEqual(a.view()['status'],'UNAVAILABLE')
        self.assertEqual(a.report_projection('test',a.view())['verification_status'],'unverified')
    def test_report_keeps_discovery(self):
        c=candidate(status='unverified');c['evidence'][0]['source_code']='GDELT'
        d=data([c]);d['article_evidence']={'status':'UNAVAILABLE'};x=report(d)
        self.assertEqual(x['statistics']['included'],0);self.assertEqual(x['events'][0]['article_reading']['status'],'UNAVAILABLE')
    def test_counts_and_no_model(self):
        x=self.run_refresh(lambda url:response(url));self.assertEqual((x['http_exchanges'],x['openai_requests'],x['other_source_requests']),(1,0,0))
        with self.assertRaises(RuntimeError):socket.socket()
    def test_plan_zero_network(self):
        folder=self.root/'gdelt-precise-validation';folder.mkdir()
        events=[]
        for i in range(5):events.append(dict(bucket='gdelt_recent',candidate_id=str(i),title='TEST ONLY',references=[dict(url=URL+'/'+str(i),source_names=['GDELT 2.0 GKG'])],publication={'gdelt_precise_publication_utc':'2026-11-29T10:00:00Z'},evidence_status='unverified'))
        body=json.dumps({'metadata':{'report_id':a.REPORT_ID},'events':events}).encode();(folder/'report.json').write_bytes(body)
        with patch.object(a,'REPORT_SHA',hashlib.sha256(body).hexdigest()):self.assertEqual(a.plan()['network_requests'],0)
    def test_plan_rejects_modified_report(self):
        folder=self.root/'gdelt-precise-validation';folder.mkdir();(folder/'report.json').write_text('{}')
        with self.assertRaisesRegex(ValueError,'hash_mismatch'):a.plan()
    def test_cli_plan(self):
        with patch.object(a,'plan',return_value=self.scope()),redirect_stdout(io.StringIO()):self.assertEqual(cli.main(['article-evidence-refresh','--plan']),0)

    def transport(self,body=b'<html>TEST ONLY</html>',headers=None):
        fake=io.BytesIO(body);fake.code=200;fake.headers=headers or {'Content-Type':'text/html'};fake.geturl=lambda:URL
        opener=unittest.mock.Mock();opener.open.return_value=fake
        with patch.object(a,'build_opener',return_value=opener),patch.object(a,'tls_context',return_value=None):
            return a.exchange(URL)
    def test_transport_content_type(self):
        self.assertEqual(self.transport(headers={'Content-Type':'application/pdf'})['error'],'unsupported_content_type_or_download')
    def test_transport_content_disposition(self):
        self.assertEqual(self.transport(headers={'Content-Type':'text/html','Content-Disposition':'attachment'})['error'],'unsupported_content_type_or_download')
    def test_transport_declared_limit(self):
        self.assertEqual(self.transport(headers={'Content-Type':'text/html','Content-Length':str(a.MAX_BYTES+1)})['error'],'response_too_large')
    def test_transport_stream_limit(self):
        self.assertEqual(self.transport(b'<html>'+b'x'*a.MAX_BYTES)['error'],'response_too_large')
    def test_transport_executable_rejected(self):self.assertEqual(self.transport(b'MZ\0TEST ONLY')['error'],'not_html_content')
    def test_transport_success_sha(self):
        body=b'<html>TEST ONLY</html>';x=self.transport(body);self.assertEqual(x['sha256'],hashlib.sha256(body).hexdigest());self.assertEqual(x['bytes'],len(body))
    def test_uncontrolled_redirect(self):
        x=self.run_refresh(lambda url:response('https://unrelated.invalid/test'));self.assertEqual(x['results'][0]['warnings'],['uncontrolled_redirect'])
    def test_publication_missing_status(self):self.assertEqual(a.page_time(None)['status'],'MISSING')
    def test_registered_country_domains(self):
        self.assertEqual(a.domain('https://news.bordermail.com.au/a'),'bordermail.com.au')
        self.assertIsNone(a.domain('https://bordermail.com.au.evil.invalid/a'))
    def test_durable_403_after_interruption(self):
        with closing(sqlite3.connect(a.db_path())) as c, c:
            a.schema(c);c.execute('INSERT INTO request_events(attempt_id,phase,occurred_at,snapshot) VALUES (?,?,?,?)',('old','FINISH',a.now(),a.encoded({'url':URL,'http_status':403})))
        fetch=unittest.mock.Mock();x=self.run_refresh(fetch,[row('https://wtop.com/other')]);fetch.assert_not_called();self.assertEqual(x['results'][0]['warnings'],['domain_stopped_after_403_or_429'])
    def test_corrupt_snapshot_degrades(self):
        with closing(sqlite3.connect(a.db_path())) as c, c:
            a.schema(c);c.execute('INSERT INTO attempts VALUES (?,?,?,?,?)',('test',a.REPORT_ID,'test',URL,a.now()))
            c.execute('INSERT INTO results VALUES (?,?,?)',('test',a.now(),'[]'))
        self.assertEqual(a.view()['status'],'UNAVAILABLE')
    def test_real_report_load_with_corrupt_optional_store(self):
        a.db_path().write_bytes(b'TEST ONLY damaged optional store')
        with patch.object(r,'DATA_DIR',self.root):
            value=r.build('2026-11-29T10:00:00+00:00')
        self.assertEqual(value['statistics']['included'],0)
    def test_protocol_failure_isolated(self):
        from http.client import IncompleteRead
        fetch=unittest.mock.Mock(side_effect=IncompleteRead(b'TEST ONLY',100))
        result=self.run_refresh(fetch)
        self.assertEqual(result['results'][0]['status'],'UNAVAILABLE')
        self.assertEqual(result['results'][0]['warnings'],['http_protocol_error'])
