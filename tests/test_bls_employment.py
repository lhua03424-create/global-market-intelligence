"""TEST ONLY synthetic responses and temporary databases; no real HTTP."""
import hashlib
import io
import json
import ssl
import tempfile
import unittest
from email.message import Message
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.error import HTTPError, URLError
from market_intelligence import bls_employment as b, news, runner, candidates, pipeline
from market_intelligence.cli import main
from contextlib import redirect_stdout

NOW='2026-01-02T00:00:00+00:00'
DIRECTORY=('<html><!-- TEST ONLY --><a href="'+b.RSS+'">Employment Situation</a></html>').encode()
RSS=(Path(__file__).parent/'fixtures/bls.xml').read_bytes()


class Response(io.BytesIO):
    def __init__(self,body,url,mime,status=200):
        super().__init__(body);self.url=url;self.status=status
        self.headers=Message();self.headers['Content-Type']=mime
    def geturl(self):return self.url


class BLSEmploymentTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.db=Path(self.tmp.name)/'news.sqlite3'
        blocker=patch('urllib.request.OpenerDirector.open',side_effect=AssertionError('Network forbidden'))
        blocker.start();self.addCleanup(blocker.stop)
        c=runner.state_connection(self.db);c.close()

    def run_feed(self,responses):
        with patch.object(news,'urlopen',side_effect=responses) as transport:
            with runner.collector_lock(self.db):
                result=runner.attempt(self.db,900,fetch=lambda:news.fetch_feed(b.CODE),now=lambda:NOW,source_code=b.CODE,manual_bls=True)
        return result,transport.call_count

    def directory(self):return Response(DIRECTORY,b.DIRECTORY,'text/html')
    def rss(self,body=RSS,mime='application/rss+xml'):return Response(body,b.RSS,mime)

    def test_old_disabled_history_unchanged(self):
        c=runner.state_connection(self.db)
        with c:c.execute("UPDATE source_state SET request_count=2,last_error='http_error_403',http_status=403,consecutive_failures=2,last_attempt_at=?,next_attempt_at=? WHERE source_code='BLS'",(NOW,'2026-01-03T00:00:00+00:00'))
        c.close();before=runner.read_state(self.db,'BLS');fetch=Mock(side_effect=AssertionError('Forbidden'))
        r=runner.collect_sources(self.db,900,('BLS',),fetch=fetch)
        self.assertEqual(r['sources']['BLS']['skipped'],'blocked_by_upstream');fetch.assert_not_called()
        self.assertEqual(before,runner.read_state(self.db,'BLS'))
        self.assertEqual(runner.status_sources(self.db)['sources']['BLS']['last_error'],'http_error_403')

    def test_active_links(self):
        self.assertTrue(b.active_link(DIRECTORY))
        self.assertTrue(b.active_link(b'<a href="empsit.rss">Employment Situation</a>'))

    def test_inactive_and_impostor_links(self):
        for html in ('<!-- <a href="'+b.RSS+'">x</a> -->',b.RSS,
                     '<script>"<a href=\"'+b.RSS+'\">x</a>"</script>',
                     '<template><a href="'+b.RSS+'">x</a></template>',
                     '<a hidden href="'+b.RSS+'">x</a>',
                     '<textarea><a href="'+b.RSS+'">x</a></textarea>',
                     '<a style="display: none" href="'+b.RSS+'">x</a>',
                     '<a href="https://evil.invalid/feed/empsit.rss">x</a>',
                     '<a href="'+b.RSS+'?x=1">x</a>',
                     '<a href="'+b.RSS+'.bak">x</a>'):
            self.assertFalse(b.active_link(html.encode()),html)

    def test_exact_endpoint_policy(self):
        for url in (b.DIRECTORY,b.RSS):self.assertTrue(b.allowed(url))
        for url in (b.RSS.replace('https:','http:'),b.RSS.replace('blsmon1','www'),b.RSS+'?x=1',b.RSS.replace('bls.gov','bls.gov.evil.invalid')):
            self.assertFalse(b.allowed(url))

    def test_directory_failure_no_rss(self):
        result,count=self.run_feed([Response(b'<html>TEST ONLY no link</html>',b.DIRECTORY,'text/html')])
        self.assertEqual(count,1);self.assertEqual(result['error'],'directory_link_not_verified')

    def test_success_audit_and_dedup(self):
        result,count=self.run_feed([self.directory(),self.rss()]);self.assertEqual(count,2)
        self.assertEqual(result['received'],4);self.assertEqual(result['inserted'],3)
        state=b.view(self.db);self.assertEqual(len(state['requests']),2)
        self.assertEqual(state['requests'][0]['sha256'],hashlib.sha256(RSS).hexdigest())
        rows,_=news.parse_feed(RSS,NOW,b.CODE);self.assertEqual(news.save_news(self.db,rows),0)
        self.assertEqual(state['status'],'UNAVAILABLE')
        self.assertFalse(state['gate']['automatic_allowed'])  # Synthetic response cannot approve a source.

    def test_repeat_before_due_zero_requests(self):
        self.run_feed([self.directory(),self.rss()])
        result,count=self.run_feed([]);self.assertEqual(count,0);self.assertEqual(result['skipped'],'waiting')

    def test_403_no_retry(self):
        result,count=self.run_feed([self.directory(),HTTPError(b.RSS,403,'private',{},None)])
        self.assertEqual(count,2);self.assertEqual(result['next_attempt_at'],'2026-01-03T00:00:00+00:00')
        self.assertEqual(b.view(self.db)['status'],'UNAVAILABLE')

    def test_429_no_retry(self):
        result,count=self.run_feed([HTTPError(b.DIRECTORY,429,'private',{},None)])
        self.assertEqual(count,1);self.assertEqual(result['next_attempt_at'],'2026-01-02T01:00:00+00:00')

    def test_certificate_failure(self):
        result,count=self.run_feed([URLError(ssl.SSLCertVerificationError('private'))])
        self.assertEqual(count,1);self.assertEqual(result['error'],'tls_certificate_verification_failed')

    def test_redirect_rejected(self):
        for url in ('https://other.invalid/',b.RSS):
            with self.subTest(url=url):
                with patch.object(news,'urlopen',return_value=Response(DIRECTORY,url,'text/html')):
                    with self.assertRaises(b.EntryError):b.fetch()

    def test_302_not_followed(self):
        result,count=self.run_feed([HTTPError(b.DIRECTORY,302,'private',{},None)])
        self.assertEqual(count,1);self.assertEqual(result['error'],'http_error_302')
        self.assertEqual(b.view(self.db)['requests'][0]['redirected'],1)

    def test_bad_content_type(self):
        result,count=self.run_feed([self.directory(),self.rss(mime='text/html')])
        self.assertEqual(count,2);self.assertEqual(result['error'],'unexpected_content_type')

    def test_bad_xml(self):
        result,count=self.run_feed([self.directory(),self.rss(b'<invalid')])
        self.assertEqual(count,2);self.assertEqual(result['error'],'invalid_feed_or_configuration')

    def test_missing_title_and_unofficial_links(self):
        body=b'<rss><channel><item><title>x</title><link>https://evil.invalid/</link></item><item><link>https://www.bls.gov/x</link></item></channel></rss>'
        rows,warnings=news.parse_feed(body,NOW,b.CODE);self.assertEqual(rows,[]);self.assertEqual(len(warnings),2)
        result,count=self.run_feed([self.directory(),self.rss(body)])
        self.assertEqual(count,2);self.assertIn('error',result)
        self.assertEqual(b.view(self.db)['state']['warning_count'],2)

    def test_unknown_timezone_preserved(self):
        body=RSS.replace(b'Fri, 02 Oct 2020 08:30:00 -0400',b'Fri, 02 Oct 2020 08:30:00')
        rows,_=news.parse_feed(body,NOW,b.CODE);self.assertIsNone(rows[0]['published_at']);self.assertTrue(rows[0]['published_at_raw'])

    def test_independent_state(self):
        old=runner.read_state(self.db,'BLS');self.run_feed([self.directory(),self.rss()])
        self.assertEqual(old,runner.read_state(self.db,'BLS'))

    def test_plan_and_view_read_only(self):
        before=self.db.read_bytes()
        with patch.object(news,'urlopen',side_effect=AssertionError('Forbidden')):
            with redirect_stdout(io.StringIO()) as out:self.assertEqual(main(['--db',str(self.db),'bls-employment-refresh','--plan']),0)
            self.assertEqual(json.loads(out.getvalue())['network_requests'],0)
            b.view(self.db)
        self.assertEqual(before,self.db.read_bytes())

    def test_failed_cli_exit_status(self):
        with patch.object(news,'urlopen',side_effect=HTTPError(b.DIRECTORY,403,'private',{},None)) as transport:
            with redirect_stdout(io.StringIO()):
                code=main(['--db',str(self.db),'bls-employment-refresh'])
        self.assertEqual(code,1);self.assertEqual(transport.call_count,1)

    def test_candidate_mapping(self):
        self.assertEqual(candidates.SOURCE_CATEGORY[b.CODE],'inflation_employment')
        rows,_=news.parse_feed(RSS,NOW,b.CODE)
        self.assertIn('Employment Situation',rows[0]['source_name'])
        self.assertEqual(rows[0]['country_region'],'US')

    def test_candidate_and_report_integration(self):
        from tests.test_report_builder import data, report
        rows,_=news.parse_feed(RSS,NOW,b.CODE)
        for row in rows:
            row.update(published_at='2026-11-27T12:00:00+00:00',input_table='news',evidence_type='official evidence')
        events,stats=candidates.build(rows,'2026-11-27T14:00:00+00:00')
        self.assertTrue(events)
        self.assertIn('inflation_employment',events[0]['categories'])
        self.assertEqual(events[0]['evidence_status'],'confirmed')
        d=data(events);d['source_states']=[{'source_code':'BLS','last_error':'http_error_403'}]
        output=report(d)
        self.assertIn('Employment Situation',json.dumps(output))
        self.assertEqual(output['source_states'][0]['health'],'blocked_by_upstream')
        self.assertEqual(output['source_states'][0]['last_error'],'http_error_403')

    def test_html_base_not_assumed(self):
        self.assertFalse(b.active_link(b'<base href="https://evil.invalid/">'+DIRECTORY))

    def test_too_large(self):
        result,count=self.run_feed([Response(b'x'*(b.MAX_BYTES+1),b.DIRECTORY,'text/html')])
        self.assertEqual(count,1);self.assertEqual(result['error'],'file_too_large')

    def test_pipeline_old_zero_requests(self):
        with patch.object(pipeline,'DATA_DIR',Path(self.tmp.name)),patch.object(pipeline,'SOURCES',{'BLS':news.get_source('BLS')}):
            result=pipeline.collect_cycle(lambda:__import__('datetime').datetime.fromisoformat(NOW),lambda:None,fetch=Mock(side_effect=AssertionError('Forbidden')))
        self.assertEqual(result['BLS']['request_count'],0)
        self.assertEqual(result['BLS']['skipped'],'blocked_by_upstream')
