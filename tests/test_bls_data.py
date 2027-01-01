"""TEST ONLY artificial monthly numbers. All requests are mocked, never real BLS data."""
import copy
import io
import http.client
import json
import socket
import sqlite3
import ssl
import tempfile
import unittest
from contextlib import closing, redirect_stdout
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError, URLError

from market_intelligence import bls_data as b


def fixture():
    return {'status':'REQUEST_SUCCEEDED','message':[], 'Results':{'series':[
        {'seriesID':sid, 'data':[
            {'year':'2026','period':'M01','periodName':'January','value':'10.5','footnotes':[{}]},
            {'year':'2025','period':'M12','periodName':'December','value':'10.0','footnotes':[{}]}]}
        for sid in b.CONTRACTS]}}


class Response(io.BytesIO):
    def __init__(self, data=None, mime='application/json', url=b.URL, status=200, length=None):
        super().__init__(data if data is not None else b.dump(fixture()).encode())
        self.headers={'Content-Type':mime}
        if length is not None: self.headers['Content-Length']=str(length)
        self.url,self.status=url,status
    def geturl(self): return self.url


class BLSTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.db=Path(self.temp.name)/'bls-data.sqlite3'
        self.addCleanup(patch.stopall)
        patch.object(b,'DB',self.db).start()
        self.clock=patch.object(b,'now',return_value=datetime(2026,11,28,15,tzinfo=timezone.utc)).start()
        patch.object(socket.socket,'connect',side_effect=AssertionError('network forbidden')).start()
        patch('urllib.request.OpenerDirector.open',side_effect=AssertionError('network forbidden')).start()

    def run_refresh(self, response=None, error=None):
        with patch('market_intelligence.news.urlopen',return_value=response or Response(),side_effect=error) as net:
            result=b.refresh()
        self.assertLessEqual(net.call_count,1)
        return result

    def advance(self):
        self.clock.return_value += timedelta(days=2)

    def parsed(self, data=None):
        return b.parse(data or fixture(),(2025,2026))[0]

    def test_contracts(self):
        self.assertEqual(list(b.CONTRACTS),['CUSR0000SA0','CUSR0000SA0L1E','LNS14000000','CES0000000001','CES0500000003'])
        self.assertEqual([b.contract(s)['unit'] for s in b.CONTRACTS],['index, 1982-84=100']*2+['percent','thousands of persons','US dollars per hour'])
        self.assertTrue(all(b.contract(s)['seasonally_adjusted'] for s in b.CONTRACTS))

    def test_single_post_no_key(self):
        with patch('market_intelligence.news.urlopen',return_value=Response()) as net:
            result=b.refresh()
        self.assertEqual(result['status'],'AVAILABLE')
        self.assertEqual(net.call_count,1)
        req=net.call_args.args[0]
        self.assertEqual(req.get_method(),'POST')
        self.assertEqual(json.loads(req.data),dict(seriesid=list(b.CONTRACTS),startyear='2025',endyear='2026'))

    def test_endpoint_whitelist(self):
        for url in ('http://api.bls.gov/publicAPI/v2/timeseries/data/','https://other.bls.gov/publicAPI/v2/timeseries/data/',b.URL+'?key=test','https://api.bls.gov.evil.test/'):
            with self.subTest(url=url),self.assertRaises(b.DataError): b.build_request(2026,url)

    def test_no_redirect_handler(self):
        from market_intelligence.news import NoRedirect
        with self.assertRaises(HTTPError):
            NoRedirect().redirect_request(b.build_request(2026),None,302,'',{},b.URL)

    def test_tls_context(self):
        from market_intelligence.news import tls_context
        ctx=tls_context()
        self.assertTrue(ctx.check_hostname)
        self.assertEqual(ctx.verify_mode,ssl.CERT_REQUIRED)

    def test_missing_extra_duplicate_series(self):
        for mode in ('missing','extra','duplicate'):
            data=fixture(); series=data['Results']['series']
            if mode=='missing': series.pop()
            elif mode=='extra': series.append(copy.deepcopy(series[0]))
            else: series[-1]=copy.deepcopy(series[0])
            with self.subTest(mode=mode),self.assertRaises(b.DataError): self.parsed(data)

    def test_api_failure_preserved(self):
        data=fixture();data.update(status='REQUEST_FAILED',message=['TEST ONLY unavailable'])
        result=self.run_refresh(Response(b.dump(data).encode()))
        self.assertEqual(result['audit']['api_status'],'REQUEST_FAILED')
        self.assertEqual(result['status'],'UNAVAILABLE')
        with closing(b.connect()) as db:
            self.assertEqual(db.execute('SELECT count(*) FROM versions').fetchone()[0],0)
            self.assertIsNotNone(db.execute('SELECT response FROM requests').fetchone()[0])

    def test_m13_excluded(self):
        data=fixture();data['Results']['series'][0]['data'].append(dict(year='2025',period='M13',value='99'))
        rows,warnings=b.parse(data,(2025,2026))
        self.assertEqual(len(rows),10);self.assertTrue(warnings)

    def test_month_period_validation(self):
        for period in ('M00','M14','Q01',None):
            data=fixture();data['Results']['series'][0]['data'][0]['period']=period
            with self.subTest(period=period),self.assertRaises(b.DataError): self.parsed(data)

    def test_all_months(self):
        import calendar
        data=fixture()
        data['Results']['series'][0]['data']=[dict(year='2026',period='M%02d'%m,periodName=calendar.month_name[m],value='12',footnotes=[]) for m in range(1,13)]
        self.assertEqual(len(self.parsed(data)),20)

    def test_invalid_numbers(self):
        for value in ('','NaN','Infinity','1e4','1,234',' 10','-1',None,10):
            with self.subTest(value=value),self.assertRaises(b.DataError):b.strict_number(value)

    def test_unit_conflict(self):
        for level in ('series','row'):
            data=fixture(); item=data['Results']['series'][0]
            (item if level=='series' else item['data'][0])['unit']='million barrels'
            with self.assertRaises(b.DataError): self.parsed(data)

    def test_duplicate_period(self):
        data=fixture();data['Results']['series'][0]['data']*=2
        with self.assertRaises(b.DataError):self.parsed(data)

    def test_previous_cross_year_and_formulas(self):
        result=self.run_refresh()['result']
        for item in result['series']:
            self.assertEqual(item['previous']['data_period'],'2025-12')
            self.assertEqual(item['current']['data_period'],'2026-01')
            expected='5.000000' if item['current']['calculation']=='percent_change' else '0.500000'
            self.assertEqual(item['derived']['value'],expected)
            self.assertEqual(item['derived']['kind'],'derived')
            self.assertEqual(len(item['derived']['inputs']),2)

    def test_rounding(self):
        rows=self.parsed(); current,previous=copy.deepcopy(rows[1]),copy.deepcopy(rows[0])
        current.update(value='4',calculation='percent_change');previous['value']='3'
        self.assertEqual(b.derived(current,previous)['value'],'33.333333')

    def test_gap_and_unit_derived_null(self):
        rows=self.parsed();current,previous=copy.deepcopy(rows[1]),copy.deepcopy(rows[0])
        previous['month']=10
        self.assertIsNone(b.derived(current,previous))
        previous['month']=12;previous['unit']='other'
        self.assertIsNone(b.derived(current,previous))
        self.assertIsNone(b.derived(current,None))

    def test_publication_null(self):
        for row in self.parsed():
            self.assertIsNone(row['published_at']);self.assertIsNone(row['published_at_raw'])

    def test_duplicates_and_first_seen(self):
        first=self.run_refresh();self.advance();second=self.run_refresh()
        self.assertEqual(second['result']['duplicates'],10)
        self.assertEqual(second['result']['revised'],0)
        self.assertEqual(first['result']['series'][0]['current']['first_seen_at'],second['result']['series'][0]['current']['first_seen_at'])
        self.assertNotEqual(first['result']['series'][0]['current']['latest_fetched_at'],second['result']['series'][0]['current']['latest_fetched_at'])

    def test_value_revision(self):
        self.run_refresh();self.advance();data=fixture();data['Results']['series'][0]['data'][0]['value']='11.5'
        result=self.run_refresh(Response(b.dump(data).encode()))
        self.assertEqual(result['result']['revised'],1)
        with closing(b.connect()) as db:self.assertEqual(db.execute('SELECT count(*) FROM versions').fetchone()[0],11)

    def test_format_only_numeric_duplicate(self):
        self.run_refresh();self.advance();data=fixture();data['Results']['series'][0]['data'][0]['value']='0010.5000'
        self.assertEqual(self.run_refresh(Response(b.dump(data).encode()))['result']['duplicates'],10)

    def test_footnote_order_not_revision(self):
        data=fixture(); notes=[{'code':'A','text':'TEST ONLY A'},{'code':'B','text':'TEST ONLY B'}]
        data['Results']['series'][0]['data'][0]['footnotes']=notes
        self.run_refresh(Response(b.dump(data).encode()));self.advance();notes.reverse()
        self.assertEqual(self.run_refresh(Response(b.dump(data).encode()))['result']['duplicates'],10)

    def test_no_key_read(self):
        import os
        original=os.environ.get
        def guarded(key,*args):
            if 'KEY' in key.upper():raise AssertionError('No key configuration may be read')
            return original(key,*args)
        with patch.object(os.environ,'get',side_effect=guarded):
            self.assertEqual(self.run_refresh()['status'],'AVAILABLE')

    def test_malformed_structure_fail_closed(self):
        for data in ({'status':'REQUEST_SUCCEEDED','message':[],'Results':[]}, {'status':'REQUEST_SUCCEEDED','message':[],'Results':{'series':[None]*5}}):
            self.advance()
            self.assertEqual(self.run_refresh(Response(b.dump(data).encode()))['status'],'UNAVAILABLE')

    def test_interrupted_request_retained_and_backoff(self):
        with patch('market_intelligence.news.urlopen',side_effect=KeyboardInterrupt),self.assertRaises(KeyboardInterrupt):b.refresh()
        state=b.view()
        self.assertEqual(state['requests'][0]['error_type'],'UNKNOWN_OUTCOME')
        with patch('market_intelligence.news.urlopen',side_effect=AssertionError('no repeat')):
            self.assertEqual(b.refresh()['http_requests'],0)

    def test_footnote_revision(self):
        self.run_refresh();self.advance();data=fixture();data['Results']['series'][0]['data'][0]['footnotes']=[{'code':'R','text':'TEST ONLY revision'}]
        self.assertEqual(self.run_refresh(Response(b.dump(data).encode()))['result']['revised'],1)

    def test_preliminary_revision(self):
        self.run_refresh();self.advance();data=fixture();data['Results']['series'][0]['data'][0]['preliminary']=True
        result=self.run_refresh(Response(b.dump(data).encode()))
        self.assertEqual(result['result']['revised'],1)
        self.assertTrue(result['result']['series'][0]['current']['preliminary'])

    def test_footnote_preliminary(self):
        data=fixture();data['Results']['series'][0]['data'][0]['footnotes']=[{'code':'P','text':'Preliminary TEST ONLY'}]
        self.assertTrue(next(r for r in self.parsed(data) if r['series_id']=='CUSR0000SA0' and r['month']==1)['preliminary'])

    def test_transaction_rollback_preserves_response(self):
        original=b.save_observations
        def fail(*args):
            original(*args)
            raise sqlite3.OperationalError('TEST ONLY transaction failure')
        with patch.object(b,'save_observations',side_effect=fail): result=self.run_refresh()
        self.assertEqual(result['status'],'UNAVAILABLE')
        with closing(b.connect()) as db:
            self.assertEqual(db.execute('SELECT count(*) FROM versions').fetchone()[0],0)
            self.assertIsNotNone(db.execute('SELECT response FROM requests').fetchone()[0])

    def test_corrupt_database_rejected(self):
        self.db.write_bytes(b'TEST ONLY not sqlite')
        with self.assertRaises(sqlite3.DatabaseError):b.view()

    def test_403_no_retry(self):
        result=self.run_refresh(error=HTTPError(b.URL,403,'secret error',{},None))
        self.assertEqual(result['audit']['http_status'],403)
        self.assertGreaterEqual(datetime.fromisoformat(result['next_attempt_at'])-self.clock.return_value,timedelta(days=1))
        self.assertNotIn('secret',b.dump(result))

    def test_429_backoff(self):
        result=self.run_refresh(error=HTTPError(b.URL,429,'',{'Retry-After':'7200'},None))
        self.assertGreaterEqual(datetime.fromisoformat(result['next_attempt_at'])-self.clock.return_value,timedelta(hours=2))

    def test_timeout(self):
        result=self.run_refresh(error=URLError(TimeoutError('TEST ONLY private text')))
        self.assertEqual(result['audit']['error_type'],'connect_timeout')

    def test_certificate(self):
        result=self.run_refresh(error=ssl.SSLCertVerificationError('TEST ONLY private text'))
        self.assertEqual(result['audit']['error_type'],'certificate_invalid')

    def test_redirect_stops(self):
        result=self.run_refresh(error=HTTPError(b.URL,302,'',{},None))
        self.assertEqual(result['audit']['error_type'],'http_error_302')

    def test_changed_final_url_stops(self):
        self.assertEqual(self.run_refresh(Response(url='https://evil.test/'))['status'],'UNAVAILABLE')

    def test_size_header(self):
        response=Response(length=b.MAX_BYTES+1)
        with patch.object(response,'read',side_effect=AssertionError('must not read')):
            self.assertEqual(self.run_refresh(response)['audit']['error_type'],'response_too_large')

    def test_size_stream(self):
        self.assertEqual(self.run_refresh(Response(b'x'*(b.MAX_BYTES+1)))['audit']['error_type'],'response_too_large')

    def test_content_type(self):
        self.assertEqual(self.run_refresh(Response(mime='text/html'))['audit']['error_type'],'invalid_content_type')

    def test_incomplete_http_response(self):
        response=Response()
        with patch.object(response,'read',side_effect=http.client.IncompleteRead(b'TEST ONLY')):
            self.assertEqual(self.run_refresh(response)['audit']['error_type'],'incomplete_http_response')

    def test_preliminary_conflict(self):
        data=fixture();row=data['Results']['series'][0]['data'][0]
        row.update(preliminary=False,footnotes=[{'code':'P','text':'Preliminary'}])
        with self.assertRaises(b.DataError):self.parsed(data)

    def test_invalid_json_saved(self):
        result=self.run_refresh(Response(b'{'))
        self.assertEqual(result['audit']['error_type'],'invalid_json')
        with closing(b.connect()) as db:self.assertEqual(db.execute('SELECT response FROM requests').fetchone()[0],b'{')

    def test_duplicate_json_keys(self):
        with self.assertRaises(b.DataError):b.decode(b'{"a":1,"a":2}')

    def test_waiting_zero_requests(self):
        self.run_refresh()
        with patch('market_intelligence.news.urlopen',side_effect=AssertionError('no request')):
            result=b.refresh()
        self.assertEqual(result['http_requests'],0)
        self.assertEqual(result['skipped'],'waiting')

    def test_plan_view_no_creation(self):
        self.assertEqual(b.plan()['http_requests'],0)
        self.assertEqual(b.view()['status'],'NOT_FETCHED')
        self.assertFalse(self.db.exists())

    def test_readonly_hash(self):
        self.run_refresh();before=b.digest(self.db.read_bytes());b.plan();b.view()
        self.assertEqual(before,b.digest(self.db.read_bytes()))

    def test_cli_offline(self):
        from market_intelligence.cli import main
        for args in (['bls-data-refresh','--plan'],['bls-data-evidence']):
            with redirect_stdout(io.StringIO()) as output:self.assertEqual(main(args),0)
            self.assertEqual(json.loads(output.getvalue())['http_requests'],0)

    def test_other_services_never_called(self):
        with patch('market_intelligence.runner.collect_sources',side_effect=AssertionError('collector forbidden')), \
             patch('market_intelligence.bls_employment.refresh',side_effect=AssertionError('RSS forbidden')), \
             patch('market_intelligence.candidates.connect',side_effect=AssertionError('candidate DB forbidden'),create=True):
            result=self.run_refresh()
        self.assertEqual(result['status'],'AVAILABLE')
        self.assertEqual(list(Path(self.temp.name).glob('*.sqlite3')),[self.db])


if __name__=='__main__': unittest.main()
