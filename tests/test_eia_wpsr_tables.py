import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from market_intelligence import eia_wpsr as w, eia_wpsr_tables as t


class TransportTests(unittest.TestCase):
    def setUp(self):
        d = tempfile.TemporaryDirectory(); self.addCleanup(d.cleanup)
        self.db = Path(d.name)/'news.sqlite3'
        self.now = '2020-07-10T12:00:00+00:00'
        c = w.connect(w.db_path(self.db))
        body = '<h1>'+w.TITLE+'</h1>'+''.join('<a href="'+u+'">CSV</a>' for u in t.URLS)
        with c: c.execute('INSERT INTO requests(url,http_status,content_type,payload) VALUES (?,?,?,?)', (w.INDEX,200,'text/html',body.encode()))
        c.close()
        p = patch('socket.socket.connect',side_effect=AssertionError('offline')); p.start();self.addCleanup(p.stop)

    def run_tables(self, f):
        return t.refresh(self.db,f,lambda:self.now,lambda _:None)

    def test_plan_readonly(self):
        before=w.db_path(self.db).read_bytes()
        self.assertEqual(t.plan(self.db)['request_count'],0)
        self.assertEqual(before,w.db_path(self.db).read_bytes())

    def test_missing_exact_link(self):
        c=sqlite3.connect(w.db_path(self.db))
        with c:c.execute('UPDATE requests SET payload=?',(b'<h1>Weekly Petroleum Status Report</h1>',))
        c.close()
        with self.assertRaises(w.ParseError):self.run_tables(lambda u:self.fail('network'))

    def test_four_exchanges_no_signature_or_index(self):
        calls=[]
        def fetch(u):
            calls.append(u)
            if u in t.URLS:return 302,'text/html',None,u.replace('/wpsr/','/secure/wpsr/')+'?sig=TEST_ONLY_SECRET'
            return 200,'text/csv',b'TEST ONLY unknown layout',None
        r=self.run_tables(fetch)
        self.assertEqual(r['request_count'],4);self.assertEqual(r['redirect_count'],2)
        self.assertNotIn(w.INDEX,calls)
        self.assertNotIn(b'TEST_ONLY_SECRET',w.db_path(self.db).read_bytes())
        self.assertEqual(sum(x['http_status']==200 for x in r['results']),2)

    def test_unsafe_redirect_stops(self):
        for url in ('http://ir.eia.gov/secure/wpsr/a','https://evil.example/secure/wpsr/a','https://ir.eia.gov/other/a'):
            with self.subTest(url=url):
                with self.assertRaises(w.ParseError): t.j.redirect_target(url)
        self.assertEqual(self.run_tables(lambda u:(302,'text/html',None,'https://evil.example/a'))['request_count'],1)

    def test_terminal_http(self):
        r=self.run_tables(lambda u:(429,'text/html',None,None))
        self.assertEqual(r['request_count'],1)
        self.assertEqual(self.run_tables(lambda u:self.fail('retry'))['status'],'BLOCKED_BY_UPSTREAM')

    def test_403(self):
        self.assertEqual(self.run_tables(lambda u:(403,'text/html',None,None))['request_count'],1)

    def test_certificate_error_stops(self):
        from market_intelligence.ofac_transport import NetworkFailure
        def fail(u):raise NetworkFailure('certificate_invalid','tls_handshake')
        self.assertEqual(self.run_tables(fail)['request_count'],1)

    def test_redirect_budget(self):
        r=self.run_tables(lambda u:(302,'text/html',None,'https://ir.eia.gov/secure/wpsr/a?sig=TEST_ONLY'))
        self.assertEqual(r['request_count'],3)
        self.assertEqual(r['results'][-1]['error_type'],'redirect_rejected')

    def test_crash_raw_retained_backoff(self):
        with patch.object(t,'parse_saved',side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):self.run_tables(lambda u:(200,'text/csv',b'TEST ONLY',None))
        c=sqlite3.connect(w.db_path(self.db))
        self.assertEqual(c.execute('SELECT payload FROM requests WHERE id=2').fetchone()[0],b'TEST ONLY');c.close()
        self.assertEqual(self.run_tables(lambda u:self.fail('network'))['status'],'BACKOFF')

    def test_invalid_mime_stops(self):
        r=self.run_tables(lambda u:(200,'text/html',b'TEST ONLY',None))
        self.assertEqual(r['request_count'],1)

    def test_size_stops(self):
        self.assertEqual(self.run_tables(lambda u:(200,'text/csv',b'x'*(w.MAX_BYTES+1),None))['request_count'],1)

    def test_actual_302_headers_and_final_200(self):
        import io
        from email.message import Message
        from urllib.error import HTTPError
        from unittest.mock import Mock
        headers=Message();headers['Location']='https://ir.eia.gov/secure/wpsr/table1.csv?sig=TEST_ONLY'
        headers['Content-Type']='text/plain'
        opener=Mock();opener.open.side_effect=HTTPError(t.URLS[0],302,'Found',headers,io.BytesIO(b''))
        with patch.object(t,'build_opener',return_value=opener):
            r=t.exchange(t.URLS[0])
        self.assertEqual(r[0],302);self.assertEqual(r[3],headers['Location']);self.assertEqual(opener.open.call_count,1)
        response=Mock();response.status=200;response.geturl.return_value=headers['Location']
        response.headers=headers;response.read.return_value=b'TEST ONLY'
        response.__enter__=Mock(return_value=response);response.__exit__=Mock(return_value=None)
        opener.open.side_effect=None;opener.open.return_value=response
        with patch.object(t,'build_opener',return_value=opener):
            r=t.exchange(headers['Location'])
        self.assertEqual(r,(200,'text/plain',b'TEST ONLY',None))

    def test_no_arbitrary_initial_url(self):
        for url in ('https://other.eia.gov/wpsr/table1.csv','https://ir.eia.gov/wpsr/table2.csv',t.URLS[0]+'?sig=TEST_ONLY'):
            with self.subTest(url=url):
                with self.assertRaises(w.ParseError):t.exchange(url)

    def test_plan_cli_zero_network(self):
        import io
        from market_intelligence.cli import main
        output=io.StringIO();before=w.db_path(self.db).read_bytes()
        with patch('sys.stdout',output),patch.object(t,'exchange',side_effect=AssertionError('no network')):
            main(['--db',str(self.db),'eia-wpsr-tables-refresh','--plan'])
        self.assertEqual(json.loads(output.getvalue())['request_count'],0)
        self.assertEqual(before,w.db_path(self.db).read_bytes())


class ParserTests(unittest.TestCase):
    def fixture(self):
        return (Path(__file__).parent/'fixtures/wpsr_table1_structure_test_only.csv').read_bytes()

    def parse(self, data=None):
        return t.parse_saved(self.fixture() if data is None else data,'text/csv',t.URLS[0])

    def with_units(self):
        return self.fixture().replace(b'STUB_1,01/',b'Units,million barrels\nSTUB_1,01/').replace(b'STUB_1,STUB_2',b'Units,thousand barrels per day\nSTUB_1,STUB_2')

    def test_actual_structure_missing_units_never_promoted(self):
        r=self.parse();self.assertEqual(r['data_week'],'2020-01-10')
        self.assertEqual(r['fields'],{});self.assertEqual(len(r['unconfirmed_fields']),10)
        self.assertIsNone(r['unconfirmed_fields']['production']['cells']['Current']['unit'])
        self.assertEqual(r['parse_status'],'PARTIAL')

    def test_explicit_test_units_preserved(self):
        r=self.parse(self.with_units())
        self.assertEqual(r['fields']['production']['cells']['Current']['value'],'1200')
        self.assertEqual(r['fields']['production']['cells']['Current']['raw'],'1,200')
        self.assertEqual(r['fields']['production']['cells']['Current']['unit'],'thousand barrels per day')
        self.assertEqual(r['fields']['commercial_crude_oil']['cells']['Current']['unit'],'million barrels')

    def test_units_do_not_leak_across_header_blocks(self):
        r=self.parse(self.fixture().replace(b'STUB_1,01/',b'Units,million barrels\nSTUB_1,01/'))
        self.assertIn('commercial_crude_oil',r['fields']);self.assertIn('production',r['unconfirmed_fields'])

    def test_difference_mismatch_separate(self):
        f=self.parse()['unconfirmed_fields']['commercial_crude_oil']
        self.assertEqual(f['cells']['Change']['value'],'9.999')
        self.assertEqual(f['recomputation_check']['recomputed'],'10.000')
        self.assertFalse(f['recomputation_check']['matches_official'])

    def test_missing_official_change_never_derived(self):
        r=self.parse(self.fixture().replace(b'90.000,9.999',b'90.000,'))
        f=r['unconfirmed_fields']['commercial_crude_oil']
        self.assertIsNone(f['cells']['Change']['value']);self.assertEqual(f['recomputation_check']['recomputed'],'10.000')

    def test_footnotes_empty_cells_and_revision(self):
        raw=self.fixture().replace(b'100.000,90.000,9.999',b'100.000R,,9.999')+b'Footnote: TEST ONLY revised value\n'
        r=self.parse(raw);f=r['unconfirmed_fields']['commercial_crude_oil']
        self.assertTrue(f['cells']['Current']['revision_marker']);self.assertTrue(f['cells']['Previous']['missing'])
        self.assertEqual(len(r['footnotes']),1)

    def test_percent_and_missing_markers(self):
        self.assertEqual(t.decimal_cell('90.5%','percent')['value'],'90.5')
        self.assertTrue(t.decimal_cell('N/A','percent')['missing'])
        with self.assertRaises(w.ParseError):t.decimal_cell('90.5%',None)

    def test_strict_numeric(self):
        for value in ('NaN','1e9','=1+1','12,34','Infinity'):
            with self.subTest(value=value):
                with self.assertRaises(w.ParseError):t.decimal_cell(value,'percent')

    def test_no_publication_borrowed(self):
        r=self.parse();self.assertIsNone(r['publication_date']);self.assertIsNone(r['official_time']['utc'])

    def test_cp1252_legacy_marker(self):
        b=self.fixture().replace(b'90.000',bytes([0x96])+b' '+bytes([0x96]))
        r=self.parse(b);self.assertEqual(r['csv_encoding'],'windows-1252')
        self.assertTrue(r['unconfirmed_fields']['commercial_crude_oil']['cells']['Previous']['missing'])

    def test_duplicate_label_rejected(self):
        b=self.fixture(); row=b.splitlines()[3]
        b=b.replace(row,row+b'\n'+row)
        with self.assertRaises(w.ParseError):self.parse(b)

    def test_no_near_label_guess(self):
        r=self.parse(self.fixture().replace(b'Commercial (Excluding SPR)',b'Commercial estimated (Excluding SPR)'))
        self.assertNotIn('commercial_crude_oil',r['unconfirmed_fields'])

    def test_mixed_block_weeks(self):
        b=self.fixture().replace(b'STUB_2,01/10/20,01/03/20',b'STUB_2,01/17/20,01/10/20')
        with self.assertRaisesRegex(w.ParseError,'mixed_data_weeks'):self.parse(b)

    def test_ambiguous_date_groups(self):
        b=self.fixture().replace(b'01/11/19,Difference,Percent Change',b'01/10/20,01/03/20,Difference')
        with self.assertRaisesRegex(w.ParseError,'ambiguous_weekly_columns'):self.parse(b)

    def test_table9_no_guessed_structure(self):
        with self.assertRaisesRegex(w.ParseError,'table9_structure_unverified'):
            t.parse_saved(self.fixture(),'text/csv',t.URLS[1])

    def test_row_and_cell_limits(self):
        with patch.object(w,'MAX_ROWS',2):
            with self.assertRaises(w.ParseError):self.parse()
        with patch.object(w,'MAX_CELL',5):
            with self.assertRaises(w.ParseError):self.parse()

    def pair(self):
        import copy
        first=self.parse(self.with_units());second=copy.deepcopy(first)
        second['table_number']=9;second['data_url']=t.URLS[1]
        return first,second

    def test_same_week_equal_indicators_keep_references(self):
        a,b=self.pair();r=t.combine([a,b]);f=r['fields']['production']
        self.assertEqual(len(f['references']),2);self.assertFalse(f['conflict']);self.assertEqual(f['primary']['table_number'],1)
        self.assertEqual(r['fields']['refinery_inputs']['primary']['table_number'],9)

    def test_two_table_week_mismatch_no_merge(self):
        a,b=self.pair();b['data_week']='2020-01-17';r=t.combine([a,b])
        self.assertEqual(r['fields'],{});self.assertIn('mixed_data_weeks',r['warnings'])

    def test_two_table_conflict_no_primary(self):
        a,b=self.pair();b['fields']['production']['cells']['Current']['value']='999'
        r=t.combine([a,b]);self.assertIsNone(r['fields']['production']['primary'])
        self.assertIn('conflicting_official_tables:production',r['warnings'])

    def test_different_units_not_silently_converted(self):
        a,b=self.pair();b['fields']['commercial_crude_oil']['cells']['Current']['unit']='thousand barrels'
        self.assertTrue(t.combine([a,b])['fields']['commercial_crude_oil']['conflict'])

    def test_decimal_precision_equal(self):
        a,b=self.pair();b['fields']['production']['cells']['Current']['value']='1200.0'
        self.assertFalse(t.combine([a,b])['fields']['production']['conflict'])

    def test_unknown_fields_and_unconfirmed_table_remain_partial(self):
        r=t.combine([self.parse()]);self.assertEqual(r['fields'],{})
        self.assertIn('table_unavailable',r['warnings']);self.assertEqual(r['parse_status'],'PARTIAL')

    def test_not_net_imports_of_all_products(self):
        b=self.fixture().replace(b'Crude Oil Supply ,(7)     Net Imports (Including SPR)',b'Net Imports of Crude and Petroleum Products ,(7)     Net Imports (Including SPR)')
        self.assertNotIn('net_imports',self.parse(b)['unconfirmed_fields'])

    def test_parser_timeout(self):
        with patch.object(t.time,'monotonic',side_effect=[0,3]):
            with self.assertRaisesRegex(w.ParseError,'parse_timeout'):self.parse()

    def test_non_numeric_unknown_row_not_interpreted(self):
        r=self.parse(self.fixture()+b'Unknown,unconfirmed,a,b,c,d,e,f,g,h,i,j,k\n')
        self.assertEqual(len(r['unconfirmed_fields']),10)


class PersistenceTests(unittest.TestCase):
    setUp = TransportTests.setUp
    run_tables = TransportTests.run_tables
    def payload(self):return (Path(__file__).parent/'fixtures/wpsr_table1_structure_test_only.csv').read_bytes()

    def test_first_failure_correction_preserved(self):
        with patch.object(t,'parse_saved',side_effect=w.ParseError('unconfirmed_csv_structure')):
            r=self.run_tables(lambda u:(200,'text/csv',self.payload(),None))
        before=w.read(self.db)['requests']
        correction=t.reparse(self.db,r['results'][0]['request_id'],lambda:self.now)
        self.assertEqual(correction['storage_outcome'],'inserted')
        self.assertEqual(w.read(self.db)['requests'],before)
        self.assertEqual(t.reparse(self.db,r['results'][0]['request_id'],lambda:self.now),correction)
        self.assertEqual(len(w.read(self.db)['parser_corrections']),1)

    def test_raw_identical_duplicate_changed_revision(self):
        raw=self.payload();e=t.parse_saved(raw,'text/csv',t.URLS[0]);c=w.connect(w.db_path(self.db))
        try:
            self.assertEqual(t.store(c,e,1,raw,self.now),'inserted')
            self.assertEqual(t.store(c,e,2,raw,self.now),'duplicate')
            altered=raw.replace(b'100.000',b'101.000')
            revised=t.parse_saved(altered,'text/csv',t.URLS[0])
            self.assertEqual(t.store(c,revised,3,altered,self.now),'revision')
            rows=c.execute('SELECT * FROM versions ORDER BY id').fetchall()
            self.assertEqual(len(rows),2);self.assertEqual(rows[0]['first_seen_at'],rows[1]['first_seen_at'])
        finally:c.close()

    def test_readonly_review_preserves_bytes(self):
        self.run_tables(lambda u:(200,'text/csv',self.payload(),None))
        before=w.db_path(self.db).read_bytes();r=t.review(self.db)
        self.assertEqual(r['request_count'],0);self.assertEqual(before,w.db_path(self.db).read_bytes())
