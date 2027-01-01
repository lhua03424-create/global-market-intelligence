import copy
import io
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from market_intelligence import eia_wpsr as w,eia_wpsr_tables as t,eia_wpsr_units as u


class UnitTests(unittest.TestCase):
    def setUp(self):
        d=tempfile.TemporaryDirectory();self.addCleanup(d.cleanup);self.db=Path(d.name)/'news.sqlite3'
        self.now='2020-01-15T00:00:00+00:00'
        c=w.connect(w.db_path(self.db))
        html='<h1>'+w.TITLE+'</h1>'+''.join('<a href="'+x+'" title="TEST ONLY">file</a>' for x in t.URLS+u.PDFS)
        with c:c.execute('INSERT INTO requests(url,http_status,content_type,payload) VALUES (?,?,?,?)',(w.INDEX,200,'text/html',html.encode()))
        c.close()
        p=patch('socket.socket.connect',side_effect=AssertionError('network forbidden'));p.start();self.addCleanup(p.stop)

    def run_once(self,fetch):return u.refresh(self.db,fetch,lambda:self.now,lambda _:None)

    def pages(self,n=1):return json.loads((Path(__file__).parent/'fixtures/wpsr_unit_pages_test_only.json').read_text())['table'+str(n)]

    def csv(self):
        b=(Path(__file__).parent/'fixtures/wpsr_table1_structure_test_only.csv').read_bytes()
        p=t.parse_saved(b,'text/csv',t.URLS[0]);p['file_sha256']=w.sha(b)
        return p

    def test_plan_readonly(self):
        b=w.db_path(self.db).read_bytes();self.assertEqual(u.plan(self.db)['request_count'],0)
        self.assertEqual(b,w.db_path(self.db).read_bytes())

    def test_commented_links_not_active_discovery(self):
        c=sqlite3.connect(w.db_path(self.db))
        s='<h1>'+w.TITLE+'</h1><a href="'+t.URLS[1]+'">CSV</a>'+''.join('<!--a href="'+x+'">PDF</a-->' for x in u.PDFS)
        with c:c.execute('UPDATE requests SET payload=?',(s.encode(),))
        c.close()
        self.assertEqual([f['status'] for f in u.plan(self.db)['files']],['READY','NOT_DISCOVERED_ACTIVE_LINK','NOT_DISCOVERED_ACTIVE_LINK'])

    def test_backoff_stops_every_file(self):
        c=w.connect(w.db_path(self.db))
        with c:c.execute('INSERT INTO requests(url,status,next_attempt_at) VALUES (?,?,?)',(t.URLS[1],'FAILED','2030-01-01T00:00:00+00:00'))
        c.close();self.assertEqual(self.run_once(lambda *a:self.fail('no request'))['status'],'BACKOFF')

    def test_csv_temporary_tls_stops_file_not_pdf(self):
        from market_intelligence.ofac_transport import NetworkFailure
        calls=[]
        def fetch(url,stable):
            calls.append(stable)
            if stable==t.URLS[1]:raise NetworkFailure('tls_handshake_temporary','tls_handshake')
            return 200,'application/pdf',b'%PDF-TEST ONLY',None
        with patch.object(u,'parse_pdf',return_value={'parse_status':'PARTIAL','page_count':1}):r=self.run_once(fetch)
        self.assertEqual(calls,list(u.URLS));self.assertEqual(r['request_count'],3)

    def test_403_stops_all(self):
        self.assertEqual(self.run_once(lambda *a:(403,'text/plain',None,None))['request_count'],1)

    def test_429_stops_all(self):
        self.assertEqual(self.run_once(lambda *a:(429,'text/plain',None,None))['request_count'],1)

    def test_certificate_stops_all(self):
        from market_intelligence.ofac_transport import NetworkFailure
        def fail(*a):raise NetworkFailure('certificate_invalid','tls_handshake')
        self.assertEqual(self.run_once(fail)['request_count'],1)

    def test_pdf_redirect_exact_boundary(self):
        self.assertEqual(u.redirect_target(u.PDFS[0]+'?sig=TEST_ONLY',u.PDFS[0]),u.PDFS[0]+'?sig=TEST_ONLY')
        for x in ('http://www.eia.gov/petroleum/supply/weekly/pdf/a.pdf','https://ir.eia.gov/petroleum/supply/weekly/pdf/a.pdf','https://www.eia.gov/other/a.pdf'):
            with self.assertRaises(w.ParseError):u.redirect_target(x,u.PDFS[0])

    def test_five_exchange_cap_signatures_not_saved(self):
        def fetch(url,stable):
            if '?' not in url:
                return 302,'text/html',None,(url.replace('/wpsr/','/secure/wpsr/') if stable==t.URLS[1] else url)+'?sig=TRANSIENT_TEST_ONLY'
            return 200,'application/pdf' if stable in u.PDFS else 'text/csv',b'TEST ONLY',None
        with patch.object(u,'parse_pdf',return_value={'parse_status':'PARTIAL','page_count':1}):r=self.run_once(fetch)
        self.assertEqual(r['request_count'],5);self.assertNotIn(b'TRANSIENT_TEST_ONLY',w.db_path(self.db).read_bytes())
        self.assertEqual(r['index_requests'],0)

    def test_crash_preserves_raw(self):
        with patch.object(t,'parse_saved',side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):self.run_once(lambda *a:(200,'text/csv',b'TEST ONLY',None))
        c=sqlite3.connect(w.db_path(self.db));self.assertEqual(c.execute('SELECT payload FROM requests WHERE id=2').fetchone()[0],b'TEST ONLY');c.close()

    def test_success_never_redownloaded(self):
        c=w.connect(w.db_path(self.db))
        with c:
            for url in u.URLS:c.execute('INSERT INTO requests(url,http_status,payload) VALUES (?,200,?)',(url,b'TEST ONLY'))
        c.close();self.assertEqual(self.run_once(lambda *a:self.fail('no redownload'))['request_count'],0)

    def test_block_units_and_citations(self):
        pdf=u.parse_unit_pages(self.pages(),u.PDFS[0],'test-hash');r=u.bind_units(self.csv(),pdf)
        a=r['fields']['commercial_crude_oil']['cells']['Current'];b=r['fields']['production']['cells']['Current']
        self.assertEqual(a['unit'],'million barrels');self.assertEqual(a['unit_evidence_page'],1)
        self.assertEqual(b['unit'],'thousand barrels per day');self.assertEqual(b['unit_evidence_page'],2)
        self.assertEqual(a['pdf_sha256'],'test-hash');self.assertEqual(a['unit_evidence_url'],u.PDFS[0])
        self.assertIn('commercial_crude_oil:change_mismatch',r['warnings'])

    def test_no_cross_block_unit_inheritance(self):
        pdf=u.parse_unit_pages(self.pages()[:1],u.PDFS[0],'test-hash');r=u.bind_units(self.csv(),pdf)
        self.assertIn('production',r['unconfirmed_fields']);self.assertIsNone(r['unconfirmed_fields']['production']['cells']['Current']['unit'])

    def test_uncertain_unit_no_promotion(self):
        pages=[self.pages()[0].replace('Million Barrels','some barrels')]
        r=u.bind_units(self.csv(),u.parse_unit_pages(pages,u.PDFS[0],'test-hash'))
        self.assertEqual(r['fields'],{})

    def test_unit_week_mismatch(self):
        pdf=u.parse_unit_pages(self.pages(),u.PDFS[0],'test-hash');pdf['data_week']='2020-01-17'
        with self.assertRaisesRegex(w.ParseError,'mixed_data_weeks'):u.bind_units(self.csv(),pdf)

    def test_invalid_page_citation(self):
        pdf=u.parse_unit_pages(self.pages(),u.PDFS[0],'test-hash');pdf['units']['stocks']['unit_evidence_page']=0
        with self.assertRaises(w.ParseError):u.bind_units(self.csv(),pdf)

    def test_ambiguous_unit_heading(self):
        with self.assertRaises(w.ParseError):u.parse_unit_pages(self.pages()+[self.pages()[1]],u.PDFS[0],'test-hash')

    def test_pdf_file_validation(self):
        for data,mime,expected in [(b'fake','application/pdf','invalid_pdf_signature'),(b'%PDF-','text/html','invalid_content_type'),(b'%PDF-'+b'x'*(u.MAX_BYTES),'application/pdf','file_too_large')]:
            with self.assertRaisesRegex(u.boj_pdf.PDFError,expected):u.parse_pdf(data,mime,u.PDFS[0])

    def test_pdf_unconfirmed_title(self):
        with self.assertRaises(w.ParseError):u.parse_unit_pages(['TEST ONLY wrong table'],u.PDFS[0],'test-hash')


class Table9Tests(unittest.TestCase):
    def raw(self):return (Path(__file__).parent/'fixtures/wpsr_table9_structure_test_only.csv').read_bytes()
    def parse(self,b=None):return t.parse_saved(self.raw() if b is None else b,'text/plain',t.URLS[1])

    def test_actual_structure_exact_target_labels(self):
        r=self.parse();self.assertEqual(r['data_week'],'2020-01-10')
        self.assertEqual(len(r['fields']),5);self.assertEqual(len(r['unconfirmed_fields']),6)
        self.assertEqual(r['fields']['refinery_utilization']['cells']['Current']['value'],'90.0')
        self.assertEqual(r['unconfirmed_fields']['refinery_inputs']['cells']['Current']['value'],'1500')

    def test_csv_unit_label_citations_not_fake_pdf(self):
        c=self.parse()['fields']['gasoline']['cells']['Current']
        self.assertEqual(c['unit'],'million barrels');self.assertEqual(c['unit_evidence_url'],t.URLS[1])
        self.assertIsNone(c['unit_evidence_page']);self.assertEqual(c['unit_evidence_kind'],'csv_explicit_label')

    def test_no_unit_inheritance(self):
        c=self.parse()['unconfirmed_fields']['production']['cells']['Current']
        self.assertIsNone(c['unit'])

    def test_no_official_difference_created(self):
        f=self.parse()['fields']['commercial_crude_oil']
        self.assertIsNone(f['cells']['Change']['value']);self.assertIsNone(f['cells']['Change']['raw'])
        self.assertEqual(f['recomputation_check']['recomputed'],'10.000')

    def test_no_pad_row_as_national(self):
        b=self.raw().replace(b'Crude Oil Inputs,',b'East Coast (PADD 1),')
        self.assertNotIn('refinery_inputs',self.parse(b)['unconfirmed_fields'])

    def test_no_gross_inputs_as_crude(self):
        b=self.raw().replace(b'Crude Oil Inputs,',b'Other Inputs,')
        self.assertNotIn('refinery_inputs',self.parse(b)['unconfirmed_fields'])

    def test_duplicate_current_date_not_averaged(self):
        f=self.parse()['unconfirmed_fields']['production']
        self.assertEqual(f['cells']['Current']['value'],'1200')
        self.assertEqual(f['cells']['Previous']['value'],'1100')

    def test_ambiguous_dates_rejected(self):
        with self.assertRaises(w.ParseError):self.parse(self.raw().replace(b'01/10/20,01/11/19',b'01/10/20,01/03/20'))

    def test_time_unknown(self):
        self.assertIsNone(self.parse()['publication_date']);self.assertIsNone(self.parse()['official_time']['utc'])

    def test_same_week_pending_units_no_primary(self):
        first=t.parse_saved((Path(__file__).parent/'fixtures/wpsr_table1_structure_test_only.csv').read_bytes(),'text/csv',t.URLS[0])
        r=t.combine([first,self.parse()])
        self.assertIsNone(r['fields']['commercial_crude_oil']['primary'])
        self.assertEqual(len(r['fields']['commercial_crude_oil']['references']),2)
        self.assertIn('comparison_incomplete:commercial_crude_oil',r['warnings'])

    def test_different_weeks_no_merge(self):
        a=self.parse();b=copy.deepcopy(a);b['table_number']=1;b['data_week']='2020-01-17'
        self.assertEqual(t.combine([a,b])['warnings'],['mixed_data_weeks'])

    def test_known_conflict_not_hidden_by_missing_difference(self):
        a=self.parse();b=copy.deepcopy(a);b['table_number']=1;b['data_url']=t.URLS[0]
        b['fields']['gasoline']['cells']['Current']['value']='999'
        r=t.combine([a,b]);self.assertIn('conflicting_official_tables:gasoline',r['warnings'])
        self.assertIsNone(r['fields']['gasoline']['primary'])


class PDFAndHistoryTests(unittest.TestCase):
    setUp = UnitTests.setUp
    pages = UnitTests.pages
    def make_pdf(self,pages=1,text=True,attached=False):
        from pypdf import PdfWriter
        from pypdf.generic import DictionaryObject,NameObject,DecodedStreamObject
        writer=PdfWriter()
        for i in range(pages):
            page=writer.add_blank_page(width=600,height=800)
            if text:
                font=DictionaryObject({NameObject('/Type'):NameObject('/Font'),NameObject('/Subtype'):NameObject('/Type1'),NameObject('/BaseFont'):NameObject('/Helvetica')})
                page[NameObject('/Resources')]=DictionaryObject({NameObject('/Font'):DictionaryObject({NameObject('/F1'):writer._add_object(font)})})
                lines=self.pages()[min(i,1)].splitlines()
                content='BT /F1 10 Tf 20 760 Td '+ ' 0 -20 Td '.join('('+line.replace('(','\\(').replace(')','\\)')+') Tj' for line in lines)+' ET'
                stream=DecodedStreamObject();stream.set_data(content.encode('ascii'));page[NameObject('/Contents')]=writer._add_object(stream)
        if attached:writer.add_attachment('TEST_ONLY_DO_NOT_EXECUTE.js',b'TEST ONLY; not executed')
        out=io.BytesIO();writer.write(out);return out.getvalue()

    def test_bounded_pdf_text_with_attachment(self):
        b=self.make_pdf(2,attached=True);r=u.parse_pdf(b,'application/pdf',u.PDFS[0])
        self.assertEqual(r['page_count'],2);self.assertEqual(len(r['units']),2)
        self.assertNotIn('DO_NOT_EXECUTE',json.dumps(r))

    def test_pdf_page_limit(self):
        with self.assertRaisesRegex(u.boj_pdf.PDFError,'page_limit_exceeded'):u.parse_pdf(self.make_pdf(11),'application/pdf',u.PDFS[0])

    def test_empty_pdf_text(self):
        with self.assertRaisesRegex(u.boj_pdf.PDFError,'UNSUPPORTED_PDF_TEXT'):u.parse_pdf(self.make_pdf(text=False),'application/pdf',u.PDFS[0])

    def test_malformed_pdf(self):
        with self.assertRaises(u.boj_pdf.PDFError):u.parse_pdf(b'%PDF-1.7 broken','application/pdf',u.PDFS[0])

    def test_unit_correction_appends_version_without_official_revision(self):
        raw=(Path(__file__).parent/'fixtures/wpsr_table1_structure_test_only.csv').read_bytes();pdf=self.make_pdf(2)
        c=w.connect(w.db_path(self.db))
        with c:
            rid=c.execute('INSERT INTO requests(url,http_status,content_type,payload,sha256,attempted_at,completed_at,status) VALUES (?,200,?,?,?,?,?,?)',(t.URLS[0],'text/csv',raw,w.sha(raw),self.now,self.now,'FAILED')).lastrowid
            pid=c.execute('INSERT INTO requests(url,http_status,content_type,payload,sha256,attempted_at,completed_at,status) VALUES (?,200,?,?,?,?,?,?)',(u.PDFS[0],'application/pdf',pdf,w.sha(pdf),self.now,self.now,'PARSED')).lastrowid
        e=t.parse_saved(raw,'text/csv',t.URLS[0]);t.store(c,e,rid,raw,self.now);c.close()
        first=w.read(self.db);r=u.correct_units(self.db,rid,pid,lambda:self.now)
        second=w.read(self.db);self.assertEqual(first['requests'],second['requests'])
        self.assertEqual(first['versions'][0],second['versions'][0]);self.assertEqual(len(second['versions']),2)
        self.assertEqual(r['official_revision'],0);self.assertEqual(len(r['evidence']['fields']),10)
        self.assertEqual(u.correct_units(self.db,rid,pid,lambda:self.now),r)
        self.assertEqual(len(w.read(self.db)['versions']),2)
