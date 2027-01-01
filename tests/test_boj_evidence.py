from contextlib import closing
import copy
import io
import json
import sqlite3
import tempfile
import unittest
from datetime import datetime,timedelta
from pathlib import Path
from unittest.mock import patch,Mock

from market_intelligence import boj_pdf as p,boj_evidence as b,candidates,analysis
from market_intelligence.cli import main
from market_intelligence.ofac_transport import NetworkFailure

FIX=Path(__file__).parent/'fixtures'
URL='https://www.boj.or.jp/en/mopo/mpmdeci/mpr_2020/k200123a.pdf'


def pages():return json.loads((FIX/'boj_statement_synthetic.json').read_text(encoding='utf-8'))['pages']


def synthetic_pdf(texts):
    """Minimal passive PDF generated locally, no binary/extracted official fixture in Git."""
    objects=[b'<< /Type /Catalog /Pages 2 0 R >>',b'',b'<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>']
    kids=[]
    for text in texts:
        page_id=len(objects)+1;stream_id=page_id+1;kids.append(str(page_id)+' 0 R')
        objects.append(('<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources << /Font << /F1 3 0 R >> >> /Contents '+str(stream_id)+' 0 R >>').encode())
        lines=['BT /F1 9 Tf 10 780 Td 11 TL']
        for line in text.splitlines():
            escaped=line.replace('\\','\\\\').replace('(','\\(').replace(')','\\)')
            lines.append('('+escaped+') Tj T*')
        lines.append('ET');stream='\n'.join(lines).encode('ascii')
        objects.append(b'<< /Length '+str(len(stream)).encode()+b' >>\nstream\n'+stream+b'\nendstream')
    objects[1]=('<< /Type /Pages /Kids ['+' '.join(kids)+'] /Count '+str(len(kids))+' >>').encode()
    result=b'%PDF-1.4\n';offsets=[0]
    for i,obj in enumerate(objects,1):offsets.append(len(result));result+=str(i).encode()+b' 0 obj\n'+obj+b'\nendobj\n'
    xref=len(result);result+=('xref\n0 '+str(len(objects)+1)+'\n0000000000 65535 f \n').encode()
    result+=b''.join(('%010d 00000 n \n'%n).encode() for n in offsets[1:])
    return result+('trailer\n<< /Size '+str(len(objects)+1)+' /Root 1 0 R >>\nstartxref\n'+str(xref)+'\n%%EOF\n').encode()


class ParsingTests(unittest.TestCase):
    def setUp(self):
        guard=patch('socket.socket.connect',side_effect=AssertionError('No network'))
        guard.start();self.addCleanup(guard.stop)

    def test_maintain_around_vote_dissent_separate_rates(self):
        r=p.parse_pages(pages(),URL)['evidence']
        self.assertEqual((r['overnight_call_rate']['value'],r['overnight_call_rate']['expression'],r['overnight_call_rate']['action']),(0.5,'around','maintain'))
        self.assertEqual((r['vote']['for_count'],r['vote']['against_count']),(8,1))
        self.assertEqual(r['vote']['result'],'majority')
        self.assertIn('0.75',str(r['dissenting_proposals']))
        self.assertEqual(r['other_rates']['complementary_deposit_facility']['value'],0.5)
        self.assertEqual(r['other_rates']['basic_loan_rate']['value'],0.75)
        self.assertEqual(r['other_rates']['basic_loan_rate']['effective_date'],'2020-01-24')
        self.assertIsNone(r['official_time']['utc'])
        self.assertTrue(all(c['page']==1 for c in r['citations']))

    def test_increase_explicit_bp_effective(self):
        text=pages()[0].replace('maintain the uncollateralized overnight call rate unchanged','raise the uncollateralized overnight call rate by 25 basis points effective from January 24, 2020')
        r=p.parse_pages([text],URL)['evidence']['overnight_call_rate']
        self.assertEqual((r['action'],r['basis_points'],r['effective_date']),('increase',25,'2020-01-24'))

    def test_decrease(self):
        r=p.parse_pages([pages()[0].replace('maintain the uncollateralized overnight call rate unchanged','lower the uncollateralized overnight call rate by 25 basis points')],URL)
        self.assertEqual(r['evidence']['overnight_call_rate']['action'],'decrease')

    def test_missing_members_and_action(self):
        text='\n\n'.join(s for s in pages()[0].split('\n\n') if not s.startswith('Voting') and 'maintain' not in s)
        r=p.parse_pages([text],URL)['evidence']
        self.assertIsNone(r['vote']['for_members']);self.assertEqual(r['overnight_call_rate']['action'],'unknown')

    def test_time_tokyo(self):
        self.assertEqual(p.official_time('2026-10-30','12:00 JST')['utc'],'2026-10-30T03:00:00+00:00')

    def test_type_signature_size(self):
        for data,ctype,kind in ((b'%PDF-1.4','text/html','invalid_content_type'),(b'html','application/pdf','invalid_pdf_signature'),(b'%PDF-'+b'x'*p.MAX_BYTES,'application/pdf','file_too_large')):
            with self.subTest(kind=kind),self.assertRaises(p.PDFError) as ctx:p.validate_file(data,ctype)
            self.assertEqual(ctx.exception.kind,kind)

    def test_pages_and_empty_text(self):
        for texts in ([pages()[0]]*11,[''],['\ufffd']):
            with self.assertRaises(p.PDFError):p.parse_pages(texts,URL)

    def test_real_local_pdf_extractor(self):
        extracted=p.extract(synthetic_pdf(pages()))
        self.assertEqual(len(extracted),1)
        self.assertIn('Statement on Monetary Policy',extracted[0])

    def test_pdf_worker_page_limit(self):
        with self.assertRaises(p.PDFError) as ctx:p.extract(synthetic_pdf(['TEST']*11))
        self.assertEqual(ctx.exception.kind,'page_limit_exceeded')

    def test_pdf_worker_bad_text(self):
        with self.assertRaises(p.PDFError) as ctx:p.extract(synthetic_pdf(['']))
        self.assertEqual(ctx.exception.kind,'UNSUPPORTED_PDF_TEXT')

    def test_strict_scope(self):
        for url in (URL.replace('https:','http:'),URL.replace('www.boj.or.jp','evil.invalid'),URL.replace('/en/','/'),URL.replace('k200123a','g200123')):
            self.assertFalse(p.valid_url(url))
        self.assertEqual(p.parse_pages([pages()[0].replace(p.TITLE,'Summary of Opinions')],URL)['status'],p.UNSUPPORTED)

    def test_navigation_requires_explicit_official_link(self):
        raw=(FIX/'boj_navigation_synthetic.html').read_bytes()
        result=b.parse_index(raw)
        self.assertEqual(result['status'],'PARTIAL')
        self.assertEqual(result['statement_index_url'],'https://www.boj.or.jp/en/mopo/mpmdeci/state_2020/index.htm')
        with self.assertRaises(ValueError):b.parse_index(raw.replace(b'/en/mopo/mpmdeci/state_2020/index.htm',b'https://other.invalid/index.htm'))

    def test_observed_layout_date_roster_and_alternative(self):
        texts=json.loads((FIX/'boj_layout_synthetic.json').read_text())['pages']
        result=p.parse_pages(texts,URL)['evidence']
        self.assertEqual(result['statement_date'],'2020-10-30')
        self.assertEqual(result['vote']['for_members'],['ALPHA Test','BETA Example','GAMMA Sample'])
        self.assertEqual(result['vote']['against_members'],['DELTA Example'])
        self.assertEqual(result['overnight_call_rate']['value'],1.25)
        self.assertEqual(result['overnight_call_rate']['action'],'unknown')
        self.assertTrue(any(r['alternative_target']==1.5 for r in result['dissenting_proposals']))
        self.assertIn('12:02',result['official_time']['raw'])
        self.assertIsNone(result['official_time']['utc'])
        self.assertIsNone(result['meeting_date'])

    def test_worker_uses_layout_without_ocr(self):
        import sys,types
        page=Mock();page.extract_text.return_value='TEST ONLY text'
        reader=Mock();reader.is_encrypted=False;reader.pages=[page]
        module=types.ModuleType('pypdf');module.PdfReader=Mock(return_value=reader)
        with tempfile.TemporaryDirectory() as folder,patch.dict(sys.modules,{'pypdf':module}):
            p.worker('local.pdf',str(Path(folder)/'out.json'))
        page.extract_text.assert_called_once_with(extraction_mode='layout')

    def test_index_scope_duplicates_and_order(self):
        raw=(FIX/'boj_index_synthetic.html').read_bytes();r=b.parse_index(raw)
        self.assertEqual((len(r['records']),r['duplicates'],r['excluded_count']),(2,1,3))
        self.assertTrue(all(row['published_at'] is None for row in r['records']))
        import re
        rows=re.findall(b'<tr>.*?</tr>',raw)
        reversed_page=b'<table>'+b''.join(reversed(rows))+b'</table>'
        self.assertEqual(r['records'],b.parse_index(reversed_page)['records'])

    def test_missing_index_date_and_bad_structure(self):
        raw=(FIX/'boj_index_synthetic.html').read_bytes().replace(b'Jan. 23, 2020',b'Unknown')
        self.assertEqual(b.parse_index(raw)['status'],'PARTIAL')
        with self.assertRaises(ValueError):b.parse_index(b'<div>unknown</div>')

    def test_dissent_only_not_final_target(self):
        text=pages()[0].replace('The Bank will encourage','TEST MEMBER C proposed: The Bank will encourage')
        self.assertIsNone(p.parse_pages([text],URL)['evidence']['overnight_call_rate']['value'])

    def test_forecast_not_action(self):
        text=pages()[0].replace('The Board decided to maintain the uncollateralized overnight call rate unchanged.','The Board expects an increase in the uncollateralized overnight call rate.')
        self.assertEqual(p.parse_pages([text],URL)['evidence']['overnight_call_rate']['action'],'unknown')

    def test_metadata_and_whitespace_not_semantic_revision(self):
        a=p.parse_pages(pages(),URL)
        z=p.parse_pages([pages()[0].replace('Bank of Japan','Bank   of Japan')],URL)
        self.assertEqual(a['evidence_input_hash'],z['evidence_input_hash'])
        self.assertEqual(a['body_content_hash'],z['body_content_hash'])

    def test_duplicate_targets_are_unknown(self):
        text=pages()[0]+'\n\nThe Bank will encourage the uncollateralized overnight call rate to remain at around 0.75 percent.'
        self.assertIsNone(p.parse_pages([text],URL)['evidence']['overnight_call_rate']['value'])

    def test_extraction_timeout_sanitized(self):
        import subprocess
        with patch('subprocess.run',side_effect=subprocess.TimeoutExpired('sensitive-command',30)):
            with self.assertRaises(p.PDFError) as ctx:p.extract(b'%PDF-1.4')
        self.assertEqual(str(ctx.exception),'pdf_extraction_timeout')

    def test_pdf_hash_and_size_saved(self):
        import hashlib
        raw=synthetic_pdf(pages());r=p.parse(raw,URL)
        self.assertEqual(r['pdf'],{'sha256':hashlib.sha256(raw).hexdigest(),'bytes':len(raw),'pages':1,'extraction_status':'EXTRACTED'})


class StorageTests(unittest.TestCase):
    def setUp(self):
        folder=tempfile.TemporaryDirectory();self.addCleanup(folder.cleanup);self.path=Path(folder.name)/'news.sqlite3'
        self.time=datetime.fromisoformat('2026-11-26T00:00:00+00:00')
        guard=patch('socket.socket.connect',side_effect=AssertionError('No network'));guard.start();self.addCleanup(guard.stop)
        with closing(sqlite3.connect(str(self.path))) as c, c:c.execute('CREATE TABLE news(id TEXT,title TEXT,url TEXT,source_code TEXT)')
        c.close()
        self.row=b.parse_index((FIX/'boj_index_synthetic.html').read_bytes())['records'][0]
        c=b.connect(b.db_path(self.path))
        with c:c.execute('INSERT INTO records VALUES (?,?,?,?)',(URL,json.dumps(self.row),self.clock(),self.clock()))
        c.close()

    def clock(self):return self.time.isoformat()
    def sleep(self,seconds):self.time+=timedelta(seconds=seconds)

    def run_refresh(self,fetcher,max_requests=None):return b.run(self.path,1,fetcher=fetcher,clock=self.clock,sleeper=self.sleep,max_requests=max_requests)

    def test_duplicate_file_revision_and_parser_correction(self):
        c=b.connect(b.db_path(self.path));raw=synthetic_pdf(pages());parsed=p.parse(raw,URL,extractor=lambda *args:pages())
        with c:
            self.assertEqual(b.save(c,self.row,parsed,raw,self.clock()),'inserted')
            self.assertEqual(b.save(c,self.row,parsed,raw,self.clock()),'duplicates')
            self.assertEqual(b.save(c,self.row,parsed,raw+b'\n% metadata',self.clock()),'file_revisions')
            correction=copy.deepcopy(parsed);correction['evidence_input_hash']='corrected';correction['parser_version']='test-v2'
            self.assertEqual(b.save(c,self.row,correction,raw,self.clock()),'parser_corrections')
            revised=copy.deepcopy(correction);revised['evidence_input_hash']='new-policy'
            self.assertEqual(b.save(c,self.row,revised,raw+b'\n% changed policy',self.clock()),'revised')
        c.close();stored=b.read(self.path)
        self.assertEqual((len(stored['versions']),len(stored['corrections']),len(stored['file_versions'])),(2,1,3))
        self.assertEqual(stored['versions'][0]['snapshot']['evidence_input_hash'],parsed['evidence_input_hash'])

    def test_backoff_persists_and_bounded_retry(self):
        fetcher=Mock(side_effect=NetworkFailure('connect_timeout','connect'))
        report=self.run_refresh(fetcher)
        self.assertEqual(report['request_count'],3)
        self.assertEqual(self.run_refresh(fetcher)['request_count'],0)
        self.assertEqual(len(b.read(self.path)['requests']),3)

    def test_http_certificate_and_file_errors_stop(self):
        for error in (NetworkFailure('http_error','http',403),NetworkFailure('http_error','http',429),NetworkFailure('certificate_invalid','tls_handshake'),p.PDFError('invalid_content_type')):
            with self.subTest(error=error.kind):
                target=b.db_path(self.path)
                with closing(sqlite3.connect(str(target))) as c, c:c.execute('DELETE FROM states');c.execute('DELETE FROM gate')
                c.close()
                fetcher=Mock(side_effect=error)
                self.assertEqual(self.run_refresh(fetcher)['request_count'],1)
                self.assertEqual(self.run_refresh(fetcher)['request_count'],0)

    def test_plan_zero_network_and_cli(self):
        before=b.db_path(self.path).read_bytes()
        from contextlib import redirect_stdout
        with redirect_stdout(io.StringIO()) as out:
            self.assertEqual(main(['--db',str(self.path),'boj-refresh','--plan']),0)
        self.assertEqual(json.loads(out.getvalue())['request_count'],0)
        self.assertEqual(before,b.db_path(self.path).read_bytes())

    def test_success_stats_and_candidate_bounded_ai_input(self):
        report=self.run_refresh(lambda url:(synthetic_pdf(pages()),'application/pdf'))
        self.assertEqual((report['request_count'],report['pdf_requests'],report['inserted']),(1,1,1))
        self.assertEqual(report['results'][0]['content_type'],'application/pdf')
        rows=b.attach(self.path,[])
        result,stats=candidates.build(rows,self.clock())
        self.assertEqual(result[0]['evidence_status'],'confirmed')
        self.assertEqual(result[0]['evidence'][0]['boj_evidence']['overnight_call_rate']['value'],0.5)
        from market_intelligence.ai_schema import InvalidAnalysis
        from market_intelligence import boj_ai_input
        # This fixture has more mandatory factual paragraphs than the production cap.
        with self.assertRaises(InvalidAnalysis):analysis.prepare(result[0])
        with patch.object(boj_ai_input,'PARAGRAPH_LIMIT',12):
            payload=analysis.prepare(result[0])
        self.assertIn('boj_official_evidence',payload)
        self.assertEqual(payload['boj_official_evidence'][0]['final_overnight_call_rate']['value'],0.5)

    def test_rss_index_same_url_one_candidate_preserves_original(self):
        row=dict(self.row,id='original',url=URL.replace('https:','http:'),input_table='news',evidence_type='official evidence',first_seen_at=self.clock(),last_seen_at=self.clock())
        original=copy.deepcopy(row)
        rows=b.attach(self.path,[row]);self.assertEqual(len(rows),1)
        self.assertEqual(rows[0]['url'],original['url']);self.assertEqual(rows[0]['id'],'original')

    def test_failed_parse_retained_and_other_source_unchanged(self):
        report=self.run_refresh(lambda url:(synthetic_pdf(['']), 'application/pdf'))
        self.assertEqual(report['results'][0]['status'],'UNSUPPORTED_PDF_TEXT')
        self.assertEqual(len(b.read(self.path)['requests']),1)
        fed={'source_code':'FED','url':'https://example.invalid','title':'test'}
        self.assertEqual(b.attach(self.path,[fed])[0],fed)

    def test_index_request_cap_and_persisted_retry(self):
        f=Mock(side_effect=NetworkFailure('tls_handshake_temporary','tls_handshake'))
        first=b.run(self.path,3,True,f,self.clock,self.sleep,max_requests=1)
        self.assertEqual(first['request_count'],1)
        self.assertEqual(b.run(self.path,3,True,f,self.clock,self.sleep,max_requests=1)['request_count'],0)
        self.sleep(31)
        self.assertEqual(b.run(self.path,3,True,f,self.clock,self.sleep,max_requests=1)['results'][0]['attempt_number'],2)

    def test_discover_duplicate_and_no_details(self):
        f=Mock(return_value=((FIX/'boj_index_synthetic.html').read_bytes(),'text/html'))
        r=b.run(self.path,3,True,f,self.clock,self.sleep)
        self.assertEqual((r['index_requests'],r['pdf_requests'],r['rss_requests']),(1,0,0))
        self.assertEqual((r['inserted'],r['duplicates']),(1,1))

    def test_offline_reparse_preserves_request_audit(self):
        self.run_refresh(lambda url:(synthetic_pdf(pages()),'application/pdf'))
        before=b.read(self.path)['requests']
        parsed=p.parse_pages(pages(),URL)
        parsed['evidence_input_hash']='corrected-offline'
        parsed['parser_version']='test-corrected'
        with patch.object(p,'parse',return_value=parsed):r=b.reparse(self.path,URL)
        self.assertEqual((r['request_count'],r['change']),(0,'parser_corrections'))
        after=b.read(self.path)
        self.assertEqual(after['requests'],before)
        self.assertEqual(len(after['versions']),1)
        self.assertEqual(len(after['corrections']),1)
        self.assertEqual(len(after['parse_attempts']),1)

    def test_nonstatement_is_unsupported_without_request(self):
        row={'title':'Summary of Opinions','url':URL,'source_code':'BOJ'}
        self.assertEqual(b.attach(self.path,[row])[0]['boj_document_status'],b.UNSUPPORTED)

    def test_missing_index_confirmation(self):
        row={'title':p.TITLE,'url':URL.replace('200123','200124'),'source_code':'BOJ'}
        self.assertEqual(b.attach(self.path,[row])[0]['boj_document_status'],'INDEX_CONFIRMATION_REQUIRED')

    def test_single_process_guard(self):
        from market_intelligence.runner import collector_lock,AlreadyRunning
        with collector_lock(b.db_path(self.path)):
            with self.assertRaises(AlreadyRunning):self.run_refresh(Mock())

    def test_index_offline_correction_preserves_failure(self):
        raw=(FIX/'boj_navigation_synthetic.html').read_bytes()
        with patch.object(b,'parse_index',side_effect=ValueError('old parser')):
            b.run(self.path,3,True,lambda url:(raw,'text/html'),self.clock,self.sleep)
        before=b.read(self.path)['requests'];rid=before[-1]['id']
        fixed=b.reparse_index(self.path,rid,raw)
        self.assertEqual(fixed['request_count'],0)
        self.assertEqual(b.read(self.path)['requests'],before)
        self.assertEqual(len(b.read(self.path)['index_corrections']),1)
        b.reparse_index(self.path,rid,raw)
        self.assertEqual(len(b.read(self.path)['index_corrections']),1)
        state=next(s for s in b.read(self.path)['states'] if s['url']==b.INDEX)
        self.assertEqual(state['status'],'PARTIAL')
        self.assertEqual(state['next_attempt_at'],before[-1]['next_attempt_at'])
        self.sleep(11)
        result=b.run(self.path,3,True,lambda url:((FIX/'boj_index_synthetic.html').read_bytes(),'text/html'),self.clock,self.sleep,index_url=fixed['statement_index_url'])
        self.assertEqual(result['request_count'],1)
        self.assertEqual(result['results'][0]['url'],fixed['statement_index_url'])


if __name__=='__main__':unittest.main()
