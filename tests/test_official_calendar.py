"""TEST ONLY synthetic calendars; no real event data or network."""
from contextlib import closing
import copy
import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch, MagicMock
from market_intelligence import official_calendar as cal, report_builder as report

def fixture(source='FED', day='2026-11-30', clock='10:30 am', title=None, zone=None):
    title = title or {'FED':'Chair TEST ONLY speech','ECB':'Interest rate decision TEST ONLY','EIA':'Weekly Petroleum Status Report TEST ONLY'}[source]
    zone = zone if zone is not None else ('All times CET' if source=='ECB' else 'All times are Eastern Time')
    return ('<html><p>TEST ONLY '+zone+'</p><table><tr><th>Date</th><th>Time</th><th>Event</th></tr>'
            '<tr id="test-event"><td>'+day+'</td><td>'+clock+'</td><td>'+title+'</td></tr></table></html>').encode()

class CalendarTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory(); self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name)
        self.guard=report.offline_guard();self.guard.__enter__();self.addCleanup(self.guard.__exit__,None,None,None)
    def parsed(self, **kw): return cal.parse(kw.pop('source','FED'),fixture(**kw))
    def test_three_sources(self):
        for source in cal.URLS:
            p=cal.parse(source,fixture(source));self.assertEqual(p['status'],'PARSED');self.assertEqual(len(p['events']),1)
    def test_fed_dst(self):
        self.assertEqual(cal.normalize('2026-07-01','14:00','Eastern Time','FED')['utc'],'2026-07-01T18:00:00+00:00')
    def test_fed_standard(self):
        self.assertEqual(cal.normalize('2026-12-01','14:00','Eastern Time','FED')['utc'],'2026-12-01T19:00:00+00:00')
    def test_ecb_cet_cest(self):
        for date,zone,hour in [('2026-12-01','CET','13'),('2026-07-01','CEST','12')]:
            self.assertEqual(cal.normalize(date,'14:00',zone,'ECB')['utc'],date+'T'+hour+':00:00+00:00')
    def test_timezone_conflict(self):
        self.assertIsNone(cal.normalize('2026-07-01','14:00','CET','ECB')['utc'])
    def test_page_row_timezone_conflict(self):
        p=cal.parse('ECB',fixture('ECB',day='2026-07-01',clock='14:00 CEST',zone='All times CET'))
        self.assertIsNone(p['events'][0]['utc']);self.assertEqual(p['events'][0]['warnings'],['timezone_conflict'])
    def test_unknown_zone(self):
        self.assertIsNone(cal.normalize('2026-12-01','14:00',None,'FED')['utc'])
    def test_date_only(self):
        self.assertIsNone(self.parsed(clock='TBD')['events'][0]['utc'])
    def test_nonexistent_dst(self):
        self.assertEqual(cal.normalize('2026-03-08','02:30','Eastern Time','FED')['warnings'],['nonexistent_local_time'])
    def test_repeated_dst(self):
        self.assertEqual(cal.normalize('2026-11-01','01:30','Eastern Time','FED')['warnings'],['ambiguous_local_time'])
    def test_europe_nonexistent_repeated(self):
        for d in ('2026-03-29','2026-10-25'):
            self.assertIsNone(cal.normalize(d,'02:30','CET','ECB')['utc'])
    def test_eia_explicit_holiday(self):
        p=cal.parse('EIA',fixture('EIA',day='2026-11-27',clock='12:00 pm'))
        self.assertEqual(p['events'][0]['utc'],'2026-11-27T17:00:00+00:00')
        self.assertEqual(len(p['events']),1) # No extrapolated Wednesdays.
    def test_no_year_guess(self):
        self.assertIsNone(cal.date_value('November 30'))
        self.assertEqual(self.parsed(day='November 30')['events'],[])
    def test_invalid_date_clock(self):
        self.assertIsNone(cal.date_value('2026-02-30'));self.assertIsNone(cal.clock_value('29:80'))
    def test_no_script_comment_events(self):
        self.assertEqual(cal.parse('FED',b'<script>2026-11-30 Chair speech</script><!-- fake -->')['events'],[])
    def test_no_implicit_timezone(self):
        self.assertIsNone(self.parsed(zone='TEST ONLY no timezone')['events'][0]['utc'])
    def test_cutoff_mandatory(self):
        for value in ('2026-11-30','2026-11-30T12:00:00'):
            with self.assertRaises(ValueError):cal.upcoming(value,root=self.root)
    def test_exact_24(self):
        with self.assertRaises(ValueError):cal.upcoming('2026-11-30T00:00:00Z',48,root=self.root)
    def test_window_and_pending(self):
        e=self.parsed()['events'][0];start='2026-11-30T15:30:00+00:00'
        end=copy.deepcopy(e);end.update(event_id='end',utc='2026-12-01T15:30:00+00:00')
        before=copy.deepcopy(e);before.update(event_id='before',utc='2026-11-30T15:29:59+00:00')
        pending=self.parsed(clock='TBD')['events'][0]
        result=cal.upcoming(start,saved={'status':'AVAILABLE','sources':{},'events':[e,end,before,pending]})
        self.assertEqual(len(result['events']),1);self.assertEqual(len(result['pending']),1)
        self.assertEqual(result['counts']['excluded']['window'],2)
    def test_technical_not_displayed(self):
        e=self.parsed(title='H.15 Selected Interest Rates')['events'][0]
        result=cal.upcoming('2026-11-30T00:00:00Z',saved={'status':'AVAILABLE','sources':{},'events':[e]})
        self.assertFalse(result['events']);self.assertEqual(result['counts']['excluded']['scope'],1)
    def test_fed_regional_president_excluded(self):
        self.assertFalse(cal.classify('FED','Regional bank President TEST ONLY speech')[2])
    def test_empty_wording(self):
        self.assertIn(cal.EMPTY,cal.markdown(cal.upcoming('2026-11-30T00:00:00Z',root=self.root)))
    def test_duplicate_and_revision(self):
        c=cal.connect(self.root);self.addCleanup(c.close)
        p=self.parsed();self.assertEqual(cal.save_parse(c,1,p,'2026-11-30T00:00:00Z')['inserted'],1)
        self.assertEqual(cal.save_parse(c,2,p,'2026-11-30T01:00:00Z')['duplicates'],1)
        p2=self.parsed(clock='11:00 am',title='Chair TEST ONLY revised speech')
        self.assertEqual(cal.save_parse(c,3,p2,'2026-11-30T02:00:00Z')['revised'],1)
        self.assertEqual(c.execute('SELECT COUNT(*) FROM versions').fetchone()[0],2)
        self.assertEqual(c.execute('SELECT COUNT(*) FROM parses').fetchone()[0],3)
    def fake(self, source):
        raw=fixture(source)
        return {'source_code':source,'url':cal.URLS[source],'error':None,'http_status':200,'finished_at':'2026-11-30T01:00:00Z','byte_count':len(raw),'sha256':cal.sha(raw)},raw
    def test_finite_refresh_and_readonly(self):
        seen=[]
        def fetch(source):seen.append(source);return self.fake(source)
        cal.refresh('2026-11-30T00:00:00Z',self.root,fetch)
        before=cal.path(self.root).read_bytes();v=cal.view(self.root)
        self.assertEqual(len(seen),3);self.assertEqual(len(v['events']),3)
        self.assertEqual(before,cal.path(self.root).read_bytes())
    def test_failed_refresh_retains_history(self):
        cal.refresh('2026-11-30T00:00:00Z',self.root,self.fake)
        def fail(source):return dict(error='http_error',http_status=403,finished_at='2026-11-30T02:00:00Z'),None
        cal.refresh('2026-11-30T02:00:00Z',self.root,fail)
        v=cal.view(self.root);self.assertEqual(len(v['events']),3)
        self.assertTrue(all(x['status']=='UNAVAILABLE' for x in v['sources'].values()))
    def test_corrupt_database_degrades(self):
        cal.path(self.root).write_bytes(b'TEST ONLY invalid')
        self.assertEqual(cal.view(self.root)['status'],'UNAVAILABLE')
    def test_plan_readonly(self):
        self.assertEqual(cal.plan(self.root)['network_requests'],0);self.assertFalse(cal.path(self.root).exists())
    def test_report_hash_confirmation_stable(self):
        e=self.parsed()['events'][0]
        a={'latest_confirmed_at':'a','event':e};b={'latest_confirmed_at':'b','event':e}
        self.assertEqual(report.digest(report.semantic(a)),report.digest(report.semantic(b)))
    def test_order_stable(self):
        e=self.parsed()['events'][0];b=dict(e,event_id='b')
        data={'status':'AVAILABLE','events':[e,b],'sources':{}}
        a=cal.upcoming('2026-11-30T00:00:00Z',saved=data)
        data['events'].reverse();self.assertEqual(a,cal.upcoming('2026-11-30T00:00:00Z',saved=data))
    def test_no_ai_or_network(self):
        with patch('market_intelligence.openai_client.ResponsesClient.__init__',side_effect=AssertionError('no model')):
            cal.plan(self.root);cal.view(self.root);cal.upcoming('2026-11-30T00:00:00Z',root=self.root)
    def test_cli_plan(self):
        from market_intelligence.cli import main
        with redirect_stdout(io.StringIO()) as out:
            self.assertEqual(main(['calendar-refresh','--plan']),0)
        self.assertEqual(json.loads(out.getvalue())['maximum_requests'],3)
    def test_http_stops_no_retry(self):
        import urllib.error
        for code in (302,403,429):
            opener=MagicMock();opener.open.side_effect=urllib.error.HTTPError(cal.URLS['FED'],code,'TEST ONLY',{},None)
            with patch('urllib.request.build_opener',return_value=opener):
                result,body=cal.exchange('FED')
            self.assertEqual(result['http_status'],code);self.assertEqual(opener.open.call_count,1);self.assertIsNone(body)
    def test_response_limit(self):
        response=MagicMock();response.status=200;response.geturl.return_value=cal.URLS['FED']
        response.headers.get_content_type.return_value='text/html'
        response.headers.get.side_effect=lambda key: str(cal.LIMIT+1) if key=='Content-Length' else None
        opener=MagicMock();opener.open.return_value.__enter__.return_value=response
        with patch('urllib.request.build_opener',return_value=opener):r,b=cal.exchange('FED')
        self.assertEqual(r['error'],'file_too_large');response.read.assert_not_called()
    def test_time_change_without_id(self):
        first=fixture().replace(b' id="test-event"',b'')
        second=first.replace(b'10:30 am',b'11:00 am').replace(b'speech',b'revised speech')
        a=cal.parse('FED',first)['events'][0];b=cal.parse('FED',second)['events'][0]
        self.assertEqual(a['event_id'],b['event_id']);self.assertNotEqual(cal.sha(a),cal.sha(b))
    def test_ambiguous_identity_not_merged(self):
        row='<tr><td>2026-11-30</td><td>11:00 am</td><td>Chair OTHER speech</td></tr>'
        raw=fixture().replace(b' id="test-event"',b'').replace(b'</table>',row.encode()+b'</table>')
        self.assertIn('ambiguous_event_identity',cal.parse('FED',raw)['warnings'])
    def test_cancelled_not_upcoming(self):
        e=self.parsed(title='Chair TEST ONLY cancelled speech')['events'][0]
        p=cal.upcoming('2026-11-30T00:00:00Z',saved={'status':'AVAILABLE','sources':{},'events':[e]})
        self.assertFalse(p['events']);self.assertEqual(p['counts']['excluded']['cancelled_or_postponed'],1)
    def test_unrelated_timezone_not_inherited(self):
        raw=fixture(zone='An unrelated event refers to Eastern Time')
        self.assertIsNone(cal.parse('FED',raw)['events'][0]['utc'])
    def test_malformed_html_no_external_load(self):
        raw=b'<!DOCTYPE html SYSTEM "https://example.invalid/test"><script src="https://example.invalid/test"></script>'+fixture()
        self.assertEqual(len(cal.parse('FED',raw)['events']),1)
    def test_row_order_not_revision(self):
        raw=fixture();p=cal.parse('FED',raw)
        self.assertEqual(cal.sha(p),cal.sha(cal.parse('FED',raw.replace(b'<html>',b'<html>\n  '))))
    def test_invalid_type_no_read(self):
        response=MagicMock();response.status=200;response.geturl.return_value=cal.URLS['FED']
        response.headers.get_content_type.return_value='application/pdf'
        opener=MagicMock();opener.open.return_value.__enter__.return_value=response
        with patch('urllib.request.build_opener',return_value=opener):r,b=cal.exchange('FED')
        self.assertEqual(r['error'],'unsupported_content_type');response.read.assert_not_called()
    def test_tls_no_retry(self):
        import ssl
        opener=MagicMock();opener.open.side_effect=ssl.SSLCertVerificationError('TEST ONLY')
        with patch('urllib.request.build_opener',return_value=opener):r,b=cal.exchange('FED')
        self.assertEqual(r['error'],'tls_certificate_error');self.assertEqual(opener.open.call_count,1)
    def test_timeout_no_retry(self):
        opener=MagicMock();opener.open.side_effect=TimeoutError('TEST ONLY')
        with patch('urllib.request.build_opener',return_value=opener):r,b=cal.exchange('FED')
        self.assertEqual(r['error'],'timeout');self.assertEqual(opener.open.call_count,1)
    def test_source_isolation(self):
        def fetch(source):
            if source=='FED':return {'error':'tls_handshake_error','finished_at':'2026-11-30T01:00:00Z'},None
            return self.fake(source)
        result=cal.refresh('2026-11-30T00:00:00Z',self.root,fetch)
        self.assertEqual(result['sources']['FED']['parsed']['status'],'UNAVAILABLE')
        self.assertEqual(len(cal.view(self.root)['events']),2)
    def test_interrupted_retains_unknown(self):
        c=cal.connect(self.root)
        with c:c.execute('INSERT INTO requests(source,started) VALUES(?,?)',('FED','2026-11-30T00:00:00Z'))
        c.close();self.assertEqual(cal.view(self.root)['sources']['FED']['status'],'UNKNOWN_OUTCOME')
    def test_response_saved_before_parse(self):
        with patch.object(cal,'parse',side_effect=ValueError('TEST ONLY')):
            cal.refresh('2026-11-30T00:00:00Z',self.root,self.fake)
        import sqlite3
        with closing(sqlite3.connect(cal.path(self.root))) as c, c:
            self.assertEqual(c.execute('SELECT COUNT(*) FROM responses WHERE body IS NOT NULL').fetchone()[0],3)
            self.assertEqual(c.execute('SELECT COUNT(*) FROM parses').fetchone()[0],3)
        c.close()
    def test_report_offline_integration(self):
        from tests.test_report_builder import data
        d=data();d['calendar']={'status':'AVAILABLE','sources':{},'events':self.parsed()['events']}
        a=report.assemble(d,'2026-11-30T00:00:00Z',24,'first')
        b=report.assemble(d,'2026-11-30T00:00:00Z',24,'second')
        self.assertEqual(a['report_content_hash'],b['report_content_hash'])
        self.assertEqual(a['statistics']['included'],0)
        self.assertIn('未来24小时重要日程',report.markdown(a))
        self.assertEqual(len(a['official_calendar']['events']),1)

if __name__=='__main__':unittest.main()
