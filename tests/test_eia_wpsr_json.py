import json,sqlite3,tempfile,unittest
from pathlib import Path
from unittest.mock import patch
from market_intelligence import eia_wpsr as w,eia_wpsr_json as j

class WPSRJSONTests(unittest.TestCase):
 def setUp(self):
  d=tempfile.TemporaryDirectory();self.addCleanup(d.cleanup);self.db=Path(d.name)/'news.sqlite3'
  self.now='2020-07-10T12:00:00+00:00'
  c=w.connect(w.db_path(self.db))
  with c:c.execute('INSERT INTO requests(url,http_status,content_type,payload) VALUES (?,?,?,?)',(w.INDEX,200,'text/html',('<h1>'+w.TITLE+'</h1><a href="'+j.DATA_URL+'">JSON</a>').encode()))
  c.close()
  p=patch('socket.socket.connect',side_effect=AssertionError('offline'));p.start();self.addCleanup(p.stop)
 def run_json(self,fetcher):return j.refresh(self.db,fetcher,lambda:self.now,lambda _:None)
 def payload(self):return (Path(__file__).parent/'fixtures/wpsr_offline.json').read_bytes()
 def test_cached_index_no_network(self):
  before=w.db_path(self.db).read_bytes();p=j.plan(self.db);self.assertEqual(p['index_requests'],0);self.assertEqual(before,w.db_path(self.db).read_bytes())
 def test_missing_index_proof(self):
  with self.assertRaises(w.ParseError):j.plan(self.db.with_name('absent.sqlite3'))
 def test_host_allowlist(self):
  self.assertEqual(w.canonical(j.DATA_URL),j.DATA_URL)
  for url in ('https://other.eia.gov/wpsr/psw00.json','https://ir.eia.gov/wpsr/other.json','http://ir.eia.gov/wpsr/psw00.json'):
   with self.assertRaises(w.ParseError):w.canonical(url)
 def test_redirect_boundaries(self):
  for url in ('http://ir.eia.gov/secure/wpsr/a','https://evil.example/secure/wpsr/a','https://ir.eia.gov/wpsr/a','https://ir.eia.gov:443/secure/wpsr/a','https://ir.eia.gov/secure/wpsr/../x'):
   with self.assertRaises(w.ParseError):j.redirect_target(url)
  self.assertEqual(j.redirect_target('https://ir.eia.gov/secure/wpsr/a?test=signature'),'https://ir.eia.gov/secure/wpsr/a?test=signature')
 def test_redirect_audit_no_signature_and_no_index_request(self):
  calls=[]
  def fetch(url):
   calls.append(url)
   return (302,'text/html',None,'https://ir.eia.gov/secure/wpsr/a?test=TRANSIENT_TEST_ONLY') if len(calls)==1 else (200,'application/json',self.payload(),None)
  r=self.run_json(fetch);self.assertEqual(r['request_count'],2);self.assertEqual(r['redirect_count'],1)
  self.assertNotIn(w.INDEX,calls);self.assertNotIn('TRANSIENT_TEST_ONLY',w.db_path(self.db).read_bytes().decode('latin1'))
  self.assertEqual(w.read(self.db)['versions'][0]['snapshot']['data_url'],j.DATA_URL)
 def test_three_exchange_limit(self):
  r=self.run_json(lambda url:(302,'text/html',None,'https://ir.eia.gov/secure/wpsr/a?test=1'))
  self.assertEqual(r['request_count'],3);self.assertEqual(r['results'][-1]['error_type'],'redirect_rejected')
 def test_external_redirect_stops(self):
  r=self.run_json(lambda url:(302,'text/html',None,'https://external.example/a'));self.assertEqual(r['request_count'],1)
 def test_403_429_no_retry(self):
  for code in (403,429):
   with self.subTest(code=code):
    if code==429:
     c=sqlite3.connect(str(w.db_path(self.db)));c.execute('DELETE FROM requests WHERE url=?',(j.DATA_URL,));c.commit();c.close()
    self.assertEqual(self.run_json(lambda u:(code,'text/html',None,None))['request_count'],1)
    self.assertEqual(self.run_json(lambda u:self.fail('must not request'))['status'],'BLOCKED_BY_UPSTREAM')
 def test_tls_stops(self):
  from market_intelligence.ofac_transport import NetworkFailure
  def fail(u):raise NetworkFailure('certificate_invalid','tls_handshake')
  self.assertEqual(self.run_json(fail)['request_count'],1)
 def test_first_failure_retained_and_correction(self):
  with patch.object(j,'parse_saved',side_effect=w.ParseError('unrecognized_real_json')):
   r=self.run_json(lambda u:(200,'application/json',self.payload(),None))
  rid=r['results'][0]['request_id'];before=w.read(self.db)['requests'][-1]
  correction=j.reparse(self.db,rid,lambda:self.now)
  self.assertEqual(correction['request_count'],0);self.assertEqual(w.read(self.db)['requests'][-1],before)
  j.reparse(self.db,rid,lambda:self.now);self.assertEqual(len(w.read(self.db)['parser_corrections']),1)
 def test_interruption_retains_payload(self):
  with patch.object(j,'parse_saved',side_effect=KeyboardInterrupt()):
   with self.assertRaises(KeyboardInterrupt):self.run_json(lambda u:(200,'application/json',self.payload(),None))
  c=sqlite3.connect(str(w.db_path(self.db)));raw=c.execute('SELECT payload FROM requests WHERE url=?',(j.DATA_URL,)).fetchone()[0];c.close()
  self.assertEqual(raw,self.payload());self.assertEqual(self.run_json(lambda u:self.fail('no retry'))['status'],'BACKOFF')

 def test_actual_urllib_redirect_preserves_headers_without_following(self):
  import io
  from email.message import Message
  from urllib.request import Request
  from urllib.error import HTTPError
  from unittest.mock import Mock
  headers=Message();headers['Location']='https://ir.eia.gov/secure/wpsr/file?test=signature';headers['Content-Type']='text/html'
  handler=j.AuditedRedirect();handler.parent=Mock()
  def error(*args):raise HTTPError(j.DATA_URL,302,'Found',headers,io.BytesIO(b''))
  handler.parent.error.side_effect=error
  self.assertIsNone(handler.http_error_302(Request(j.DATA_URL),io.BytesIO(b''),302,'Found',headers))
  handler.parent.open.assert_not_called()
  opener=Mock();opener.open.side_effect=HTTPError(j.DATA_URL,302,'Found',headers,io.BytesIO(b''))
  with patch.object(j,'build_opener',return_value=opener):
   result=j.exchange(j.DATA_URL)
  self.assertEqual(result[0],302);self.assertEqual(result[3],headers['Location'])
 def test_unexpected_transport_error_is_sanitized(self):
  def fail(u):raise AttributeError('TRANSIENT_SIGNED_SECRET_TEST')
  result=self.run_json(fail)
  self.assertEqual(result['results'][0]['error_type'],'client_error')
  self.assertNotIn('TRANSIENT_SIGNED_SECRET_TEST',w.db_path(self.db).read_bytes().decode('latin1'))
 def test_json_snapshot_duplicates_revisions(self):
  fetch=lambda u:(200,'application/json',self.payload(),None)
  self.assertEqual(self.run_json(fetch)['inserted'],1)
  self.now='2020-07-11T12:00:00+00:00';self.assertEqual(self.run_json(fetch)['duplicate'],1)
  self.now='2020-07-12T12:00:00+00:00'
  self.assertEqual(self.run_json(lambda u:(200,'application/json',self.payload().replace(b'400.0',b'402.0'),None))['revision'],1)

 def test_real_opener_chain_single_302_exchange_no_network(self):
  import io
  from email.message import Message
  from urllib.request import HTTPSHandler,build_opener
  from urllib.response import addinfourl
  calls=[]
  class LocalHTTPS(HTTPSHandler):
   def https_open(self,request):
    calls.append(request.full_url)
    headers=Message();headers['Content-Type']='text/html';headers['Location']='https://ir.eia.gov/secure/wpsr/file?test=only'
    response=addinfourl(io.BytesIO(b''),headers,request.full_url,302);response.msg='Found';return response
  local=LocalHTTPS();opener=build_opener(j.AuditedRedirect(),local)
  def local_open(request,timeout):
   response=local.https_open(request)
   return opener.error('https',request,response,response.code,response.msg,response.headers)
  # Enter the real urllib error/redirect chain through a local response only;
  # the suite's global OpenerDirector.open network guard remains active.
  opener.open=local_open
  with patch.object(j,'build_opener',return_value=opener):result=j.exchange(j.DATA_URL)
  self.assertEqual(calls,[j.DATA_URL]);self.assertEqual(result[0],302);self.assertEqual(result[3],'https://ir.eia.gov/secure/wpsr/file?test=only')

class WPSRSeriesTests(unittest.TestCase):
 def doc(self):return json.loads((Path(__file__).parent/'fixtures/wpsr_series_test_only.json').read_text(encoding='utf-8'))
 def parse(self,doc=None):return j.parse_saved(json.dumps(doc or self.doc()).encode(),'application/json')
 def test_real_structure_exact_mapping_and_unit(self):
  r=self.parse();field=r['fields']['commercial_crude_oil'];c=field['cells']
  self.assertEqual(c['Current']['value'],'1000.0');self.assertEqual(c['Previous']['value'],'900.0');self.assertEqual(c['Current']['unit'],'thousand barrels')
  self.assertEqual(c['Current']['row'],'U.S.');self.assertEqual(c['Current']['column'],'value');self.assertEqual(c['Current']['table'],'Commercial Crude Oil Stocks (Excluding SPR)')
  self.assertIsNone(c['Change']['value']);self.assertEqual(field['recomputation_check']['recomputed'],'100.0');self.assertIsNone(field['recomputation_check']['matches_official'])
 def test_unknown_time_not_filled_from_schedule(self):
  r=self.parse();self.assertEqual(r['official_time']['raw'],'10:30 am');self.assertIsNone(r['official_time']['utc']);self.assertIsNone(r['official_time']['timezone'])
 def test_sorting_not_positions_and_history_omitted(self):
  d=self.doc();first=self.parse(d);d['data']['U.S.']['time_series'].reverse();self.assertEqual(first,self.parse(d))
  self.assertEqual(first['omitted_national_periods'],1);self.assertEqual(first['data_week'],'2020-07-03')
 def test_missing_exact_previous_week(self):
  d=self.doc();d['data']['U.S.']['time_series']=[r for r in d['data']['U.S.']['time_series'] if r['date']!='2020-06-26']
  self.assertIsNone(self.parse(d)['fields']['commercial_crude_oil']['cells']['Previous']['value'])
 def test_suppression_and_missing_value(self):
  d=self.doc();row=d['data']['U.S.']['time_series'][1];row['suppression_flag']='--';row['value']=None
  self.assertIsNone(self.parse(d)['fields']['commercial_crude_oil']['cells']['Current']['value'])
 def test_exact_series_units_not_inferred(self):
  for key,value in [('units','million barrels'),('sourcekey','OTHER'),('description','Crude Oil Stocks')]:
   d=self.doc();d['data']['U.S.'][key]=value
   with self.assertRaises(w.ParseError):self.parse(d)
 def test_ambiguous_dates_and_wrong_end(self):
  d=self.doc();d['data']['U.S.']['time_series'].append(d['data']['U.S.']['time_series'][0])
  with self.assertRaises(w.ParseError):self.parse(d)
  d=self.doc();d['metadata']['time_period']['end_date']='2020-07-10'
  with self.assertRaises(w.ParseError):self.parse(d)
 def test_unknown_fields_partial(self):
  r=self.parse();self.assertEqual(r['parse_status'],'PARTIAL');self.assertIn('spr',r['missing_fields']);self.assertNotIn('spr',r['fields'])
 def test_absent_release_date(self):
  d=self.doc();d['metadata'].pop('release_date');self.assertIsNone(self.parse(d)['publication_date'])
 def test_supplied_timezone_uses_new_york(self):
  d=self.doc();d['metadata']['release_time']='10:30 AM EDT';self.assertIn('14:30',self.parse(d)['official_time']['utc'])
 def test_correction_retains_first_failure_and_one_version(self):
  with tempfile.TemporaryDirectory() as directory:
   path=Path(directory)/'news.sqlite3';c=w.connect(w.db_path(path));raw=json.dumps(self.doc()).encode()
   with c:rid=c.execute("INSERT INTO requests(url,http_status,status,error_type,content_type,payload,sha256,bytes,attempted_at,completed_at) VALUES (?,200,'FAILED','not_wpsr','application/json',?,?,?,?,?)",(j.DATA_URL,raw,w.sha(raw),len(raw),'2020-07-09T14:30:00+00:00','2020-07-09T14:30:01+00:00')).lastrowid
   c.close();before=w.read(path)['requests'][0]
   r=j.reparse(path,rid);self.assertEqual(r['storage_outcome'],'inserted');j.reparse(path,rid)
   self.assertEqual(w.read(path)['requests'][0],before);self.assertEqual(len(w.read(path)['versions']),1);self.assertEqual(len(w.read(path)['parser_corrections']),1)
 def test_duplicate_and_official_revision(self):
  with tempfile.TemporaryDirectory() as directory:
   path=Path(directory)/'news.sqlite3';c=w.connect(w.db_path(path));d=self.doc();raw=json.dumps(d).encode()
   self.assertEqual(w.store(c,self.parse(d),1,raw,'2020-07-09T14:30:00+00:00'),'inserted')
   self.assertEqual(w.store(c,self.parse(d),1,raw,'2020-07-09T14:30:00+00:00'),'duplicate')
   d['data']['U.S.']['time_series'][1]['value']=1001.0;raw=json.dumps(d).encode()
   self.assertEqual(w.store(c,self.parse(d),2,raw,'2020-07-09T14:30:00+00:00'),'revision');c.close()
