from contextlib import closing
import copy,json,socket,tempfile,unittest,sqlite3
from pathlib import Path
from unittest.mock import patch
from market_intelligence import eia_wpsr as w
from market_intelligence.ofac_transport import NetworkFailure
FIX=Path(__file__).parent/'fixtures'
URL=w.INDEX+'test.csv'
INDEX=('<h1>'+w.TITLE+'</h1><a href="test.csv">CSV</a>').encode()
class WPSRTests(unittest.TestCase):
 def setUp(self):
  d=tempfile.TemporaryDirectory();self.addCleanup(d.cleanup);self.db=Path(d.name)/'news.sqlite3'
  self.now='2020-07-10T12:00:00+00:00'
  for target in ('socket.socket.connect','urllib.request.OpenerDirector.open'):
   p=patch(target,side_effect=AssertionError('offline'));p.start();self.addCleanup(p.stop)
 def data(self):return (FIX/'wpsr_offline.csv').read_bytes()
 def parse(self,data=None):return w.parse(data or self.data(),'text/csv',URL)
 def run_once(self,fetcher=None):
  return w.refresh(self.db,fetcher or (lambda url:(INDEX,'text/html',200) if url==w.INDEX else (self.data(),'text/csv',200)),lambda:self.now,lambda _:None)
 def test_csv_units_raw(self):
  p=self.parse();v=p['fields']['commercial_crude_oil']['cells']['Current'];self.assertEqual(v['raw'],'400.0');self.assertEqual(v['unit'],'million barrels')
  self.assertEqual(p['fields']['production']['cells']['Current']['unit'],'thousand barrels per day')
 def test_json(self):
  p=w.parse((FIX/'wpsr_offline.json').read_bytes(),'application/json',URL.replace('.csv','.json'));self.assertEqual(p['data_week'],'2020-07-03')
 def test_missing_and_revision_mark(self):
  p=self.parse(self.data().replace(b'400.0,401.0,-1.0',b'400.0R,NA,--'))
  cells=p['fields']['commercial_crude_oil']['cells'];self.assertEqual(cells['Current']['revision_marker'],'R');self.assertIsNone(cells['Previous']['value'])
 def test_mismatch_not_overwritten(self):
  p=self.parse(self.data().replace(b'400.0,401.0,-1.0',b'400.0,401.0,5.0'))
  self.assertEqual(p['fields']['commercial_crude_oil']['cells']['Change']['value'],'5.0');self.assertIn('commercial_crude_oil:change_mismatch',p['warnings'])
 def test_strict_numeric(self):
  for raw in ('NaN','1e3','Infinity','=1+1','1,23','-','1%'):
   with self.assertRaises(w.ParseError):w.numeric(raw)
 def test_unknown_unit(self):
  with self.assertRaises(w.ParseError):self.parse(self.data().replace(b'million barrels',b'barrels'))
 def test_date_invalid(self):
  with self.assertRaises(w.ParseError):self.parse(self.data().replace(b'2020-07-03',b'not-a-date'))
 def test_dst_and_winter(self):
  self.assertIn('14:30',w.release_time('2020-07-09','10:30 AM EDT')['utc'])
  self.assertIn('15:30',w.release_time('2020-01-09','10:30 AM EST')['utc'])
  with self.assertRaises(w.ParseError):w.release_time('2020-07-09','10:30 AM EST')
 def test_holiday_date_not_schedule_inferred(self):
  p=self.parse();self.assertEqual(p['publication_date'],'2020-07-09')
  p=self.parse(self.data().replace(b'Release Time,10:30 AM EDT',b'Release Time,'));self.assertIsNone(p['official_time']['utc'])
 def test_missing_publication(self):
  p=self.parse(self.data().replace(b'Release Date,2020-07-09',b'Release Date,'));self.assertIsNone(p['publication_date']);self.assertIsNone(p['official_time']['utc'])
 def test_content_type(self):
  with self.assertRaises(w.ParseError):w.parse(self.data(),'text/html',URL)
 def test_oversize(self):
  with patch.object(w,'MAX_BYTES',20):
   with self.assertRaises(w.ParseError):self.parse()
 def test_nonofficial_urls(self):
  for url in ('http://www.eia.gov/petroleum/supply/weekly/test.csv','https://evil.example/test.csv','https://www.eia.gov@evil.example/petroleum/supply/weekly/test.csv'):
   with self.assertRaises(w.ParseError):w.canonical(url)
 def test_query_identity(self):self.assertEqual(w.canonical(URL+'?signature=temporary'),URL)
 def test_duplicates_revisions(self):
  self.assertEqual(self.run_once()['inserted'],1)
  self.now='2020-07-11T12:00:00+00:00';self.assertEqual(self.run_once()['duplicate'],1)
  self.now='2020-07-12T12:00:00+00:00'
  result=self.run_once(lambda url:(INDEX,'text/html',200) if url==w.INDEX else (self.data().replace(b'400.0',b'402.0'),'text/csv',200))
  self.assertEqual(result['revision'],1);self.assertEqual(len(w.read(self.db)['versions']),2)
 def test_http_blocks(self):
  for code in (403,429):
   path=self.db.with_name(str(code)+'.sqlite3')
   r=w.refresh(path,lambda u:(b'', 'text/html',code),lambda:self.now,lambda _:None)
   self.assertEqual(r['request_count'],1)
   self.assertEqual(w.refresh(path,lambda u:self.fail('must not request'),lambda:self.now)['status'],'BLOCKED_BY_UPSTREAM')
 def test_tls_failure_no_followups(self):
  def fail(u):raise NetworkFailure('certificate_chain_error','tls_handshake')
  r=self.run_once(fail);self.assertEqual(r['request_count'],1);self.assertEqual(r['data_requests'],0)
  self.assertEqual(self.run_once()['status'],'BLOCKED_BY_UPSTREAM')
 def test_interrupted_reservation_backoff(self):
  def interrupt(u):raise KeyboardInterrupt()
  with self.assertRaises(KeyboardInterrupt):self.run_once(interrupt)
  self.assertEqual(w.read(self.db)['requests'][0]['status'],'UNKNOWN_OUTCOME');self.assertEqual(self.run_once()['status'],'BACKOFF')
 def test_plan_zero_writes_network(self):
  self.assertEqual(w.plan(self.db)['request_count'],0);self.assertFalse(w.db_path(self.db).exists())
 def test_bad_layout_saved_and_stops(self):
  r=self.run_once(lambda u:(INDEX,'text/html',200) if u==w.INDEX else (b'bad','text/csv',200))
  self.assertEqual(r['request_count'],2);self.assertEqual(r['status'],'UNAVAILABLE')
  with closing(sqlite3.connect(str(w.db_path(self.db)))) as c, c:self.assertEqual(c.execute('SELECT payload FROM requests ORDER BY id DESC LIMIT 1').fetchone()[0],b'bad')
 def test_row_column_limits(self):
  with patch.object(w,'MAX_ROWS',2):
   with self.assertRaises(w.ParseError):self.parse()
  with patch.object(w,'MAX_FIELDS',2):
   with self.assertRaises(w.ParseError):self.parse()
 def test_budget_max_four(self):
  index=('<h1>'+w.TITLE+'</h1>'+''.join('<a href="test'+str(i)+'.csv">CSV</a>' for i in range(5))).encode()
  r=self.run_once(lambda u:(index,'text/html',200) if u==w.INDEX else (self.data(),'text/csv',200));self.assertEqual(r['request_count'],4)
 def test_parse_timeout(self):
  with patch.object(w.time,'monotonic',side_effect=[0,3]):
   with self.assertRaises(w.ParseError):self.parse()
 def test_unrecognized_index(self):
  r=self.run_once(lambda u:(b'<h1>not a report</h1>','text/html',200));self.assertEqual(r['request_count'],1);self.assertEqual(r['status'],'UNAVAILABLE')

 def test_unapproved_official_subdomain_stops(self):
  sample=('<h1>'+w.TITLE+'</h1><a href="https://ir.eia.gov/wpsr/table1.csv">CSV</a>').encode()
  result=self.run_once(lambda u:(sample,'text/html',200))
  self.assertEqual(result['request_count'],1);self.assertEqual(result['results'][0]['error_type'],'machine_readable_links_unconfirmed')
 def test_exponential_backoff_persists(self):
  def fail(u):raise NetworkFailure('connect_timeout','connect')
  first=self.run_once(fail);self.assertEqual(first['results'][0]['next_attempt_at'],'2020-07-10T12:30:00+00:00')
  self.assertEqual(self.run_once(fail)['request_count'],0)
  self.now='2020-07-10T13:00:00+00:00'
  second=self.run_once(fail);self.assertEqual(second['results'][0]['next_attempt_at'],'2020-07-10T14:00:00+00:00')
 def test_single_process_lock(self):
  from market_intelligence.runner import collector_lock,AlreadyRunning
  with collector_lock(w.db_path(self.db)):
   with self.assertRaises(AlreadyRunning):self.run_once()
 def test_raw_retained_if_interrupted_after_download(self):
  with patch.object(w,'parse',side_effect=KeyboardInterrupt()):
   with self.assertRaises(KeyboardInterrupt):self.run_once()
  with closing(sqlite3.connect(str(w.db_path(self.db)))) as c, c:
   raw,status=c.execute('SELECT payload,status FROM requests ORDER BY id DESC LIMIT 1').fetchone()
   self.assertEqual(raw,self.data());self.assertEqual(status,'UNKNOWN_OUTCOME')
  self.assertEqual(self.run_once()['status'],'BACKOFF')

 def test_json_wrong_root_is_isolated(self):
  with self.assertRaises(w.ParseError):w.parse(b'[]','application/json',URL.replace('.csv','.json'))
