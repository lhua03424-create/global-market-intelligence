import io
import json
import hashlib
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from market_intelligence import discovery as d, gdelt_transport as transport
from market_intelligence.news import connect, insert_news, latest_news, parse_feed
from market_intelligence.runner import collect_sources, status_sources

NOW='2020-11-08T12:00:00+00:00'
FIXTURES=Path(__file__).parent/'fixtures'

def payload(rows=None,stream='GDELT_EN'):
    rows=rows if rows is not None else json.loads((FIXTURES/'gdelt.json').read_text())
    lines=[]
    for row in rows:
        fields=['']*27
        fields[0]=row['id']; fields[1]='20201108120000'; fields[2]='1'; fields[4]=row['url']
        fields[7]='ECON_INTEREST_RATE;'; fields[9]='1#United States#US#00#0#0#US'
        fields[11]='TEST person'; fields[13]='TEST organization'
        fields[25]='srclc:'+row['language'] if row.get('language') else ''
        fields[26]='<PAGE_TITLE>'+row['title']+'</PAGE_TITLE><QUOTATIONS>DO NOT STORE</QUOTATIONS>' if row.get('title') else ''
        lines.append('\t'.join(fields))
    data=io.BytesIO()
    with zipfile.ZipFile(data,'w',zipfile.ZIP_DEFLATED) as archive:
        archive.writestr('test.gkg.csv','\n'.join(lines))
    return d.Payload(data.getvalue(),'https://data.gdeltproject.org/gdeltv2/20201108120000.gkg.csv.zip',stream)

class DiscoveryTests(unittest.TestCase):
    def setUp(self):
        folder=tempfile.TemporaryDirectory(); self.addCleanup(folder.cleanup)
        self.db=Path(folder.name)/'news.sqlite3'
        blocker=patch('urllib.request.OpenerDirector.open',side_effect=AssertionError('Network forbidden'))
        blocker.start(); self.addCleanup(blocker.stop)

    def test_metadata_missing_fields_filter_and_no_body(self):
        rows,warnings=d.parse(payload(),NOW)
        self.assertEqual((len(rows),rows.rows_received),(3,4))
        self.assertTrue(warnings)
        self.assertIsNone(rows[-1]['title']); self.assertIsNone(rows[-1]['language'])
        self.assertTrue(all(r['verification_status']=='unverified' and r['published_at'] is None for r in rows))
        self.assertIn('central_banks',rows[0]['topics'])
        self.assertNotIn('DO NOT STORE',json.dumps(rows))
        self.assertTrue(rows[1]['gdelt_id'].endswith('T2'))

    def test_dedup_revisions_references_and_official_separation(self):
        rows,_=d.parse(payload(),NOW)
        conn=connect(self.db)
        with conn: self.assertEqual(insert_news(conn,rows),3)
        with conn: self.assertEqual(insert_news(conn,rows),0)
        changed=d.BatchRecords([dict(rows[0],title='TEST ONLY correction',fetched_at='2020-11-08T13:00:00+00:00')])
        with conn: self.assertEqual(insert_news(conn,changed).revised,1)
        result=d.latest(conn); first=next(r for r in result if r['id']==rows[0]['id'])
        self.assertEqual(first['first_seen_at'],NOW)
        self.assertEqual(first['last_seen_at'],changed[0]['fetched_at'])
        self.assertEqual(len(first['references']),2)
        self.assertEqual(first['verification_status'],'unverified')
        conn.close()
        self.assertEqual(latest_news(self.db),[])

    def test_similar_titles_cluster_without_deleting_contradictions(self):
        base={'id':'20201108120000-1','url':'https://example.org/1','title':'TEST ONLY company confirms the scheduled emergency meeting at headquarters today with international investors and independent directors attending the conference','language':'eng'}
        other=dict(base,id='20201108120000-2',url='https://example.net/2',title=base['title'].replace('confirms','denies'))
        rows,_=d.parse(payload([base,other]),NOW)
        conn=connect(self.db)
        with conn: d.insert(conn,rows)
        result=d.latest(conn)
        self.assertEqual(len(result),2); self.assertEqual(result[0]['cluster_id'],result[1]['cluster_id'])
        self.assertEqual(sum(len(r['references']) for r in result),2)
        conn.close()

    def test_failure_isolation_partial_and_backoff(self):
        def fetch(code):
            if code=='GDELT_TRANSLATION': raise HTTPError('https://data.gdeltproject.org/',403,'blocked',{},None)
            if code=='GDELT_EN': return payload()
            return (FIXTURES/'whitehouse.xml').read_bytes()
        result=collect_sources(self.db,900,('GDELT','WHITEHOUSE'),fetch,lambda:NOW)
        self.assertEqual(result['sources']['GDELT']['status'],'PARTIAL')
        self.assertEqual(result['sources']['WHITEHOUSE']['inserted'],1)
        states=status_sources(self.db,lambda:NOW)['sources']
        self.assertEqual(states['GDELT']['status'],'PARTIAL')
        self.assertEqual(states['GDELT']['news_count'],3)
        with patch.object(transport,'request',side_effect=AssertionError('No retry while waiting')):
            result=collect_sources(self.db,900,('GDELT',),fetch,lambda:NOW)
        self.assertEqual(result['sources']['GDELT']['skipped'],'waiting')

    def test_manifest_safety_and_checkpoint_resume(self):
        data=payload().data; checksum=hashlib.md5(data).hexdigest()
        url='http://data.gdeltproject.org/gdeltv2/20201108120000.gkg.csv.zip'
        manifest=('{} {} {}'.format(len(data),checksum,url)).encode()
        with self.assertRaises(ValueError): transport.manifest(manifest.replace(b'data.gdeltproject.org',b'example.org'),'GDELT_EN')
        with patch.object(transport,'request',side_effect=[manifest,OSError('interrupted')]) as request:
            with self.assertRaises(OSError): transport.fetch(self.db,'GDELT_EN')
            self.assertEqual(request.call_count,2)
        with patch.object(transport,'request',return_value=data) as request:
            received=transport.fetch(self.db,'GDELT_EN'); self.assertEqual(request.call_count,1)
        rows,_=d.parse(received,NOW); conn=connect(self.db)
        with self.assertRaises(RuntimeError):
            with conn:
                d.insert(conn,rows); raise RuntimeError('rollback')
        self.assertEqual(conn.execute('SELECT status FROM gdelt_batches').fetchone()[0],'pending')
        self.assertEqual(conn.execute('SELECT COUNT(*) FROM discovery_articles').fetchone()[0],0)
        with conn: d.insert(conn,rows)
        conn.close()
        with patch.object(transport,'request',return_value=manifest) as request:
            self.assertIsNone(transport.fetch(self.db,'GDELT_EN').data)
            self.assertEqual(request.call_count,1)

    def test_official_samples_and_revision(self):
        for code in ('WHITEHOUSE','EU_COMMISSION'):
            rows,_=parse_feed((FIXTURES/(code.lower()+'.xml')).read_bytes(),NOW,code)
            conn=connect(self.db)
            with conn: self.assertEqual(insert_news(conn,rows),1)
            rows[0]['title']+=' corrected'
            with conn: self.assertEqual(insert_news(conn,rows).revised,1)
            conn.close()
        self.assertTrue(all(r['source_kind']=='official' for r in latest_news(self.db)))

    def test_archive_validation_and_topic_rules(self):
        with self.assertRaises(ValueError): d.parse(d.Payload(b'not a zip'),NOW)
        for domain in ('reuters.com','www.bloomberg.com','x.com','reddit.com'):
            self.assertIsNone(d.canonical_url('https://'+domain+'/a'))
        topics,assets=d.tags('war sanctions central bank inflation oil shipping semiconductor artificial intelligence ransomware crypto regulation merger',[])
        self.assertEqual(set(topics),set(d.RULES))
        self.assertEqual(set(assets),{'stocks','gold','crude_oil','crypto'})

    def test_bad_schema_and_oversized_archive_are_failures(self):
        data=io.BytesIO()
        with zipfile.ZipFile(data,'w') as archive: archive.writestr('bad.csv','not\ta\tgkg\trow')
        with self.assertRaises(ValueError): d.parse(d.Payload(data.getvalue()),NOW)
        with patch('zipfile.ZipFile.infolist') as info:
            from unittest.mock import Mock
            info.return_value=[Mock(file_size=257*1024*1024,is_dir=lambda:False)]
            with self.assertRaises(ValueError): d.parse(payload(),NOW)

    def test_checksum_failure_leaves_pending_without_commit(self):
        data=payload().data
        manifest=('{} {} https://data.gdeltproject.org/gdeltv2/20201108120000.gkg.csv.zip'.format(len(data),'0'*32)).encode()
        with patch.object(transport,'request',side_effect=[manifest,data]):
            with self.assertRaises(ValueError): transport.fetch(self.db,'GDELT_EN')
        conn=connect(self.db)
        self.assertEqual(conn.execute('SELECT status FROM gdelt_batches').fetchone()[0],'pending')
        self.assertEqual(conn.execute('SELECT COUNT(*) FROM discovery_articles').fetchone()[0],0)
        conn.close()

    def test_cross_stream_same_url_keeps_both_references(self):
        rows,_=d.parse(payload(),NOW)
        other=d.BatchRecords([dict(rows[0],gdelt_id='20201108120000-T99',stream='GDELT_TRANSLATION',batch_url='translation-batch')])
        conn=connect(self.db)
        with conn:
            d.insert(conn,rows)
            count=d.insert(conn,other)
        self.assertEqual((int(count),count.revised),(0,0))
        result=next(r for r in d.latest(conn) if r['id']==rows[0]['id'])
        self.assertEqual(len(result['references']),2)
        conn.close()
