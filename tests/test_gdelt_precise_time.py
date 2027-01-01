"""TEST ONLY local GKG fixtures; no live requests or official report values."""
import copy
import io
import json
import sqlite3
import tempfile
import unittest
import zipfile
from contextlib import ExitStack,closing
from pathlib import Path
from unittest.mock import patch

from market_intelligence import discovery as d,gdelt_precise_time as p,gdelt_time as legacy
from market_intelligence import report_builder as r,candidates,pipeline
from market_intelligence.news import connect
from tests.test_report_builder import candidate,data,report,CUTOFF


def tag(value='20261127120000'):
    return '<PAGE_PRECISEPUBTIMESTAMP>'+value+'</PAGE_PRECISEPUBTIMESTAMP>'


def archive(extras):
    fields=['']*27
    fields[0]='20261127130000-1';fields[1]='20261127130000';fields[2]='1'
    fields[4]='https://example.invalid/test';fields[26]='<PAGE_TITLE>TEST ONLY central bank interest rate decision</PAGE_TITLE>'+extras
    target=io.BytesIO()
    with zipfile.ZipFile(target,'w',zipfile.ZIP_DEFLATED) as z:z.writestr('TEST-ONLY.csv','\t'.join(fields))
    return d.Payload(target.getvalue(),'https://data.gdeltproject.org/gdeltv2/20261127130000.gkg.csv.zip')


class PreciseTimeTests(unittest.TestCase):
    def setUp(self):
        self.stack=ExitStack();self.addCleanup(self.stack.close)
        self.stack.enter_context(r.offline_guard())
        self.stack.enter_context(patch.object(p,'OFFICIAL_BASIS',{'TEST ONLY':'UTC definition'}))
        self.tmp=self.stack.enter_context(tempfile.TemporaryDirectory());self.db=Path(self.tmp)/'news.sqlite3'

    def test_valid_utc(self):
        value=p.extract(tag());self.assertEqual(value['gdelt_precise_publication_utc'],'2026-11-27T12:00:00+00:00')
        self.assertEqual(value['gdelt_precise_publication_status'],'VALID')

    def test_missing(self):self.assertEqual(p.extract('<PAGE_TITLE>TEST ONLY</PAGE_TITLE>')['gdelt_precise_publication_status'],'MISSING')

    def test_zero(self):self.assertEqual(p.extract(tag('00000000000000'))['gdelt_precise_publication_status'],'EMPTY')

    def test_duplicate_even_identical(self):
        value=p.extract(tag()+tag());self.assertEqual(value['gdelt_precise_publication_status'],'DUPLICATE_TAG');self.assertIsNone(value['gdelt_precise_publication_utc'])

    def test_invalid_numeric_dates_and_range(self):
        for raw in ('2026112712000a','2026112712000','20260229120000','20261127120060','19000101120000'):
            self.assertIsNone(p.extract(tag(raw))['gdelt_precise_publication_utc'])

    def test_long_fields_and_extras(self):
        for extras in (tag('1'*66),'x'*(p.MAX_EXTRAS+1)):
            value=p.extract(extras);self.assertIsNone(value['gdelt_precise_publication_raw'])
            self.assertEqual(value['gdelt_precise_publication_status'],'INVALID')

    def test_entities_not_decoded(self):
        self.assertEqual(p.extract(tag('&#50;0261127120000'))['gdelt_precise_publication_status'],'INVALID')
        self.assertEqual(p.extract('&lt;PAGE_PRECISEPUBTIMESTAMP&gt;20261127120000')['gdelt_precise_publication_status'],'MISSING')

    def test_external_entities_and_expansion_forbidden(self):
        for prefix in ('<!DOCTYPE x SYSTEM "https://example.invalid/private">','<!ENTITY x "EXPAND">'):
            self.assertEqual(p.extract(prefix+tag())['gdelt_precise_publication_status'],'UNSAFE_XML')

    def test_comment_cdata_and_processing_instruction_not_tag(self):
        for extras in ('<!--'+tag()+'-->','<![CDATA['+tag()+']]>','<?test '+tag()+'?>'):
            self.assertEqual(p.extract(extras)['gdelt_precise_publication_status'],'MISSING')
        self.assertEqual(p.extract('<!--'+tag())['gdelt_precise_publication_status'],'INVALID')

    def test_attributes_nested_and_unclosed_rejected(self):
        for extras in (tag().replace('TIMESTAMP>','TIMESTAMP a="b">',1),'<PAGE_PRECISEPUBTIMESTAMP>','<PAGE_PRECISEPUBTIMESTAMP><x>20261127120000</x></PAGE_PRECISEPUBTIMESTAMP>'):
            self.assertEqual(p.extract(extras)['gdelt_precise_publication_status'],'INVALID')

    def test_without_official_basis_not_normalized(self):
        with patch.object(p,'OFFICIAL_BASIS',{}):self.assertEqual(p.extract(tag())['gdelt_precise_publication_status'],'TIMEZONE_UNCONFIRMED')

    def test_legacy_no_substitute_even_v1_mocked_utc(self):
        snapshot={'gdelt_seen_raw':'20261127120000','gdelt_id':'20261127120000-1','fetched_at':CUTOFF,'published_at':CUTOFF}
        with patch.object(legacy,'VERIFIED_TIMEZONE','UTC'),patch.object(legacy,'TIMEZONE_EVIDENCE','TEST ONLY'):
            self.assertEqual(p.from_snapshot(snapshot)['gdelt_precise_publication_status'],'PRECISE_TIME_NOT_RETAINED')
            self.assertIsNone(r.publication({'source_code':'GDELT'},snapshot)['utc'])

    def test_future(self):
        value=p.extract(tag('20261127140001'),CUTOFF)
        self.assertEqual(value['gdelt_precise_publication_status'],'FUTURE')

    def test_archive_saves_only_fields(self):
        rows,_=d.parse(archive(tag()+'<BODY>DO NOT STORE</BODY>'),CUTOFF)
        self.assertEqual(rows[0]['gdelt_precise_publication_status'],'VALID')
        self.assertNotIn('DO NOT STORE',json.dumps(rows));self.assertNotIn('<PAGE_',json.dumps(rows))

    def test_report_boundaries_and_state(self):
        events=[]
        for identity,raw in (('start','20261126140000'),('end','20261127140000'),('future','20261127140001')):
            c=candidate(identity,status='confirmed');ref=c['evidence'][0]
            ref.update(source_code='GDELT',evidence_type='discovery evidence',**p.extract(tag(raw)))
            events.append(c)
        value=report(data(events));self.assertEqual(value['statistics']['included'],0)
        self.assertEqual([e['candidate_id'] for e in value['events']],['start'])
        self.assertEqual(value['events'][0]['evidence_status'],'unverified')

    def test_duplicate_and_precise_revision_keeps_old_references(self):
        rows,_=d.parse(archive(tag()),CUTOFF)
        with closing(connect(self.db)) as c,c:
            self.assertEqual(d.insert(c,rows),1)
            old_snapshot=c.execute('SELECT snapshot FROM discovery_references').fetchone()[0]
            duplicate=d.BatchRecords([dict(rows[0],fetched_at='2026-11-27T15:00:00Z',batch_url='https://data.gdeltproject.org/gdeltv2/20261127150000.gkg.csv.zip',gdelt_id='20261127150000-2')])
            count=d.insert(c,duplicate);self.assertEqual((int(count),count.revised),(0,0))
            changed=d.BatchRecords([dict(rows[0],**p.extract(tag('20261127110000')))])
            self.assertEqual(d.insert(c,changed).revised,1)
            self.assertIn(old_snapshot,[row[0] for row in c.execute('SELECT snapshot FROM discovery_references')])

    def test_old_missing_does_not_create_content_revision(self):
        rows,_=d.parse(archive(''),CUTOFF);old={k:v for k,v in rows[0].items() if not k.startswith('gdelt_precise_') and k!='gdelt_time_provenance'}
        with closing(connect(self.db)) as c,c:
            d.insert(c,d.BatchRecords([old]));self.assertEqual(d.insert(c,rows).revised,0)

    def test_candidate_fingerprint_batch_fetch_reference_order_stable(self):
        rows,_=d.parse(archive(tag()),CUTOFF);row=rows[0]
        row['references']=[{'snapshot':copy.deepcopy(row)}]
        with patch.object(candidates,'read_records',return_value=[row]):first=pipeline.fingerprint()
        row.update(gdelt_id='20261127150000-1',batch_url='another batch',fetched_at='later',gdelt_seen_raw='20261127150000')
        row['references'].append({'snapshot':{k:v for k,v in row.items() if k!='references'}})
        row['references'].reverse()
        with patch.object(candidates,'read_records',return_value=[row]):self.assertEqual(first,pipeline.fingerprint())
        row.update(p.extract(tag('20261127100000')))
        with patch.object(candidates,'read_records',return_value=[row]):self.assertNotEqual(first,pipeline.fingerprint())

    def test_append_v2_preserves_v1_and_skips_old(self):
        rows,_=d.parse(archive(tag()),CUTOFF)
        old=dict(rows[0],id='legacy',url='https://example.invalid/old')
        old={k:v for k,v in old.items() if not k.startswith('gdelt_precise_') and k!='gdelt_time_provenance'}
        with closing(connect(self.db)) as c,c:d.insert(c,d.BatchRecords([old,*rows]))
        legacy.correct(self.db,CUTOFF)
        with closing(sqlite3.connect(legacy.store_path(self.db))) as c:
            original=list(c.execute('SELECT * FROM time_derivations'))
        before=self.db.read_bytes();first=p.correct(self.db,CUTOFF);second=p.correct(self.db,CUTOFF)
        self.assertEqual(first['derivations_inserted'],2);self.assertEqual(second['derivations_inserted'],0)
        self.assertEqual(first['legacy_snapshots_untouched'],2);self.assertEqual(before,self.db.read_bytes())
        with closing(sqlite3.connect(legacy.store_path(self.db))) as c:
            self.assertEqual(original,list(c.execute('SELECT * FROM time_derivations WHERE rule_version=?',(legacy.RULE_VERSION,))))

    def test_official_candidate_unaffected(self):
        c=candidate();before=report(data([c]));after=report(data([copy.deepcopy(c)]))
        self.assertEqual(before['key_event_ids'],after['key_event_ids'])
        self.assertEqual(before['events'][0]['priority'],80)

    def test_group_omission_and_repeat_hash(self):
        events=[]
        for i in range(25):
            c=candidate(str(i),status='unverified');c['evidence'][0].update(source_code='GDELT',**p.extract(tag()))
            events.append(c)
        value=report(data(events));self.assertEqual(value['appendix_groups']['gdelt_recent'],dict(total=25,returned=20,omitted=5,limit=20))
        self.assertEqual(value['report_content_hash'],report(data(list(reversed(events))))['report_content_hash'])

    def test_no_network_or_model(self):
        import socket
        from market_intelligence.openai_client import ResponsesClient
        with self.assertRaises(RuntimeError):socket.socket()
        with self.assertRaises(RuntimeError):ResponsesClient()
