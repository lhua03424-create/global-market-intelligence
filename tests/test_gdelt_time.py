"""TEST ONLY synthetic metadata. UTC policy is mocked, never enabled in production."""
import copy
import json
import sqlite3
import tempfile
import unittest
from contextlib import closing, ExitStack
from pathlib import Path
from unittest.mock import patch

from market_intelligence import gdelt_time as t, report_builder as r, candidates, pipeline
from market_intelligence import gdelt_precise_time as precise
from tests.test_report_builder import candidate, data, CUTOFF, report


def snapshot(raw='20261127120000'):
    return dict(id='TEST ONLY',gdelt_id='20261127130000-T1',gdelt_seen_raw=raw,
                batch_url='https://data.gdeltproject.org/gdeltv2/20261127130000.gkg.csv.zip',
                fetched_at=CUTOFF,source_code='GDELT',published_at=None)


def gdelt(identity='g', raw='20261127120000', priority=50):
    c=candidate(identity,status='unverified');c['priority']=priority
    ref=c['evidence'][0];ref.update(source_code='GDELT',evidence_type='discovery evidence',
        gdelt_time=t.provenance(snapshot(raw)),published_at=None)
    ref.update(precise.parse(raw))
    return c


class GdeltTimeTests(unittest.TestCase):
    def setUp(self):
        self.stack=ExitStack();self.addCleanup(self.stack.close)
        self.stack.enter_context(r.offline_guard())
        self.stack.enter_context(patch.object(precise,'OFFICIAL_BASIS',{}))

    def utc_fixture(self):
        self.stack.enter_context(patch.object(t,'VERIFIED_TIMEZONE','UTC'))
        self.stack.enter_context(patch.object(t,'TIMEZONE_EVIDENCE','TEST ONLY documented timezone fixture'))
        self.stack.enter_context(patch.object(precise,'OFFICIAL_BASIS',{'TEST ONLY':'UTC fixture'}))

    def test_normal_14_digits_no_guessed_timezone(self):
        p=t.parse('20261127120000');self.assertEqual(p['status'],'TIMEZONE_UNCONFIRMED')
        self.assertEqual(p['civil_time'],'2026-11-27T12:00:00');self.assertIsNone(p['utc'])

    def test_empty_and_zero(self):
        for value in (None,'','00000000000000'):self.assertEqual(t.parse(value)['status'],'EMPTY')

    def test_length_and_ascii_digits(self):
        for value in ('2026112712000','202611271200000','2026112712aa00','２０２６１１２７１２００００',20261127120000):
            self.assertEqual(t.parse(value)['status'],'INVALID')

    def test_invalid_calendar(self):
        for value in ('20260229120000','20261301120000','20261131240000','20261127126000','20261127120060'):
            self.assertEqual(t.parse(value)['status'],'INVALID')

    def test_validation_range(self):
        for value in ('19000101000000','99990101000000'):self.assertEqual(t.parse(value)['status'],'OUT_OF_RANGE')

    def test_documented_timezone_required(self):
        with patch.object(t,'VERIFIED_TIMEZONE','UTC'):
            self.assertIsNone(t.parse('20261127120000')['utc'])

    def test_verified_fixture_and_future(self):
        self.utc_fixture()
        self.assertEqual(t.parse('20261127120000',CUTOFF)['utc'],'2026-11-27T12:00:00+00:00')
        self.assertEqual(t.parse('20261127140001',CUTOFF)['status'],'FUTURE')

    def test_three_times_distinct(self):
        s=snapshot();p=t.provenance(s)
        self.assertEqual(p['batch_time_raw'],'20261127130000')
        self.assertEqual(p['v2_1date']['raw'],'20261127120000')
        self.assertEqual(s['fetched_at'],CUTOFF)
        self.assertIsNone(p['v2_1date']['utc'])

    def test_fetch_and_batch_never_fill_missing(self):
        self.utc_fixture();s=snapshot(None);s['published_at']=CUTOFF
        p=r.publication({'source_code':'GDELT'},s)
        self.assertIsNone(p['utc']);self.assertEqual(p['precision'],'unknown-time')

    def test_no_timezone_no_recent_discovery(self):
        p=report(data([gdelt()]))
        self.assertEqual(p['appendix_groups']['gdelt_recent']['total'],0)
        self.assertEqual(p['appendix_groups']['unverified']['total'],1)

    def test_left_closed_right_open_and_future(self):
        self.utc_fixture()
        p=report(data([gdelt('start','20261126140000'),gdelt('end','20261127140000'),
                       gdelt('before','20261126135959'),gdelt('future','20261127140001')]))
        self.assertEqual([e['candidate_id'] for e in p['events']],['start'])
        self.assertEqual(p['statistics']['included'],0)
        self.assertEqual(p['statistics']['outside_window'],3)

    def test_old_news_recent_batch_fetch_stays_old(self):
        self.utc_fixture()
        self.assertEqual(report(data([gdelt(raw='20200101120000')]))['events'],[])

    def test_safe_reference_provenance(self):
        self.utc_fixture();c=gdelt();e=report(data([c]))['events'][0]
        self.assertEqual(len(e['references']),2)
        self.assertTrue(any('gdeltproject.org' in x['url'] for x in e['references']))
        self.assertEqual(e['evidence_status'],'unverified');self.assertFalse(e['currently_eligible'])

    def test_report_cannot_trust_stale_normalized_value(self):
        c=gdelt();c['evidence'][0]['gdelt_time']['v2_1date']['utc']='2026-11-27T12:00:00Z'
        self.assertEqual(report(data([c]))['appendix_groups']['gdelt_recent']['total'],0)

    def test_discovery_time_cannot_date_official_event(self):
        self.utc_fixture();c=candidate(published=None)
        c['evidence']+=gdelt()['evidence']
        p=report(data([c]))
        self.assertEqual(p['statistics']['included'],0)
        self.assertEqual(p['events'][0]['publication']['precision'],'unknown-time')

    def test_discovery_time_cannot_move_old_official_event_into_window(self):
        self.utc_fixture();c=candidate(published='2020-01-01T12:00:00Z')
        c['evidence']+=gdelt()['evidence']
        self.assertEqual(report(data([c]))['events'],[])

    def test_conflicting_gdelt_claims_remain_visible(self):
        c=gdelt();c.update(evidence_status='conflicting',claim_stance='mixed')
        e=report(data([c]))['events'][0]
        self.assertTrue(e['has_conflict']);self.assertEqual(e['evidence_status'],'unverified')

    def test_group_quotas_official_not_crowded_out(self):
        self.utc_fixture()
        items=[gdelt('g'+str(i)) for i in range(40)]
        items += [candidate('u'+str(i),published=None) for i in range(40)]
        d=data(items)
        for i in range(40):
            d['events'].append(candidate('d'+str(i),published=None))
            d['records'][('news','d'+str(i))]={'published_at_raw':'2026-11-27'}
        d['events'] += [gdelt('x'+str(i),raw='') for i in range(30)]
        p=report(d)
        self.assertEqual({k:v['total'] for k,v in p['appendix_groups'].items()},dict(gdelt_recent=40,**{'date-only':40,'unknown-time':40},unverified=30))
        self.assertEqual(p['appendix_groups']['gdelt_recent']['returned'],20)
        self.assertEqual(p['appendix_groups']['date-only']['returned'],25)
        self.assertGreater(p['appendix_groups']['unknown-time']['returned'],0)
        for group in p['appendix_groups'].values():self.assertEqual(group['returned']+group['omitted'],group['total'])

    def test_lower_total_limit_allocation_order(self):
        self.utc_fixture();d=data([gdelt(str(i)) for i in range(30)]+[candidate('official',published=None)])
        with patch.object(r,'MAX_EVENTS',21):
            p=report(d);self.assertEqual(len(p['events']),21)
            self.assertEqual(p['events'][-1]['candidate_id'],'official')

    def test_publication_then_priority_then_id(self):
        self.utc_fixture()
        items=[gdelt('old','20261127100000',99),gdelt('b','20261127120000',50),gdelt('a','20261127120000',50),gdelt('high','20261127120000',90)]
        self.assertEqual([e['candidate_id'] for e in report(data(items))['events']],['high','a','b','old'])

    def test_unknown_time_sorts_after_known_in_other_bucket(self):
        items=[candidate('unknown',None,'single_source'),candidate('known',status='single_source')]
        self.assertEqual([e['candidate_id'] for e in report(data(items))['events']],['known','unknown'])

    def test_stable_report_hash_order_and_fetch(self):
        d=data([gdelt('b'),gdelt('a')]);d['records'][('discovery_articles','a')]=snapshot()
        p=report(d);d['events'].reverse();d['records'][('discovery_articles','a')]['fetched_at']='changed'
        self.assertEqual(p['report_content_hash'],report(d)['report_content_hash'])

    def test_stats_states_and_safe_count(self):
        self.utc_fixture()
        stats=t.statistics([snapshot(x) for x in ('20261127120000',None,'bad','19000101000000','20261128120000')],CUTOFF)
        self.assertEqual(stats['processed_articles'],5);self.assertEqual(stats['within_24h_count'],1)
        self.assertEqual(stats['parse_status_counts']['FUTURE'],1)

    def test_guard_model_http_dns(self):
        import socket,http.client
        from market_intelligence.openai_client import ResponsesClient
        for action in (lambda:socket.getaddrinfo('example.invalid',443),
                       lambda:socket.socket(),
                       lambda:http.client.HTTPSConnection('example.invalid').request('GET','/'),
                       lambda:ResponsesClient()):
            with self.assertRaises(RuntimeError):action()

    def test_append_only_correction_idempotent(self):
        with tempfile.TemporaryDirectory() as root:
            path=Path(root)/'news.sqlite3'
            with closing(sqlite3.connect(path)) as c,c:
                c.execute('CREATE TABLE discovery_articles(id TEXT,snapshot TEXT)')
                c.execute('CREATE TABLE discovery_references(reference_id TEXT,snapshot TEXT)')
                for table in ('discovery_articles','discovery_references'):
                    c.execute('INSERT INTO '+table+' VALUES (?,?)',('original',json.dumps(snapshot())))
            before=path.read_bytes()
            first=t.correct(path,CUTOFF);derived=t.store_path(path).read_bytes()
            second=t.correct(path,CUTOFF)
            self.assertEqual(first['derivations_inserted'],2);self.assertEqual(second['derivations_inserted'],0)
            self.assertEqual(second['derivations_duplicate'],2)
            self.assertEqual(derived,t.store_path(path).read_bytes());self.assertEqual(before,path.read_bytes())
            with closing(sqlite3.connect(t.store_path(path))) as c:
                saved=json.loads(c.execute('SELECT snapshot FROM time_derivations LIMIT 1').fetchone()[0])
            self.assertEqual(saved['gkg_record_id'],snapshot()['gdelt_id'])
            self.assertEqual(saved['batch_url'],snapshot()['batch_url'])

    def test_fingerprint_ignores_fetch_and_order(self):
        a=snapshot();a['gdelt_time']=t.provenance(a);b=dict(a,id='other')
        with patch.object(candidates,'read_records',return_value=[a,b]):before=pipeline.fingerprint()
        a['fetched_at']='later';a['gdelt_time']=t.provenance(a)
        with patch.object(candidates,'read_records',return_value=[b,a]):self.assertEqual(before,pipeline.fingerprint())
        a['gdelt_seen_raw']='20261127110000';a['gdelt_time']=t.provenance(a)
        with patch.object(candidates,'read_records',return_value=[b,a]):self.assertEqual(before,pipeline.fingerprint())
