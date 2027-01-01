import copy
import io
import json
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from contextlib import redirect_stdout
from unittest.mock import patch
from zoneinfo import ZoneInfoNotFoundError
from market_intelligence import analysis as a,candidates,fed_evidence as f,fed_ai_input as projection
from market_intelligence.ai_schema import validate,InvalidAnalysis,schema_for,SCHEMA
from market_intelligence.cli import main
from test_analysis import candidate,FakeClient,fixed_response,FAKE_KEY

URL='https://www.federalreserve.gov/newsevents/pressreleases/monetary20261028a.htm'
FIXTURES=Path(__file__).parent/'fixtures'


def enhanced(fixture='fed_statement_template_20261028.html'):
    row=candidate();ref=row['evidence'][0];parsed=f.parse((FIXTURES/fixture).read_bytes(),URL)
    ref.update(url=URL,title=f.TITLE,fed_evidence=parsed['evidence'],fed_evidence_version=1,
        fed_evidence_input_hash=parsed['evidence_input_hash'],fed_document_status=parsed['status'],fed_warnings=parsed['warnings'])
    return row


def response(body):
    payload=json.loads(body['input'][1]['content']);source=next(s for s in payload['sources'] if s.get('reference_kind')=='fed_official')
    template=json.loads((FIXTURES/'analysis_response.json').read_text(encoding='utf-8'))
    def replace(value):
        if isinstance(value,str):return value.replace('SOURCE_ID',source['source_id']).replace('SOURCE_TITLE',source['title'])
        if isinstance(value,list):return [replace(v) for v in value]
        if isinstance(value,dict):return {k:replace(v) for k,v in value.items()}
        return value
    result=replace(template)
    for asset in result['assets'].values():
        asset.update(assessment_type='hypothesis',official_facts=[{'quote':source['title'],'source_ids':[source['source_id']]}],
            unknown_information=['TEST ONLY unknown market reaction'],validation_signals=[{'text_zh':'TEST ONLY future observation','source_ids':[]}])
    return {'id':'resp_offline_fed','model':body['model'],'status':'completed','usage':{'input_tokens':100,'output_tokens':200},
            'output':[{'type':'message','content':[{'type':'output_text','text':json.dumps(result,ensure_ascii=False)}]}]}


class FedInputTests(unittest.TestCase):
    def setUp(self):
        folder=tempfile.TemporaryDirectory();self.addCleanup(folder.cleanup);self.db=Path(folder.name)/'news.sqlite3'
        blocker=patch('urllib.request.OpenerDirector.open',side_effect=AssertionError('No network'))
        blocker.start();self.addCleanup(blocker.stop)

    def test_actual_edt_time_rates_vote_unknowns_and_partial(self):
        p=a.prepare(enhanced());e=p['fed_official_evidence'][0]
        self.assertEqual(e['official_release_time']['utc'],'2026-10-28T18:00:00+00:00')
        self.assertEqual(e['official_release_time']['local'],'2026-10-28T14:00:00-04:00')
        self.assertEqual(e['official_release_time']['raw'],'For release at 2:00 p.m. EDT')
        self.assertEqual(e['rate_action'],'maintain');self.assertEqual(e['target_range']['lower'],3.75)
        self.assertEqual((e['vote']['for_count'],e['vote']['against_count']),(10,2))
        self.assertIsNone(e['vote']['for_members']);self.assertIsNone(e['meeting_date']);self.assertIsNone(e['effective_time'])
        self.assertEqual(e['parse_status'],'PARTIAL');self.assertIn('vote.for_members',e['unknown_fields'])
        self.assertNotIn(e['implementation_note_links'][0],{s['url'] for s in p['sources']})

    def test_raise_lower_and_winter_zone_rules(self):
        for fixture,action in [('fed_statement_raise.html','increase'),('fed_statement_lower.html','decrease')]:
            self.assertEqual(a.prepare(enhanced(fixture))['fed_official_evidence'][0]['rate_action'],action)
        e=a.prepare(enhanced('fed_statement_maintain.html'))['fed_official_evidence'][0]
        self.assertEqual(e['official_release_time']['utc'],'2025-01-29T19:00:00+00:00')

    def test_missing_timezone_mismatch_and_missing_tzdata(self):
        e=enhanced()['evidence'][0]['fed_evidence'];e['release_timezone']=None
        self.assertIsNone(projection.official_time(e)['utc'])
        e['release_timezone']='EST'
        self.assertIsNone(projection.official_time(e)['utc'])
        with patch.object(projection,'ZoneInfo',side_effect=ZoneInfoNotFoundError()):
            self.assertEqual(projection.official_time(e)['warning'],'iana_timezone_data_unavailable')

    def test_dst_nonexistent_and_repeated_hour(self):
        e={'publication_date':'2026-03-08','release_time':'2:30 a.m.','release_timezone':'EST'}
        self.assertIsNone(projection.official_time(e)['utc'])
        e.update(publication_date='2026-11-01',release_time='1:30 a.m.',release_timezone='EDT')
        self.assertEqual(projection.official_time(e)['utc'],'2026-11-01T05:30:00+00:00')
        e['release_timezone']='EST'
        self.assertEqual(projection.official_time(e)['utc'],'2026-11-01T06:30:00+00:00')

    def test_truncation_stable_selection_and_bytes(self):
        row=enhanced();e=row['evidence'][0]['fed_evidence']
        for i in range(20):
            quote='TEST ONLY inflation policy '+str(i)
            e['statement_body'].append(quote);e['citations'].append({'quote':quote,'position':'test-'+str(i),'url':URL})
        first=a.prepare(row);out=first['fed_official_evidence'][0]
        self.assertEqual(out['sent_paragraphs'],6);self.assertEqual(out['paragraph_total'],25)
        self.assertEqual(out['omitted_paragraphs'],19);self.assertTrue(out['evidence_truncated'])
        e['statement_body'].reverse();e['citations'].reverse()
        self.assertEqual(first,a.prepare(row))
        with patch.object(projection,'PARAGRAPH_BYTES',1):
            out=a.prepare(row)['fed_official_evidence'][0]
            self.assertEqual(out['sent_paragraphs'],0);self.assertIsNone(out['target_range'])
            self.assertIsNone(out['vote']['for_members']);self.assertIsNone(out['balance_sheet_policy'])
            self.assertEqual(out['vote']['result'],'unknown')

    def test_cache_semantic_revision_versus_polling_and_html_noise(self):
        row=enhanced();key=a.cache_identity(a.prepare(row),'gpt-test')
        row['evidence'][0]['last_seen_at']='2099-01-01';row['evidence'][0]['fed_evidence']['last_fetched_at']='2099-01-01'
        self.assertEqual(key,a.cache_identity(a.prepare(row),'gpt-test'))
        row['evidence'][0]['fed_evidence_input_hash']='changed';row['evidence'][0]['fed_evidence_version']=2
        self.assertNotEqual(key,a.cache_identity(a.prepare(row),'gpt-test'))
        data=(FIXTURES/'fed_statement_maintain.html').read_bytes()
        self.assertEqual(f.parse(data,URL)['evidence_input_hash'],f.parse(data.replace(b'Navigation must not enter evidence',b'New navigation').replace(b'The Committee',b'The   Committee'),URL)['evidence_input_hash'])

    def test_no_evidence_and_ofac_contract_unchanged(self):
        from test_ofac_ai_input import enhanced as ofac
        p=a.prepare(candidate());self.assertNotIn('fed_official_evidence',p);self.assertEqual(schema_for(p),SCHEMA)
        p=a.prepare(ofac());self.assertNotIn('fed_official_evidence',p);self.assertEqual(schema_for(p),SCHEMA)
        self.assertEqual(a.prompt_version(p),'asset-explanation-p2-ofac-v1')

    def test_output_distinctions_and_reject_unsent_reference(self):
        p=a.prepare(enhanced());r=response(a.body_for(p,{'model':'gpt-test','max_output_tokens':3000}))
        result=json.loads(r['output'][0]['content'][0]['text']);validate(result,p)
        result['assets']['gold']['official_facts'][0]['source_ids']=['unread-implementation-note']
        with self.assertRaisesRegex(InvalidAnalysis,'unknown_source_id'):validate(result,p)

    def test_facts_cannot_be_rewritten_or_lack_uncertainty(self):
        p=a.prepare(enhanced());r=response(a.body_for(p,{'model':'gpt-test','max_output_tokens':3000}))
        result=json.loads(r['output'][0]['content'][0]['text']);result['assets']['gold']['official_facts'][0]['quote']='fabricated unanimous rate increase'
        with self.assertRaisesRegex(InvalidAnalysis,'unsupported_fact'):validate(result,p)
        result=json.loads(r['output'][0]['content'][0]['text']);result['assets']['gold']['validation_signals']=[]
        with self.assertRaisesRegex(InvalidAnalysis,'missing_uncertainty'):validate(result,p)

    def test_realized_market_claim_is_rejected(self):
        p=a.prepare(enhanced());r=response(a.body_for(p,{'model':'gpt-test','max_output_tokens':3000}))
        result=json.loads(r['output'][0]['content'][0]['text'])
        result['assets']['gold']['transmission_mechanism_zh']='Gold has already rallied.'
        with self.assertRaisesRegex(InvalidAnalysis,'forbidden_prediction_or_advice'):validate(result,p)

    def test_parsed_explicit_state_and_versioned_citations(self):
        row=enhanced();row['evidence'][0]['fed_document_status']='PARSED';row['evidence'][0]['fed_warnings']=[]
        p=a.prepare(row);self.assertEqual(p['fed_official_evidence'][0]['parse_status'],'PARSED')
        for source in p['sources']:
            if source.get('reference_kind')=='fed_official':
                self.assertEqual(source['evidence_version'],1);self.assertEqual(source['url'],URL)
                self.assertEqual(source['evidence_input_hash'],row['evidence'][0]['fed_evidence_input_hash'])

    def test_preview_cli_zero_requests_and_readonly(self):
        row=enhanced()
        with patch.object(a,'load_candidates',return_value=[row]),patch.object(a,'ResponsesClient',side_effect=AssertionError('No API')),redirect_stdout(io.StringIO()) as out:
            self.assertEqual(main(['--db',str(self.db),'analysis-preview','--candidate-id',row['candidate_id']]),0)
        report=json.loads(out.getvalue());self.assertEqual(report['api_calls'],0)
        self.assertFalse(a.db_path(self.db).exists());self.assertTrue(report['fed_evidence_summary'])

    def test_fake_success_cache_without_key_and_failed_unknown_not_cached(self):
        row=enhanced();client=FakeClient([response])
        with patch.object(a,'load_candidates',return_value=[row]),patch.dict(os.environ,{'OPENAI_API_KEY':FAKE_KEY,'GMI_AI_MAX_RUN_TOKENS':'1000000'}):
            result=a.analyze(self.db,1,client);self.assertEqual(result['results'][0]['status'],'SUCCESS')
            with patch.dict(os.environ,{'OPENAI_API_KEY':''}):
                self.assertEqual(a.analyze(self.db,1)['results'][0]['status'],'CACHED')
            for state in ('FAILED','UNKNOWN_OUTCOME'):
                conn=sqlite3.connect(a.db_path(self.db));conn.execute('UPDATE ai_analyses SET status=?',(state,));conn.commit();conn.close()
                with patch.dict(os.environ,{'OPENAI_API_KEY':''}):
                    report=a.analyze(self.db,1);self.assertEqual(report['cached_count'],0);self.assertEqual(report['status'],'NOT_CONFIGURED')
