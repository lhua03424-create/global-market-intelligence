import copy
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from contextlib import redirect_stdout
from market_intelligence import analysis as a,ecb_ai_input as projection,ecb_evidence as e
from market_intelligence.ai_schema import validate,InvalidAnalysis,schema_for
from market_intelligence.cli import main
from test_analysis import candidate,FakeClient,FAKE_KEY

FIXTURES=Path(__file__).parent/'fixtures'
URLS={'20261029':'https://www.ecb.europa.eu/press/pr/date/2026/html/ecb.mp261029~9a493adf17.en.html',
      '20260910':'https://www.ecb.europa.eu/press/pr/date/2026/html/ecb.mp260910~314e508016.en.html',
      '20260723':'https://www.ecb.europa.eu/press/pr/date/2026/html/ecb.mp260723~29f24d99bc.en.html'}


def enhanced(day='20261029',fixture=None):
    row=candidate(identity=day);ref=row['evidence'][0]
    parsed=e.parse((FIXTURES/(fixture or 'ecb_template_'+day+'.html')).read_bytes(),URLS[day])
    ref.update(url=URLS[day],title=e.TITLE,source_code='ECB_MPD',source_name='European Central Bank',input_table='ecb_mpd',
        ecb_evidence=parsed['evidence'],ecb_evidence_version=1,ecb_evidence_input_hash=parsed['evidence_input_hash'],
        ecb_document_status=parsed['status'],ecb_warnings=parsed['warnings'])
    return row


def with_previous():return projection.attach_previous([enhanced(),enhanced('20260910'),enhanced('20260723')])[0]


def response(body):
    payload=json.loads(body['input'][1]['content']);s=next(s for s in payload['sources'] if s.get('reference_kind')=='ecb_official')
    result=json.loads((FIXTURES/'analysis_response.json').read_text(encoding='utf-8'))
    def replace(value):
        if isinstance(value,str):return value.replace('SOURCE_ID',s['source_id']).replace('SOURCE_TITLE',s['title'])
        if isinstance(value,list):return [replace(x) for x in value]
        if isinstance(value,dict):return {k:replace(v) for k,v in value.items()}
        return value
    result=replace(result)
    prior=next((s for s in payload['sources'] if s.get('reference_kind')=='ecb_previous'),None)
    for asset in result['assets'].values():
        asset.update(direction='unknown',confidence='low',assessment_type='hypothesis',
            official_facts=[{'quote':s['title'],'source_ids':[s['source_id']]}],
            historical_context_facts=[{'quote':prior['title'],'source_ids':[prior['source_id']]}] if prior else [],
            unknown_information=['TEST ONLY unknown market expectations'],validation_signals=[{'text_zh':'TEST ONLY future observation','source_ids':[]}])
    return {'id':'resp_offline_ecb','model':body['model'],'status':'completed','usage':{'input_tokens':100,'output_tokens':200},
        'output':[{'type':'message','content':[{'type':'output_text','text':json.dumps(result,ensure_ascii=False)}]}]}


class ECBInputTests(unittest.TestCase):
    def setUp(self):
        directory=tempfile.TemporaryDirectory();self.addCleanup(directory.cleanup);self.db=Path(directory.name)/'news.sqlite3'
        block=patch('urllib.request.OpenerDirector.open',side_effect=AssertionError('No network'));block.start();self.addCleanup(block.stop)

    def test_maintain_three_rates_unknown_time_meeting_vote(self):
        p=a.prepare(enhanced());d=p['ecb_official_evidence'][0]
        self.assertEqual([r['value'] for r in d['rates'].values()],[2.5,2.65,2.9])
        self.assertTrue(all(r['action']=='maintain' for r in d['rates'].values()))
        self.assertTrue(all(r['effective_date'] is None for r in d['rates'].values()))
        self.assertIsNone(d['meeting_date']);self.assertIsNone(d['vote']);self.assertIsNone(d['official_time']['utc'])
        self.assertEqual(d['parse_status'],'PARTIAL');self.assertTrue(d['APP']);self.assertTrue(d['PEPP'])

    def test_increase_bp_and_effective_date(self):
        d=a.prepare(enhanced('20260910'))['ecb_official_evidence'][0]
        for r in d['rates'].values():
            self.assertEqual(r['action'],'increase');self.assertEqual(r['basis_points'],25);self.assertEqual(r['effective_date'],'2026-09-16')

    def test_different_actions(self):
        d=a.prepare(enhanced(fixture='ecb_decision_mixed.html'))['ecb_official_evidence'][0]
        self.assertEqual([r['action'] for r in d['rates'].values()],['decrease','maintain','increase'])

    def test_truncation_never_sends_uncited_rate_facts(self):
        with patch.object(projection,'PARAGRAPH_LIMIT',1),patch.object(projection,'PARAGRAPH_BYTES',300):
            p=a.prepare(enhanced());d=p['ecb_official_evidence'][0]
        self.assertTrue(d['evidence_truncated']);self.assertLessEqual(d['selected_paragraph_bytes'],300)
        self.assertLessEqual(d['sent_paragraphs'],1)
        self.assertEqual(d['paragraph_total'],d['sent_paragraphs']+d['omitted_paragraphs'])
        for r in d['rates'].values():self.assertIsNone(r['value']);self.assertEqual(r['action'],'unknown')

    def test_previous_unique_missing_ambiguous(self):
        d=a.prepare(with_previous())['ecb_official_evidence'][0]
        prior=d['previous_decision_context'];self.assertEqual(prior['decision_date'],'2026-09-10')
        self.assertEqual(prior['context_type'],'historical_background')
        self.assertTrue(all(r['action']=='increase' for r in prior['rates'].values()))
        self.assertIsNone(a.prepare(enhanced())['ecb_official_evidence'][0]['previous_decision_context'])
        other=enhanced('20260910');other['evidence'][0]['ecb_evidence_input_hash']='different'
        row=projection.attach_previous([enhanced(),enhanced('20260910'),other])[0]
        self.assertIsNone(a.prepare(row)['ecb_official_evidence'][0]['previous_decision_context'])

    def test_stable_order_polling_and_revision_keys(self):
        row=with_previous();p=a.prepare(row);key=a.cache_identity(p,'gpt-6.2-sol')
        changed=copy.deepcopy(row);ref=changed['evidence'][0]
        ref['fetched_at']='2099-01-01';ref['ecb_evidence']['statement_body'].reverse();ref['ecb_evidence']['citations'].reverse()
        for r in ref['ecb_evidence']['rates'].values():r['citations'].reverse()
        self.assertEqual(key,a.cache_identity(a.prepare(changed),'gpt-6.2-sol'))
        ref['ecb_evidence_input_hash']='revision';ref['ecb_evidence_version']=2
        self.assertNotEqual(key,a.cache_identity(a.prepare(changed),'gpt-6.2-sol'))
        changed=copy.deepcopy(row);changed['evidence'][0]['ecb_previous_decision']['ecb_evidence_input_hash']='prior-revision'
        self.assertNotEqual(key,a.cache_identity(a.prepare(changed),'gpt-6.2-sol'))

    def test_six_assets_and_immutable_candidate(self):
        row=enhanced();before=copy.deepcopy(row);p=a.prepare(row)
        self.assertEqual(row,before);self.assertNotIn('crude_oil',p['candidate_asset_tags'])
        self.assertEqual(set(p['analysis_asset_classes']),set(schema_for(p)['properties']['assets']['properties']))
        self.assertEqual(len(p['analysis_asset_classes']),6)

    def test_current_previous_reference_separation_and_unknown_source(self):
        p=a.prepare(with_previous());r=response(a.body_for(p,a.config()))
        result=json.loads(r['output'][0]['content'][0]['text']);validate(result,p)
        changed=copy.deepcopy(result);asset=changed['assets']['gold']
        asset['official_facts']=asset['historical_context_facts']
        with self.assertRaises(InvalidAnalysis):validate(changed,p)
        changed=copy.deepcopy(result);changed['assets']['gold']['source_ids']=['not-provided']
        with self.assertRaises(InvalidAnalysis):validate(changed,p)
        ids={s['source_id'] for s in p['sources']}
        self.assertTrue(all(set(r['source_ids'])<=ids for r in p['ecb_official_evidence'][0]['rates'].values()))
        self.assertTrue(all(s['url'] in (URLS['20261029'],URLS['20260910']) for s in p['sources']))

    def test_no_market_data_no_direction_or_confidence_upgrade(self):
        p=a.prepare(enhanced());r=response(a.body_for(p,a.config()));result=json.loads(r['output'][0]['content'][0]['text'])
        for k,v in [('direction','up'),('confidence','high')]:
            changed=copy.deepcopy(result);changed['assets']['gold'][k]=v
            with self.assertRaises(InvalidAnalysis):validate(changed,p)

    def test_preview_zero_clients_network_and_writes(self):
        row=with_previous()
        with patch.object(a,'load_candidates',return_value=[row]),patch.object(a,'ResponsesClient',side_effect=AssertionError('No API')),redirect_stdout(io.StringIO()) as out:
            self.assertEqual(main(['--db',str(self.db),'analysis-preview','--candidate-id',row['candidate_id']]),0)
        result=json.loads(out.getvalue());self.assertEqual(result['api_calls'],0)
        self.assertTrue(result['ecb_evidence_summary']);self.assertFalse(a.db_path(self.db).exists())

    def test_success_cache_without_key_and_failed_excluded(self):
        row=enhanced()
        with patch.object(a,'load_candidates',return_value=[row]),patch.dict(os.environ,{'OPENAI_API_KEY':FAKE_KEY,'GMI_AI_MAX_RUN_TOKENS':'1000000'}):
            client=FakeClient([response]);self.assertEqual(a.analyze(self.db,1,client=client)['results'][0]['status'],'SUCCESS')
            with patch.dict(os.environ,{'OPENAI_API_KEY':''}),patch.object(a,'ResponsesClient',side_effect=AssertionError('No API')):
                cached=a.analyze(self.db,1);self.assertEqual(cached['results'][0]['status'],'CACHED');self.assertEqual(cached['api_calls'],0)
                self.assertEqual(cached['input_tokens']+cached['output_tokens'],0)
                for state in ('FAILED','UNKNOWN_OUTCOME'):
                    conn=a.open_db(a.db_path(self.db))
                    with conn:conn.execute('UPDATE ai_analyses SET status=?',(state,))
                    conn.close();self.assertEqual(a.analyze(self.db,1)['status'],'NOT_CONFIGURED')

    def test_no_enhanced_evidence_keeps_old_contract(self):
        p=a.prepare(candidate());self.assertNotIn('ecb_official_evidence',p)
        self.assertEqual(a.prompt_version(p),'asset-explanation-p2')

    def test_missing_decision_date_and_withdrawn_history(self):
        row=enhanced();row['evidence'][0]['ecb_evidence']['publication_date']=None
        events=projection.attach_previous([row,enhanced('20260910')])
        d=a.prepare(events[0])['ecb_official_evidence'][0]
        self.assertIsNone(d['decision_date']);self.assertIsNone(d['previous_decision_context'])
        prior=enhanced('20260910');prior['evidence'][0]['record_status']='withdrawn'
        d=a.prepare(projection.attach_previous([with_previous(),prior])[0])['ecb_official_evidence'][0]
        self.assertIsNone(d['previous_decision_context'])

    def test_version_binding_and_realized_market_claim_rejected(self):
        p=a.prepare(with_previous());self.assertEqual(a.prompt_version(p),'asset-explanation-p2-ecb-v1')
        r=response(a.body_for(p,a.config()));result=json.loads(r['output'][0]['content'][0]['text'])
        result['assets']['gold']['transmission_mechanism_zh']='黄金已经上涨'
        with self.assertRaises(InvalidAnalysis):validate(result,p)
        refs={s['source_id']:s for s in p['sources']}
        for d in [p['ecb_official_evidence'][0],p['ecb_official_evidence'][0]['previous_decision_context']]:
            for rate in d['rates'].values():
                for identity in rate['source_ids']:
                    self.assertEqual(refs[identity]['evidence_input_hash'],d['evidence_input_hash'])
                    self.assertEqual(refs[identity]['evidence_version'],d['evidence_version'])
