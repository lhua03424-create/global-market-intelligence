import copy
import io
import json
import os
import socket
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from contextlib import redirect_stdout
from market_intelligence import analysis as a, boj_ai_input as b, boj_pdf
from market_intelligence.ai_schema import InvalidAnalysis,validate,schema_for
from market_intelligence.cli import main
from test_analysis import candidate,FakeClient,FAKE_KEY

FIX=Path(__file__).parent/'fixtures'

def enhanced(day='2020-10-30'):
    pages=json.loads((FIX/'boj_layout_synthetic.json').read_text())['pages']
    if day=='2020-07-31':pages=[p.replace('October     30','July     31').replace('1.25 percent','1.00 percent').replace('1.5 percent','1.25 percent') for p in pages]
    url='https://www.boj.or.jp/en/mopo/mpmdeci/mpr_2020/k'+day[2:].replace('-','')+'a.pdf'
    parsed=boj_pdf.parse_pages(pages,url);row=candidate(identity=day);ref=row['evidence'][0]
    ref.update(url=url,title=boj_pdf.TITLE,source_code='BOJ',source_name='Bank of Japan',
        boj_evidence=parsed['evidence'],boj_evidence_version=1,boj_evidence_input_hash=parsed['evidence_input_hash'],
        boj_document_status=parsed['status'],boj_warnings=parsed['warnings'])
    return row

def history():return b.attach_previous([enhanced(),enhanced('2020-07-31')])[0]

def response(body):
    p=json.loads(body['input'][1]['content']);s=next(s for s in p['sources'] if s.get('reference_kind')=='boj_official')
    r=json.loads((FIX/'analysis_response.json').read_text(encoding='utf-8'))
    def replace(v):
        if isinstance(v,str):return v.replace('SOURCE_ID',s['source_id']).replace('SOURCE_TITLE',s['title'])
        if isinstance(v,list):return [replace(x) for x in v]
        if isinstance(v,dict):return {k:replace(x) for k,x in v.items()}
        return v
    r=replace(r)
    prior=next((s for s in p['sources'] if s.get('reference_kind')=='boj_previous'),None)
    for asset in r['assets'].values():
        asset.update(direction='unknown',confidence='low',assessment_type='hypothesis',official_facts=[{'quote':s['title'],'source_ids':[s['source_id']]}],
            historical_context_facts=[{'quote':prior['title'],'source_ids':[prior['source_id']]}] if prior else [],
            unknown_information=['未知市场预期'],validation_signals=[{'text_zh':'未来观察市场预期','source_ids':[]}])
    return {'id':'resp_offline_boj','model':body['model'],'status':'completed','usage':{'input_tokens':1,'output_tokens':2},
        'output':[{'type':'message','content':[{'type':'output_text','text':json.dumps(r,ensure_ascii=False)}]}]}

class BOJInputTests(unittest.TestCase):
    def setUp(self):
        d=tempfile.TemporaryDirectory();self.addCleanup(d.cleanup);self.db=Path(d.name)/'news.sqlite3'
        for target in ('socket.socket.connect','urllib.request.OpenerDirector.open'):
            blocker=patch(target,side_effect=AssertionError('offline only'));blocker.start();self.addCleanup(blocker.stop)

    def test_final_and_dissent_separate(self):
        d=a.prepare(history())['boj_official_evidence'][0]
        self.assertEqual(d['final_overnight_call_rate']['value'],1.25)
        self.assertEqual(d['vote']['for_count'],8);self.assertEqual(d['vote']['against_count'],1)
        self.assertIn(1.5,[p['alternative_target'] for p in d['dissenting_alternatives']])
        prior=d['previous_decision_context'];self.assertEqual(prior['final_overnight_call_rate']['value'],1)
        self.assertIn(1.25,[p['alternative_target'] for p in prior['dissenting_alternatives']])

    def test_unknowns_no_subtraction(self):
        d=a.prepare(history())['boj_official_evidence'][0]
        self.assertEqual(d['final_overnight_call_rate']['action'],'unknown')
        for k in ('basis_points','effective_date'):self.assertIsNone(d['final_overnight_call_rate'][k])
        self.assertIsNone(d['meeting_date']);self.assertIsNone(d['official_time']['utc']);self.assertEqual(d['parse_status'],'PARTIAL')

    def test_missing_page_quote_url_version_rejected(self):
        for key,value in [('page',None),('quote','not in PDF'),('url','https://invalid.example/')]:
            row=enhanced();row['evidence'][0]['boj_evidence']['overnight_call_rate']['citations'][0][key]=value
            with self.assertRaises(InvalidAnalysis):a.prepare(row)
        row=enhanced();row['evidence'][0]['boj_evidence_version']=None
        with self.assertRaises(InvalidAnalysis):a.prepare(row)

    def test_missing_citations_rejected(self):
        row=enhanced();row['evidence'][0]['boj_evidence']['vote']['citations']=[]
        with self.assertRaises(InvalidAnalysis):a.prepare(row)

    def test_stable_order_and_polling(self):
        row=history();p=a.prepare(row);changed=copy.deepcopy(row)
        ref=changed['evidence'][0];ref['fetched_at']='2099';e=ref['boj_evidence']
        e['statement_body'].reverse();e['citations'].reverse();e['vote']['for_members'].reverse();e['vote']['citations'].reverse()
        self.assertEqual(p,a.prepare(changed));self.assertEqual(a.cache_identity(p,'gpt-6.2-sol'),a.cache_identity(a.prepare(changed),'gpt-6.2-sol'))

    def test_versions_and_history_change_cache(self):
        row=history();key=a.cache_identity(a.prepare(row),'gpt-6.2-sol')
        for historical in (False,True):
            changed=copy.deepcopy(row);ref=changed['evidence'][0]
            if historical:ref=ref['boj_previous_decision']
            ref['boj_evidence_input_hash']='revised';ref['boj_evidence_version']=2
            self.assertNotEqual(key,a.cache_identity(a.prepare(changed),'gpt-6.2-sol'))
        self.assertTrue(a.prompt_version(a.prepare(row)).endswith('-boj-v1'))
        self.assertEqual(a.schema_version(a.prepare(row)),'asset-explanation-boj-v1')

    def test_history_missing_ambiguous_withdrawn(self):
        self.assertIsNone(a.prepare(enhanced())['boj_official_evidence'][0]['previous_decision_context'])
        prior=enhanced('2020-07-31');other=copy.deepcopy(prior);other['evidence'][0]['boj_evidence_input_hash']='other'
        for rows in ([enhanced(),prior,other],[enhanced(),dict(prior,evidence=[dict(prior['evidence'][0],record_status='withdrawn')])]):
            self.assertIsNone(a.prepare(b.attach_previous(rows)[0])['boj_official_evidence'][0]['previous_decision_context'])

    def test_six_assets_candidate_unchanged(self):
        row=enhanced();before=copy.deepcopy(row);p=a.prepare(row)
        self.assertEqual(row,before);self.assertEqual(len(p['analysis_asset_classes']),6)
        self.assertEqual(set(p['analysis_asset_classes']),set(schema_for(p)['properties']['assets']['properties']))

    def test_budget_rejects_missing_required_evidence(self):
        with patch.object(b,'PARAGRAPH_BYTES',10):
            with self.assertRaises(InvalidAnalysis):a.prepare(enhanced())

    def test_truncation_deterministic(self):
        row=enhanced();e=row['evidence'][0]['boj_evidence'];url=e['official_url']
        for i in range(20):e['citations'].append({'page':2,'quote':'Unrelated synthetic paragraph '+str(i),'url':url})
        d=a.prepare(row)['boj_official_evidence'][0]
        self.assertTrue(d['evidence_truncated']);self.assertEqual(d['sent_paragraphs']+d['omitted_paragraphs'],d['paragraph_total'])
        self.assertLessEqual(d['sent_paragraphs'],6)

    def test_reference_binding(self):
        p=a.prepare(history());refs=[s for s in p['sources'] if s.get('input_table')=='boj_evidence']
        for s in refs:
            self.assertTrue(s['evidence_id']);self.assertTrue(s['evidence_version']);self.assertGreater(s['page'],0);self.assertTrue(boj_pdf.valid_url(s['url']))
        result=json.loads(response(a.body_for(p,a.config()))['output'][0]['content'][0]['text']);validate(result,p)
        result['assets']['gold']['official_facts']=result['assets']['gold']['historical_context_facts']
        with self.assertRaises(InvalidAnalysis):validate(result,p)

    def test_market_direction_confidence_and_foreign_reference_rejected(self):
        p=a.prepare(history());base=json.loads(response(a.body_for(p,a.config()))['output'][0]['content'][0]['text'])
        for k,v in [('direction','up'),('confidence','high'),('source_ids',['not-provided'])]:
            r=copy.deepcopy(base);r['assets']['gold'][k]=v
            with self.assertRaises(InvalidAnalysis):validate(r,p)

    def test_preview_zero_network_api_writes(self):
        row=history()
        with patch.object(a,'load_candidates',return_value=[row]),patch.object(a,'ResponsesClient',side_effect=AssertionError('no API')),redirect_stdout(io.StringIO()) as out:
            main(['--db',str(self.db),'analysis-preview','--candidate-id',row['candidate_id']])
        p=json.loads(out.getvalue());self.assertEqual(p['api_calls'],0);self.assertTrue(p['boj_evidence_summary']);self.assertEqual(p['boj_official_url_count'],2);self.assertGreater(p['boj_official_reference_count'],0);self.assertFalse(a.db_path(self.db).exists())

    def test_cache_success_no_key_failed_unknown_not_cached(self):
        row=enhanced()
        with patch.object(a,'load_candidates',return_value=[row]),patch.dict(os.environ,{'OPENAI_API_KEY':FAKE_KEY,'GMI_AI_MAX_RUN_TOKENS':'1000000'}):
            self.assertEqual(a.analyze(self.db,1,FakeClient([response]))['results'][0]['status'],'SUCCESS')
            with patch.dict(os.environ,{'OPENAI_API_KEY':''}):
                cached=a.analyze(self.db,1);self.assertEqual(cached['results'][0]['status'],'CACHED');self.assertEqual(cached['api_calls']+cached['input_tokens']+cached['output_tokens'],0)
                for status in ('FAILED','UNKNOWN_OUTCOME'):
                    c=a.open_db(a.db_path(self.db))
                    with c:c.execute('UPDATE ai_analyses SET status=?',(status,))
                    c.close();self.assertEqual(a.analyze(self.db,1)['status'],'NOT_CONFIGURED')

    def test_legacy_unchanged(self):
        p=a.prepare(candidate());self.assertNotIn('boj_official_evidence',p);self.assertEqual(a.prompt_version(p),'asset-explanation-p2')
