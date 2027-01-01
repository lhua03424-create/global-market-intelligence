import copy
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from contextlib import redirect_stdout
from market_intelligence import analysis as a, candidates, ofac_evidence as o
from market_intelligence import ofac_ai_input as projection
from market_intelligence.ai_schema import validate, InvalidAnalysis
from market_intelligence.cli import main
from test_analysis import candidate, FakeClient, fixed_response, FAKE_KEY

URL='https://ofac.treasury.gov/recent-actions/20261124'


def enhanced(fixture='ofac_detail_actions.html'):
    row=candidate()
    ref=row['evidence'][0]
    parsed=o.parse((Path(__file__).parent/'fixtures'/fixture).read_bytes(),URL)
    ref.update(source_code='OFAC',url=URL,ofac_evidence=parsed['evidence'],
        ofac_evidence_input_hash=parsed['evidence_input_hash'],ofac_evidence_version=1,
        ofac_parse_status=parsed['parse_status'],ofac_warnings=parsed['warnings'])
    return row


class OfacInputTests(unittest.TestCase):
    def setUp(self):
        self.folder=tempfile.TemporaryDirectory();self.addCleanup(self.folder.cleanup)
        self.db=Path(self.folder.name)/'news.sqlite3'
        blocker=patch('urllib.request.OpenerDirector.open',side_effect=AssertionError('No network'))
        blocker.start();self.addCleanup(blocker.stop)

    def test_legacy_without_enhancement_keeps_payload_contract(self):
        payload=a.prepare(candidate())
        self.assertNotIn('official_evidence',payload)
        self.assertEqual(a.prompt_version(payload),a.PROMPT_VERSION)

    def test_parsed_small_and_separate_references(self):
        payload=a.prepare(enhanced());e=payload['official_evidence'][0]
        self.assertEqual(e['parse_status'],'PARSED')
        self.assertEqual(e['sent_objects'],e['object_total'])
        self.assertFalse(e['evidence_truncated'])
        self.assertEqual(e['program_names'],None)
        self.assertFalse(set(payload['original_references']) & set(payload['enhanced_references']))
        self.assertEqual({s['url'] for s in payload['sources']},{URL})

    def test_partial_unknown_fields_and_actions(self):
        row=enhanced();ref=row['evidence'][0];ref['ofac_parse_status']='PARTIAL';ref['ofac_warnings']=['unparsed_action_paragraph']
        ref['ofac_evidence']['objects'][0]['action']='not_confirmed'
        e=a.prepare(row)['official_evidence'][0]
        self.assertEqual(e['action_counts']['unknown'],1)
        self.assertTrue(e['unknown_scope']);self.assertIn('unparsed_action_paragraph',e['warnings'])

    def test_mixed_modified_removed_not_added(self):
        e=a.prepare(enhanced('ofac_detail_mixed.html'))['official_evidence'][0]
        self.assertIn('modified',e['action_counts']);self.assertIn('removed',e['action_counts'])
        self.assertGreater(len(e['object_type_counts']),1)

    def test_large_stable_selection_and_omitted_sources(self):
        row=enhanced();ref=row['evidence'][0];base=ref['ofac_evidence']['objects'][0]
        ref['ofac_evidence']['objects']=[dict(base,name='TEST '+str(i),official_excerpt='TEST ONLY '+str(i)) for i in range(50)]
        first=a.prepare(row);e=first['official_evidence'][0]
        self.assertEqual((e['object_total'],e['sent_objects'],e['omitted_objects']),(50,5,45))
        self.assertTrue(e['evidence_truncated'])
        ref['ofac_evidence']['objects'].reverse()
        ref['ofac_evidence']['last_fetched_at']='2099-01-01'
        self.assertEqual(first,a.prepare(row))
        sent={x['official_excerpt'] for x in e['objects']}
        quotes={x['title'] for x in first['sources']}
        self.assertTrue(sent<=quotes)
        self.assertNotIn(next(x['official_excerpt'] for x in ref['ofac_evidence']['objects'] if x['official_excerpt'] not in sent),quotes)

    def test_byte_budget_skips_oversized_without_cutting_quotes(self):
        row=enhanced();row['evidence'][0]['ofac_evidence']['objects'][0]['official_excerpt']='x'*20000
        e=a.prepare(row)['official_evidence'][0]
        self.assertTrue(e['evidence_truncated']);self.assertGreater(e['oversized_objects_skipped'],0)
        self.assertLess(len(candidates.encoded(e['objects']).encode()),projection.DETAIL_BYTE_LIMIT+1000)

    def test_semantic_revision_and_version_change_cache_key(self):
        row=enhanced();p=a.prepare(row);key=a.cache_identity(p,'gpt-6.2-sol')
        ref=row['evidence'][0];ref['last_seen_at']='2099-01-01';ref['ofac_evidence']['last_fetched_at']='2099-01-01'
        self.assertEqual(key,a.cache_identity(a.prepare(row),'gpt-6.2-sol'))
        ref['ofac_evidence_input_hash']='revised-semantic-input';ref['ofac_evidence_version']=2
        self.assertNotEqual(key,a.cache_identity(a.prepare(row),'gpt-6.2-sol'))
        self.assertNotEqual(key,a.cache_identity(p,'gpt-other'))

    def test_invalid_link_and_unsent_source_rejected(self):
        row=enhanced();payload=a.prepare(row)
        response=fixed_response(a.body_for(payload,{'model':'gpt-test','max_output_tokens':1000}))
        result=json.loads(response['output'][0]['content'][0]['text'])
        validate(result,payload)
        result['summary_zh']['source_ids']=['omitted-source']
        with self.assertRaisesRegex(InvalidAnalysis,'unknown_source_id'):validate(result,payload)
        row['evidence'][0]['ofac_evidence']['official_url']='https://example.invalid/page'
        with self.assertRaises(InvalidAnalysis):a.prepare(row)

    def test_preview_cli_no_client_no_database_writes(self):
        row=enhanced()
        with patch.object(a,'load_candidates',return_value=[row]),patch.object(a,'ResponsesClient',side_effect=AssertionError('No API')),patch.dict(os.environ,{'OPENAI_API_KEY':FAKE_KEY}),redirect_stdout(io.StringIO()) as out:
            self.assertEqual(main(['--db',str(self.db),'analysis-preview','--candidate-id',row['candidate_id']]),0)
        result=json.loads(out.getvalue())
        self.assertEqual(result['api_calls'],0);self.assertNotIn(FAKE_KEY,out.getvalue())
        self.assertFalse(a.db_path(self.db).exists())
        self.assertEqual(result['input_payload'],a.prepare(row))

    def test_all_unknown_actions_cannot_generate_direction(self):
        row=enhanced()
        for item in row['evidence'][0]['ofac_evidence']['objects']:item['action']='unknown'
        payload=a.prepare(row)
        response=fixed_response(a.body_for(payload,{'model':'gpt-test','max_output_tokens':1000}))
        result=json.loads(response['output'][0]['content'][0]['text'])
        result['assets']['gold']['direction']='up'
        with self.assertRaisesRegex(InvalidAnalysis,'unknown_action_direction'):validate(result,payload)

    def test_semantic_field_and_status_change_input_without_polling_noise(self):
        row=enhanced();before=a.prepare(row)
        row['evidence'][0]['ofac_warnings'].reverse()
        row['evidence'][0]['ofac_evidence']['objects'][0]['last_fetched_at']='2099-01-01'
        self.assertEqual(before,a.prepare(row))
        row['evidence'][0]['ofac_parse_status']='PARTIAL'
        self.assertNotEqual(before,a.prepare(row))

    def test_fake_analysis_revision_and_failed_not_success_cache(self):
        row=enhanced();client=FakeClient([TimeoutError()])
        with patch.object(a,'load_candidates',return_value=[row]),patch.dict(os.environ,{'OPENAI_API_KEY':FAKE_KEY,'GMI_AI_MAX_RUN_TOKENS':'1000000'}):
            self.assertEqual(a.analyze(self.db,1,client)['results'][0]['status'],'FAILED')
            again=a.analyze(self.db,1,client)
            self.assertEqual((again['api_calls'],again['cached_count']),(0,0))
            self.assertEqual(again['results'][0]['status'],'RETRY_REQUIRED')
            row['evidence'][0]['ofac_evidence_input_hash']='revision-two'
            self.assertEqual(a.analyze(self.db,1,client)['api_calls'],1)
            self.assertEqual(a.analyses(self.db)['count'],2)
            self.assertEqual(a.analyze(self.db,1,client)['cached_count'],1)
