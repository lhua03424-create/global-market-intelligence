import copy
import json
import unittest
from unittest.mock import patch

import test_analysis
from test_analysis import candidate, FakeClient, fixed_response
from test_fed_ai_input import enhanced
from market_intelligence import analysis as a, candidates
from market_intelligence.ai_schema import validate, InvalidAnalysis


class AssetContractTests(unittest.TestCase):
    setUp = test_analysis.AnalysisTests.setUp
    # Reuse temporary database and network-blocking setup, not inherited tests.
    def test_tags_and_fixed_scope_do_not_mutate_candidate(self):
        row=candidate(); before=copy.deepcopy(row)
        payload=a.prepare(row)
        self.assertNotIn('crude_oil',payload['candidate_asset_tags'])
        self.assertEqual(set(payload['analysis_asset_classes']),set(candidates.ASSETS))
        self.assertNotIn('asset_classes',payload)
        self.assertEqual(row,before)

    def test_output_scope_exact_match(self):
        payload=a.prepare(candidate())
        response=fixed_response(a.body_for(payload,a.config()))
        result=json.loads(response['output'][0]['content'][0]['text'])
        validate(result,payload)
        changed=copy.deepcopy(payload);changed['analysis_asset_classes'].remove('crude_oil')
        with self.assertRaises(InvalidAnalysis):validate(result,changed)
        del result['assets']['crude_oil']
        with self.assertRaises(InvalidAnalysis):validate(result,payload)

    def test_order_and_contract_version(self):
        row=candidate(); payload=a.prepare(row); key=a.cache_identity(payload,'gpt-6.2-sol')
        row['asset_classes'].reverse()
        self.assertEqual(key,a.cache_identity(a.prepare(row),'gpt-6.2-sol'))
        self.assertEqual(key,a.cache_identity(dict(reversed(list(payload.items()))),'gpt-6.2-sol'))
        with patch.object(a,'PROMPT_VERSION','asset-explanation-p1'):
            self.assertNotEqual(key,a.cache_identity(payload,'gpt-6.2-sol'))
        changed=copy.deepcopy(payload);changed['analysis_asset_classes'].remove('crude_oil')
        self.assertNotEqual(key,a.cache_identity(changed,'gpt-6.2-sol'))

    def test_old_success_remains_queryable(self):
        with patch.object(a,'PROMPT_VERSION','asset-explanation-p1'):
            a.analyze(self.db,limit=1,client=FakeClient())
        before=a.db_path(self.db).read_bytes()
        rows=a.analyses(self.db,candidate_id=self.rows[0]['candidate_id'])['analyses']
        self.assertEqual(rows[0]['status'],'SUCCESS')
        self.assertEqual(rows[0]['prompt_version'],'asset-explanation-p1')
        self.assertEqual(before,a.db_path(self.db).read_bytes())

    def test_official_vote_unicode_preserved(self):
        row=enhanced()
        raw=json.dumps(row,ensure_ascii=False)
        self.assertIn('\u2013',raw)
        self.assertNotIn('\ufffd',raw)
        payload=json.dumps(a.prepare(row),ensure_ascii=False)
        self.assertIn('\u2013',payload)
        self.assertNotIn('\ufffd',payload)
