"""TEST ONLY future reports; bounded schema and old binding compatibility."""
import copy
import json
import os
import unittest
from unittest.mock import patch
from market_intelligence import report_analysis as r,report_output as o
from tests.test_report_analysis import fixture,answer


class OutputTests(unittest.TestCase):
    def preview(self):
        report=fixture();report['metadata'].update(cutoff='2026-12-03T00:00:00+00:00',
                  window_start='2026-12-02T00:00:00+00:00',window_end='2026-12-03T00:00:00+00:00')
        report['events'][0]['publication']['utc']='2026-12-02T10:00:00+00:00'
        return r.describe(r.construct(report))

    def test_new_contract_and_size(self):
        p=self.preview();value=answer(p['input'])
        r.shape(value,p['output_schema']);r.validate_output(value,p['input'])
        maximum=p['output_contract']['maximum_serialized_bytes']
        self.assertLess(len(json.dumps(value,ensure_ascii=True).encode()),maximum)
        self.assertLess(maximum,256000)
        self.assertEqual(p['budget']['output_token_reservation'],3000)
        self.assertEqual(p['output_schema']['properties']['probability_questions']['maxItems'],0)
        self.assertTrue(p['output_contract']['mandatory_fields_fit'])

    def test_budget_binds_key(self):
        a=self.preview()
        with patch.dict(os.environ,{'GMI_REPORT_AI_MAX_OUTPUT_TOKENS':'2000'}):b=self.preview()
        self.assertNotEqual(a['proposed_cache_key'],b['proposed_cache_key'])
        self.assertEqual(a['input_hash'],b['input_hash'])

    def test_old_contract_unaffected(self):
        payload=r.construct(fixture());a=r.describe(payload)
        with patch.dict(os.environ,{'GMI_REPORT_AI_MAX_OUTPUT_TOKENS':'invalid'}):b=r.describe(payload)
        self.assertEqual(a['proposed_cache_key'],b['proposed_cache_key'])
        self.assertNotIn('output_contract',a)

    def test_unknowns_not_deleted_to_fit(self):
        p=self.preview();payload=copy.deepcopy(p['input']);payload['unknown_information']=['x'*601]
        self.assertFalse(o.mandatory_fields_fit(payload,p['output_schema'],r.empty_result,r.shape))
        self.assertEqual(payload['unknown_information'],['x'*601])

    def test_token_range(self):
        for value in ('0','3001','bad'):
            with patch.dict(os.environ,{'GMI_REPORT_AI_MAX_OUTPUT_TOKENS':value}),self.assertRaises(ValueError):o.token_limit()

    def test_nested_strict_schema(self):
        schema=o.bounded_schema(r.SCHEMA)
        def visit(node):
            if node['type']=='object':
                self.assertFalse(node['additionalProperties'])
                self.assertEqual(set(node['required']),set(node['properties']))
                for child in node['properties'].values():visit(child)
            if node['type']=='array':
                self.assertIn('maxItems',node);visit(node['items'])
            if node['type']=='string':self.assertIn('maxLength',node)
        visit(schema)
