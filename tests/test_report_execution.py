"""TEST ONLY: fake responses, temporary stores, no real requests."""
import copy
import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock, patch

from market_intelligence import report_execution as e, report_analysis as r, report_builder as rb
from market_intelligence.openai_client import APIError
from tests.test_report_analysis import fixture, answer


class ExecutionTests(unittest.TestCase):
    def setUp(self):
        import os
        key_patch=patch.dict(os.environ,{'OPENAI_API_KEY':'TEST_ONLY_KEY'})
        key_patch.start();self.addCleanup(key_patch.stop)
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.preview = r.describe(r.construct(fixture()))
        self.clock = datetime(2026, 11, 30, 1, tzinfo=timezone.utc)
        self.patches = [patch.object(rb, 'DATA_DIR', Path(self.temp.name)),
                        patch.object(r, 'preview', side_effect=lambda _: copy.deepcopy(self.preview)),
                        patch.object(e, 'now', side_effect=lambda: self.clock),
                        patch.object(e, 'key_present', return_value=True),
                        patch.object(e, 'network_config', return_value={'network':'system','timeout_seconds':60})]
        for item in self.patches:
            item.start(); self.addCleanup(item.stop)
        self.client = Mock()
        self.client.create.return_value = self.response()
        self.factory = Mock(return_value=self.client)

    def response(self):
        return {'id':'resp_TESTONLY','model':'gpt-6.2-sol','status':'completed',
                'usage':{'input_tokens':100,'output_tokens':50},
                'output':[{'type':'message','content':[{'type':'output_text',
                    'text':json.dumps(answer(self.preview['input']), ensure_ascii=False)}]}]}

    def run_one(self):
        return e.run(self.preview['report_id'], client_factory=self.factory)

    def test_success_one_call_and_append_audit(self):
        result=self.run_one()
        self.assertEqual(result['status'],'SUCCESS')
        self.assertEqual(result['input_tokens'],100)
        self.assertIsNone(result['incomplete_reason'])
        self.assertTrue(result['requires_human_review'])
        self.client.create.assert_called_once()
        body=self.client.create.call_args[0][0]
        self.assertEqual(body['text']['format']['schema']['properties']['probability_questions']['maxItems'],0)
        self.assertEqual([x['status'] for x in e.history(e.store_path(),result['cache_key'])],['STARTED','SUCCESS'])

    def test_success_cache_without_key_or_client(self):
        self.run_one()
        with patch.object(e,'key_present',side_effect=AssertionError('key read')), patch.object(e,'network_config',side_effect=AssertionError()):
            result=self.run_one()
        self.assertEqual(result['status'],'CACHED')
        self.assertEqual((result['api_calls'],result['input_tokens'],result['output_tokens']),(0,0,0))
        self.factory.assert_called_once()

    def test_no_key_no_store(self):
        with patch.object(e,'key_present',return_value=False): result=self.run_one()
        self.assertEqual(result['status'],'NOT_CONFIGURED')
        self.assertFalse(e.store_path().exists())
        self.factory.assert_not_called()

    def test_expired_zero_requests(self):
        self.clock=datetime(2026,12,2,tzinfo=timezone.utc)
        self.assertEqual(self.run_one()['status'],'REPORT_EXPIRED')
        self.factory.assert_not_called()

    def test_ineligible_zero_requests(self):
        self.preview=r.describe(r.construct(fixture(False)))
        self.assertEqual(self.run_one()['status'],'NOT_ELIGIBLE')
        self.factory.assert_not_called()

    def test_incomplete_preserves_metadata_and_blocks_retry(self):
        self.client.create.return_value.update(status='incomplete',incomplete_details={'reason':'max_output_tokens'})
        result=self.run_one()
        self.assertEqual(result['status'],'INCOMPLETE')
        self.assertEqual(result['incomplete_reason'],'max_output_tokens')
        self.assertEqual(result['response_id'],'resp_TESTONLY')
        self.assertEqual(result['output_tokens'],50)
        self.assertEqual(self.run_one()['status'],'PRIOR_ATTEMPT_BLOCKED')
        self.client.create.assert_called_once()

    def test_incomplete_unknown_reason(self):
        self.client.create.return_value['status']='incomplete'
        self.assertEqual(self.run_one()['incomplete_reason'],'unknown')

    def test_timeout_unknown_no_retry(self):
        self.client.create.side_effect=APIError('timeout')
        self.assertEqual(self.run_one()['status'],'UNKNOWN_OUTCOME')
        self.assertEqual(self.run_one()['status'],'UNKNOWN_OUTCOME_BLOCKED')
        self.client.create.assert_called_once()

    def test_refusal_failed_no_retry(self):
        self.client.create.return_value['output']=[{'type':'message','content':[{'type':'refusal'}]}]
        self.assertEqual(self.run_one()['status'],'FAILED')
        self.assertEqual(self.run_one()['status'],'PRIOR_ATTEMPT_BLOCKED')
        self.client.create.assert_called_once()

    def test_unknown_and_boj_references_rejected(self):
        for sid in ('unknown','http://www.boj.or.jp/invalid'):
            with self.subTest(sid=sid):
                value=answer(self.preview['input'])
                value['conclusions'][0]['fact_basis'][0]['source_ids']=[sid]
                with self.assertRaises(ValueError): e.validate(value,self.preview)

    def test_probabilities_rejected(self):
        value=answer(self.preview['input']);value['probability_questions']=[{}]
        with self.assertRaises(ValueError):e.validate(value,self.preview)

    def test_numeric_invention_rejected(self):
        value=answer(self.preview['input']);value['conclusions'][0]['conclusion']='market up 25 percent'
        with self.assertRaises(ValueError):e.validate(value,self.preview)

    def test_cache_budget_and_prompt_bindings(self):
        payload=r.construct(fixture())
        a=r.describe(payload,budget=120000)
        b=r.describe(payload,budget=64000)
        self.assertNotEqual(a['proposed_cache_key'],b['proposed_cache_key'])
        with patch.object(r,'PROMPT_VERSION','TEST ONLY changed'):
            self.assertNotEqual(a['proposed_cache_key'],r.describe(payload)['proposed_cache_key'])

    def test_pending_attempt_blocks(self):
        e.append(e.store_path(),{'cache_key':self.preview['proposed_cache_key'],'status':'STARTED'})
        self.assertEqual(self.run_one()['status'],'PRIOR_ATTEMPT_BLOCKED')
        self.factory.assert_not_called()

    def test_input_changed_before_dispatch(self):
        changed=copy.deepcopy(self.preview);changed['proposed_cache_key']='different'
        with patch.object(r,'preview',side_effect=[self.preview,changed]):
            self.assertEqual(self.run_one()['status'],'INPUT_CHANGED_OR_EXPIRED')
        self.factory.assert_not_called()

    def test_audit_does_not_store_exception_body(self):
        self.client.create.side_effect=RuntimeError('TEST ONLY secret proxy credentials')
        self.run_one()
        rows=e.history(e.store_path(),self.preview['proposed_cache_key'])
        self.assertNotIn('credentials',json.dumps(rows))

    def test_noncompleted_never_success(self):
        self.client.create.return_value['status']='failed'
        self.assertEqual(self.run_one()['status'],'FAILED')

    def test_strict_json_duplicate_keys(self):
        response=self.response()
        response['output'][0]['content'][0]['text']='{"label":"x","label":"y"}'
        with self.assertRaises(ValueError):e.parse(response,self.preview)

    def test_request_has_no_tools_and_uses_existing_limits(self):
        self.run_one()
        body=self.client.create.call_args[0][0]
        self.assertEqual(body['tools'],[])
        self.assertEqual(body['tool_choice'],'none')
        self.assertEqual(body['max_output_tokens'],6000)
        self.assertFalse(body['background'])

    def test_expiration_during_response_not_cached(self):
        def response(body):
            self.clock=datetime(2026,12,2,tzinfo=timezone.utc)
            return self.response()
        self.client.create.side_effect=response
        result=self.run_one()
        self.assertEqual(result['status'],'FAILED')
        self.assertEqual(result['error_type'],'report_expired_during_request')

    def test_secret_echo_not_saved(self):
        import os
        value=answer(self.preview['input'])
        value['conclusions'][0]['conclusion']='TEST_ONLY_SECRET'
        self.client.create.return_value['output'][0]['content'][0]['text']=json.dumps(value)
        with patch.dict(os.environ,{'OPENAI_API_KEY':'TEST_ONLY_SECRET'}):
            result=self.run_one()
        self.assertEqual(result['error_type'],'sensitive_output')
        self.assertNotIn('TEST_ONLY_SECRET',e.store_path().read_bytes().decode('utf-8',errors='ignore'))

    def test_english_trade_instruction_rejected(self):
        value=answer(self.preview['input']);value['conclusions'][0]['conclusion']='buy gold'
        with self.assertRaises(ValueError):e.validate(value,self.preview)

    def test_cli_dispatches_report_executor(self):
        import io
        from contextlib import redirect_stdout
        from market_intelligence.cli import main
        with patch.object(e,'run',return_value={'status':'NOT_CONFIGURED','api_calls':0}) as call, redirect_stdout(io.StringIO()):
            self.assertEqual(main(['report-analysis-run','--report-id',self.preview['report_id']]),1)
        call.assert_called_once_with(self.preview['report_id'], retry_failed=False)

    def test_manual_retry_preserves_failed_attempt(self):
        self.client.create.side_effect=APIError('invalid_json',{'parse_stage':'JSON_PARSE','bytes_read':8,'body':'SECRET'})
        first=self.run_one()
        old=e.history(e.store_path(),first['cache_key'])
        self.assertEqual(first['status'],'FAILED')
        self.assertIsNone(first['input_tokens'])
        self.assertNotIn('SECRET',json.dumps(old))
        self.assertEqual(self.run_one()['status'],'PRIOR_ATTEMPT_BLOCKED')
        self.client.create.side_effect=None
        result=e.run(self.preview['report_id'],client_factory=self.factory,retry_failed=True)
        self.assertEqual(result['status'],'SUCCESS')
        rows=e.history(e.store_path(),first['cache_key'])
        self.assertEqual(rows[:2],old)
        self.assertEqual(rows[2]['retry_of_attempt_id'],old[0]['attempt_id'])
        self.assertNotEqual(rows[2]['attempt_id'],old[0]['attempt_id'])
        self.assertEqual(result['api_calls'],1)

    def test_unknown_never_retry(self):
        self.client.create.side_effect=APIError('timeout')
        self.run_one()
        self.assertEqual(e.run(self.preview['report_id'],client_factory=self.factory,retry_failed=True)['status'],'UNKNOWN_OUTCOME_BLOCKED')
        self.client.create.assert_called_once()

    def test_manual_retry_expired_zero_request(self):
        self.client.create.side_effect=APIError('invalid_response')
        self.run_one(); self.clock=datetime(2026,12,2,tzinfo=timezone.utc)
        self.assertEqual(e.run(self.preview['report_id'],client_factory=self.factory,retry_failed=True)['status'],'REPORT_EXPIRED')
        self.client.create.assert_called_once()

    def test_misclassified_transport_failure_still_blocked(self):
        rows=[{'attempt_id':'test','status':'STARTED'},{'attempt_id':'test','status':'FAILED','error_type':'tls_error'}]
        self.assertIsNone(e.retry_parent(rows))

    def test_retry_without_prior_failure_zero_request(self):
        self.assertEqual(e.run(self.preview['report_id'],client_factory=self.factory,retry_failed=True)['status'],'NO_FAILED_ATTEMPT')
        self.factory.assert_not_called()

    def test_truncated_unknown(self):
        self.client.create.side_effect=APIError('truncated_response_body')
        self.assertEqual(self.run_one()['status'],'UNKNOWN_OUTCOME')
        self.assertEqual(e.run(self.preview['report_id'],client_factory=self.factory,retry_failed=True)['status'],'UNKNOWN_OUTCOME_BLOCKED')
        self.client.create.assert_called_once()

    def test_append_correction_and_permanent_block(self):
        diagnostic={'content_length':19256,'bytes_read':13690,'raw_sha256':'a'*64,'tracking_id':'req_'+'a'*32}
        self.client.create.side_effect=APIError('invalid_json',diagnostic)
        first=self.run_one();before=e.history(e.store_path(),first['cache_key'])
        correction=e.append_truncation_correction(e.store_path(),before[0]['attempt_id'])
        self.assertEqual(correction['missing_bytes'],5566)
        self.assertEqual(correction['derived_status'],'UNKNOWN_OUTCOME')
        self.assertEqual(e.append_truncation_correction(e.store_path(),before[0]['attempt_id']),correction)
        after=e.history(e.store_path(),first['cache_key'])
        self.assertEqual(after[:2],before);self.assertEqual(len(after),3)
        self.assertIsNone(e.retry_parent(after))
        self.preview['proposed_cache_key']='different-budget-key'
        result=e.run(self.preview['report_id'],client_factory=self.factory,retry_failed=True)
        self.assertEqual(result['status'],'UNKNOWN_OUTCOME_BLOCKED')
        self.client.create.assert_called_once()
