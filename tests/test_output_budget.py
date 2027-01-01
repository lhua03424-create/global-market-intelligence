from contextlib import closing
import os
import sqlite3
import unittest
from unittest.mock import patch

import test_analysis as helpers
from market_intelligence import analysis as a


class OutputBudgetTests(unittest.TestCase):
    setUp = helpers.AnalysisTests.setUp

    def incomplete(self, reason='max_output_tokens'):
        def response(body):
            result = helpers.fixed_response(body)
            result.update(status='incomplete', usage={'input_tokens':8972,'output_tokens':3000})
            if reason is not None: result['incomplete_details']={'reason':reason}
            return result
        return response

    def test_default_and_override_boundaries(self):
        os.environ.pop('GMI_AI_MAX_OUTPUT_TOKENS',None)
        self.assertEqual(a.config(False)['max_output_tokens'],6000)
        for value in (256,6000,16000):
            with patch.dict(os.environ,{'GMI_AI_MAX_OUTPUT_TOKENS':str(value)}):
                self.assertEqual(a.config(False)['max_output_tokens'],value)
        for value in ('255','16001','invalid'):
            with patch.dict(os.environ,{'GMI_AI_MAX_OUTPUT_TOKENS':value}):
                with self.assertRaises(ValueError): a.config(False)

    def test_completed_and_budget_change_no_key_cache(self):
        client=helpers.FakeClient()
        first=a.analyze(self.db,1,client)
        row=a.analyses(self.db)['analyses'][0]
        self.assertEqual((row['status'],row['input_tokens'],row['output_tokens']),('SUCCESS',100,200))
        with patch.dict(os.environ,{'OPENAI_API_KEY':'','GMI_AI_MAX_OUTPUT_TOKENS':'6000'}):
            cached=a.analyze(self.db,1,client)
        self.assertEqual(cached['results'][0]['status'],'CACHED')
        self.assertEqual(cached['results'][0]['cache_key'],first['results'][0]['cache_key'])
        self.assertEqual((cached['api_calls'],cached['input_tokens'],cached['output_tokens']),(0,0,0))
        self.assertEqual(len(client.calls),1)

    def test_explicit_reason_usage_no_auto_retry_and_history(self):
        client=helpers.FakeClient([self.incomplete()])
        first=a.analyze(self.db,1,client)
        result=first['results'][0]
        self.assertEqual((result['status'],result['error_type']),('FAILED','incomplete_response'))
        self.assertEqual(result['incomplete_reason'],'max_output_tokens')
        self.assertEqual((result['response_id'],result['input_tokens'],result['output_tokens']),('resp_offline_fixed',8972,3000))
        self.assertIn('GMI_AI_MAX_OUTPUT_TOKENS',result['budget_hint'])
        self.assertIn('warning',result)
        self.assertEqual(a.analyze(self.db,1,client)['results'][0]['status'],'RETRY_REQUIRED')
        self.assertEqual(len(client.calls),1)
        for ids,limit in ((None,1),({'candidate-one'},2)):
            with self.assertRaises(ValueError): a.analyze(self.db,limit,client,ids,True)
        second=a.analyze(self.db,1,client,{'candidate-one'},True)
        self.assertEqual(second['results'][0]['analysis_version'],2)
        records=a.analyses(self.db)['analyses']
        self.assertEqual(len(records),2)
        old=next(r for r in records if r['analysis_version']==1)
        self.assertEqual((old['status'],old['incomplete_reason'],old['output_tokens']),('FAILED','max_output_tokens',3000))

    def test_absent_reason_not_inferred_from_usage(self):
        result=a.analyze(self.db,1,helpers.FakeClient([self.incomplete(None)]))['results'][0]
        self.assertEqual(result['incomplete_reason'],'unknown')
        self.assertNotIn('budget_hint',result)
        self.assertEqual(a.analyses(self.db)['analyses'][0]['incomplete_reason'],'unknown')

    def test_safe_reason_only(self):
        for details in (None,{},'text',{'reason':'sensitive arbitrary upstream text'}):
            self.assertEqual(a.incomplete_reason({'incomplete_details':details}),'unknown')
        self.assertEqual(a.incomplete_reason({'incomplete_details':{'reason':'content_filter'}}),'content_filter')

    def test_legacy_schema_read_and_migration_preserve_attempts(self):
        a.analyze(self.db,1,helpers.FakeClient([self.incomplete(None)]))
        target=a.db_path(self.db)
        with closing(sqlite3.connect(str(target))) as conn, conn:
            for table in ('ai_analyses','ai_attempt_history'):
                columns=[r[1] for r in conn.execute('PRAGMA table_info('+table+')') if r[1]!='incomplete_reason']
                conn.execute('CREATE TABLE legacy AS SELECT '+','.join(columns)+' FROM '+table)
                conn.execute('DROP TABLE '+table)
                conn.execute('ALTER TABLE legacy RENAME TO '+table)
        before=target.read_bytes()
        self.assertEqual(a.analyses(self.db)['analyses'][0]['incomplete_reason'],'unknown')
        self.assertEqual(target.read_bytes(),before)
        a.analyze(self.db,1,helpers.FakeClient(),{'candidate-one'},True)
        records=a.analyses(self.db)['analyses']
        self.assertEqual(len(records),2)
        self.assertEqual(next(r for r in records if r['analysis_version']==1)['incomplete_reason'],'unknown')

    def test_success_reason_null_in_new_storage_and_result(self):
        result=a.analyze(self.db,1,helpers.FakeClient())['results'][0]
        self.assertIsNone(result['incomplete_reason'])
        with closing(sqlite3.connect(str(a.db_path(self.db)))) as conn, conn:
            self.assertIsNone(conn.execute('SELECT incomplete_reason FROM ai_analyses').fetchone()[0])
        self.assertIsNone(a.analyses(self.db)['analyses'][0]['incomplete_reason'])

    def test_legacy_success_unknown_read_only_and_utf8_cli(self):
        import io,json
        from contextlib import redirect_stdout
        from market_intelligence.cli import main
        a.analyze(self.db,1,helpers.FakeClient())
        target=a.db_path(self.db)
        with closing(sqlite3.connect(str(target))) as conn, conn:
            conn.execute("UPDATE ai_analyses SET incomplete_reason='unknown'")
        before=target.read_bytes()
        expected=a.analyses(self.db)['analyses'][0]['analysis']
        stream=io.BytesIO();output=io.TextIOWrapper(stream,encoding='utf-8')
        with patch.dict(os.environ,{'OPENAI_API_KEY':''}),patch.object(a,'ResponsesClient',side_effect=AssertionError('No API')),redirect_stdout(output):
            self.assertEqual(main(['--db',str(self.db),'analysis','--candidate-id','candidate-one']),0)
        output.flush();raw=stream.getvalue();result=json.loads(raw.decode('utf-8'))['analyses'][0]
        self.assertIsNone(result['incomplete_reason']);self.assertEqual(result['analysis'],expected)
        self.assertNotIn('\ufffd',raw.decode('utf-8'))
        self.assertTrue(any('\u4e00'<=c<='\u9fff' for c in raw.decode('utf-8')))
        self.assertEqual(before,target.read_bytes())
        with closing(sqlite3.connect(str(target))) as conn, conn:
            self.assertEqual(conn.execute('SELECT incomplete_reason FROM ai_analyses').fetchone()[0],'unknown')

    def test_unknown_outcome_and_failed_reasons_unchanged(self):
        a.analyze(self.db,1,helpers.FakeClient([self.incomplete()]))
        target=a.db_path(self.db)
        for status,reason in [('FAILED','max_output_tokens'),('UNKNOWN_OUTCOME','content_filter'),('UNKNOWN_OUTCOME','unknown')]:
            with closing(sqlite3.connect(str(target))) as conn, conn:
                conn.execute('UPDATE ai_analyses SET status=?,incomplete_reason=?',(status,reason))
            before=target.read_bytes();row=a.analyses(self.db)['analyses'][0]
            self.assertEqual(row['incomplete_reason'],reason);self.assertEqual(before,target.read_bytes())

    def test_legacy_success_without_reason_column_no_migration(self):
        a.analyze(self.db,1,helpers.FakeClient())
        target=a.db_path(self.db)
        with closing(sqlite3.connect(str(target))) as conn, conn:
            for table in ('ai_analyses','ai_attempt_history'):
                columns=[r[1] for r in conn.execute('PRAGMA table_info('+table+')') if r[1]!='incomplete_reason']
                conn.execute('CREATE TABLE legacy AS SELECT '+','.join(columns)+' FROM '+table)
                conn.execute('DROP TABLE '+table)
                conn.execute('ALTER TABLE legacy RENAME TO '+table)
        before=target.read_bytes()
        self.assertIsNone(a.analyses(self.db)['analyses'][0]['incomplete_reason'])
        self.assertEqual(before,target.read_bytes())
