"""TEST ONLY temporary stores, fake clocks and collectors; never access a network."""
import copy
import io
import json
import os
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stdout, closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

from market_intelligence import pipeline as p, report_builder as r, runner, news, candidates


class Clock:
    def __init__(self):self.value=datetime(2026,11,28,8,tzinfo=timezone.utc)
    def __call__(self):return self.value
    def advance(self,seconds):self.value+=timedelta(seconds=seconds)


class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory(dir=Path.cwd() if os.name == "nt" else None)
        self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name);self.clock=Clock()
        for module in (p,r):
            patcher=patch.object(module,'DATA_DIR',self.root);patcher.start();self.addCleanup(patcher.stop)
        guard=r.offline_guard();guard.__enter__();self.addCleanup(guard.__exit__,None,None,None)
        env=patch.dict(os.environ,{'GMI_PIPELINE_REPORT_INTERVAL_SECONDS':'900','GMI_SEC_USER_AGENT':''});env.start();self.addCleanup(env.stop)
        connection=runner.state_connection(self.root/'news.sqlite3');connection.close()

    def machine(self,collector=None):
        return p.Pipeline(self.clock,collector=collector or (lambda clock,heartbeat:{'FED':{'request_count':0,'inserted':0}}))

    def once(self):return self.machine().execute(once=True,no_collect=True)

    def test_once_empty_atomic_bundle(self):
        result=self.once();self.assertEqual(result['last_cycle']['status'],'PARTIAL')
        manifest=p.read_json(self.root/'reports/current.json');directory=p.bundle(manifest)
        self.assertEqual(manifest['statistics']['included'],0)
        self.assertIn(manifest['report_id'],(directory/'report.md').read_text(encoding='utf-8'))
        self.assertIn(manifest['content_hash'],(directory/'report.md').read_text(encoding='utf-8'))
        self.assertEqual(p.status()['phase'],'STOPPED');self.assertFalse(p.status()['running'])

    def test_once_collection_success(self):
        result=self.machine().execute(once=True)
        self.assertEqual(result['last_cycle']['status'],'SUCCESS')

    def test_partial_source_failure_still_publishes(self):
        machine=self.machine(lambda clock,h:{'FED':{'inserted':0},'BOJ':{'error':'tls_error','request_count':1}})
        result=machine.execute(once=True)
        self.assertEqual(result['last_cycle']['status'],'PARTIAL');self.assertTrue((self.root/'reports/current.json').exists())

    def test_reuse_and_moving_window(self):
        first=self.once();self.clock.advance(900);second=self.once()
        self.assertFalse(second['last_cycle']['candidate_generated'])
        self.assertEqual(first['last_cycle']['batch_id'],second['last_cycle']['batch_id'])
        self.assertNotEqual(first['last_cycle']['content_hash'],second['last_cycle']['content_hash'])
        self.assertNotEqual(first['last_cycle']['cutoff'],second['last_cycle']['cutoff'])

    def test_poll_outcome_does_not_change_fingerprint(self):
        row={'id':'TEST ONLY','title':'TEST ONLY monetary policy','last_change':'first_seen',
             'record_status':'active','revision_count':0,'last_seen_at':'2026-11-28T00:00:00+00:00'}
        with patch.object(candidates,'read_records',return_value=[row]):
            first=p.fingerprint()
            row.update(last_change='duplicate',last_seen_at='2026-11-28T01:00:00+00:00')
            self.assertEqual(first,p.fingerprint())
            row['last_change']='updated'
            self.assertEqual(first,p.fingerprint())
            row['title']='TEST ONLY changed policy'
            self.assertNotEqual(first,p.fingerprint())

    def test_revision_and_withdrawal_still_change_fingerprint(self):
        row={'id':'TEST ONLY','last_change':'duplicate','record_status':'active','revision_count':0}
        with patch.object(candidates,'read_records',return_value=[row]):
            first=p.fingerprint()
            row['revision_count']=1
            self.assertNotEqual(first,p.fingerprint())
            row['revision_count']=0;row['record_status']='withdrawn'
            self.assertNotEqual(first,p.fingerprint())

    def test_duplicate_poll_reuses_bound_candidate_batch(self):
        # Exercise the full local cycle with a stable empty candidate result and
        # changing polling metadata, never writing the real stores.
        row={'id':'TEST ONLY','last_change':'first_seen'}
        original=p.fingerprint
        def identity():
            with patch.object(candidates,'read_records',return_value=[row]):return original()
        with patch.object(p,'fingerprint',side_effect=identity):
            first=self.once();row['last_change']='duplicate';self.clock.advance(900)
            second=self.once()
        self.assertFalse(second['last_cycle']['candidate_generated'])
        self.assertEqual(first['last_cycle']['batch_id'],second['last_cycle']['batch_id'])

    def test_report_not_due(self):
        first=self.once();self.clock.advance(1)
        machine=self.machine();machine.state={'phase':'RUNNING','last_report':p.read_json(self.root/'reports/current.json')}
        result=machine.cycle(no_collect=True)
        self.assertEqual(result['steps']['report']['status'],'NOT_DUE')

    def test_publish_replace_failure_preserves_current(self):
        self.once();before=(self.root/'reports/current.json').read_bytes();self.clock.advance(1)
        original=p.write_atomic
        def fail(path,value):
            if path.name=='current.json':raise OSError('TEST ONLY disk full')
            return original(path,value)
        with patch.object(p,'write_atomic',side_effect=fail):result=self.once()
        self.assertEqual(result['last_cycle']['status'],'FAILED')
        self.assertEqual(before,(self.root/'reports/current.json').read_bytes());p.bundle(json.loads(before))

    def test_candidate_failure_preserves_current(self):
        self.once();before=(self.root/'reports/current.json').read_bytes();self.clock.advance(1)
        with patch.object(p,'ensure_candidates',side_effect=ValueError('TEST ONLY')):self.once()
        self.assertEqual(before,(self.root/'reports/current.json').read_bytes())

    def test_candidate_integrity_mismatch_rejected(self):
        self.once();binding=p.read_json(self.root/'pipeline/candidate.json');binding['snapshot_hash']='0'*64
        p.write_atomic(self.root/'pipeline/candidate.json',binding);self.clock.advance(1)
        self.assertEqual(self.once()['last_cycle']['status'],'FAILED')

    def test_file_hash_tamper_rejected(self):
        self.once();manifest=p.read_json(self.root/'reports/current.json');directory=p.bundle(manifest)
        (directory/'report.md').write_text('TEST ONLY modified',encoding='utf-8')
        self.assertEqual(p.status()['current_report']['status'],'INVALID')
        self.clock.advance(1);self.assertEqual(self.once()['last_cycle']['status'],'FAILED')

    def test_second_instance_and_other_db_rejected(self):
        with runner.collector_lock(self.root/'news.sqlite3'):
            with self.assertRaises(runner.AlreadyRunning):self.once()
            with self.assertRaises(runner.AlreadyRunning):
                with runner.collector_lock(self.root/'different.sqlite3'):pass

    def test_collect_run_rejected(self):
        with runner.collector_lock(self.root/'news.sqlite3'):
            with self.assertRaises(runner.AlreadyRunning):runner.collect_sources(self.root/'news.sqlite3',900,('FED',))
            with self.assertRaises(runner.AlreadyRunning):runner.run_sources(self.root/'news.sqlite3',900,('FED',))

    def test_ctrl_c_no_threads(self):
        def stop(clock,heartbeat):raise KeyboardInterrupt()
        result=self.machine(stop).execute(once=False)
        self.assertEqual(result['exit_status'],'STOPPED');self.assertFalse(p.is_running())
        self.assertEqual(p.status()['phase'],'STOPPED')

    def test_ctrl_c_during_idle(self):
        machine=self.machine();machine.sleeper=lambda seconds:(_ for _ in ()).throw(KeyboardInterrupt())
        self.assertEqual(machine.execute()['exit_status'],'STOPPED')

    def test_continuous_offline_heartbeat_queries_locks_and_stop(self):
        from market_intelligence.cli import main
        beats=[]
        machine=self.machine(lambda *args: self.fail('offline collector called'))
        def idle(seconds):
            self.clock.advance(seconds);machine.heartbeat()
            state=p.status();beats.append(state['last_heartbeat'])
            self.assertTrue(state['running']);self.assertEqual(state['phase'],'RUNNING')
            self.assertTrue(p.cached_candidates()['read_only'])
            for args in (['pipeline-run','--no-collect'],['pipeline-once','--no-collect']):
                with redirect_stdout(io.StringIO()),patch('sys.stderr',io.StringIO()):self.assertEqual(main(['--db',str(self.root/'news.sqlite3')]+args),1)
            with self.assertRaises(runner.AlreadyRunning):runner.collect_sources(self.root/'news.sqlite3',900,('FED',))
            self.assertEqual(news.latest_news(self.root/'news.sqlite3',5),[])
            if len(beats)==3:raise KeyboardInterrupt()
        machine.sleeper=idle
        result=machine.execute(no_collect=True)
        self.assertEqual(result['exit_status'],'STOPPED')
        self.assertEqual(len(set(beats)),3)
        state=p.status()
        self.assertFalse(state['running']);self.assertEqual(state['phase'],'STOPPED')
        self.assertFalse(state['cycle_in_progress']);self.assertTrue(state['stop_requested'])
        with runner.collector_lock(self.root/'news.sqlite3'),runner._os_collector_lock(self.root/'pipeline/owner'):pass

    def test_continuous_offline_report_reason(self):
        machine=self.machine();machine.sleeper=lambda _:(_ for _ in ()).throw(KeyboardInterrupt())
        result=machine.execute(no_collect=True)
        manifest=result['current_report'];self.assertEqual(manifest['health'],'PARTIAL')
        self.assertEqual(manifest['health_reasons'],['SKIPPED_OFFLINE'])
        payload=p.read_json(p.bundle(manifest)/'report.json')
        self.assertEqual(payload['metadata']['pipeline_health_reasons'],['SKIPPED_OFFLINE'])
        self.assertIn('PARTIAL / SKIPPED_OFFLINE',(p.bundle(manifest)/'report.md').read_text(encoding='utf-8'))
        self.assertEqual(result['last_cycle']['steps']['collect']['status'],'SKIPPED_OFFLINE')

    def test_offline_network_and_model_guard_during_idle(self):
        import socket,urllib.request
        from market_intelligence.openai_client import ResponsesClient
        calls=(lambda:socket.socket(),lambda:socket.getaddrinfo('invalid.test',443),
               lambda:urllib.request.urlopen('https://invalid.test/'),lambda:ResponsesClient())
        for call in calls:
            machine=self.machine();machine.sleeper=lambda _,call=call:call()
            result=machine.execute(no_collect=True)
            self.assertEqual(result['last_cycle']['status'],'FAILED')
            self.assertEqual(p.status()['last_error'],'offline_execution_forbidden')
            self.assertEqual(p.status()['last_cycle']['status'],'FAILED')
            self.assertFalse(p.is_running())

    def test_offline_preserves_old_reports(self):
        with patch.object(p,'cleanup',side_effect=AssertionError('offline cleanup forbidden')):self.once()

    def test_cli_continuous_offline_and_exit_130(self):
        from market_intelligence.cli import main
        with patch.object(p.Pipeline,'execute',return_value={'exit_status':'STOPPED'}) as execute,redirect_stdout(io.StringIO()):
            self.assertEqual(main(['--db',str(self.root/'news.sqlite3'),'pipeline-run','--no-collect']),130)
        execute.assert_called_once_with(once=False,no_collect=True)

    def test_cli_online_default_unchanged(self):
        from market_intelligence.cli import main
        with patch.object(p.Pipeline,'execute',return_value={'exit_status':'COMPLETE'}) as execute,redirect_stdout(io.StringIO()):
            self.assertEqual(main(['--db',str(self.root/'news.sqlite3'),'pipeline-run']),0)
        execute.assert_called_once_with(once=False,no_collect=False)

    def test_interrupted_recovery(self):
        p.write_atomic(self.root/'pipeline/state.json',{'phase':'RUNNING','cycle_in_progress':True,'current_cycle':'TEST ONLY'})
        self.assertEqual(p.status()['phase'],'INTERRUPTED')
        self.once();events=(self.root/'pipeline/events.jsonl').read_text(encoding='utf-8')
        self.assertIn('interrupted_cycle',events)

    def test_backoff_survives_restart(self):
        with closing(sqlite3.connect(self.root/'news.sqlite3')) as c, c:
            c.execute("UPDATE source_state SET next_attempt_at='2030-01-01T00:00:00+00:00' WHERE source_code='FED'")
        self.once();self.clock.advance(1);self.once()
        with closing(sqlite3.connect(self.root/'news.sqlite3')) as c, c:
            self.assertEqual(c.execute("SELECT next_attempt_at FROM source_state WHERE source_code='FED'").fetchone()[0],'2030-01-01T00:00:00+00:00')

    def test_cleanup_age_and_count(self):
        self.once();history=self.root/'reports/history'
        for i in range(673):
            identity=('%064x'%i);directory=history/identity;directory.mkdir()
            p.write_atomic(directory/'metadata.json',{'report_id':identity,'created_at':(self.clock()-timedelta(days=1)).isoformat()})
        self.assertEqual(p.cleanup(self.clock),2)
        self.clock.advance(8*86400);self.assertEqual(p.cleanup(self.clock),671)
        p.bundle(p.read_json(self.root/'reports/current.json'))

    def test_cleanup_ignores_unmanaged_and_temp(self):
        self.once();path=self.root/'reports/history/.tmp-TEST';path.mkdir();(path/'keep').write_text('TEST ONLY')
        p.cleanup(self.clock);self.assertTrue((path/'keep').exists())

    def test_path_traversal(self):
        with self.assertRaises(ValueError):p.location('../outside')
        with self.assertRaises(ValueError):p.bundle({'report_id':'../../outside'})

    def test_safe_audit_error(self):
        with patch.object(p,'ensure_candidates',side_effect=ValueError('TEST ONLY private@example.invalid Authorization Bearer')):self.once()
        text=(self.root/'pipeline/events.jsonl').read_text()+ (self.root/'pipeline/state.json').read_text()
        self.assertNotIn('private@',text);self.assertNotIn('Authorization',text)

    def test_delivery_sanitization(self):
        self.assertEqual(p.clean_delivery('TEST ONLY a@example.invalid'),'TEST ONLY [EMAIL_REDACTED]')
        self.assertEqual(p.clean_delivery('https://example.invalid/a?Signature=test'),'[URL_REJECTED]')

    def test_interval_bounds(self):
        for value in ('899','86401','x'):
            with patch.dict(os.environ,{'GMI_PIPELINE_REPORT_INTERVAL_SECONDS':value}):
                with self.assertRaises(ValueError):p.interval()
        with patch.dict(os.environ,{'GMI_PIPELINE_REPORT_INTERVAL_SECONDS':'86400'}):self.assertEqual(p.interval(),86400)

    def test_timezone_cutoff(self):
        self.clock.value=datetime(2026,10,28,18,tzinfo=timezone.utc)
        result=self.once();self.assertEqual(result['last_cycle']['cutoff'],'2026-10-29T02:00:00+08:00')

    def test_status_no_writes(self):
        before=list(self.root.rglob('*'));p.status();self.assertEqual(before,list(self.root.rglob('*')))

    def test_database_corruption_no_publish(self):
        self.once();before=(self.root/'reports/current.json').read_bytes()
        (self.root/'news.fed-evidence.sqlite3').write_bytes(b'TEST ONLY corrupt')
        self.assertEqual(self.once()['last_cycle']['status'],'FAILED');self.assertEqual(before,(self.root/'reports/current.json').read_bytes())

    def test_staged_candidate_failure_not_committed(self):
        with patch.object(p,'batch_read',side_effect=ValueError('TEST ONLY invalid staged batch')):self.once()
        self.assertFalse((self.root/'pipeline/candidate.json').exists());self.assertFalse((self.root/'reports/current.json').exists())

    def test_polling_timestamps_not_fingerprint(self):
        with patch.object(candidates,'read_records',return_value=[{'id':'TEST ONLY','fetched_at':'old'}]):a=p.fingerprint()
        with patch.object(candidates,'read_records',return_value=[{'id':'TEST ONLY','fetched_at':'new'}]):b=p.fingerprint()
        self.assertEqual(a,b)
        with patch.object(candidates,'read_records',return_value=[{'id':'changed','fetched_at':'new'}]):self.assertNotEqual(a,p.fingerprint())

    def test_no_key_or_ai_configuration(self):
        from market_intelligence import analysis
        with patch.object(analysis,'config',side_effect=AssertionError('No secrets')):self.once()

    def test_cli_status_and_offline_once(self):
        from market_intelligence.cli import main
        for command in (['pipeline-once','--no-collect'],['pipeline-status']):
            with redirect_stdout(io.StringIO()):self.assertEqual(main(['--db',str(self.root/'news.sqlite3')]+command),0)

    def test_readonly_candidates_during_pipeline(self):
        self.once()
        before=(self.root/'news.candidates.sqlite3').read_bytes()
        with runner._os_collector_lock(self.root/'pipeline/owner'):
            from market_intelligence.cli import main
            with redirect_stdout(io.StringIO()):self.assertEqual(main(['--db',str(self.root/'news.sqlite3'),'candidates']),0)
        self.assertEqual(before,(self.root/'news.candidates.sqlite3').read_bytes())

    def test_source_waiting_zero_requests(self):
        with closing(sqlite3.connect(self.root/'news.sqlite3')) as c, c:
            c.execute("UPDATE source_state SET next_attempt_at='2030-01-01T00:00:00+00:00'")
        with patch.object(p,'SOURCES',{'FED':p.SOURCES['FED']}):
            result=p.collect_cycle(self.clock,lambda:None,fetch=lambda code:(_ for _ in ()).throw(AssertionError('waiting must not fetch')))
        self.assertEqual(result['FED']['request_count'],0);self.assertEqual(result['FED']['skipped'],'waiting')

    def saved_ai(self,status):
        from market_intelligence import analysis
        news.save_news(self.root/'news.sqlite3',[{'id':'TEST ONLY','title':'TEST ONLY FOMC monetary policy decision',
            'url':'https://www.federalreserve.gov/test-only','source_name':'TEST ONLY Federal Reserve',
            'source_feed_url':'https://www.federalreserve.gov/feeds/press_all.xml','source_guid':'TEST ONLY',
            'published_at':self.clock().isoformat(),'published_at_raw':self.clock().isoformat(),'fetched_at':self.clock().isoformat(),
            'source_code':'FED','country_region':'US','category':'central_bank'}])
        self.clock.advance(1);self.once()
        binding=p.read_json(self.root/'pipeline/candidate.json')
        saved=p.batch_read(self.root/'news.candidates.sqlite3',binding['batch_id'])
        candidate=json.loads(saved['candidate_results'][0]['snapshot']);payload=analysis.prepare(candidate)
        result={'assets':{k:{'direction':'unknown','confidence':'low','transmission_mechanism_zh':'TEST ONLY 假设'} for k in r.ASSETS}}
        with closing(sqlite3.connect(self.root/'news.analyses.sqlite3')) as c, c:
            c.execute('CREATE TABLE ai_analyses(candidate_id TEXT,status TEXT,input_hash TEXT,prompt_version TEXT,schema_version TEXT,cache_key TEXT,model_id TEXT,analysis_version INTEGER,called_at TEXT,analysis TEXT)')
            c.execute('INSERT INTO ai_analyses VALUES (?,?,?,?,?,?,?,?,?,?)',(candidate['candidate_id'],status,candidates.digest(payload),analysis.prompt_version(payload),analysis.schema_version(payload),analysis.cache_identity(payload,'test-model'),'test-model',1,self.clock().isoformat(),json.dumps(result)))
        self.clock.advance(1);self.once()
        manifest=p.read_json(self.root/'reports/current.json');return p.read_json(p.bundle(manifest)/'report.json')

    def test_saved_success_six_assets(self):
        payload=self.saved_ai('SUCCESS');event=payload['events'][0]
        self.assertEqual(event['analysis']['status'],'SUCCESS');self.assertEqual(set(event['analysis']['assets']),set(r.ASSETS))

    def test_saved_failed_not_displayed(self):
        payload=self.saved_ai('FAILED');self.assertEqual(payload['events'][0]['analysis']['status'],'analysis_unavailable')

    def test_saved_unknown_outcome_not_displayed(self):
        payload=self.saved_ai('UNKNOWN_OUTCOME');self.assertEqual(payload['events'][0]['analysis']['status'],'analysis_unavailable')

    def test_cleanup_failure_does_not_undo_publish(self):
        with patch.object(p,'cleanup',side_effect=OSError('TEST ONLY')):result=self.machine().execute(once=True)
        self.assertEqual(result['last_cycle']['cleanup_warning'],'cleanup_failed');p.bundle(p.read_json(self.root/'reports/current.json'))
