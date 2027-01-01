"""TEST ONLY native process mocks and temporary evidence stores, zero real HTTP."""
import json
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import unittest
from unittest.mock import patch,MagicMock
from market_intelligence import calendar_diagnose as d, official_calendar as c, report_builder as r
from tests.test_official_calendar import fixture

class DiagnoseTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup);self.root=Path(self.temp.name)
        self.guard=r.offline_guard();self.guard.__enter__();self.addCleanup(self.guard.__exit__,None,None,None)
        self.policy=patch.object(d.net,'mode',return_value='system');self.policy.start();self.addCleanup(self.policy.stop)
        self.env=patch.object(d,'environment',return_value={'network_mode':'system','native':{'tls_backend':'Schannel'}})
        self.env.start();self.addCleanup(self.env.stop)
    def native(self, status=200, error=None):
        return {'http_status':status,'response_received':status is not None,'safe_error_code':error,'failure_stage':'HTTP' if status else 'TLS'}
    def good(self, source):return {'http_status':200,'error':None,'finished_at':'2026-11-30T06:00:00Z'},fixture(source)
    def test_plan_zero_network(self):
        self.assertEqual(d.plan()['network_requests'],0);self.assertFalse(c.path(self.root).exists())
    def test_fixed_url_only(self):
        with self.assertRaises(ValueError):d.plan('https://example.invalid/')
        with self.assertRaises(ValueError):d.diagnose('ECB',self.root)
    def test_direct_mode_refused(self):
        with patch.object(d.net,'mode',return_value='direct'):
            with self.assertRaises(ValueError):d.diagnose(root=self.root)
        self.assertFalse(c.path(self.root).exists())
    def test_curl_missing_fallback(self):
        with patch.object(d.shutil,'which',side_effect=lambda x:'TEST_ONLY_PS' if x=='powershell.exe' else None):
            exe,meta=d.native_tool()
        self.assertEqual(meta['tool'],'powershell-dotnet');self.assertEqual(exe,'TEST_ONLY_PS')
    def test_no_native_tool(self):
        with patch.object(d.shutil,'which',return_value=None):
            with self.assertRaises(ValueError):d.native_tool()
    def test_native_tls_stops_python(self):
        fetch=MagicMock(side_effect=AssertionError('Python prohibited'))
        result=d.diagnose(root=self.root,native=lambda:self.native(None,'tls_handshake_error'),python_fetch=fetch)
        fetch.assert_not_called();self.assertEqual(result['http_requests'],1)
        self.assertEqual(result['python'],{})
    def test_native403_stops(self):
        fetch=MagicMock(side_effect=AssertionError('Python prohibited'))
        d.diagnose(root=self.root,native=lambda:self.native(403,'http_error'),python_fetch=fetch)
        fetch.assert_not_called()
    def test_python_tls_stops_extensions(self):
        fetch=MagicMock(return_value=({'http_status':None,'error':'tls_handshake_error','failure_stage':'TLS','finished_at':'2026-11-30T06:00:00Z'},None))
        result=d.diagnose(root=self.root,native=self.native,python_fetch=fetch)
        fetch.assert_called_once_with('FED');self.assertEqual(result['http_requests'],2)
        self.assertEqual(result['conclusion'],'NATIVE_HTTP_PYTHON_TLS_DIFFERENCE')
    def test_python403_stops_extensions(self):
        fetch=MagicMock(return_value=({'http_status':403,'error':'http_error','finished_at':'2026-11-30T06:00:00Z'},None))
        result=d.diagnose(root=self.root,native=self.native,python_fetch=fetch)
        fetch.assert_called_once_with('FED');self.assertEqual(set(result['python']),{'FED'})
    def test_success_all_only_once(self):
        fetch=MagicMock(side_effect=self.good)
        result=d.diagnose(root=self.root,native=self.native,python_fetch=fetch)
        self.assertEqual([x.args[0] for x in fetch.call_args_list],['FED','ECB','EIA'])
        self.assertEqual(result['http_requests'],4)
        self.assertTrue(all(x['parsed']['status']=='PARSED' for x in result['python'].values()))
    def test_no_unsafe_args(self):
        args=d.curl_args('curl.exe',self.root/'body.bin')
        for option in ('-k','--insecure','-L','--location','--proxy','--cookie','--cacert'):self.assertNotIn(option,args)
        self.assertEqual(args[1],'--disable');self.assertEqual(args[-1],c.URLS['FED'])
    def test_argument_injection_impossible(self):
        path='TEST ONLY; arbitrary.exe & bad'
        args=d.curl_args('curl.exe',path)
        self.assertEqual(args[args.index('--output')+1],path)
        self.assertEqual(args.count('--url'),1)
    def tool(self):return ('TEST_ONLY_CURL',{'tool':'curl.exe','tls_backend':'Schannel','version':'TEST_ONLY'})
    def test_native_body_hash_and_cleanup(self):
        seen=[]
        def run(args,**kw):
            self.assertFalse(kw['shell']);self.assertEqual(kw['stderr'],subprocess.DEVNULL)
            p=Path(args[args.index('--output')+1]);seen.append(p);p.write_bytes(b'TEST ONLY')
            return subprocess.CompletedProcess(args,0,b'200|200')
        with patch.object(d.subprocess,'run',side_effect=run):result=d.native_fetch(self.tool())
        self.assertEqual(result['byte_count'],9);self.assertEqual(len(result['sha256']),64)
        self.assertTrue(result['body_complete']);self.assertFalse(seen[0].exists())
    def test_temp_cleanup_on_timeout(self):
        seen=[]
        def run(args,**kw):
            p=Path(args[args.index('--output')+1]);seen.append(p);p.write_bytes(b'TEST ONLY')
            raise subprocess.TimeoutExpired(args,40)
        with patch.object(d.subprocess,'run',side_effect=run):result=d.native_fetch(self.tool())
        self.assertFalse(seen[0].exists());self.assertEqual(result['safe_error_code'],'native_process_timeout')
    def test_size_limit(self):
        def run(args,**kw):
            Path(args[args.index('--output')+1]).write_bytes(b'x'*(d.MAX_BYTES+1))
            return subprocess.CompletedProcess(args,63,b'200|000')
        with patch.object(d.subprocess,'run',side_effect=run):result=d.native_fetch(self.tool())
        self.assertEqual(result['safe_error_code'],'response_too_large');self.assertIsNone(result['sha256'])
    def test_native_tls_classification(self):
        with patch.object(d.subprocess,'run',return_value=subprocess.CompletedProcess([],35,b'000|200')):
            result=d.native_fetch(self.tool())
        self.assertEqual(result['failure_stage'],'TLS');self.assertFalse(result['response_received'])
    def test_native_proxy_classification(self):
        with patch.object(d.subprocess,'run',return_value=subprocess.CompletedProcess([],56,b'000|407')):
            result=d.native_fetch(self.tool())
        self.assertEqual(result['failure_stage'],'PROXY');self.assertEqual(result['proxy_connect_status'],407)
    def test_invalid_output_redacted(self):
        with patch.object(d.subprocess,'run',return_value=subprocess.CompletedProcess([],1,b'TEST_ONLY_SECRET_COOKIE')):
            result=d.native_fetch(self.tool())
        self.assertNotIn('TEST_ONLY_SECRET',json.dumps(result));self.assertEqual(result['safe_error_code'],'native_metadata_invalid')
    def test_output_size_limit(self):
        with patch.object(d.subprocess,'run',return_value=subprocess.CompletedProcess([],0,b'x'*4097)):
            result=d.native_fetch(self.tool())
        self.assertEqual(result['safe_error_code'],'native_execution_failed')
    def test_proxy_not_command_line(self):
        with patch.object(d.urllib.request,'getproxies',return_value={'https':'TEST_ONLY_PROXY_SECRET'}):
            env=d.child_environment()
        self.assertEqual(env['https_proxy'],'TEST_ONLY_PROXY_SECRET')
        self.assertNotIn('TEST_ONLY_PROXY_SECRET',json.dumps(d.curl_args('curl.exe','body')))
    def test_no_child_secret_or_tls_keylog(self):
        with patch.dict(d.os.environ,{'SSLKEYLOGFILE':'TEST_ONLY','OPENAI_API_KEY':'TEST_ONLY','GMI_SEC_USER_AGENT':'TEST_ONLY'}):
            env=d.child_environment()
        for key in ('SSLKEYLOGFILE','OPENAI_API_KEY','GMI_SEC_USER_AGENT'):self.assertNotIn(key,env)
    def test_old_audit_preserved(self):
        c.refresh('2026-11-30T06:00:00Z',self.root,self.good)
        db=sqlite3.connect(c.path(self.root));old=db.execute('SELECT * FROM responses ORDER BY 1').fetchall();db.close()
        d.diagnose(root=self.root,native=lambda:self.native(None,'tls_handshake_error'))
        db=sqlite3.connect(c.path(self.root));new=db.execute('SELECT * FROM responses ORDER BY 1').fetchall()
        self.assertEqual(old,new);self.assertEqual(db.execute('SELECT COUNT(*) FROM network_diagnostics').fetchone()[0],3);db.close()
    def test_fallback_fixed_file_parameters(self):
        with patch.object(d.subprocess,'run',return_value=subprocess.CompletedProcess([],0,b'{"http_status":200,"failure_stage":"HTTP","safe_error_code":null}')) as run:
            d.native_fetch(('TEST_ONLY_PS',{'tool':'powershell-dotnet','tls_backend':'Windows_Schannel_dotnet'}))
        args=run.call_args.args[0];self.assertIn('-File',args);self.assertNotIn('-Command',args)
        self.assertNotIn('-ExecutionPolicy',args)
    def test_report_no_network_or_ai(self):
        with patch('market_intelligence.openai_client.ResponsesClient.__init__',side_effect=AssertionError('no AI')):
            from tests.test_report_builder import data
            r.assemble(data(),'2026-11-30T06:00:00Z',24,'TEST ONLY')

if __name__=='__main__':unittest.main()
