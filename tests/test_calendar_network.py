"""TEST ONLY: phase diagnostics and transport policy; all network disabled."""
import json
import os
import socket
import sqlite3
import ssl
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch
from urllib.error import HTTPError, URLError
from market_intelligence import calendar_network as net, official_calendar as cal, report_builder
from market_intelligence.ofac_transport import NetworkFailure, Handler
from tests.test_official_calendar import fixture

class CalendarNetworkTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup);self.root=Path(self.temp.name)
        self.guard=report_builder.offline_guard();self.guard.__enter__();self.addCleanup(self.guard.__exit__,None,None,None)
        self.env=patch.dict(os.environ);self.env.start();self.addCleanup(self.env.stop)
        os.environ.pop('GMI_CALENDAR_NETWORK',None)
    def test_default_system(self):self.assertEqual(net.mode(),'system')
    def test_explicit_direct(self):
        os.environ['GMI_CALENDAR_NETWORK']='direct';self.assertEqual(net.mode(),'direct')
    def test_invalid_config_not_echoed(self):
        os.environ['GMI_CALENDAR_NETWORK']='TEST_ONLY_SECRET'
        with self.assertRaisesRegex(ValueError,'^invalid_calendar_network_mode$'):net.mode()
    def test_verified_default_context(self):
        context,p=net.policy();self.assertEqual(context.verify_mode,ssl.CERT_REQUIRED)
        self.assertTrue(context.check_hostname);self.assertEqual(p['tls_verification'],'enabled')
        self.assertTrue(p['ca_source'].startswith('system_default'));self.assertNotIn('path',p)
    def test_insecure_context_rejected(self):
        c=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT);c.check_hostname=False
        with patch.object(net,'tls_context',return_value=c):
            with self.assertRaises(ValueError):net.policy()
    def test_existing_handler_reused(self):self.assertIs(net.Handler,Handler)
    def check_proxy(self, mode):
        opener=MagicMock();opener.open.side_effect=ssl.SSLError('TEST ONLY failure')
        with patch('urllib.request.ProxyHandler') as proxy, patch('urllib.request.build_opener',return_value=opener):
            result,_=cal.exchange('FED',mode)
        self.assertEqual(opener.open.call_count,1)
        self.assertEqual(proxy.call_count,1)
        self.assertEqual(result['network_mode'],mode)
        self.assertFalse(result['response_received'])
        return proxy
    def test_system_proxy_not_bypassed(self):self.check_proxy('system').assert_called_once_with()
    def test_direct_explicit_no_fallback(self):self.check_proxy('direct').assert_called_once_with({})
    def test_proxy_classification(self):
        r=net.failure(NetworkFailure('proxy_error','proxy',407))
        self.assertEqual(r['failure_stage'],'PROXY');self.assertEqual(r['http_status'],407)
        self.assertTrue(r['response_received'])
    def test_tcp_classification(self):
        self.assertEqual(net.failure(NetworkFailure('connect_timeout','connect'))['failure_stage'],'TCP')
        self.assertEqual(net.failure(ConnectionRefusedError())['failure_stage'],'TCP')
    def test_dns_classification(self):self.assertEqual(net.failure(socket.gaierror())['failure_stage'],'DNS')
    def test_tls_classification(self):
        r=net.failure(NetworkFailure('tls_handshake_temporary','tls_handshake'))
        self.assertEqual(r['failure_stage'],'TLS');self.assertEqual(r['safe_error_code'],'tls_handshake_temporary')
    def test_certificate_classification(self):
        self.assertEqual(net.failure(ssl.SSLCertVerificationError())['safe_error_code'],'tls_certificate_error')
    def test_read_timeout_not_tcp(self):
        self.assertEqual(net.failure(TimeoutError(),True)['failure_stage'],'HTTP')
        self.assertEqual(net.failure(TimeoutError())['failure_stage'],'UNKNOWN')
    def test_unwrap_without_text(self):
        r=net.failure(URLError(ssl.SSLError('TEST_ONLY_PRIVATE_VALUE')))
        self.assertEqual(r['failure_stage'],'TLS');self.assertNotIn('TEST_ONLY',json.dumps(r))
    def test_proxy_sensitive_text_not_stored(self):
        r=net.failure(URLError('TEST_ONLY proxy credentials and Cookie secret'))
        self.assertEqual(r['failure_stage'],'UNKNOWN');self.assertNotIn('secret',json.dumps(r))
    def test_arbitrary_exception_class_not_exposed(self):
        private=type('TEST_ONLY_PRIVATE_CLASS',(Exception,),{})
        self.assertEqual(net.failure(private())['exception_class'],'Exception')
    def test_http403429_no_retry(self):
        for code in (403,429):
            opener=MagicMock();opener.open.side_effect=HTTPError(cal.URLS['FED'],code,'TEST_ONLY_PRIVATE',{},None)
            with patch('urllib.request.build_opener',return_value=opener):r,b=cal.exchange('FED')
            self.assertEqual(r['failure_stage'],'HTTP');self.assertEqual(r['http_status'],code)
            self.assertTrue(r['response_received']);self.assertEqual(opener.open.call_count,1)
            self.assertNotIn('TEST_ONLY_PRIVATE',json.dumps(r))
    def test_timeout_once(self):
        opener=MagicMock();opener.open.side_effect=TimeoutError('TEST_ONLY_PRIVATE')
        with patch('urllib.request.build_opener',return_value=opener):r,b=cal.exchange('FED')
        self.assertEqual(opener.open.call_count,1);self.assertEqual(r['safe_error_code'],'timeout')
    def test_mode_frozen_for_refresh(self):
        seen=[]
        def exchange(source,mode):
            seen.append(mode);os.environ['GMI_CALENDAR_NETWORK']='direct'
            return {'error':'tls_handshake_error','finished_at':'2026-11-30T05:00:00Z'},None
        with patch.object(cal,'exchange',side_effect=exchange):cal.refresh('2026-11-30T05:00:00Z',self.root)
        self.assertEqual(seen,['system']*3)
    def test_old_read_no_rewrite(self):
        c=cal.connect(self.root)
        old={'error':'tls_handshake_error','http_status':None}
        with c:
            c.execute('INSERT INTO requests VALUES(1,?,?)',('FED','2026-11-30T00:00:00Z'))
            c.execute('INSERT INTO responses VALUES(1,?,NULL)',(json.dumps(old),))
        c.close();before=cal.path(self.root).read_bytes()
        result=cal.view(self.root)['sources']['FED']['response']
        self.assertEqual(result['failure_stage'],'unknown');self.assertEqual(result['network_mode'],'unknown')
        self.assertEqual(before,cal.path(self.root).read_bytes());self.assertNotIn('failure_stage',old)
    def test_repeated_failure_append(self):
        def fail(source):return {'error':'tls_handshake_error','finished_at':'2026-11-30T05:00:00Z'},None
        cal.refresh('2026-11-30T05:00:00Z',self.root,fail)
        c=sqlite3.connect(cal.path(self.root));old=c.execute('SELECT * FROM responses ORDER BY request_id').fetchall();c.close()
        cal.refresh('2026-11-30T05:00:00Z',self.root,fail)
        c=sqlite3.connect(cal.path(self.root));new=c.execute('SELECT * FROM responses ORDER BY request_id').fetchall();c.close()
        self.assertEqual(new[:3],old);self.assertEqual(len(new),6)
        self.assertTrue(all(v['status']=='UNAVAILABLE' for v in cal.view(self.root)['sources'].values()))
    def test_success_parse_unchanged(self):
        def good(source):return {'error':None,'http_status':200,'finished_at':'2026-11-30T05:00:00Z'},fixture(source)
        result=cal.refresh('2026-11-30T05:00:00Z',self.root,good)
        self.assertTrue(all(v['parsed']['status']=='PARSED' for v in result['sources'].values()))
    def test_report_and_evidence_offline(self):
        with patch('market_intelligence.openai_client.ResponsesClient.__init__',side_effect=AssertionError('No OpenAI')):
            cal.view(self.root)
            upcoming=cal.upcoming('2026-11-30T05:00:00Z',root=self.root)
            self.assertIn('未取得日程数据',cal.markdown(upcoming))
            from tests.test_report_builder import data
            report_builder.assemble(data(),'2026-11-30T05:00:00Z',24,'TEST ONLY')

if __name__=='__main__':unittest.main()
