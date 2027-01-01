import copy
import hashlib
import http.client
import io
import json
import socket
import sqlite3
import ssl
import tempfile
import unittest
from datetime import datetime,timedelta
from pathlib import Path
from unittest.mock import patch,Mock
from urllib.error import HTTPError,URLError

from market_intelligence import ofac_evidence as o, ofac_refresh as r, ofac_transport as t, candidates
from market_intelligence.news import save_news

URL='https://ofac.treasury.gov/recent-actions/20261124'
NOW='2026-11-24T10:00:00+00:00'
FIXTURES=Path(__file__).parent/'fixtures'


class RefreshTests(unittest.TestCase):
    def setUp(self):
        folder=tempfile.TemporaryDirectory(); self.addCleanup(folder.cleanup)
        self.db=Path(folder.name)/'news.sqlite3'
        self.row=dict(id='ofac-test',title='TEST ONLY sanctions',url=URL,source_code='OFAC',source_name='TEST ONLY OFAC',
            source_feed_url='https://ofac.treasury.gov/recent-actions',source_guid=None,published_at=None,
            published_at_raw=None,fetched_at=NOW,country_region='US',category='sanctions')
        save_news(self.db,[self.row]);self.at=datetime.fromisoformat(NOW)
        self.payload=(FIXTURES/'ofac_detail_actions.html').read_bytes()
        blocker=patch('urllib.request.OpenerDirector.open',side_effect=AssertionError('Network forbidden'))
        blocker.start();self.addCleanup(blocker.stop)
    def clock(self): return self.at.isoformat()
    def sleep(self,seconds): self.at+=timedelta(seconds=seconds)
    def refresh(self,client,**kwargs): return r.refresh(self.db,fetcher=client,clock=self.clock,sleeper=self.sleep,**kwargs)

    def test_two_bounded_retries_and_persisted_exhaustion(self):
        client=Mock(side_effect=t.NetworkFailure('connect_timeout','connect'))
        result=self.refresh(client)
        self.assertEqual(result['request_count'],3)
        self.assertEqual([i['attempt_number'] for i in result['results']],[1,2,3])
        self.assertEqual((self.at-datetime.fromisoformat(NOW)).total_seconds(),90)
        self.assertEqual(self.refresh(client)['request_count'],0)
        self.sleep(100000)
        self.assertEqual(self.refresh(client)['request_count'],0)
        self.assertEqual(o.collect(self.db,fetcher=client,clock=self.clock,sleeper=self.sleep)['request_count'],0)
        self.assertEqual(len(o.read(self.db)['diagnostics']),3)

    def test_restart_does_not_bypass_backoff_or_reset_retry_count(self):
        client=Mock(side_effect=t.NetworkFailure('read_timeout','read',200))
        self.assertEqual(self.refresh(client,max_requests=1)['request_count'],1)
        self.assertEqual(self.refresh(client)['request_count'],0)
        self.assertEqual(r.plan(self.db,when=self.clock())['pages'][0]['reason'],'backoff')
        self.sleep(30)
        result=self.refresh(Mock(return_value=self.payload))
        self.assertEqual(result['results'][0]['attempt_number'],2)
        self.assertEqual(result['inserted'],1)
        self.assertEqual(self.refresh(client)['request_count'],0)

    def test_only_allowed_errors_retry_and_success_isolated(self):
        for kind in ('dns_failure','proxy_error','certificate_chain_error','certificate_hostname_mismatch',
                     'certificate_invalid','tls_handshake_error','network_error'):
            path=Path(self.db.parent)/(kind+'.sqlite3');save_news(path,[self.row])
            client=Mock(side_effect=t.NetworkFailure(kind))
            result=r.refresh(path,fetcher=client,clock=self.clock,sleeper=self.sleep)
            self.assertEqual(result['request_count'],1)
            self.sleep(100000)
            self.assertEqual(r.refresh(path,fetcher=client,clock=self.clock,sleeper=self.sleep)['request_count'],0)
        client=Mock(side_effect=[t.NetworkFailure('tls_handshake_temporary','tls_handshake'),self.payload])
        self.assertEqual(self.refresh(client)['request_count'],2)

    def test_http_denial_stops_batch_and_never_reads_error_body(self):
        for code in (403,429,407,302):
            path=Path(self.db.parent)/(str(code)+'.sqlite3')
            save_news(path,[self.row,dict(self.row,id='two',url=URL+'-1')])
            body=Mock(); client=Mock(side_effect=HTTPError(URL,code,'private',{'Retry-After':'600'},body))
            report=r.refresh(path,fetcher=client,clock=self.clock,sleeper=self.sleep)
            self.assertEqual(report['request_count'],1)
            body.read.assert_not_called();body.close.assert_called_once()
            self.assertEqual(r.refresh(path,fetcher=client,clock=self.clock,sleeper=self.sleep)['request_count'],0)
            self.assertNotIn('private',json.dumps(o.read(path)))

    def test_plan_readonly_no_migration_or_network_and_limit(self):
        before=self.db.read_bytes()
        self.assertEqual(r.plan(self.db,limit=10,when=self.clock())['request_count'],0)
        self.assertFalse(o.db_path(self.db).exists());self.assertEqual(self.db.read_bytes(),before)
        with self.assertRaises(ValueError): r.plan(self.db,limit=11)
        self.refresh(Mock(return_value=self.payload))
        before=o.db_path(self.db).read_bytes();r.plan(self.db,when=self.clock())
        self.assertEqual(o.db_path(self.db).read_bytes(),before)

    def test_legacy_wait_and_failure_audit_retained(self):
        conn=o.connect(o.db_path(self.db))
        try:
            with conn:
                conn.execute('INSERT INTO page_state VALUES (?,?,?,?,?,?,?)',
                    (URL,NOW,None,'UNAVAILABLE','network_or_tls_error',1,r.add_seconds(NOW,3600)))
                conn.execute("INSERT INTO requests(url,attempted_at,status,error_type) VALUES (?,?,'UNAVAILABLE','network_or_tls_error')",(URL,NOW))
        finally:conn.close()

        client=Mock(return_value=self.payload)
        self.assertEqual(self.refresh(client)['request_count'],0)
        self.sleep(3600)
        result=self.refresh(client);self.assertEqual(result['results'][0]['attempt_number'],2)
        self.assertEqual(o.read(self.db)['requests'][-1]['error_type'],'network_or_tls_error')

    def test_wording_addition_is_modification_not_new_designation(self):
        parsed=o.parse((FIXTURES/'ofac_detail_wording.html').read_bytes(),URL)
        entries=parsed['evidence']['objects']
        self.assertEqual(sum(e['action']=='added' for e in entries),1)
        modified=next(e for e in entries if e['action']=='modified')
        self.assertEqual(modified['name'],'NEW TEST NAME')
        self.assertEqual(modified['record_phase'],'current')
        self.assertEqual(modified['previous_entry']['name'],'OLD TEST NAME')

    def test_correction_retains_official_version_but_updates_semantic_input(self):
        first=o.parse(self.payload,URL)
        conn=o.connect(o.db_path(self.db))
        try:
            with conn:o.save(conn,self.row,first,NOW)
            altered=copy.deepcopy(first);altered['evidence']['objects'][0]['object_type']='unknown'
            altered['evidence_input_hash']=o.digest(altered['evidence'])
            with conn:o.save(conn,self.row,altered,NOW)
            with conn:o.save(conn,self.row,altered,r.add_seconds(NOW,1800))
        finally:conn.close()
        data=o.read(self.db)
        self.assertEqual(len(data['versions']),1);self.assertEqual(len(data['corrections']),1)
        self.assertEqual(data['versions'][0]['snapshot']['evidence_input_hash'],first['evidence_input_hash'])
        self.assertEqual(o.current(self.db)[URL]['snapshot']['evidence_input_hash'],altered['evidence_input_hash'])

    def test_stopped_batch_counts_unrequested_pages_as_skipped(self):
        save_news(self.db,[dict(self.row,id='two',url=URL+'-1')])
        client=Mock(side_effect=HTTPError(URL,403,'private',{},io.BytesIO()))
        result=self.refresh(client)
        self.assertEqual((result['request_count'],result['skipped_count']),(1,1))

    def test_interruption_preserves_reservation(self):
        with self.assertRaises(KeyboardInterrupt): self.refresh(Mock(side_effect=KeyboardInterrupt()))
        self.sleep(100000)
        client=Mock()
        self.assertEqual(self.refresh(client)['request_count'],0);client.assert_not_called()
        self.assertEqual(o.read(self.db)['requests'][0]['status'],'IN_PROGRESS')

    def test_mixed_removals_changes_codes_without_invented_names(self):
        parsed=o.parse((FIXTURES/'ofac_detail_mixed.html').read_bytes(),URL)
        objects=parsed['evidence']['objects']
        self.assertEqual(len(objects),7)
        self.assertEqual({x['object_type'] for x in objects},{'individual','entity','vessel'})
        self.assertEqual(sum(x['action']=='removed' for x in objects),2)
        self.assertEqual({x['record_phase'] for x in objects if x['action']=='modified'},{'prior','current'})
        self.assertEqual(parsed['evidence']['sanctions_programs'],['TEST-CODE'])
        self.assertIsNone(parsed['evidence']['sanctions_program_names'])
        self.assertTrue(all(x['countries_regions'] is None for x in objects))

    def test_parser_only_change_never_revises_official_evidence(self):
        conn=o.connect(o.db_path(self.db))
        try:
            first=o.parse(self.payload,URL)
            with conn:o.save(conn,self.row,first,NOW)
            altered=copy.deepcopy(first);altered['evidence']['objects'][0]['object_type']='unknown'
            altered['evidence_input_hash']=o.digest(altered['evidence'])
            with conn:self.assertEqual(o.save(conn,self.row,altered,NOW),'duplicates')
            self.assertEqual(json.loads(conn.execute('SELECT snapshot FROM evidence_versions').fetchone()[0])['evidence_input_hash'],first['evidence_input_hash'])
        finally:conn.close()

    def test_unknown_template_does_not_modify_candidate_hash(self):
        self.refresh(Mock(return_value=self.payload))
        before=candidates.build(candidates.read_records(self.db),NOW)[0][0]['evidence_input_hash']
        self.sleep(1800)
        self.refresh(Mock(return_value=(FIXTURES/'ofac_detail_bad.html').read_bytes()))
        after=candidates.build(candidates.read_records(self.db),NOW)[0][0]['evidence_input_hash']
        self.assertEqual(before,after)


class TransportTests(unittest.TestCase):
    def test_error_taxonomy_without_exception_text(self):
        cases=[(socket.gaierror(-2,'private'),'connect','dns_failure'),
               (TimeoutError('private'),'connect','connect_timeout'),
               (TimeoutError('private'),'read','read_timeout'),
               (ssl.SSLEOFError(8,'private'),'tls_handshake','tls_handshake_temporary'),
               (ssl.SSLError(1,'private'),'tls_handshake','tls_handshake_error')]
        for error,phase,kind in cases:
            result=t.classify(error,phase);self.assertEqual(result.kind,kind);self.assertNotIn('private',str(result))
        for code,kind in ((20,'certificate_chain_error'),(62,'certificate_hostname_mismatch'),(10,'certificate_invalid')):
            error=ssl.SSLCertVerificationError(1,'private');error.verify_code=code
            self.assertEqual(t.classify(URLError(error)).kind,kind)
        self.assertEqual(t.classify(ConnectionRefusedError(),'connect',True).kind,'proxy_error')

    def test_dns_phase_and_tls_domain_verification(self):
        conn=t.Connection('ofac.treasury.gov')
        with patch('socket.create_connection',side_effect=socket.gaierror(-2,'private')):
            with self.assertRaises(t.NetworkFailure) as caught:conn.create_socket(('ofac.treasury.gov',443))
        self.assertEqual(caught.exception.kind,'dns_failure')
        conn.sock=Mock();context=Mock();conn._context=context
        error=ssl.SSLCertVerificationError(1,'private');error.verify_code=62
        context.wrap_socket.side_effect=error
        with patch.object(http.client.HTTPConnection,'connect',return_value=None):
            with self.assertRaises(t.NetworkFailure) as caught:conn.connect()
        self.assertEqual(caught.exception.kind,'certificate_hostname_mismatch')
        self.assertEqual(context.wrap_socket.call_args.kwargs['server_hostname'],'ofac.treasury.gov')

    def test_system_proxy_and_verified_ca_policy(self):
        context,policy=t.context_and_policy()
        self.assertEqual(context.verify_mode,ssl.CERT_REQUIRED);self.assertTrue(context.check_hostname)
        self.assertFalse(policy['additional_ca_loaded'])
        opener=Mock()
        with patch.object(t,'build_opener',return_value=opener),patch.object(t,'ProxyHandler') as proxy:
            t.open_response(Mock(),timeout=30)
            proxy.assert_called_once_with();self.assertEqual(opener.open.call_args.kwargs['timeout'],30)

    def test_read_timeout_after_200_has_phase_and_http(self):
        response=Mock();response.geturl.return_value=URL;response.status=200
        response.headers={'Content-Type':'text/html'};response.read.side_effect=TimeoutError('private')
        response.__enter__=Mock(return_value=response);response.__exit__=Mock(return_value=False)
        with patch.object(o,'urlopen',return_value=response):
            with self.assertRaises(t.NetworkFailure) as caught:o.fetch(URL)
        self.assertEqual((caught.exception.kind,caught.exception.http_status),('read_timeout',200))

    def test_proxy_denial_status_retained_without_proxy_details(self):
        conn=t.Connection('ofac.treasury.gov')
        with patch.object(http.client.HTTPSConnection,'_tunnel',side_effect=OSError('Tunnel connection failed: 403 private')):
            with self.assertRaises(t.NetworkFailure) as caught:conn._tunnel()
        self.assertEqual((caught.exception.kind,caught.exception.http_status),('proxy_error',403))
        self.assertNotIn('private',str(caught.exception))
