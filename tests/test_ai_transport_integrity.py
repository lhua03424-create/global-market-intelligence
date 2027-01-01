"""TEST ONLY: loopback-only HTTP fault injection for report-level AI transport.

Reproduces the five stage-six transport faults against a server bound strictly to
127.0.0.1. No public network, no OpenAI call, no external message, no production
database. Every request is driven through the real ResponsesClient with its
endpoint patched to the loopback server.
"""
import copy
import json
import os
from contextlib import ExitStack
import socket
import tempfile
import threading
import time
import unittest
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import Mock, patch

from market_intelligence import openai_client as oc
from market_intelligence import report_analysis as ra
from market_intelligence import report_builder as rb
from market_intelligence import report_execution as rexec
from tests.test_report_analysis import fixture

VALID_JSON = b'{"id":"resp_loopback","status":"completed"}'
BROKEN_JSON = b'{"broken":'
PARSE_TERMINALS = ('JSON_PARSE', 'RESPONSE_SHAPE', 'JSON_OBJECT_READY')


class FaultHandler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, *args):
        pass

    def do_POST(self):
        self.route()

    def do_GET(self):
        self.route()

    def _headers(self, content_type='application/json'):
        self.send_response(200)
        self.send_header('Content-Type', content_type)
        self.end_headers()

    def _half_close(self):
        try:
            self.connection.shutdown(socket.SHUT_WR)
        except OSError:
            pass

    def route(self):
        if self.path == '/normal':
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(VALID_JSON)))
            self.end_headers()
            self.wfile.write(VALID_JSON)
            self.wfile.flush()
        elif self.path == '/content_length_mismatch':
            # Declared length is much larger than the body actually written.
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', '5000')
            self.end_headers()
            self.wfile.write(VALID_JSON)
            self.wfile.flush()
            self._half_close()
        elif self.path == '/incomplete_read':
            # Chunked transfer with a truncated chunk: http.client raises IncompleteRead.
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Transfer-Encoding', 'chunked')
            self.end_headers()
            chunk = VALID_JSON[:8]
            self.wfile.write(('%X\r\n' % len(chunk)).encode('ascii') + chunk + b'\r\n')
            self.wfile.flush()
            self._half_close()
        elif self.path == '/timeout':
            time.sleep(3)
        elif self.path == '/early_close':
            self.connection.close()
            return
        elif self.path == '/invalid_json':
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(BROKEN_JSON)))
            self.end_headers()
            self.wfile.write(BROKEN_JSON)
            self.wfile.flush()
        else:
            self.send_error(404)


class LoopbackMixin:
    @classmethod
    def setUpClass(cls):
        server = ThreadingHTTPServer(('127.0.0.1', 0), FaultHandler)
        server.daemon_threads = True
        cls.server = server
        cls.port = server.server_address[1]
        cls.thread = threading.Thread(target=server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join(timeout=5)

    def call(self, path):
        """Call the real client against the loopback server; return (result, stage)."""
        endpoint = 'http://127.0.0.1:%d%s' % (self.port, path)
        with ExitStack() as stack:
            stack.enter_context(patch.object(oc, 'ENDPOINT', endpoint))
            stack.enter_context(patch.object(
                oc, 'network_config',
                return_value={'network': 'direct', 'timeout_seconds': 1}))
            stack.enter_context(patch.dict(
                os.environ, {'OPENAI_API_KEY': 'TEST_ONLY_KEY'}))
            client = oc.ResponsesClient()
            try:
                return client.create({'probe': path}), client.last_diagnostics.get('parse_stage')
            except oc.APIError as exc:
                return exc, exc.diagnostics.get('parse_stage')


class LoopbackTransportTests(LoopbackMixin, unittest.TestCase):
    def test_normal_control_reaches_json_object_ready(self):
        result, stage = self.call('/normal')
        self.assertEqual(result, json.loads(VALID_JSON.decode('utf-8')))
        self.assertEqual(stage, 'JSON_OBJECT_READY')

    def test_content_length_greater_than_body_is_truncated(self):
        result, stage = self.call('/content_length_mismatch')
        self.assertIsInstance(result, oc.APIError)
        self.assertIn(result.kind, ('truncated_response_body', 'content_length_mismatch'))
        self.assertNotIn(stage, PARSE_TERMINALS)

    def test_incomplete_read_is_truncated(self):
        result, stage = self.call('/incomplete_read')
        self.assertIsInstance(result, oc.APIError)
        self.assertEqual(result.kind, 'truncated_response_body')
        self.assertNotIn(stage, PARSE_TERMINALS)

    def test_response_timeout_is_transport_fault(self):
        result, stage = self.call('/timeout')
        self.assertIsInstance(result, oc.APIError)
        self.assertEqual(result.kind, 'timeout')
        self.assertNotIn(stage, PARSE_TERMINALS)

    def test_connection_closed_early_is_transport_fault(self):
        result, stage = self.call('/early_close')
        self.assertIsInstance(result, oc.APIError)
        self.assertEqual(result.kind, 'network_error')
        self.assertNotIn(stage, PARSE_TERMINALS)

    def test_invalid_json_reaches_json_layer_only(self):
        result, stage = self.call('/invalid_json')
        self.assertIsInstance(result, oc.APIError)
        self.assertEqual(result.kind, 'invalid_json')
        # Complete, well-formed HTTP body: reaching JSON_PARSE is expected here.
        self.assertEqual(stage, 'JSON_PARSE')

    def test_transport_faults_never_produce_a_json_object(self):
        for path in ('/content_length_mismatch', '/incomplete_read',
                     '/timeout', '/early_close'):
            with self.subTest(path=path):
                result, stage = self.call(path)
                self.assertIsInstance(result, oc.APIError)
                self.assertNotIn(stage, PARSE_TERMINALS)

    def test_safe_recovery_after_failure(self):
        fault, _ = self.call('/content_length_mismatch')
        self.assertIsInstance(fault, oc.APIError)
        result, stage = self.call('/normal')
        self.assertEqual(result, json.loads(VALID_JSON.decode('utf-8')))
        self.assertEqual(stage, 'JSON_OBJECT_READY')

    def test_no_public_network_used(self):
        real_create_connection = socket.create_connection

        def reject_non_loopback(address, *args, **kwargs):
            host = address[0] if isinstance(address, tuple) else address
            if host not in ('127.0.0.1', '::1', 'localhost'):
                raise AssertionError('public network attempted: %r' % (address,))
            return real_create_connection(address, *args, **kwargs)

        with patch.object(socket, 'create_connection', side_effect=reject_non_loopback):
            result, _ = self.call('/normal')
        self.assertEqual(result, json.loads(VALID_JSON.decode('utf-8')))


class AttemptIntegrityTests(unittest.TestCase):
    """UNKNOWN_OUTCOME is never cached, never retried, and old attempts stay intact."""

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.preview = ra.describe(ra.construct(fixture()))
        self.clock = datetime(2026, 11, 30, 1, tzinfo=timezone.utc)
        patches = [
            patch.object(rb, 'DATA_DIR', Path(self.temp.name)),
            patch.object(ra, 'preview', side_effect=lambda _: copy.deepcopy(self.preview)),
            patch.object(rexec, 'now', side_effect=lambda: self.clock),
            patch.object(rexec, 'key_present', return_value=True),
            patch.object(rexec, 'network_config',
                         return_value={'network': 'direct', 'timeout_seconds': 1}),
            patch.dict(os.environ, {'OPENAI_API_KEY': 'TEST_ONLY_KEY'}),
        ]
        for item in patches:
            item.start()
            self.addCleanup(item.stop)
        self.path = rexec.store_path()
        self.old_record = {
            'attempt_id': 'old-attempt', 'report_id': 'old-report',
            'cache_key': 'old-cache', 'status': 'SUCCESS', 'analysis': {'old': True},
        }
        rexec.append(self.path, self.old_record)
        self.old_raw = rb.encoded(self.old_record).encode('utf-8')

    def test_unknown_outcome_no_cache_no_retry_old_record_untouched(self):
        client = Mock()
        client.create.side_effect = oc.APIError(
            'truncated_response_body',
            {'content_length': 100, 'bytes_read': 10, 'raw_sha256': 'a' * 64,
             'parse_stage': 'BODY_INTEGRITY'})
        factory = Mock(return_value=client)
        first = rexec.run(self.preview['report_id'], client_factory=factory)
        self.assertEqual(first['status'], 'UNKNOWN_OUTCOME')
        self.assertEqual(first['api_calls'], 1)
        second = rexec.run(self.preview['report_id'], client_factory=factory)
        self.assertEqual(second['status'], 'UNKNOWN_OUTCOME_BLOCKED')
        self.assertEqual(second['api_calls'], 0)
        client.create.assert_called_once()
        rows = rexec.history(self.path, first['cache_key'])
        self.assertEqual([r['status'] for r in rows], ['STARTED', 'UNKNOWN_OUTCOME'])
        self.assertNotIn('SUCCESS', [r['status'] for r in rows])
        raw_after = self.path.read_bytes()
        self.assertIn(self.old_raw, raw_after)
        self.assertEqual(
            [r for r in rexec.history(self.path, 'old-cache')], [self.old_record])


if __name__ == '__main__':
    unittest.main()
