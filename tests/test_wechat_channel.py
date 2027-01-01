"""TEST ONLY: stage four/five WeChat channel adapter. Zero network, zero credentials.

All HTTP is injected as a mock callable; the default transport never touches the
network. Credentials are fake env values set via patch.dict(os.environ) and held
only in memory. Temporary SQLite databases only; production DBs are never opened.
"""
import inspect
import json
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from market_intelligence import realtime as rt, realtime_events as re, wechat_channel as wc
from tests.test_realtime_events import sample

FIXED_NOW = '2026-12-03T12:00:00+00:00'
FAKE_WEBHOOK = 'https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=FAKE-TEST-ONLY-KEY'
FAKE_SECRET = 'FAKE-TEST-ONLY-CORP-SECRET-0123456789'


def make_env(*, enabled=True, targets='chat-test-1,chat-test-2', webhook=FAKE_WEBHOOK,
             corp_secret=None):
    """Fake env values. Empty string means 'unset' for our getter."""
    env = {
        wc.ENV_REAL_SEND: '1' if enabled else '0',
        wc.ENV_ALLOWED_TARGETS: targets or '',
        wc.ENV_WEBHOOK: webhook or '',
    }
    if corp_secret is not None:
        env[wc.ENV_CORP_SECRET] = corp_secret
    return env


def sample_event(**overrides):
    values = dict(
        event_id='evt-test-1', event_type='rate_decision', source_id='FED',
        title='TEST ONLY rate decision', parser_version='v1', content_hash='hash-1',
        dedupe_key='dedupe-1', evidence_status='OFFICIAL_CONFIRMED',
        verification_status='VERIFIED', importance_level='P0',
        official_published_at='2026-12-03T08:00:00+00:00',
        discovered_at=FIXED_NOW, known_facts=['TEST ONLY policy rate 25bp'],
        unknowns=['market impact unknown'], missing_fields=[],
        source_url='https://www.federalreserve.gov/test/only/a',
    )
    values.update(overrides)
    return rt.RealtimeEvent(**values)


def ok_response(**overrides):
    """WeCom group-robot success: HTTP 200 + errcode 0, NO provider id."""
    body = {'errcode': 0, 'errmsg': 'ok'}
    values = dict(status=200, body=body, transport='mock')
    values.update(overrides)
    return values


def object_strings(obj, seen=None):
    """Recursively collect strings from attributes, callable defaults and closures."""
    if seen is None:
        seen = set()
    if id(obj) in seen:
        return []
    seen.add(id(obj))
    out = []
    if isinstance(obj, str):
        out.append(obj)
    elif isinstance(obj, dict):
        for key, value in obj.items():
            out.extend(object_strings(key, seen))
            out.extend(object_strings(value, seen))
    elif isinstance(obj, (list, tuple, set, frozenset)):
        for item in obj:
            out.extend(object_strings(item, seen))
    if hasattr(obj, '__dict__'):
        for value in vars(obj).values():
            out.extend(object_strings(value, seen))
    if callable(obj):
        for value in (getattr(obj, '__defaults__', None) or ()):
            out.extend(object_strings(value, seen))
        for value in (getattr(obj, '__kwdefaults__', None) or {}).values():
            out.extend(object_strings(value, seen))
        for cell in (getattr(obj, '__closure__', None) or ()):
            try:
                out.extend(object_strings(cell.cell_contents, seen))
            except ValueError:  # empty cell
                pass
        bound = getattr(obj, '__self__', None)
        if bound is not None and bound is not obj:
            out.extend(object_strings(bound, seen))
    return out


class EnvTestCase(unittest.TestCase):
    """All credential setup goes through os.environ; no env injection path."""

    def setUp(self):
        super().setUp()
        self._patch_env(make_env())

    def _patch_env(self, values):
        patcher = mock.patch.dict(os.environ, values, clear=False)
        patcher.start()
        self.addCleanup(patcher.stop)

    def set_env(self, **overrides):
        self._patch_env(make_env(**overrides))


class MockTransport:
    """Injected, deterministic, zero-network transport."""

    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []

    def __call__(self, url, payload, headers, timeout):
        self.calls.append({'url': url, 'payload': payload,
                           'headers': dict(headers), 'timeout': timeout})
        if not self.responses:
            return ok_response()
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


class GateTests(EnvTestCase):
    def test_default_deny_without_env(self):
        self.set_env(enabled=False, targets='', webhook=None)
        adapter = wc.WeChatChannelAdapter()
        self.assertFalse(adapter.validate_configuration())
        result = adapter.send({'marker': wc.MARKER, 'target': 'chat-test-1',
                               'message_id': 'm1', 'text': 'x'})
        self.assertEqual(result['outcome'], 'FAILURE')
        self.assertEqual(result['error_type'], 'SEND_DISABLED')
        self.assertEqual(result['network_requests'], 0)
        self.assertTrue(result['permanent'])

    def test_deny_when_real_send_flag_off(self):
        self.set_env(enabled=False)
        transport = MockTransport(ok_response())
        adapter = wc.WeChatChannelAdapter(transport=transport)
        self.assertFalse(adapter.validate_configuration())
        result = adapter.send({'marker': wc.MARKER, 'target': 'chat-test-1',
                               'message_id': 'm2', 'text': 'x'})
        self.assertEqual(result['error_type'], 'SEND_DISABLED')
        self.assertEqual(transport.calls, [])
        self.assertEqual(result['network_requests'], 0)

    def test_deny_non_test_payload(self):
        transport = MockTransport(ok_response())
        adapter = wc.WeChatChannelAdapter(transport=transport)
        result = adapter.send({'marker': 'PRODUCTION', 'target': 'chat-test-1',
                               'message_id': 'm3', 'text': 'x'})
        self.assertEqual(result['error_type'], 'NON_TEST_PAYLOAD')
        self.assertEqual(transport.calls, [])

    def test_deny_non_whitelisted_target(self):
        transport = MockTransport(ok_response())
        adapter = wc.WeChatChannelAdapter(transport=transport)
        result = adapter.send({'marker': wc.MARKER, 'target': 'chat-attacker',
                               'message_id': 'm4', 'text': 'x'})
        self.assertEqual(result['error_type'], 'TARGET_NOT_ALLOWED')
        self.assertEqual(transport.calls, [])

    def test_deny_missing_credential(self):
        self.set_env(webhook=None)
        transport = MockTransport(ok_response())
        adapter = wc.WeChatChannelAdapter(transport=transport)
        self.assertFalse(adapter.validate_configuration())
        result = adapter.send({'marker': wc.MARKER, 'target': 'chat-test-1',
                               'message_id': 'm5', 'text': 'x'})
        self.assertEqual(result['error_type'], 'CREDENTIAL_MISSING')
        self.assertEqual(transport.calls, [])

    def test_corp_secret_alone_never_authorizes(self):
        # Corp-application mode is not implemented: secret alone is not a webhook.
        self.set_env(webhook=None, corp_secret=FAKE_SECRET)
        transport = MockTransport(ok_response())
        adapter = wc.WeChatChannelAdapter(transport=transport)
        self.assertFalse(adapter.validate_configuration())
        result = adapter.send({'marker': wc.MARKER, 'target': 'chat-test-1',
                               'message_id': 'm-corp', 'text': 'x'})
        self.assertEqual(result['error_type'], 'CREDENTIAL_MISSING')
        self.assertEqual(transport.calls, [])

    def test_deny_missing_message_id(self):
        transport = MockTransport(ok_response())
        adapter = wc.WeChatChannelAdapter(transport=transport)
        result = adapter.send({'marker': wc.MARKER, 'target': 'chat-test-1', 'text': 'x'})
        self.assertEqual(result['error_type'], 'MESSAGE_ID_MISSING')
        self.assertEqual(transport.calls, [])

    def test_default_transport_is_zero_network(self):
        adapter = wc.WeChatChannelAdapter()
        result = adapter.send({'marker': wc.MARKER, 'target': 'chat-test-1',
                               'message_id': 'm6', 'text': 'x'})
        self.assertEqual(result['network_requests'], 0)
        self.assertEqual(result['error_type'], 'TRANSPORT_UNAVAILABLE')
        self.assertNotEqual(result['outcome'], 'SUCCESS')


class WireContractTests(EnvTestCase):
    """Exact WeCom group-robot wire contract, asserted against the mock transport."""

    def test_url_body_headers_and_timeout_are_exact(self):
        transport = MockTransport(ok_response())
        adapter = wc.WeChatChannelAdapter(transport=transport, timeout_seconds=7.5)
        result = adapter.send({'marker': wc.MARKER, 'target': 'chat-test-1',
                               'message_id': 'wire-1', 'text': 'hello'})
        self.assertEqual(result['outcome'], 'SUCCESS')
        self.assertEqual(len(transport.calls), 1)
        call = transport.calls[0]
        self.assertEqual(call['url'], FAKE_WEBHOOK)
        self.assertEqual(call['payload'],
                         {'msgtype': 'text', 'text': {'content': 'hello'}})
        self.assertEqual(call['headers']['Content-Type'], 'application/json')
        self.assertEqual(call['headers']['Idempotency-Key'], 'wire-1')
        self.assertEqual(call['timeout'], 7.5)

    def test_internal_fields_never_leak_into_wire_body(self):
        transport = MockTransport(ok_response())
        adapter = wc.WeChatChannelAdapter(transport=transport)
        adapter.send({'marker': wc.MARKER, 'target': 'chat-test-1',
                      'message_id': 'wire-2', 'text': 'hello',
                      'secret_note': 'must-not-appear'})
        payload = transport.calls[0]['payload']
        self.assertEqual(set(payload), {'msgtype', 'text'})
        self.assertEqual(set(payload['text']), {'content'})
        self.assertNotIn('secret_note', json.dumps(payload))

    def test_rendered_message_wire_body_carries_real_text(self):
        transport = MockTransport(ok_response())
        adapter = wc.WeChatChannelAdapter(transport=transport)
        rendered = adapter.render_message(
            sample_event(), config={'target': 'chat-test-1', 'message_id': 'wire-render-1'})
        result = adapter.send(rendered)
        self.assertEqual(result['outcome'], 'SUCCESS')
        content = transport.calls[0]['payload']['text']['content']
        self.assertEqual(content, rendered['text'])
        self.assertIn('TEST ONLY', content)
        self.assertIn('事件ID：evt-test-1', content)

    def test_missing_text_denied_before_transport(self):
        transport = MockTransport(ok_response())
        adapter = wc.WeChatChannelAdapter(transport=transport)
        result = adapter.send({'marker': wc.MARKER, 'target': 'chat-test-1',
                               'message_id': 'wire-3'})
        self.assertEqual(result['error_type'], 'TEXT_MISSING')
        self.assertEqual(transport.calls, [])
        self.assertEqual(result['network_requests'], 0)

    def test_blank_text_denied_before_transport(self):
        transport = MockTransport(ok_response())
        adapter = wc.WeChatChannelAdapter(transport=transport)
        result = adapter.send({'marker': wc.MARKER, 'target': 'chat-test-1',
                               'message_id': 'wire-4', 'text': '   '})
        self.assertEqual(result['error_type'], 'TEXT_MISSING')
        self.assertEqual(transport.calls, [])

    def test_text_too_long_denied_before_transport(self):
        transport = MockTransport(ok_response())
        adapter = wc.WeChatChannelAdapter(transport=transport)
        result = adapter.send({'marker': wc.MARKER, 'target': 'chat-test-1',
                               'message_id': 'wire-5', 'text': '中' * 700})
        self.assertEqual(result['error_type'], 'TEXT_TOO_LONG')
        self.assertEqual(transport.calls, [])

    def test_text_length_boundary(self):
        transport = MockTransport(ok_response(), ok_response())
        adapter = wc.WeChatChannelAdapter(transport=transport)
        at_limit = adapter.send({'marker': wc.MARKER, 'target': 'chat-test-1',
                                 'message_id': 'wire-6', 'text': 'a' * wc.MAX_TEXT_BYTES})
        self.assertEqual(at_limit['outcome'], 'SUCCESS')
        over_limit = adapter.send({'marker': wc.MARKER, 'target': 'chat-test-1',
                                   'message_id': 'wire-7', 'text': 'a' * (wc.MAX_TEXT_BYTES + 1)})
        self.assertEqual(over_limit['error_type'], 'TEXT_TOO_LONG')
        self.assertEqual(len(transport.calls), 1)

    def test_build_wire_body_direct_contract(self):
        self.assertEqual(wc.build_wire_body('hi'),
                         {'msgtype': 'text', 'text': {'content': 'hi'}})
        with self.assertRaises(wc.WeChatChannelError) as caught:
            wc.build_wire_body('a' * (wc.MAX_TEXT_BYTES + 1))
        self.assertEqual(caught.exception.args[0], 'TEXT_TOO_LONG')


class ClassificationTests(EnvTestCase):
    def _send(self, response):
        transport = MockTransport(response)
        adapter = wc.WeChatChannelAdapter(transport=transport)
        result = adapter.send({'marker': wc.MARKER, 'target': 'chat-test-1',
                               'message_id': 'mid-' + str(id(response)), 'text': 'x'})
        return result, transport

    def test_success_without_provider_id(self):
        result, transport = self._send(ok_response())
        self.assertEqual(result['outcome'], 'SUCCESS')
        self.assertEqual(result['classification'], 'SUCCESS')
        self.assertIsNone(result['provider_message_id'])
        self.assertEqual(result['network_requests'], 1)
        self.assertEqual(len(transport.calls), 1)

    def test_success_with_optional_provider_id(self):
        result, _ = self._send(ok_response(body={'errcode': 0, 'errmsg': 'ok',
                                                 'msgid': 'provider-abc-123'}))
        self.assertEqual(result['outcome'], 'SUCCESS')
        self.assertEqual(result['provider_message_id'], 'provider-abc-123')

    def test_success_idempotency_key_is_message_id(self):
        transport = MockTransport(ok_response())
        adapter = wc.WeChatChannelAdapter(transport=transport)
        result = adapter.send({'marker': wc.MARKER, 'target': 'chat-test-1',
                               'message_id': 'idempotency-key-1', 'text': 'x'})
        self.assertEqual(result['outcome'], 'SUCCESS')
        self.assertEqual(transport.calls[0]['headers']['Idempotency-Key'], 'idempotency-key-1')

    def test_malformed_200_is_unknown_not_success(self):
        result, _ = self._send(ok_response(body={'ok': True}))
        self.assertEqual(result['outcome'], 'UNKNOWN_OUTCOME')
        self.assertEqual(result['error_type'], 'BODY_INTEGRITY')
        self.assertEqual(result['classification'], 'UNKNOWN_OUTCOME')
        self.assertIsNone(result['provider_message_id'])

    def test_nonzero_errcode_retryable(self):
        result, _ = self._send(ok_response(body={'errcode': -1, 'errmsg': 'system busy'}))
        self.assertEqual(result['outcome'], 'FAILURE')
        self.assertEqual(result['error_type'], 'WECHAT_API_RETRYABLE')
        self.assertEqual(result['classification'], 'RETRYABLE')
        self.assertFalse(result['permanent'])

    def test_nonzero_errcode_rate_limited(self):
        result, _ = self._send(ok_response(body={'errcode': 45009, 'errmsg': 'freq limit'}))
        self.assertEqual(result['error_type'], 'RATE_LIMITED')
        self.assertEqual(result['classification'], 'RETRYABLE')

    def test_nonzero_errcode_permanent(self):
        result, _ = self._send(ok_response(body={'errcode': 40001, 'errmsg': 'invalid credential'}))
        self.assertEqual(result['outcome'], 'FAILURE')
        self.assertEqual(result['error_type'], 'WECHAT_CREDENTIAL_INVALID')
        self.assertEqual(result['classification'], 'PERMANENT')
        self.assertTrue(result['permanent'])

    def test_nonzero_errcode_unknown_never_guessed(self):
        result, _ = self._send(ok_response(body={'errcode': 59999, 'errmsg': 'new code'}))
        self.assertEqual(result['outcome'], 'UNKNOWN_OUTCOME')
        self.assertEqual(result['error_type'], 'WECHAT_API_UNKNOWN')
        self.assertNotEqual(result['outcome'], 'SUCCESS')

    def test_errmsg_never_in_diagnostics(self):
        secret_msg = 'SECRET_ERRMSG_SHOULD_NOT_LEAK_0123456789'
        result, _ = self._send(ok_response(body={'errcode': 40001, 'errmsg': secret_msg}))
        blob = json.dumps(result, ensure_ascii=False)
        self.assertNotIn(secret_msg, blob)
        self.assertNotIn(secret_msg, json.dumps(result['response_diagnostics'], ensure_ascii=False))

    def test_errcode_is_emitted_but_errmsg_is_not(self):
        result, _ = self._send(ok_response(body={'errcode': 45009, 'errmsg': 'do-not-emit'}))
        self.assertEqual(result['response_diagnostics'].get('errcode'), 45009)
        self.assertNotIn('errmsg', result['response_diagnostics'])

    def test_timeout_is_retryable(self):
        result, _ = self._send({'status': None, 'error_type': 'timeout', 'transport': 'mock'})
        self.assertEqual(result['outcome'], 'FAILURE')
        self.assertEqual(result['error_type'], 'TIMEOUT')
        self.assertEqual(result['classification'], 'RETRYABLE')
        self.assertFalse(result['permanent'])

    def test_rate_limited_429_is_retryable(self):
        result, _ = self._send({'status': 429, 'body': {}, 'transport': 'mock'})
        self.assertEqual(result['error_type'], 'RATE_LIMITED')
        self.assertEqual(result['classification'], 'RETRYABLE')

    def test_server_error_5xx_is_retryable(self):
        result, _ = self._send({'status': 503, 'body': {}, 'transport': 'mock'})
        self.assertEqual(result['error_type'], 'SERVER_ERROR')
        self.assertEqual(result['classification'], 'RETRYABLE')

    def test_permanent_4xx(self):
        result, _ = self._send({'status': 403, 'body': {}, 'transport': 'mock'})
        self.assertEqual(result['error_type'], 'PERMANENT_FAILURE')
        self.assertEqual(result['classification'], 'PERMANENT')
        self.assertTrue(result['permanent'])

    def test_unknown_result_never_success(self):
        result, _ = self._send({'status': None, 'error_type': 'mystery', 'transport': 'mock'})
        self.assertEqual(result['outcome'], 'UNKNOWN_OUTCOME')
        self.assertNotEqual(result['outcome'], 'SUCCESS')

    def test_transport_exception_is_classified(self):
        transport = MockTransport(TimeoutError('boom'))
        adapter = wc.WeChatChannelAdapter(transport=transport)
        result = adapter.send({'marker': wc.MARKER, 'target': 'chat-test-1',
                               'message_id': 'm-exc', 'text': 'x'})
        self.assertEqual(result['error_type'], 'TIMEOUT')
        self.assertEqual(result['classification'], 'RETRYABLE')
        self.assertNotEqual(result['outcome'], 'SUCCESS')


class IdempotencyTests(EnvTestCase):
    def test_replay_does_not_recall_transport(self):
        transport = MockTransport(ok_response(), ok_response())
        adapter = wc.WeChatChannelAdapter(transport=transport)
        payload = {'marker': wc.MARKER, 'target': 'chat-test-1',
                   'message_id': 'same-id', 'text': 'x'}
        first = adapter.send(payload)
        second = adapter.send(payload)
        self.assertEqual(first['outcome'], 'SUCCESS')
        self.assertEqual(second['outcome'], 'SUCCESS')
        self.assertTrue(second.get('idempotent_replay'))
        self.assertEqual(len(transport.calls), 1)
        self.assertEqual(second['network_requests'], 0)

    def test_different_message_id_sends_twice(self):
        transport = MockTransport(ok_response(), ok_response())
        adapter = wc.WeChatChannelAdapter(transport=transport)
        adapter.send({'marker': wc.MARKER, 'target': 'chat-test-1', 'message_id': 'a', 'text': 'x'})
        adapter.send({'marker': wc.MARKER, 'target': 'chat-test-1', 'message_id': 'b', 'text': 'x'})
        self.assertEqual(len(transport.calls), 2)

    def _payload(self, message_id):
        return {'marker': wc.MARKER, 'target': 'chat-test-1',
                'message_id': message_id, 'text': 'x'}

    def test_timeout_then_success_retries_transport(self):
        transport = MockTransport(
            {'status': None, 'error_type': 'timeout', 'transport': 'mock'},
            ok_response(),
        )
        adapter = wc.WeChatChannelAdapter(transport=transport)
        payload = self._payload('retry-timeout')
        first = adapter.send(payload)
        second = adapter.send(payload)
        self.assertEqual(first['error_type'], 'TIMEOUT')
        self.assertEqual(first['classification'], 'RETRYABLE')
        self.assertEqual(second['outcome'], 'SUCCESS')
        self.assertEqual(len(transport.calls), 2)
        self.assertNotIn('idempotent_replay', second)

    def test_rate_limited_then_success_retries_transport(self):
        transport = MockTransport(
            {'status': 429, 'body': {}, 'transport': 'mock'}, ok_response(),
        )
        adapter = wc.WeChatChannelAdapter(transport=transport)
        payload = self._payload('retry-429')
        first = adapter.send(payload)
        second = adapter.send(payload)
        self.assertEqual(first['error_type'], 'RATE_LIMITED')
        self.assertEqual(second['outcome'], 'SUCCESS')
        self.assertEqual(len(transport.calls), 2)

    def test_success_after_failure_is_cached_for_zero_network_replay(self):
        transport = MockTransport(
            {'status': None, 'error_type': 'timeout', 'transport': 'mock'},
            ok_response(), ok_response(),
        )
        adapter = wc.WeChatChannelAdapter(transport=transport)
        payload = self._payload('retry-then-replay')
        self.assertEqual(adapter.send(payload)['outcome'], 'FAILURE')
        self.assertEqual(adapter.send(payload)['outcome'], 'SUCCESS')
        self.assertEqual(len(transport.calls), 2)
        third = adapter.send(payload)
        self.assertEqual(third['outcome'], 'SUCCESS')
        self.assertTrue(third['idempotent_replay'])
        self.assertEqual(third['network_requests'], 0)
        self.assertEqual(len(transport.calls), 2)

    def test_transport_exception_not_cached(self):
        transport = MockTransport(TimeoutError('boom'), ok_response())
        adapter = wc.WeChatChannelAdapter(transport=transport)
        payload = self._payload('retry-exception')
        first = adapter.send(payload)
        second = adapter.send(payload)
        self.assertEqual(first['error_type'], 'TIMEOUT')
        self.assertEqual(second['outcome'], 'SUCCESS')
        self.assertEqual(len(transport.calls), 2)
        self.assertNotIn('idempotent_replay', second)

    def test_retryable_unknown_and_permanent_results_are_not_cached(self):
        cases = [
            ('retryable-5xx', {'status': 503, 'body': {}, 'transport': 'mock'}, 'SERVER_ERROR'),
            ('retryable-errcode', ok_response(body={'errcode': -1, 'errmsg': 'busy'}),
             'WECHAT_API_RETRYABLE'),
            ('unknown', {'status': None, 'error_type': 'mystery', 'transport': 'mock'},
             'UNKNOWN_OUTCOME'),
            ('permanent', {'status': 403, 'body': {}, 'transport': 'mock'},
             'PERMANENT_FAILURE'),
        ]
        for message_id, response, error_type in cases:
            with self.subTest(message_id=message_id):
                transport = MockTransport(response, ok_response())
                adapter = wc.WeChatChannelAdapter(transport=transport)
                payload = self._payload(message_id)
                first = adapter.send(payload)
                second = adapter.send(payload)
                self.assertEqual(first['error_type'], error_type)
                self.assertEqual(second['outcome'], 'SUCCESS')
                self.assertEqual(len(transport.calls), 2)

    def test_ledger_records_success_only(self):
        ledger = wc.IdempotencyLedger()
        failing = wc.WeChatChannelAdapter(transport=MockTransport(
            {'status': None, 'error_type': 'timeout', 'transport': 'mock'}), ledger=ledger)
        failing.send(self._payload('ledger-only-success'))
        self.assertIsNone(ledger.check('ledger-only-success'))
        succeeding = wc.WeChatChannelAdapter(
            transport=MockTransport(ok_response()), ledger=ledger)
        succeeding.send(self._payload('ledger-only-success'))
        self.assertEqual(ledger.check('ledger-only-success')['outcome'], 'SUCCESS')

    def test_at_least_once_semantics_documented(self):
        first = wc.WeChatChannelAdapter(transport=MockTransport(ok_response()))
        first.send({'marker': wc.MARKER, 'target': 'chat-test-1', 'message_id': 'r', 'text': 'x'})
        second_transport = MockTransport(ok_response())
        second = wc.WeChatChannelAdapter(transport=second_transport)
        second.send({'marker': wc.MARKER, 'target': 'chat-test-1', 'message_id': 'r', 'text': 'x'})
        self.assertEqual(len(second_transport.calls), 1)


class RedactionTests(EnvTestCase):
    def test_credential_never_in_diagnostics_or_text(self):
        transport = MockTransport(ok_response())
        adapter = wc.WeChatChannelAdapter(transport=transport)
        result = adapter.send({'marker': wc.MARKER, 'target': 'chat-test-1',
                               'message_id': 'redact-1', 'text': 'x'})
        blob = json.dumps(result, ensure_ascii=False)
        self.assertNotIn(FAKE_WEBHOOK, blob)
        self.assertNotIn('FAKE-TEST-ONLY-KEY', blob)
        self.assertNotIn(FAKE_SECRET, blob)

    def test_redact_masks_url_token_email_phone_and_secret_keys(self):
        payload = {
            'webhook': FAKE_WEBHOOK,
            'token': 'abc123def456ghi789jkl012',
            'note': 'contact ops@example.com or 13800138000 at '
                    'https://qyapi.weixin.qq.com/hook?key=SUPERSECRET',
            'status': 200,
        }
        scrubbed = wc.redact(payload)
        blob = json.dumps(scrubbed, ensure_ascii=False)
        self.assertNotIn('SUPERSECRET', blob)
        self.assertNotIn('ops@example.com', blob)
        self.assertNotIn('13800138000', blob)
        self.assertNotIn('abc123def456ghi789jkl012', blob)
        self.assertEqual(scrubbed['webhook'], '***REDACTED***')
        self.assertEqual(scrubbed['status'], 200)

    def test_render_message_has_no_investment_advice_and_marks_test_only(self):
        adapter = wc.WeChatChannelAdapter()
        rendered = adapter.render_message(sample_event(), config={'target': 'chat-test-1'})
        self.assertIn('TEST ONLY', rendered['text'])
        self.assertIn('事件ID：evt-test-1', rendered['text'])
        for phrase in wc._FORBIDDEN_PHRASES:
            self.assertNotIn(phrase, rendered['text'])

    def test_real_chinese_forbidden_phrases_are_not_mojibake(self):
        for phrase in ('必涨', '必跌', '稳赚', '必赚', '包赚', '保证收益'):
            self.assertIn(phrase, wc._FORBIDDEN_PHRASES)
            self.assertTrue(all('\u4e00' <= ch <= '\u9fff' for ch in phrase))

    def test_render_rejects_each_real_chinese_forbidden_phrase(self):
        adapter = wc.WeChatChannelAdapter()
        for phrase in ('必涨', '稳赚', '保证收益'):
            with self.subTest(phrase=phrase):
                with self.assertRaises(wc.WeChatChannelError):
                    adapter.render_message(sample_event(title='TEST ONLY ' + phrase),
                                           config={'target': 'chat-test-1'})


class AuditIntegrationTests(EnvTestCase):
    def setUp(self):
        super().setUp()
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / 'audit.sqlite3'
        self.conn = rt.connect(self.path)
        self.addCleanup(self.conn.close)
        rt.migrate(self.conn)
        re.migrate_v2(self.conn)

    def _enqueue(self, message_id):
        result = re.ingest(self.conn, sample(source_event_id='audit-' + message_id), now=FIXED_NOW)
        event_id = result.event_id
        payload = json.dumps({'marker': wc.MARKER, 'message_id': message_id,
                              'target': 'chat-test-1', 'text': 'x'})
        self.conn.execute('''INSERT INTO realtime_outbox
            (message_id, event_id, channel, dedupe_key, payload_version, payload,
             status, created_at, updated_at)
            VALUES (?,?,?,?,?,?,?,?,?)''',
            (message_id, event_id, wc.CHANNEL_NAME, 'dedupe-' + message_id,
             '1', payload, 'SENDING', FIXED_NOW, FIXED_NOW))
        self.conn.commit()

    def test_success_result_written_to_existing_audit(self):
        self._enqueue('audit-1')
        response = ok_response(body={'errcode': 0, 'errmsg': 'ok',
                                     'msgid': 'provider-abc-123'})
        adapter = wc.WeChatChannelAdapter(transport=MockTransport(response))
        result = adapter.send({'marker': wc.MARKER, 'target': 'chat-test-1',
                               'message_id': 'audit-1', 'text': 'x'})
        target = wc.record_wechat_delivery(self.conn, 'audit-1', result)
        self.assertEqual(target, 'SENT')
        row = self.conn.execute('''SELECT outcome, provider_message_id, response_diagnostics
            FROM realtime_delivery_attempts WHERE message_id='audit-1' ''').fetchone()
        self.assertEqual(row['outcome'], 'SUCCESS')
        self.assertEqual(row['provider_message_id'], 'provider-abc-123')
        self.assertNotIn(FAKE_WEBHOOK, row['response_diagnostics'] or '')

    def test_unknown_result_never_moves_to_success(self):
        self._enqueue('audit-2')
        adapter = wc.WeChatChannelAdapter(
            transport=MockTransport({'status': None, 'error_type': 'mystery', 'transport': 'mock'}))
        result = adapter.send({'marker': wc.MARKER, 'target': 'chat-test-1',
                               'message_id': 'audit-2', 'text': 'x'})
        target = wc.record_wechat_delivery(self.conn, 'audit-2', result)
        self.assertNotIn(target, ('SENT', 'DELIVERED'))
        row = self.conn.execute('''SELECT outcome FROM realtime_delivery_attempts
            WHERE message_id='audit-2' ''').fetchone()
        self.assertEqual(row['outcome'], 'UNKNOWN_OUTCOME')


class ConfigTests(EnvTestCase):
    def test_validate_configuration_true_when_all_present(self):
        adapter = wc.WeChatChannelAdapter(transport=MockTransport())
        self.assertTrue(adapter.validate_configuration())

    def test_validate_requires_whitelist(self):
        self.set_env(targets=None)
        adapter = wc.WeChatChannelAdapter(transport=MockTransport())
        self.assertFalse(adapter.validate_configuration())

    def test_no_credential_in_instance_repr(self):
        adapter = wc.WeChatChannelAdapter(transport=MockTransport())
        self.assertNotIn(FAKE_SECRET, repr(adapter))
        self.assertNotIn(FAKE_WEBHOOK, repr(adapter))

    def test_no_env_injection_parameter(self):
        params = inspect.signature(wc.WeChatChannelAdapter).parameters
        self.assertNotIn('env', params)

    def test_no_credential_in_attributes_defaults_or_closures(self):
        adapter = wc.WeChatChannelAdapter(transport=MockTransport())
        self.assertFalse(any(FAKE_WEBHOOK in s or FAKE_SECRET in s
                             for s in object_strings(vars(adapter))))
        for value in vars(adapter).values():
            if callable(value):
                for cell in (getattr(value, '__closure__', None) or ()):
                    try:
                        content = str(cell.cell_contents)
                    except ValueError:
                        continue
                    self.assertNotIn(FAKE_WEBHOOK, content)
                    self.assertNotIn(FAKE_SECRET, content)
        serialized = json.dumps({k: type(v).__name__ for k, v in vars(adapter).items()},
                                ensure_ascii=False)
        self.assertNotIn(FAKE_WEBHOOK, serialized)
        self.assertNotIn(FAKE_SECRET, serialized)

    def test_credential_read_at_send_time_not_stored(self):
        def stateless_transport(url, payload, headers, timeout):
            return ok_response()

        adapter = wc.WeChatChannelAdapter(transport=stateless_transport)
        result = adapter.send({'marker': wc.MARKER, 'target': 'chat-test-1',
                               'message_id': 'time-1', 'text': 'x'})
        self.assertEqual(result['outcome'], 'SUCCESS')
        self.assertFalse(any(FAKE_WEBHOOK in s or FAKE_SECRET in s
                             for s in object_strings(vars(adapter))))

    def test_next_retry_at_bounded(self):
        adapter = wc.WeChatChannelAdapter()
        value = adapter.next_retry_at(99, now=FIXED_NOW)
        self.assertTrue(value.startswith('2026-12-03T13:00:00'))


class FakeHTTPResponse:
    """Deterministic, in-memory HTTP response for the mocked HTTPS transport."""

    def __init__(self, status=200, body=b'{"errcode":0,"errmsg":"ok"}', headers=None):
        self.status = status
        self.code = status
        self._body = body
        self._headers = headers or {}
        self.read_calls = []

    def getheader(self, name, default=None):
        return self._headers.get(name, default)

    def read(self, size=None):
        self.read_calls.append(size)
        if size is None:
            return self._body
        return self._body[:size]


class FakeHTTPSConnection:
    """Connection double: records the request, never opens a socket."""

    def __init__(self, response=None, error=None):
        self.response = response
        self.error = error
        self.requests = []
        self.close_calls = 0

    def request(self, method, target, body=None, headers=None):
        self.requests.append({'method': method, 'target': target,
                              'body': body, 'headers': dict(headers or {})})
        if self.error is not None:
            raise self.error

    def getresponse(self):
        if self.error is not None:
            raise self.error
        return self.response

    def close(self):
        self.close_calls += 1


class HttpsTransportTests(EnvTestCase):
    """Production HTTPS transport, fully mocked at the connection layer."""

    def _patch_connection(self, *connections):
        factory = mock.Mock(side_effect=list(connections))
        patcher = mock.patch.object(wc, '_new_https_connection', factory)
        patcher.start()
        self.addCleanup(patcher.stop)
        return factory

    def _payload(self, message_id='https-1'):
        return {'marker': wc.MARKER, 'target': 'chat-test-1',
                'message_id': message_id, 'text': 'x'}

    def test_default_adapter_never_opens_network(self):
        factory = self._patch_connection(FakeHTTPSConnection(FakeHTTPResponse()))
        adapter = wc.WeChatChannelAdapter()
        result = adapter.send(self._payload())
        self.assertEqual(result['error_type'], 'TRANSPORT_UNAVAILABLE')
        self.assertEqual(factory.call_count, 0)

    def test_opt_in_flag_validation(self):
        with self.assertRaises(wc.WeChatChannelError):
            wc.WeChatChannelAdapter(use_https_transport='yes')
        with self.assertRaises(wc.WeChatChannelError):
            wc.WeChatChannelAdapter(transport=MockTransport(), use_https_transport=True)

    def test_https_success_posts_exact_request_and_maps_result(self):
        conn = FakeHTTPSConnection(FakeHTTPResponse())
        factory = self._patch_connection(conn)
        adapter = wc.WeChatChannelAdapter(use_https_transport=True)
        result = adapter.send(self._payload('https-success'))
        self.assertEqual(result['outcome'], 'SUCCESS')
        self.assertEqual(result['network_requests'], 1)
        self.assertEqual(factory.call_count, 1)
        args, kwargs = factory.call_args
        self.assertEqual(args, (wc._WECHAT_HTTPS_HOST, 443))
        self.assertEqual(kwargs['timeout'], 10.0)
        context = kwargs['context']
        self.assertTrue(context.check_hostname)
        self.assertEqual(context.verify_mode, wc.ssl.CERT_REQUIRED)
        self.assertEqual(len(conn.requests), 1)
        request = conn.requests[0]
        self.assertEqual(request['method'], 'POST')
        self.assertTrue(request['target'].startswith('/cgi-bin/webhook/send?key='))
        self.assertIsInstance(request['body'], bytes)
        self.assertIn('"content":"x"', request['body'].decode('utf-8'))
        self.assertEqual(request['headers']['Idempotency-Key'], 'https-success')
        self.assertEqual(request['headers']['Content-Type'], 'application/json')
        blob = json.dumps(result, ensure_ascii=False)
        self.assertNotIn('FAKE-TEST-ONLY-KEY', blob)
        self.assertNotIn('errmsg', blob)
        self.assertEqual(conn.close_calls, 1)

    def test_non_wechat_urls_are_rejected_before_connection(self):
        factory = self._patch_connection()
        body = wc.build_wire_body('x')
        headers = {'Content-Type': 'application/json'}
        bad_urls = [
            'http://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=abc',
            'https://evil.example/cgi-bin/webhook/send?key=abc',
            'https://qyapi.weixin.qq.com.evil.example/cgi-bin/webhook/send?key=abc',
            'https://qyapi.weixin.qq.com/cgi-bin/other?key=abc',
            'https://qyapi.weixin.qq.com/cgi-bin/webhook/send',
            'https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=abc&x=1',
            'https://qyapi.weixin.qq.com:8443/cgi-bin/webhook/send?key=abc',
            'https://user:pass@qyapi.weixin.qq.com/cgi-bin/webhook/send?key=abc',
            'https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=abc#frag',
        ]
        for url in bad_urls:
            with self.subTest(url=url):
                factory.reset_mock()
                result = wc.wecom_https_transport(url, body, headers, 5)
                self.assertEqual(result['error_type'], 'URL_REJECTED')
                self.assertEqual(factory.call_count, 0)

    def test_redirect_is_not_followed(self):
        conn = FakeHTTPSConnection(FakeHTTPResponse(
            status=302, headers={'Location': 'https://evil.example/steal'},
            body=b''))
        factory = self._patch_connection(conn)
        result = wc.wecom_https_transport(FAKE_WEBHOOK, wc.build_wire_body('x'), {}, 5)
        self.assertEqual(result['status'], 302)
        mapped = wc.WeChatChannelAdapter()._from_transport(result)
        self.assertNotEqual(mapped['outcome'], 'SUCCESS')
        self.assertEqual(factory.call_count, 1)
        self.assertEqual(len(conn.requests), 1)
        self.assertNotIn('evil.example', json.dumps(result, ensure_ascii=False))

    def test_timeout_and_network_error_classified_without_exception_text(self):
        for error, expected_type in (
            (wc.socket.timeout('SECRET_TIMEOUT_DETAIL'), 'timeout'),
            (OSError('SECRET_NETWORK_DETAIL'), 'network_error'),
        ):
            with self.subTest(expected_type=expected_type):
                factory = self._patch_connection(FakeHTTPSConnection(error=error))
                result = wc.wecom_https_transport(FAKE_WEBHOOK, wc.build_wire_body('x'), {}, 5)
                self.assertEqual(result['error_type'], expected_type)
                self.assertEqual(result['network_requests'], 1)
                mapped = wc.WeChatChannelAdapter()._from_transport(result)
                self.assertEqual(mapped['classification'], 'RETRYABLE')
                self.assertNotIn('SECRET_', json.dumps(mapped, ensure_ascii=False))
                self.assertEqual(factory.call_count, 1)

    def test_response_size_cap(self):
        huge = b'x' * (wc._HTTPS_MAX_RESPONSE_BYTES + 10)
        for response in (
            FakeHTTPResponse(status=200, headers={'Content-Length': '999999'}),
            FakeHTTPResponse(status=200, body=huge),
        ):
            with self.subTest(headers=response._headers):
                self._patch_connection(FakeHTTPSConnection(response))
                result = wc.wecom_https_transport(FAKE_WEBHOOK, wc.build_wire_body('x'), {}, 5)
                self.assertEqual(result['error_type'], 'BODY_TOO_LARGE')
                mapped = wc.WeChatChannelAdapter()._from_transport(result)
                self.assertNotEqual(mapped['outcome'], 'SUCCESS')
                for size in response.read_calls:
                    self.assertLessEqual(size, wc._HTTPS_MAX_RESPONSE_BYTES + 1)

    def test_gates_block_before_https_connection(self):
        factory = self._patch_connection(
            *[FakeHTTPSConnection(FakeHTTPResponse()) for _ in range(4)])
        adapter = wc.WeChatChannelAdapter(use_https_transport=True)
        denied = [
            ({'enabled': False}, self._payload('gate-off')),
            ({'targets': 'other-group'}, self._payload('gate-target')),
            ({}, {'marker': 'NOT TEST', 'target': 'chat-test-1',
                  'message_id': 'gate-marker', 'text': 'x'}),
        ]
        for overrides, payload in denied:
            with self.subTest(message_id=payload.get('message_id')):
                self.set_env(**overrides)
                result = adapter.send(payload)
                self.assertEqual(result['outcome'], 'FAILURE')
                self.assertEqual(result['network_requests'], 0)
        self.assertEqual(factory.call_count, 0)
        self.set_env()
        result = adapter.send(self._payload('gate-open'))
        self.assertEqual(result['outcome'], 'SUCCESS')
        self.assertEqual(factory.call_count, 1)

    def test_https_failure_then_success_retries_connection(self):
        factory = self._patch_connection(
            FakeHTTPSConnection(FakeHTTPResponse(status=503, body=b'{}')),
            FakeHTTPSConnection(FakeHTTPResponse(status=200, body=b'{"errcode":0}')),
        )
        adapter = wc.WeChatChannelAdapter(use_https_transport=True)
        payload = self._payload('https-retry')
        first = adapter.send(payload)
        second = adapter.send(payload)
        self.assertEqual(first['error_type'], 'SERVER_ERROR')
        self.assertEqual(second['outcome'], 'SUCCESS')
        self.assertEqual(factory.call_count, 2)


if __name__ == '__main__':
    unittest.main()
