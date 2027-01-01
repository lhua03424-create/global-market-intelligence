"""TEST ONLY: stage eight controlled online verification.

Every probe uses an injected transport or none at all. There is NO network,
NO OpenAI and NO external message. Observations go to a temporary JSONL file.
The point is to prove default-deny, one-request budget, no auto-retry, honest
classification and redaction -- not to contact any source.
"""
import json
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

from market_intelligence import controlled_online as co

NOW = '2026-12-08T21:00:00+00:00'
SRC = 'FED'
EP = 'https://example.invalid/feed?key=SECRET-KEY-12345'
EP2 = 'https://example.invalid/calendar?key=ANOTHER-SECRET'


def auth(*sources, enabled=True, ref='pachat-203'):
    return co.OnlineAuthorization(enabled=enabled, ref=ref,
                                  scope=frozenset(sources))


def transport_factory(responses):
    """Deterministic transport: pops a response or raises the given exception."""
    calls = []

    def transport(request):
        calls.append(dict(request))
        item = responses.pop(0) if responses else {'status_code': 200, 'body': 'ok'}
        if isinstance(item, BaseException):
            raise item
        return item
    return transport, calls


class AuthorizationTests(unittest.TestCase):
    def test_default_authorization_denies_everything(self):
        runner = co.ControlledOnlineRunner(clock=lambda: NOW)
        result = runner.probe(SRC, EP)
        self.assertEqual(result['classification'], co.BLOCKED)
        self.assertEqual(result['reason'], 'not_authorized')
        self.assertEqual(runner.transport_calls, 0)

    def test_disabled_authorization_denies(self):
        runner = co.ControlledOnlineRunner(authorization=auth(SRC, enabled=False),
                                           transport=lambda r: {'status_code': 200},
                                           clock=lambda: NOW)
        result = runner.probe(SRC, EP)
        self.assertEqual(result['classification'], co.BLOCKED)
        self.assertEqual(runner.transport_calls, 0)

    def test_empty_ref_denies_even_when_enabled(self):
        runner = co.ControlledOnlineRunner(authorization=auth(SRC, ref=''),
                                           transport=lambda r: {'status_code': 200},
                                           clock=lambda: NOW)
        self.assertEqual(runner.probe(SRC, EP)['classification'], co.BLOCKED)

    def test_source_out_of_scope_denies(self):
        runner = co.ControlledOnlineRunner(authorization=auth('ECB'),
                                           transport=lambda r: {'status_code': 200},
                                           clock=lambda: NOW)
        self.assertEqual(runner.probe(SRC, EP)['classification'], co.BLOCKED)
        self.assertEqual(runner.transport_calls, 0)

    def test_no_transport_is_zero_network(self):
        runner = co.ControlledOnlineRunner(authorization=auth(SRC), clock=lambda: NOW)
        result = runner.probe(SRC, EP)
        self.assertEqual(result['classification'], co.TRANSPORT_UNAVAILABLE)
        self.assertEqual(runner.transport_calls, 0)

    def test_authorization_from_env_reads_flag_and_ref_only(self):
        values = {'ONLINE_VERIFICATION_ENABLED': 'true',
                  'ONLINE_VERIFICATION_REF': 'pachat-203'}
        authorization = co.authorization_from_env(
            scope=frozenset({SRC}), getenv=lambda k, d: values.get(k, d))
        self.assertTrue(authorization.active)
        self.assertTrue(authorization.covers(SRC))
        self.assertFalse(authorization.covers('ECB'))


class BudgetAndRetryTests(unittest.TestCase):
    def test_success_then_second_probe_is_budget_exhausted(self):
        transport, calls = transport_factory([
            {'status_code': 200, 'body': 'ok'},
            {'status_code': 200, 'body': 'ok'},
        ])
        runner = co.ControlledOnlineRunner(authorization=auth(SRC), transport=transport,
                                           test_only=True, clock=lambda: NOW)
        self.assertEqual(runner.probe(SRC, EP)['classification'], co.SUCCESS)
        second = runner.probe(SRC, EP)
        self.assertEqual(second['classification'], co.BUDGET_EXHAUSTED)
        self.assertEqual(runner.transport_calls, 1)
        self.assertEqual(len(calls), 1)

    def test_failure_never_auto_retries(self):
        transport, _ = transport_factory([
            {'status_code': 503, 'body': 'down'},
            {'status_code': 200, 'body': 'ok'},
        ])
        runner = co.ControlledOnlineRunner(authorization=auth(SRC), transport=transport,
                                           test_only=True, clock=lambda: NOW)
        self.assertEqual(runner.probe(SRC, EP)['classification'], co.UNKNOWN)
        # Second call hits budget, not a retry, so no second success is fetched.
        self.assertEqual(runner.probe(SRC, EP)['classification'], co.BUDGET_EXHAUSTED)
        self.assertEqual(runner.transport_calls, 1)

    def test_different_endpoint_gets_its_own_budget(self):
        transport, _ = transport_factory([
            {'status_code': 200, 'body': 'a'},
            {'status_code': 200, 'body': 'b'},
        ])
        runner = co.ControlledOnlineRunner(authorization=auth(SRC), transport=transport,
                                           test_only=True, clock=lambda: NOW)
        self.assertEqual(runner.probe(SRC, EP)['classification'], co.SUCCESS)
        self.assertEqual(runner.probe(SRC, EP2)['classification'], co.SUCCESS)
        self.assertEqual(runner.transport_calls, 2)


class StopConditionTests(unittest.TestCase):
    def _runner(self, responses):
        transport, _ = transport_factory(responses)
        return co.ControlledOnlineRunner(authorization=auth(SRC), transport=transport,
                                         test_only=True, clock=lambda: NOW)

    def test_403_stops_source(self):
        runner = self._runner([{'status_code': 403, 'body': 'forbidden'}])
        result = runner.probe(SRC, EP)
        self.assertEqual(result['classification'], 'FORBIDDEN_403')
        self.assertTrue(result['stopped'])
        self.assertTrue(runner.is_stopped(SRC))
        self.assertEqual(runner.probe(SRC, EP2)['classification'], co.SOURCE_STOPPED)
        self.assertEqual(runner.transport_calls, 1)

    def test_429_stops_source_with_backoff_recorded(self):
        runner = self._runner([{'status_code': 429, 'body': 'slow down'}])
        result = runner.probe(SRC, EP)
        self.assertEqual(result['classification'], 'RATE_LIMITED_429')
        self.assertTrue(result['stopped'])
        obs = runner.observations()[0]
        self.assertEqual(obs['classification'], 'RATE_LIMITED_429')
        self.assertGreaterEqual(obs['consecutive_failures'], 1)

    def test_tls_error_stops_source(self):
        runner = self._runner([OSError('ssl certificate problem')])
        result = runner.probe(SRC, EP)
        self.assertEqual(result['classification'], 'TLS_ERROR')
        self.assertTrue(result['stopped'])

    def test_timeout_stops_source(self):
        runner = self._runner([TimeoutError('timed out')])
        result = runner.probe(SRC, EP)
        self.assertEqual(result['classification'], 'TIMEOUT')
        self.assertTrue(result['stopped'])

    def test_template_anomaly_stops_source(self):
        runner = self._runner([{'status_code': 200, 'body': 'unexpected layout'}])
        result = runner.probe(SRC, EP, template_validator=lambda body: False)
        self.assertEqual(result['classification'], 'TEMPLATE_ANOMALY')
        self.assertTrue(result['stopped'])

    def test_generic_transport_error_is_unknown_not_success(self):
        runner = self._runner([RuntimeError('boom')])
        result = runner.probe(SRC, EP)
        self.assertEqual(result['classification'], co.UNKNOWN)
        self.assertFalse(result['stopped'])

    def test_one_source_failure_does_not_stop_another(self):
        transport, _ = transport_factory([
            {'status_code': 403, 'body': 'no'},
            {'status_code': 200, 'body': 'ok'},
        ])
        runner = co.ControlledOnlineRunner(authorization=auth(SRC, 'ECB'),
                                           transport=transport, test_only=True,
                                           clock=lambda: NOW)
        runner.probe(SRC, EP)
        self.assertEqual(runner.probe('ECB', EP2)['classification'], co.SUCCESS)
        self.assertEqual(runner.transport_calls, 2)


class ObservationAndRedactionTests(unittest.TestCase):
    def test_observation_has_all_eight_metrics(self):
        obs = co.Observation(source_id=SRC, endpoint=EP, observed_at=NOW,
                             request_count=2, success_count=1,
                             consecutive_failures=1, backoff='30s',
                             publish_time=NOW, discovery_time=NOW, push_time=NOW,
                             p0_p1_false_positives=0, p0_p1_missed=0,
                             p0_p1_duplicates=0, template_changes=1,
                             outbox_backlog=3, restart_recovery='ok',
                             db_growth='+1MiB', backup_recovery='ok',
                             classification=co.SUCCESS)
        with tempfile.TemporaryDirectory() as tmp:
            runner = co.ControlledOnlineRunner(store_path=str(Path(tmp) / 'obs.jsonl'))
            record = runner.record_observation(obs)
            for key in ('request_count', 'success_rate', 'consecutive_failures',
                        'backoff', 'publish_time', 'discovery_time', 'push_time',
                        'p0_p1_false_positives', 'p0_p1_missed', 'p0_p1_duplicates',
                        'template_changes', 'outbox_backlog', 'restart_recovery',
                        'db_growth', 'backup_recovery'):
                self.assertIn(key, record)
            self.assertEqual(record['success_rate'], 0.5)

    def test_redaction_removes_key_and_sensitive_fields(self):
        raw = {'url': 'https://x?key=SECRET', 'webhook': 'http://w', 'key': 'SECRET',
               'secret': 'abc', 'headers': {'Authorization': 'Bearer x'},
               'body': 'raw body', 'source_id': SRC, 'note': 'call key=TOPSECRET done'}
        cleaned = co.redact(raw)
        blob = json.dumps(cleaned, ensure_ascii=False)
        for leak in ('SECRET', 'SECRET-KEY', 'TOPSECRET', 'raw body', 'Bearer'):
            self.assertNotIn(leak, blob)
        self.assertIn(SRC, blob)
        self.assertIn('***REDACTED***', blob)

    def test_result_never_leaks_endpoint_or_secret(self):
        transport, _ = transport_factory([{'status_code': 200, 'body': 'ok'}])
        with tempfile.TemporaryDirectory() as tmp:
            runner = co.ControlledOnlineRunner(authorization=auth(SRC),
                                               transport=transport,
                                               store_path=str(Path(tmp) / 'obs.jsonl'),
                                               clock=lambda: NOW)
            result = runner.probe(SRC, EP)
            blob = json.dumps(result, ensure_ascii=False)
            self.assertNotIn('SECRET-KEY-12345', blob)
            self.assertNotIn('example.invalid', blob)
            self.assertNotIn('/feed', blob)

    def test_observation_log_survives_restart(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = str(Path(tmp) / 'obs.jsonl')
            first = co.ControlledOnlineRunner(authorization=auth(SRC),
                                              store_path=path, clock=lambda: NOW)
            transport, _ = transport_factory([{'status_code': 200, 'body': 'ok'}])
            first._transport = transport
            first.probe(SRC, EP)
            second = co.ControlledOnlineRunner(authorization=auth(SRC),
                                               store_path=path, clock=lambda: NOW)
            records = second.observations()
            self.assertEqual(len(records), 1)
            self.assertEqual(records[0]['classification'], co.SUCCESS)
            self.assertNotIn('SECRET-KEY-12345', json.dumps(records))

    def test_probe_result_has_marker(self):
        transport, _ = transport_factory([{'status_code': 200, 'body': 'ok'}])
        runner = co.ControlledOnlineRunner(authorization=auth(SRC),
                                           transport=transport, test_only=True,
                                           clock=lambda: NOW)
        self.assertEqual(runner.probe(SRC, EP)['marker'], co.MARKER)


class ReworkOneTests(unittest.TestCase):
    """#211: endpoint/path credentials, restart state, log lock, template stop."""

    def test_endpoint_never_reaches_disk_even_with_path_and_upper_key(self):
        endpoint = 'https://example.invalid/bot123456:SECRET-TOKEN/send?KEY=UPPER-SECRET&x=1'
        transport, _ = transport_factory([{'status_code': 200, 'body': 'ok'}])
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'obs.jsonl'
            runner = co.ControlledOnlineRunner(authorization=auth(SRC),
                                               transport=transport,
                                               store_path=str(path),
                                               clock=lambda: NOW)
            self.assertEqual(runner.probe(SRC, endpoint)['classification'], co.SUCCESS)
            blob = path.read_text(encoding='utf-8')
            for leak in ('example.invalid', 'bot123456', 'SECRET-TOKEN',
                         'UPPER-SECRET', '/send', 'KEY='):
                self.assertNotIn(leak, blob)
            record = json.loads(blob.strip().splitlines()[0])
            self.assertNotIn('endpoint', record)
            self.assertEqual(len(record['endpoint_ref']), 12)
            state_blob = (Path(tmp) / 'obs.jsonl.state.json').read_text(encoding='utf-8')
            self.assertNotIn('example.invalid', state_blob)
            self.assertNotIn('SECRET-TOKEN', state_blob)

    def test_redaction_masks_uppercase_pairs_and_drops_endpoint_fields(self):
        cleaned = co.redact({
            'endpoint': 'https://example.invalid/x?key=1',
            'uri': 'https://example.invalid/y',
            'note': 'call KEY=TOPSECRET and Token=abc123 done',
            'nested': [{'url': 'https://a.b/c'}],
        })
        blob = json.dumps(cleaned, ensure_ascii=False)
        self.assertNotIn('endpoint', cleaned)
        self.assertNotIn('uri', cleaned)
        for leak in ('example.invalid', 'TOPSECRET', 'abc123', 'a.b'):
            self.assertNotIn(leak, blob)
        self.assertIn('***REDACTED***', blob)

    def test_budget_and_stop_state_survive_restart(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = str(Path(tmp) / 'obs.jsonl')
            transport, _ = transport_factory([
                {'status_code': 200, 'body': 'ok'},
                {'status_code': 403, 'body': 'no'},
            ])
            first = co.ControlledOnlineRunner(authorization=auth(SRC, 'ECB'),
                                              transport=transport,
                                              store_path=path, clock=lambda: NOW)
            self.assertEqual(first.probe(SRC, EP)['classification'], co.SUCCESS)
            self.assertEqual(first.probe('ECB', EP2)['classification'], 'FORBIDDEN_403')
            self.assertTrue(first.is_stopped('ECB'))

            second_transport, second_calls = transport_factory([
                {'status_code': 200, 'body': 'ok'},
                {'status_code': 200, 'body': 'ok'},
            ])
            second = co.ControlledOnlineRunner(authorization=auth(SRC, 'ECB'),
                                               transport=second_transport,
                                               store_path=path, clock=lambda: NOW)
            # The spent budget and the stopped source both survive the restart.
            self.assertEqual(second.probe(SRC, EP)['classification'], co.BUDGET_EXHAUSTED)
            self.assertEqual(second.probe('ECB', EP2)['classification'], co.SOURCE_STOPPED)
            self.assertEqual(second.transport_calls, 0)
            self.assertEqual(second_calls, [])
            self.assertEqual(second.call_count(SRC, EP), 1)

    def test_logging_budget_and_stop_do_not_deadlock(self):
        with tempfile.TemporaryDirectory() as tmp:
            transport, _ = transport_factory([
                {'status_code': 200, 'body': 'ok'},
                {'status_code': 403, 'body': 'no'},
            ])
            runner = co.ControlledOnlineRunner(authorization=auth(SRC),
                                               transport=transport,
                                               store_path=str(Path(tmp) / 'obs.jsonl'),
                                               clock=lambda: NOW)
            seen = []

            def run():
                seen.append(runner.probe(SRC, EP)['classification'])
                seen.append(runner.probe(SRC, EP)['classification'])
                seen.append(runner.probe(SRC, EP2)['classification'])
                seen.append(runner.probe(SRC, EP2)['classification'])

            thread = threading.Thread(target=run, daemon=True)
            thread.start()
            thread.join(timeout=5)
            self.assertFalse(thread.is_alive(), 'probe deadlocked on its own log lock')
            self.assertEqual(seen, [co.SUCCESS, co.BUDGET_EXHAUSTED,
                                    'FORBIDDEN_403', co.SOURCE_STOPPED])

    def test_template_changed_is_anomaly_and_stops_source(self):
        transport, _ = transport_factory([
            {'status_code': 200, 'body': 'layout v2', 'template_changed': True},
            {'status_code': 200, 'body': 'ok'},
        ])
        with tempfile.TemporaryDirectory() as tmp:
            runner = co.ControlledOnlineRunner(authorization=auth(SRC),
                                               transport=transport,
                                               store_path=str(Path(tmp) / 'obs.jsonl'),
                                               clock=lambda: NOW)
            result = runner.probe(SRC, EP, template_validator=lambda body: True)
            self.assertEqual(result['classification'], 'TEMPLATE_ANOMALY')
            self.assertEqual(result['reason'], 'template_changed')
            self.assertTrue(result['stopped'])
            self.assertTrue(runner.is_stopped(SRC))
            self.assertEqual(runner.probe(SRC, EP2)['classification'], co.SOURCE_STOPPED)
            self.assertEqual(runner.transport_calls, 1)
            record = runner.observations()[0]
            self.assertEqual(record['template_changes'], 1)

    def test_mid_run_read_does_not_double_count(self):
        transport, _ = transport_factory([
            {'status_code': 200, 'body': 'ok'},
            {'status_code': 200, 'body': 'ok'},
        ])
        with tempfile.TemporaryDirectory() as tmp:
            runner = co.ControlledOnlineRunner(authorization=auth(SRC),
                                               transport=transport,
                                               store_path=str(Path(tmp) / 'obs.jsonl'),
                                               clock=lambda: NOW)
            runner.probe(SRC, EP)
            runner.probe(SRC, EP2)
            self.assertEqual(len(runner.observations()), 2)


class ReworkTwoTests(unittest.TestCase):
    """#252: durable state is a precondition for every authorized probe."""

    def test_authorized_probe_without_durable_state_sends_nothing(self):
        transport, calls = transport_factory([{'status_code': 200, 'body': 'ok'}])
        runner = co.ControlledOnlineRunner(authorization=auth(SRC), transport=transport,
                                           clock=lambda: NOW)
        result = runner.probe(SRC, EP)
        self.assertEqual(result['classification'], co.STATE_UNAVAILABLE)
        self.assertEqual(result['reason'], 'durable_state_required')
        self.assertFalse(result['stopped'])
        self.assertEqual(runner.transport_calls, 0)
        self.assertEqual(calls, [])

    def test_state_write_failure_blocks_before_transport(self):
        transport, calls = transport_factory([{'status_code': 200, 'body': 'ok'}])
        with tempfile.TemporaryDirectory() as tmp:
            runner = co.ControlledOnlineRunner(authorization=auth(SRC),
                                               transport=transport,
                                               store_path=str(Path(tmp) / 'obs.jsonl'),
                                               clock=lambda: NOW)
            with mock.patch.object(co.os, 'replace', side_effect=OSError('disk full')):
                result = runner.probe(SRC, EP)
            self.assertEqual(result['classification'], co.STATE_UNAVAILABLE)
            self.assertEqual(result['reason'], 'state_write_failed')
            self.assertEqual(runner.transport_calls, 0)
            self.assertEqual(calls, [])
            # The failure is sticky: a later probe cannot send either.
            self.assertEqual(runner.probe(SRC, EP2)['classification'],
                             co.STATE_UNAVAILABLE)
            self.assertEqual(runner.transport_calls, 0)
            self.assertEqual(calls, [])

    def test_corrupt_state_file_blocks_restart(self):
        transport, calls = transport_factory([{'status_code': 200, 'body': 'ok'}])
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'obs.jsonl'
            (Path(tmp) / 'obs.jsonl.state.json').write_text('not json', encoding='utf-8')
            runner = co.ControlledOnlineRunner(authorization=auth(SRC),
                                               transport=transport,
                                               store_path=str(path),
                                               clock=lambda: NOW)
            result = runner.probe(SRC, EP)
            self.assertEqual(result['classification'], co.STATE_UNAVAILABLE)
            self.assertEqual(result['reason'], 'state_corrupt')
            self.assertEqual(runner.transport_calls, 0)
            self.assertEqual(calls, [])

    def test_structurally_invalid_state_file_is_also_corrupt(self):
        transport, calls = transport_factory([{'status_code': 200, 'body': 'ok'}])
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'obs.jsonl'
            (Path(tmp) / 'obs.jsonl.state.json').write_text(
                json.dumps({'calls': {'FED': {'abc123abc123': 'one'}}, 'stopped': []}),
                encoding='utf-8')
            runner = co.ControlledOnlineRunner(authorization=auth(SRC),
                                               transport=transport,
                                               store_path=str(path),
                                               clock=lambda: NOW)
            self.assertEqual(runner.probe(SRC, EP)['reason'], 'state_corrupt')
            self.assertEqual(calls, [])

    def test_test_only_mode_keeps_in_memory_budget(self):
        transport, calls = transport_factory([{'status_code': 200, 'body': 'ok'},
                                              {'status_code': 200, 'body': 'ok'}])
        runner = co.ControlledOnlineRunner(authorization=auth(SRC), transport=transport,
                                           test_only=True, clock=lambda: NOW)
        self.assertEqual(runner.probe(SRC, EP)['classification'], co.SUCCESS)
        self.assertEqual(runner.probe(SRC, EP)['classification'], co.BUDGET_EXHAUSTED)
        self.assertEqual(runner.transport_calls, 1)
        self.assertEqual(len(calls), 1)


class ReworkThreeTests(unittest.TestCase):
    """#260: two-phase state so a crash cannot revive a stopped source."""

    def test_second_persist_failure_then_restart_blocks_source(self):
        transport, calls = transport_factory([{'status_code': 403, 'body': 'no'}])
        with tempfile.TemporaryDirectory() as tmp:
            path = str(Path(tmp) / 'obs.jsonl')
            first = co.ControlledOnlineRunner(authorization=auth(SRC),
                                              transport=transport,
                                              store_path=path, clock=lambda: NOW)
            real_persist = first._persist_state
            attempts = {'n': 0}

            def flaky_persist():
                attempts['n'] += 1
                return real_persist() if attempts['n'] == 1 else False

            with mock.patch.object(first, '_persist_state', side_effect=flaky_persist):
                result = first.probe(SRC, EP)
            # The outcome is reported, but it never reached the disk.
            self.assertEqual(result['classification'], 'FORBIDDEN_403')
            second_transport, second_calls = transport_factory([
                {'status_code': 200, 'body': 'ok'}])
            second = co.ControlledOnlineRunner(authorization=auth(SRC),
                                               transport=second_transport,
                                               store_path=path, clock=lambda: NOW)
            blocked = second.probe(SRC, EP2)
            self.assertEqual(blocked['classification'], co.STATE_UNAVAILABLE)
            self.assertEqual(blocked['reason'], 'source_pending')
            self.assertEqual(second.transport_calls, 0)
            self.assertEqual(second_calls, [])

    def test_log_without_state_file_blocks(self):
        transport, calls = transport_factory([{'status_code': 200, 'body': 'ok'}])
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'obs.jsonl'
            path.write_text(json.dumps({'classification': co.SUCCESS}) + '\n',
                            encoding='utf-8')
            runner = co.ControlledOnlineRunner(authorization=auth(SRC),
                                               transport=transport,
                                               store_path=str(path), clock=lambda: NOW)
            result = runner.probe(SRC, EP)
            self.assertEqual(result['classification'], co.STATE_UNAVAILABLE)
            self.assertEqual(result['reason'], 'state_missing')
            self.assertEqual(runner.transport_calls, 0)
            self.assertEqual(calls, [])

    def test_success_clears_pending_for_the_next_endpoint(self):
        transport, _ = transport_factory([{'status_code': 200, 'body': 'ok'},
                                          {'status_code': 200, 'body': 'ok'}])
        with tempfile.TemporaryDirectory() as tmp:
            path = str(Path(tmp) / 'obs.jsonl')
            first = co.ControlledOnlineRunner(authorization=auth(SRC),
                                              transport=transport,
                                              store_path=path, clock=lambda: NOW)
            self.assertEqual(first.probe(SRC, EP)['classification'], co.SUCCESS)
            second = co.ControlledOnlineRunner(authorization=auth(SRC),
                                               transport=transport,
                                               store_path=path, clock=lambda: NOW)
            self.assertEqual(second.probe(SRC, EP2)['classification'], co.SUCCESS)

    def test_stop_outcome_is_durable_and_not_pending(self):
        transport, _ = transport_factory([{'status_code': 429, 'body': 'slow down'}])
        with tempfile.TemporaryDirectory() as tmp:
            path = str(Path(tmp) / 'obs.jsonl')
            first = co.ControlledOnlineRunner(authorization=auth(SRC),
                                              transport=transport,
                                              store_path=path, clock=lambda: NOW)
            self.assertEqual(first.probe(SRC, EP)['classification'], 'RATE_LIMITED_429')
            second_transport, second_calls = transport_factory([
                {'status_code': 200, 'body': 'ok'}])
            second = co.ControlledOnlineRunner(authorization=auth(SRC),
                                               transport=second_transport,
                                               store_path=path, clock=lambda: NOW)
            self.assertEqual(second.probe(SRC, EP2)['classification'], co.SOURCE_STOPPED)
            self.assertEqual(second_calls, [])

    def test_confirm_pending_releases_or_stops_after_review(self):
        ref = co._endpoint_ref(EP)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'obs.jsonl'
            (Path(tmp) / 'obs.jsonl.state.json').write_text(json.dumps({
                'calls': {SRC: {ref: 1}}, 'stopped': [], 'pending': {SRC: ref},
            }), encoding='utf-8')
            transport, _ = transport_factory([{'status_code': 200, 'body': 'ok'}])
            runner = co.ControlledOnlineRunner(authorization=auth(SRC),
                                               transport=transport,
                                               store_path=str(path), clock=lambda: NOW)
            self.assertEqual(runner.probe(SRC, EP2)['reason'], 'source_pending')
            self.assertTrue(runner.confirm_pending(SRC, stop=False))
            self.assertEqual(runner.probe(SRC, EP2)['classification'], co.SUCCESS)
            self.assertFalse(runner.confirm_pending(SRC, stop=True))

            other = Path(tmp) / 'other.jsonl'
            (Path(tmp) / 'other.jsonl.state.json').write_text(json.dumps({
                'calls': {SRC: {ref: 1}}, 'stopped': [], 'pending': {SRC: ref},
            }), encoding='utf-8')
            stopper = co.ControlledOnlineRunner(authorization=auth(SRC),
                                                transport=transport,
                                                store_path=str(other), clock=lambda: NOW)
            self.assertTrue(stopper.confirm_pending(SRC, stop=True))
            self.assertTrue(stopper.is_stopped(SRC))
            self.assertEqual(stopper.probe(SRC, EP2)['classification'], co.SOURCE_STOPPED)


class ReworkFourTests(unittest.TestCase):
    """Review of ca8e9be: the in-flight mark is one slot per source, and the
    rename must be flushed before the request may leave."""

    def test_inflight_source_blocks_a_second_endpoint_until_it_settles(self):
        entered = threading.Event()
        release = threading.Event()

        def transport(request):
            if request['url'] == EP2:
                entered.set()
                release.wait(5)
            return {'status_code': 200, 'body': 'ok'}

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'obs.jsonl'
            runner = co.ControlledOnlineRunner(authorization=auth(SRC),
                                               transport=transport,
                                               store_path=str(path), clock=lambda: NOW)
            result = {}
            thread = threading.Thread(
                target=lambda: result.update(r=runner.probe(SRC, EP2)), daemon=True)
            thread.start()
            self.assertTrue(entered.wait(5), 'transport never started')
            # The in-flight mark is on disk before the request leaves.
            state = json.loads((Path(tmp) / 'obs.jsonl.state.json').read_text(encoding='utf-8'))
            self.assertEqual(state['pending'], {SRC: co._endpoint_ref(EP2)})
            # A second endpoint of the same source is refused, never sent, so it
            # cannot clear the mark that the first one still needs.
            second = runner.probe(SRC, EP)
            self.assertEqual(second['classification'], co.STATE_UNAVAILABLE)
            self.assertEqual(second['reason'], 'source_pending')
            self.assertEqual(runner.transport_calls, 1)
            release.set()
            thread.join(timeout=5)
            self.assertFalse(thread.is_alive())
            self.assertEqual(result['r']['classification'], co.SUCCESS)
            state = json.loads((Path(tmp) / 'obs.jsonl.state.json').read_text(encoding='utf-8'))
            self.assertEqual(state['pending'], {})
            # Settling the first endpoint frees the source, not its budget.
            self.assertEqual(runner.probe(SRC, EP2)['classification'],
                             co.BUDGET_EXHAUSTED)

    def test_unflushed_rename_blocks_the_send(self):
        transport, calls = transport_factory([{'status_code': 200, 'body': 'ok'}])
        with tempfile.TemporaryDirectory() as tmp:
            runner = co.ControlledOnlineRunner(authorization=auth(SRC),
                                               transport=transport,
                                               store_path=str(Path(tmp) / 'obs.jsonl'),
                                               clock=lambda: NOW)
            with mock.patch.object(co, '_fsync_dir', return_value=False):
                result = runner.probe(SRC, EP)
            self.assertEqual(result['classification'], co.STATE_UNAVAILABLE)
            self.assertEqual(result['reason'], 'state_write_failed')
            self.assertEqual(runner.transport_calls, 0)
            self.assertEqual(calls, [])

    def test_platform_without_directory_fsync_still_sends(self):
        transport, calls = transport_factory([{'status_code': 200, 'body': 'ok'}])
        with tempfile.TemporaryDirectory() as tmp:
            runner = co.ControlledOnlineRunner(authorization=auth(SRC),
                                               transport=transport,
                                               store_path=str(Path(tmp) / 'obs.jsonl'),
                                               clock=lambda: NOW)
            with mock.patch.object(co, '_fsync_dir', return_value=None):
                result = runner.probe(SRC, EP)
            self.assertEqual(result['classification'], co.SUCCESS)
            self.assertEqual(runner.transport_calls, 1)
            self.assertEqual(len(calls), 1)


class AuditOrderTests(unittest.TestCase):
    """Rework 4: the observation record must be durable before the outcome is
    committed, so no real request can end up with no audit trail."""

    def test_log_is_written_before_pending_is_cleared(self):
        transport, _ = transport_factory([{'status_code': 200, 'body': 'ok'}])
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'obs.jsonl'
            state_path = Path(tmp) / 'obs.jsonl.state.json'
            runner = co.ControlledOnlineRunner(authorization=auth(SRC),
                                               transport=transport,
                                               store_path=str(path), clock=lambda: NOW)
            seen = []
            real_append = runner._append

            def watching_append(record):
                on_disk = json.loads(state_path.read_text(encoding='utf-8'))
                seen.append(dict(on_disk['pending']))
                return real_append(record)

            with mock.patch.object(runner, '_append', side_effect=watching_append):
                self.assertEqual(runner.probe(SRC, EP)['classification'], co.SUCCESS)
            # At log-write time the in-flight mark was still on disk.
            self.assertEqual(seen, [{SRC: co._endpoint_ref(EP)}])
            state = json.loads(state_path.read_text(encoding='utf-8'))
            self.assertEqual(state['pending'], {})
            self.assertEqual(len(runner.observations()), 1)

    def test_audit_failure_keeps_source_pending_across_restart(self):
        transport, calls = transport_factory([{'status_code': 403, 'body': 'no'}])
        with tempfile.TemporaryDirectory() as tmp:
            path = str(Path(tmp) / 'obs.jsonl')
            first = co.ControlledOnlineRunner(authorization=auth(SRC),
                                              transport=transport,
                                              store_path=path, clock=lambda: NOW)
            with mock.patch.object(first, '_append', return_value=False):
                result = first.probe(SRC, EP)
            # The outcome is reported honestly, but nothing claims a durable stop.
            self.assertEqual(result['classification'], 'FORBIDDEN_403')
            self.assertEqual(result['audit_error'], 'audit_write_failed')
            self.assertFalse(result['stopped'])

            second_transport, second_calls = transport_factory([
                {'status_code': 200, 'body': 'ok'}])
            second = co.ControlledOnlineRunner(authorization=auth(SRC),
                                               transport=second_transport,
                                               store_path=path, clock=lambda: NOW)
            blocked = second.probe(SRC, EP2)
            self.assertEqual(blocked['classification'], co.STATE_UNAVAILABLE)
            self.assertEqual(blocked['reason'], 'source_pending')
            self.assertEqual(second.transport_calls, 0)
            self.assertEqual(second_calls, [])
            self.assertFalse(second.is_stopped(SRC))

    def test_unsettled_persist_failure_does_not_report_a_stop(self):
        transport, _ = transport_factory([{'status_code': 403, 'body': 'no'}])
        with tempfile.TemporaryDirectory() as tmp:
            path = str(Path(tmp) / 'obs.jsonl')
            runner = co.ControlledOnlineRunner(authorization=auth(SRC),
                                               transport=transport,
                                               store_path=path, clock=lambda: NOW)
            real_persist = runner._persist_state
            attempts = {'n': 0}

            def flaky_persist():
                attempts['n'] += 1
                return real_persist() if attempts['n'] == 1 else False

            with mock.patch.object(runner, '_persist_state', side_effect=flaky_persist):
                result = runner.probe(SRC, EP)
            # The 403 is real, but its stop never reached the disk.
            self.assertEqual(result['classification'], 'FORBIDDEN_403')
            self.assertFalse(result['stopped'])
            self.assertEqual(result['state_error'], 'state_write_failed')

    def test_external_observation_reports_a_failed_append(self):
        with tempfile.TemporaryDirectory() as tmp:
            runner = co.ControlledOnlineRunner(authorization=auth(SRC),
                                               transport=lambda request: {},
                                               store_path=str(Path(tmp) / 'obs.jsonl'),
                                               clock=lambda: NOW)
            with mock.patch.object(runner, '_append', return_value=False):
                record = runner.record_observation(co.Observation(
                    source_id=SRC, endpoint=EP, observed_at=NOW))
            self.assertEqual(record['audit_error'], 'audit_write_failed')
            self.assertEqual(record['source_id'], SRC)
            self.assertNotIn('endpoint', record)


if __name__ == '__main__':
    unittest.main()
