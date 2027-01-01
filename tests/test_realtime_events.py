"""TEST ONLY: stage-two realtime event core. Temporary databases only.

No network, no OpenAI, no real messaging, no writes to the 20 production DBs.
"""
import builtins
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from market_intelligence import realtime as rt, realtime_events as re



def sample(source_id='FED', **overrides):
    values = dict(
        source_id=source_id, title='TEST ONLY rate decision',
        url='https://www.federalreserve.gov/test/only/a',
        source_event_id='test-a', canonical_url='https://www.federalreserve.gov/test/only/a',
        published_at_raw='Mon, 02 Nov 2020 14:00:00 -0500',
        official_published_at='2020-11-02T19:00:00+00:00',
        official_timezone='America/New_York', body='TEST ONLY body text',
        evidence_saved=True, raw_evidence_id='offline-test-a', transport_ok=True,
        category='central_bank')
    values.update(overrides)
    return re.OfflineInput(**values)


class Base(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / 'realtime.sqlite3'
        self.conn = rt.connect(self.path)
        self.addCleanup(self.conn.close)
        rt.migrate(self.conn)
        re.migrate_v2(self.conn)

    def count(self, table):
        return self.conn.execute('SELECT COUNT(*) FROM ' + table).fetchone()[0]

    def event(self, event_id):
        row = self.conn.execute(
            'SELECT * FROM realtime_events WHERE event_id=?', (event_id,)).fetchone()
        return row


class V2MigrationTests(Base):
    def test_forward_migration_is_additive_and_idempotent(self):
        self.assertEqual(self.conn.execute('PRAGMA user_version').fetchone()[0], 1)
        self.assertTrue(set(rt.TABLES).issubset({r[0] for r in self.conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}))
        self.assertIn(re.V2_TABLE, {r[0] for r in self.conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")})
        self.assertIn(re.V2_INDEX, {r[0] for r in self.conn.execute(
            "SELECT name FROM sqlite_master WHERE type='index'")})
        self.assertFalse(re.migrate_v2(self.conn))
        re.verify_v2(self.conn)

    def test_downgrade_refuses_to_drop_score_data_then_succeeds_with_confirm(self):
        re.ingest(self.conn, sample())
        with self.assertRaises(re.RealtimeEventError):
            re.downgrade_v2(self.conn)
        self.assertTrue(re.downgrade_v2(self.conn, confirm_empty=True))
        self.assertNotIn(re.V2_TABLE, {r[0] for r in self.conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")})
        self.assertTrue(re.migrate_v2(self.conn))
        re.verify_v2(self.conn)

    def test_ingest_requires_v2_and_v1_stays_readable(self):
        # A v1-only DB is a valid stage-one DB but stage two must fail closed.
        folder = tempfile.TemporaryDirectory()
        try:
            conn = rt.connect(Path(folder.name) / 'v1.sqlite3')
            try:
                rt.migrate(conn)
                rt.verify_schema(conn)
                self.assertTrue(re.v2_issues(conn))
                with self.assertRaises(re.RealtimeEventError):
                    re.ingest(conn, sample())
            finally:
                conn.close()
        finally:
            folder.cleanup()


class NineSourceOfflineTests(Base):
    def test_nine_sources_each_have_one_normal_offline_sample(self):
        for source_id in re.NINE_SOURCES:
            with self.subTest(source=source_id):
                inputs = re.offline_sample(source_id)
                self.assertTrue(inputs)
                result = re.ingest(self.conn, inputs[0])
                self.assertEqual(result.action, 'inserted')
                row = self.event(result.event_id)
                self.assertEqual(row['source_id'], source_id)
                self.assertIn(row['evidence_status'], ('OFFICIAL_CONFIRMED', 'PARTIAL'))
                self.assertIsNotNone(self.conn.execute(
                    'SELECT 1 FROM realtime_sources WHERE source_id=?', (source_id,)).fetchone())

    def test_missing_time_and_fields_stay_unknown(self):
        result = re.ingest(self.conn, re.offline_sample('OFAC')[0])
        row = self.event(result.event_id)
        self.assertIsNone(row['official_published_at'])
        self.assertEqual(row['evidence_status'], 'PARTIAL')
        self.assertIn('official_published_at', json.loads(row['missing_fields']))
        self.assertIn('official_published_time_unknown', json.loads(row['unknowns']))

    def test_transport_success_never_upgrades_evidence(self):
        inp = sample(url='https://example.invalid/a', canonical_url='https://example.invalid/a',
                     transport_ok=True, evidence_saved=True, emergency=True)
        result = re.ingest(self.conn, inp)
        row = self.event(result.event_id)
        self.assertEqual(row['evidence_status'], 'UNVERIFIED')
        self.assertFalse(result.enqueued)
        self.assertIn(row['importance_level'], ('P2', 'P3'))

    def test_unknown_source_is_never_upgraded(self):
        result = re.ingest(self.conn, sample(source_id='UNKNOWN_X', emergency=True))
        row = self.event(result.event_id)
        self.assertEqual(row['evidence_status'], 'UNVERIFIED')
        self.assertFalse(result.enqueued)

    def test_official_confirmation_needs_evidence_saved_and_official_host(self):
        self.assertEqual(re.determine_evidence(sample(), re.profile_for('FED')), 'OFFICIAL_CONFIRMED')
        self.assertEqual(re.determine_evidence(
            sample(evidence_saved=False, raw_evidence_id=None), re.profile_for('FED')), 'UNVERIFIED')
        self.assertEqual(re.determine_evidence(sample(), None), 'UNVERIFIED')


class DedupeAndRevisionTests(Base):
    def test_exact_duplicate_returns_existing_without_new_rows(self):
        first = re.ingest(self.conn, sample())
        second = re.ingest(self.conn, sample())
        self.assertEqual(first.action, 'inserted')
        self.assertEqual(second.action, 'duplicate')
        self.assertEqual(second.event_id, first.event_id)
        self.assertEqual(self.count('realtime_events'), 1)
        self.assertEqual(self.count('realtime_outbox'), 1)
        self.assertEqual(self.count('realtime_score_basis'), 1)

    def test_cross_format_equivalent_duplicate(self):
        first = re.ingest(self.conn, sample())
        # Same raw event in a different serialization: default port, tracking
        # query, fragment, case/whitespace in title, ISO instead of RFC raw time.
        equivalent = sample(
            title='  test   ONLY rate decision  ',
            published_at_raw='2020-11-02T19:00:00Z',
            url='https://www.federalreserve.gov:443/test/only/a?utm_source=x#frag',
            canonical_url=None)
        second = re.ingest(self.conn, equivalent)
        self.assertEqual(second.action, 'duplicate')
        self.assertEqual(second.event_id, first.event_id)
        self.assertEqual(self.count('realtime_events'), 1)

    def test_content_revision_appends_and_keeps_history(self):
        first = re.ingest(self.conn, sample())
        revised = re.ingest(self.conn, sample(body='TEST ONLY revised body'))
        self.assertEqual(revised.action, 'revised')
        self.assertNotEqual(revised.event_id, first.event_id)
        self.assertEqual(self.event(revised.event_id)['revision_of_event_id'], first.event_id)
        self.assertNotEqual(self.event(first.event_id)['content_hash'],
                            self.event(revised.event_id)['content_hash'])
        self.assertEqual(self.count('realtime_events'), 2)

    def test_title_revision_appends(self):
        first = re.ingest(self.conn, sample())
        revised = re.ingest(self.conn, sample(title='TEST ONLY rate decision revised'))
        self.assertEqual(revised.action, 'revised')
        self.assertEqual(self.event(first.event_id)['title'], 'TEST ONLY rate decision')
        self.assertNotEqual(self.event(revised.event_id)['title'], self.event(first.event_id)['title'])

    def test_time_revision_appends(self):
        first = re.ingest(self.conn, sample())
        revised = re.ingest(self.conn, sample(official_published_at='2020-11-02T20:00:00+00:00'))
        self.assertEqual(revised.action, 'revised')
        self.assertNotEqual(self.event(revised.event_id)['official_published_at'],
                            self.event(first.event_id)['official_published_at'])

    def test_withdrawal_is_appended_with_timestamp(self):
        first = re.ingest(self.conn, sample())
        result = re.ingest(self.conn, sample(withdrawn=True, withdrawn_at='2020-11-03T00:00:00+00:00'))
        row = self.event(result.event_id)
        self.assertEqual(result.action, 'withdrawn')
        self.assertEqual(row['evidence_status'], 'WITHDRAWN')
        self.assertEqual(row['withdrawn_at'], '2020-11-03T00:00:00+00:00')
        self.assertEqual(self.event(first.event_id)['evidence_status'], 'OFFICIAL_CONFIRMED')
        self.assertEqual(self.count('realtime_events'), 2)

    def test_restart_does_not_duplicate_enqueue(self):
        first = re.ingest(self.conn, sample())
        self.assertTrue(first.enqueued)
        self.conn.close()
        reopened = rt.connect(self.path)
        self.addCleanup(reopened.close)
        re.verify_v2(reopened)
        again = re.ingest(reopened, sample())
        self.assertEqual(again.action, 'duplicate')
        self.assertEqual(reopened.execute('SELECT COUNT(*) FROM realtime_outbox').fetchone()[0], 1)

    def test_no_source_event_id_title_revision_appends_instead_of_new_event(self):
        first = re.ingest(self.conn, sample(source_event_id=None))
        revised = re.ingest(self.conn, sample(source_event_id=None, title='TEST ONLY revised title'))
        self.assertEqual(first.action, 'inserted')
        self.assertEqual(revised.action, 'revised')
        self.assertEqual(self.event(revised.event_id)['revision_of_event_id'], first.event_id)
        self.assertEqual(self.count('realtime_events'), 2)
        # A genuine revision is a new version and gets its own message; repeated
        # collection of either version must not add a third.
        self.assertEqual(self.count('realtime_outbox'), 2)
        self.assertEqual(re.ingest(self.conn, sample(source_event_id=None)).action, 'duplicate')
        self.assertEqual(re.ingest(self.conn, sample(
            source_event_id=None, title='TEST ONLY revised title')).action, 'duplicate')
        self.assertEqual(self.count('realtime_outbox'), 2)

    def test_no_source_event_id_time_revision_appends(self):
        first = re.ingest(self.conn, sample(source_event_id=None))
        revised = re.ingest(self.conn, sample(
            source_event_id=None, official_published_at='2020-11-02T20:00:00+00:00'))
        self.assertEqual(revised.action, 'revised')
        self.assertNotEqual(self.event(revised.event_id)['official_published_at'],
                            self.event(first.event_id)['official_published_at'])
        self.assertEqual(self.count('realtime_events'), 2)

    def test_no_source_event_id_withdrawal_appends(self):
        first = re.ingest(self.conn, sample(source_event_id=None))
        result = re.ingest(self.conn, sample(
            source_event_id=None, withdrawn=True, withdrawn_at='2020-11-03T00:00:00+00:00'))
        self.assertEqual(result.action, 'withdrawn')
        self.assertEqual(self.event(result.event_id)['evidence_status'], 'WITHDRAWN')
        self.assertEqual(self.event(first.event_id)['evidence_status'], 'OFFICIAL_CONFIRMED')

    def test_no_source_event_id_restart_never_re_enqueues(self):
        first = re.ingest(self.conn, sample(source_event_id=None))
        self.assertTrue(first.enqueued)
        self.conn.close()
        reopened = rt.connect(self.path)
        self.addCleanup(reopened.close)
        re.verify_v2(reopened)
        again = re.ingest(reopened, sample(source_event_id=None))
        self.assertEqual(again.action, 'duplicate')
        self.assertEqual(reopened.execute('SELECT COUNT(*) FROM realtime_outbox').fetchone()[0], 1)


class ScoringAndEnqueueTests(Base):
    def test_p1_enqueued_without_any_ai_import(self):
        real_import = builtins.__import__

        def blocked(name, *args, **kwargs):
            if name == 'openai' or name.startswith('openai.'):
                raise AssertionError('OpenAI must not be used in stage two')
            return real_import(name, *args, **kwargs)

        with patch('builtins.__import__', side_effect=blocked):
            result = re.ingest(self.conn, sample())
        self.assertEqual(self.event(result.event_id)['importance_level'], 'P1')
        self.assertTrue(result.enqueued)
        payload = json.loads(self.conn.execute(
            'SELECT payload FROM realtime_outbox').fetchone()[0])
        self.assertFalse(payload['ai_used'])

    def test_p2_p3_only_stored_not_enqueued(self):
        result = re.ingest(self.conn, re.offline_sample('WHITEHOUSE')[0])
        self.assertEqual(self.event(result.event_id)['importance_level'], 'P2')
        self.assertFalse(result.enqueued)
        self.assertEqual(self.count('realtime_outbox'), 0)

    def test_low_evidence_p1_is_not_enqueued(self):
        result = re.ingest(self.conn, re.offline_sample('OFAC')[0])
        self.assertEqual(self.event(result.event_id)['importance_level'], 'P1')
        self.assertEqual(self.event(result.event_id)['evidence_status'], 'PARTIAL')
        self.assertFalse(result.enqueued)

    def test_emergency_forces_p0_and_enqueues(self):
        result = re.ingest(self.conn, sample(emergency=True))
        row = self.event(result.event_id)
        self.assertEqual(row['importance_level'], 'P0')
        self.assertGreaterEqual(row['impact_score'], 85)
        self.assertTrue(result.enqueued)

    def test_forced_trigger_lifts_score_below_seventy(self):
        score = re.score_event(re.offline_sample('BEA')[0], re.profile_for('BEA'), 'OFFICIAL_CONFIRMED')
        self.assertEqual(score.forced_trigger, 'key_macro_data')
        self.assertGreaterEqual(score.total, 70)
        self.assertEqual(score.importance_level, 'P1')

    def test_surprise_is_unknown_without_expectation(self):
        score = re.score_event(sample(), re.profile_for('FED'), 'OFFICIAL_CONFIRMED')
        self.assertIsNone(score.surprise)
        self.assertIn('not_guessed', score.basis['surprise'])

    def test_surprise_is_scored_with_expectation(self):
        score = re.score_event(sample(market_expected=2.0, market_actual=2.2),
                               re.profile_for('FED'), 'OFFICIAL_CONFIRMED')
        self.assertEqual(score.surprise, 10)

    def test_rule_template_has_required_fields_and_no_advice(self):
        result = re.ingest(self.conn, sample())
        self.assertTrue(result.enqueued)
        row = self.conn.execute('SELECT payload FROM realtime_outbox').fetchone()
        payload = json.loads(row[0])
        for key in ('level', 'source', 'facts', 'mechanism_or_unknowns', 'verification',
                    'missing_fields', 'official_url', 'event_short_id'):
            self.assertIn(key, payload)
        self.assertIsNone(payload['trading_advice'])
        self.assertIn('TEST ONLY', payload['marker'])

    def test_template_version_change_does_not_re_enqueue_existing_event(self):
        first = re.ingest(self.conn, sample())
        with patch.object(re, 'RULE_TEMPLATE_VERSION', 'rule-template-v2'):
            again = re.ingest(self.conn, sample())
            self.assertEqual(again.action, 'duplicate')
            revised = re.ingest(self.conn, sample(body='TEST ONLY new body for new template'))
        self.assertTrue(first.enqueued)
        self.assertTrue(revised.enqueued)
        versions = [r[0] for r in self.conn.execute(
            'SELECT payload_version FROM realtime_outbox ORDER BY created_at, message_id')]
        self.assertEqual(versions, ['rule-template-v1', 'rule-template-v2'])

    def test_trusted_message_has_traceable_fact_and_keeps_unknowns(self):
        inp = sample(unknowns=['TEST ONLY unknown mechanism'])
        result = re.ingest(self.conn, inp)
        self.assertTrue(result.enqueued)
        payload = json.loads(self.conn.execute('SELECT payload FROM realtime_outbox').fetchone()[0])
        self.assertTrue(payload['facts'])
        self.assertIn('TEST ONLY rate decision', payload['facts'][0])
        self.assertIn('TEST ONLY unknown mechanism', payload['mechanism_or_unknowns'])

    def test_low_evidence_has_no_fabricated_fact_and_no_enqueue(self):
        result = re.ingest(self.conn, sample(
            url='https://example.invalid/a', canonical_url='https://example.invalid/a',
            transport_ok=True))
        row = self.event(result.event_id)
        self.assertEqual(row['evidence_status'], 'UNVERIFIED')
        self.assertEqual(json.loads(row['known_facts']), [])
        self.assertIn('known_facts', json.loads(row['missing_fields']))
        self.assertFalse(result.enqueued)

    def test_message_without_fact_is_refused(self):
        event = rt.RealtimeEvent(
            event_id='ev_nofact', event_type='other', source_id='FED', title='TEST ONLY',
            parser_version='v1', content_hash='a' * 64, dedupe_key='d1',
            evidence_status='OFFICIAL_CONFIRMED', verification_status='VERIFIED',
            importance_level='P1', discovered_at=rt.utc_now())
        self.assertFalse(re.should_enqueue(event))
        with self.assertRaises(re.RealtimeEventError):
            re.render_rule_template_message(event)


class TransactionTests(Base):
    def test_transaction_failure_rolls_back_event_outbox_and_basis(self):
        inp = sample()
        target_id = re.event_id_for(re.stable_identity(inp), re.content_digest(inp))
        re.ensure_source(self.conn, re.profile_for('FED'))
        dummy = rt.RealtimeEvent(
            event_id='ev_dummy', event_type='other', source_id='FED', title='dummy',
            parser_version='v1', content_hash='d' * 64, dedupe_key='dup-dummy',
            evidence_status='UNVERIFIED', verification_status='UNVERIFIED',
            importance_level='P3', discovered_at=rt.utc_now())
        rt.append_event(self.conn, dummy)
        rt.enqueue(self.conn, rt.OutboxMessage(
            message_id='msg_dummy', event_id='ev_dummy', channel='fake',
            dedupe_key='outbox:' + target_id, payload_version='v1', payload={'marker': 'TEST ONLY'}))
        before = (self.count('realtime_events'), self.count('realtime_outbox'),
                  self.count('realtime_score_basis'))
        with self.assertRaises(sqlite3.IntegrityError):
            re.ingest(self.conn, inp)
        self.assertEqual(
            (self.count('realtime_events'), self.count('realtime_outbox'),
             self.count('realtime_score_basis')), before)
        self.assertIsNone(self.event(target_id))

    def test_same_dedupe_key_never_enqueues_twice(self):
        for _ in range(3):
            re.ingest(self.conn, sample())
        self.assertEqual(self.count('realtime_outbox'), 1)


class ExistingReportCompatibilityTests(Base):
    def test_existing_report_is_untouched(self):
        current = self.path.parent / 'reports' / 'current.json'
        current.parent.mkdir()
        original = b'{"batch_id":"offline-example","content_hash":"sample"}'
        current.write_bytes(original)
        re.ingest(self.conn, sample())
        self.assertEqual(current.read_bytes(), original)
        with current.open(encoding='utf-8') as handle:
            report = json.load(handle)
        self.assertIn('batch_id', report)
        self.assertIn('content_hash', report)
        self.assertFalse(rt.db_path().name.startswith('news'))
        for name in ('FED.xml', 'sample.xml'):
            self.assertNotEqual(str(rt.db_path()).endswith(name), True)


if __name__ == '__main__':
    unittest.main()
