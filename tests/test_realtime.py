"""TEST ONLY: stage-one contracts and minimal migration. Temporary DBs only."""
import hashlib
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from market_intelligence import realtime as rt


def source(source_id='FED', **overrides):
    values = dict(source_id=source_id, display_name='Federal Reserve', category='central_bank',
                  parser_name='fed_parser', entry_url=None, review_status='MANUAL_REVIEW')
    values.update(overrides)
    return rt.SourceRegistryEntry(**values)


def event(event_id='ev1', **overrides):
    values = dict(event_id=event_id, event_type='rate_decision', source_id='FED', title='Test title',
                  parser_version='parser-v1', content_hash='a' * 64, dedupe_key='dedupe-1',
                  evidence_status='OFFICIAL_CONFIRMED', verification_status='VERIFIED',
                  importance_level='P1', discovered_at='2026-12-03T00:00:00+00:00')
    values.update(overrides)
    return rt.RealtimeEvent(**values)


def message(event_id='ev1', **overrides):
    values = dict(message_id='msg1', event_id=event_id, channel='fake', dedupe_key='dedupe-1',
                  payload_version='v1', payload={'marker': 'TEST ONLY'})
    values.update(overrides)
    return rt.OutboxMessage(**values)


class MigrationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / 'realtime.sqlite3'
        self.conn = rt.connect(self.path)
        self.addCleanup(self.conn.close)

    def test_forward_migration_creates_tables_version_and_ledger(self):
        self.assertTrue(rt.migrate(self.conn))
        names = {r[0] for r in self.conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        self.assertTrue(set(rt.TABLES).issubset(names))
        self.assertIn('realtime_schema_migrations', names)
        self.assertEqual(self.conn.execute('PRAGMA user_version').fetchone()[0], 1)
        self.assertEqual(self.conn.execute('SELECT name FROM realtime_schema_migrations').fetchall()[0][0],
                         rt.MIGRATION_NAME)
        indexes = {r[0] for r in self.conn.execute("SELECT name FROM sqlite_master WHERE type='index'")}
        self.assertIn('idx_realtime_outbox_status_next', indexes)
        self.assertIn('idx_realtime_events_dedupe', indexes)
        columns = {r[1] for r in self.conn.execute('PRAGMA table_info(realtime_sources)')}
        self.assertTrue({'authority_level', 'evidence_role', 'official_home_url', 'feed_or_api_url',
                         'calendar_url', 'content_type', 'parser_version', 'publication_timezone',
                         'normal_poll_interval', 'scheduled_window_interval', 'request_timeout',
                         'minimum_interval', 'retry_policy', 'rate_limit_policy', 'terms_checked_at',
                         'last_template_validation_at', 'last_success_at', 'last_failure_at',
                         'consecutive_failures', 'manual_validation_required'}.issubset(columns))

    def test_migration_is_idempotent(self):
        self.assertTrue(rt.migrate(self.conn))
        self.assertFalse(rt.migrate(self.conn))
        self.assertEqual(self.conn.execute('SELECT COUNT(*) FROM realtime_schema_migrations').fetchone()[0], 1)

    def test_foreign_keys_are_enforced(self):
        rt.migrate(self.conn)
        with self.assertRaises(sqlite3.IntegrityError):
            rt.append_event(self.conn, event(source_id='UNKNOWN_SOURCE'))

    def test_rollback_refuses_to_drop_data_then_succeeds_when_empty(self):
        rt.migrate(self.conn)
        rt.insert_source(self.conn, source())
        rt.append_event(self.conn, event())
        with self.assertRaises(rt.ContractError):
            rt.downgrade(self.conn)
        self.assertEqual(self.conn.execute('SELECT COUNT(*) FROM realtime_events').fetchone()[0], 1)
        self.assertTrue(rt.downgrade(self.conn, confirm_empty=True))
        self.assertEqual(self.conn.execute('PRAGMA user_version').fetchone()[0], 0)
        self.assertTrue(rt.migrate(self.conn))

    def test_newer_schema_version_is_rejected(self):
        self.conn.execute('PRAGMA user_version=2')
        with self.assertRaises(rt.ContractError):
            rt.migrate(self.conn)

    def test_write_api_requires_migration(self):
        with self.assertRaises(sqlite3.OperationalError):
            rt.insert_source(self.conn, source())

    def test_version_without_ledger_or_tables_fails_closed(self):
        self.conn.execute('PRAGMA user_version=1')
        with self.assertRaises(rt.ContractError):
            rt.migrate(self.conn)
        self.assertEqual(self.conn.execute('PRAGMA user_version').fetchone()[0], 1)

    def test_ledger_without_version_fails_closed(self):
        self.conn.execute(rt.LEDGER_DDL)
        self.conn.execute('INSERT INTO realtime_schema_migrations(name, applied_at) VALUES (?,?)',
                          (rt.MIGRATION_NAME, '2026-12-03T00:00:00+00:00'))
        self.conn.commit()
        with self.assertRaises(rt.ContractError):
            rt.migrate(self.conn)

    def test_missing_index_on_migrated_db_fails_closed(self):
        rt.migrate(self.conn)
        self.conn.execute('DROP INDEX idx_realtime_outbox_status_next')
        self.conn.commit()
        with self.assertRaises(rt.ContractError):
            rt.migrate(self.conn)

    def test_verify_schema_accepts_healthy_db(self):
        rt.migrate(self.conn)
        rt.verify_schema(self.conn)
        self.assertEqual(rt.schema_issues(self.conn), ())


class ContractTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.conn = rt.connect(Path(self.temp.name) / 'r.sqlite3')
        self.addCleanup(self.conn.close)

    def test_evidence_status_is_closed_set(self):
        self.assertEqual(len(rt.EVIDENCE_STATUSES), 9)
        with self.assertRaises(rt.ContractError):
            event(evidence_status='FACT').validate()
        event(evidence_status='CORROBORATED').validate()

    def test_source_unverified_url_stays_manual_review(self):
        entry = source(entry_url='https://example.org/pending')
        entry.validate()
        with self.assertRaises(rt.ContractError):
            source(review_status='VERIFIED').validate()

    def test_source_registry_round_trip_with_all_plan_fields(self):
        entry = rt.SourceRegistryEntry(
            source_id='FED', display_name='Federal Reserve', category='central_bank',
            parser_name='fed_parser', authority_level='TIER1_OFFICIAL',
            evidence_role='PRIMARY', official_home_url='https://www.federalreserve.gov/',
            feed_or_api_url='https://www.federalreserve.gov/feeds/press_all.xml',
            calendar_url='https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm',
            content_type='xml', parser_version='parser-v2', publication_timezone='America/New_York',
            normal_poll_interval=900, scheduled_window_interval=1800, request_timeout=45,
            minimum_interval=600, retry_policy='exponential_backoff', rate_limit_policy='official',
            terms_checked_at='2026-12-01T00:00:00+00:00',
            last_template_validation_at='2026-12-01T01:00:00+00:00',
            last_success_at='2026-12-02T12:00:00+00:00',
            last_failure_at='2026-12-01T18:00:00+00:00', consecutive_failures=2,
            manual_validation_required=True, review_status='MANUAL_REVIEW', enabled=False)
        rt.migrate(self.conn)
        rt.insert_source(self.conn, entry)
        row = self.conn.execute('SELECT * FROM realtime_sources WHERE source_id=?', ('FED',)).fetchone()
        expected = {
            'authority_level': 'TIER1_OFFICIAL', 'evidence_role': 'PRIMARY',
            'feed_or_api_url': entry.feed_or_api_url, 'calendar_url': entry.calendar_url,
            'content_type': 'xml', 'parser_version': 'parser-v2',
            'publication_timezone': 'America/New_York', 'scheduled_window_interval': 1800,
            'request_timeout': 45, 'minimum_interval': 600, 'rate_limit_policy': 'official',
            'terms_checked_at': entry.terms_checked_at, 'consecutive_failures': 2,
            'manual_validation_required': 1,
        }
        for key, value in expected.items():
            self.assertEqual(row[key], value, key)

    def test_source_registry_rejects_invalid_new_enums(self):
        with self.assertRaises(rt.ContractError):
            source(authority_level='RANDOM').validate()
        with self.assertRaises(rt.ContractError):
            source(content_type='exe').validate()
        with self.assertRaises(rt.ContractError):
            source(request_timeout=0).validate()

    def test_revision_cannot_reference_self_or_missing_event(self):
        with self.assertRaises(rt.ContractError):
            event(revision_of_event_id='ev1').validate()
        rt.migrate(self.conn)
        with self.assertRaises(rt.ContractError):
            rt.append_event(self.conn, event(revision_of_event_id='missing'))

    def test_withdrawn_requires_timestamp(self):
        with self.assertRaises(rt.ContractError):
            event(evidence_status='WITHDRAWN').validate()

    def test_impact_score_bounds(self):
        with self.assertRaises(rt.ContractError):
            event(impact_score=101).validate()

    def test_outbox_success_path_and_unknown_never_becomes_success(self):
        self.assertTrue(rt.can_transition('PENDING', 'SENDING'))
        self.assertTrue(rt.can_transition('SENDING', 'SENT'))
        self.assertTrue(rt.can_transition('SENT', 'DELIVERED'))
        self.assertTrue(rt.can_transition('SENDING', 'RETRY_WAIT'))
        self.assertTrue(rt.can_transition('RETRY_WAIT', 'SENDING'))
        self.assertFalse(rt.can_transition('FAILED', 'DELIVERED'))
        self.assertFalse(rt.can_transition('DEAD_LETTER', 'SENT'))
        self.assertEqual(rt.reclaim_sending('SENDING'), 'RETRY_WAIT')
        with self.assertRaises(rt.ContractError):
            rt.reclaim_sending('SENT')

    def test_success_delivery_reaches_sent_then_delivered(self):
        rt.migrate(self.conn)
        rt.insert_source(self.conn, source())
        rt.append_event(self.conn, event())
        rt.enqueue(self.conn, message())
        rt.transition(self.conn, 'msg1', 'SENDING')
        target = rt.record_delivery_outcome(self.conn, 'msg1', 'SUCCESS',
                                           provider_message_id='provider-test-1')
        self.assertEqual(target, 'SENT')
        row = self.conn.execute('SELECT status,sent_at,provider_message_id FROM realtime_outbox').fetchone()
        self.assertEqual(row['status'], 'SENT')
        self.assertIsNotNone(row['sent_at'])
        self.assertEqual(row['provider_message_id'], 'provider-test-1')
        attempt = self.conn.execute('SELECT outcome,attempt_number FROM realtime_delivery_attempts').fetchone()
        self.assertEqual((attempt['outcome'], attempt['attempt_number']), ('SUCCESS', 1))
        rt.transition(self.conn, 'msg1', 'DELIVERED')
        self.assertEqual(self.conn.execute('SELECT status FROM realtime_outbox').fetchone()[0], 'DELIVERED')

    def test_unknown_outcome_is_recorded_but_never_sent(self):
        rt.migrate(self.conn)
        rt.insert_source(self.conn, source())
        rt.append_event(self.conn, event())
        rt.enqueue(self.conn, message())
        rt.transition(self.conn, 'msg1', 'SENDING')
        target = rt.record_delivery_outcome(self.conn, 'msg1', 'UNKNOWN_OUTCOME')
        self.assertEqual(target, 'RETRY_WAIT')
        row = self.conn.execute('SELECT status,sent_at,last_error_type FROM realtime_outbox').fetchone()
        self.assertEqual(row['status'], 'RETRY_WAIT')
        self.assertIsNone(row['sent_at'])
        self.assertEqual(row['last_error_type'], 'UNKNOWN_OUTCOME')
        attempt = self.conn.execute('SELECT outcome FROM realtime_delivery_attempts').fetchone()
        self.assertEqual(attempt['outcome'], 'UNKNOWN_OUTCOME')
        with self.assertRaises(rt.ContractError):
            rt.transition(self.conn, 'msg1', 'SENT')

    def test_transition_guard_rejects_illegal_update(self):
        rt.migrate(self.conn)
        rt.insert_source(self.conn, source())
        rt.append_event(self.conn, event())
        rt.enqueue(self.conn, message())
        with self.assertRaises(rt.ContractError):
            rt.transition(self.conn, 'msg1', 'SENT')
        rt.transition(self.conn, 'msg1', 'SENDING')
        rt.transition(self.conn, 'msg1', 'RETRY_WAIT', last_error_type='timeout')
        row = self.conn.execute('SELECT status,last_error_type FROM realtime_outbox').fetchone()
        self.assertEqual((row['status'], row['last_error_type']), ('RETRY_WAIT', 'timeout'))

    def test_event_and_outbox_are_written_in_one_transaction(self):
        rt.migrate(self.conn)
        rt.insert_source(self.conn, source())
        rt.append_event_and_enqueue(self.conn, event(event_id='evA', dedupe_key='dup'),
                                    message(message_id='msgA', event_id='evA', dedupe_key='dup'))
        # Duplicate dedupe_key makes the outbox insert fail; the event from
        # this same call must be rolled back too.
        with self.assertRaises(sqlite3.IntegrityError):
            rt.append_event_and_enqueue(self.conn, event(event_id='evB', dedupe_key='dup'),
                                        message(message_id='msgB', event_id='evB', dedupe_key='dup'))
        self.assertEqual(self.conn.execute('SELECT COUNT(*) FROM realtime_events').fetchone()[0], 1)
        self.assertEqual(self.conn.execute('SELECT COUNT(*) FROM realtime_outbox').fetchone()[0], 1)

    def test_append_event_does_not_overwrite_revision_history(self):
        rt.migrate(self.conn)
        rt.insert_source(self.conn, source())
        rt.append_event(self.conn, event(event_id='ev1', title='Original'))
        rt.append_event(self.conn, event(event_id='ev2', title='Revised', dedupe_key='dedupe-2',
                                         revision_of_event_id='ev1'))
        self.assertEqual(self.conn.execute("SELECT title FROM realtime_events WHERE event_id='ev1'").fetchone()[0],
                         'Original')
        self.assertEqual(self.conn.execute('SELECT COUNT(*) FROM realtime_events').fetchone()[0], 2)


class AdapterTests(unittest.TestCase):
    def test_fake_channel_never_claims_success_and_uses_no_network(self):
        adapter = rt.FakeChannelAdapter({'test_only': True})
        self.assertTrue(adapter.validate_configuration())
        rendered = adapter.render_message(event())
        self.assertEqual(rendered['marker'], 'TEST ONLY')
        self.assertEqual(rendered['dedupe_key'], 'dedupe-1')
        receipt = adapter.send(rendered)
        self.assertEqual(receipt['outcome'], 'UNKNOWN_OUTCOME')
        self.assertEqual(receipt['network_requests'], 0)

    def test_blocked_source_refuses_network(self):
        adapter = rt.BlockedSourceAdapter()
        plan = adapter.plan(source())
        self.assertEqual(plan['review_status'], 'MANUAL_REVIEW')
        with self.assertRaises(rt.ContractError):
            adapter.fetch(plan)
        self.assertEqual(adapter.health('FED'), 'UNAVAILABLE')

    def test_retry_backoff_is_bounded(self):
        adapter = rt.FakeChannelAdapter()
        first = adapter.next_retry_at(1, now='2026-12-03T00:00:00+00:00')
        sixth = adapter.next_retry_at(6, now='2026-12-03T00:00:00+00:00')
        self.assertLess(first, sixth)
        with self.assertRaises(rt.ContractError):
            adapter.next_retry_at(0)


class ExistingDatabaseCompatibilityTests(unittest.TestCase):
    def test_existing_databases_are_byte_identical_and_still_readable(self):
        # Build existing stores locally so a fresh clone never needs private data.
        from market_intelligence import news
        existing = tempfile.TemporaryDirectory()
        self.addCleanup(existing.cleanup)
        data = Path(existing.name).resolve()
        for filename in ("news.sqlite3", "news.archive.sqlite3"):
            news.connect(data / filename).close()
        originals = sorted(data.glob('*.sqlite3'))
        self.assertTrue(originals)
        before = {path: hashlib.sha256(path.read_bytes()).hexdigest() for path in originals}
        with tempfile.TemporaryDirectory() as folder:
            conn = rt.connect(Path(folder) / 'realtime.sqlite3')
            try:
                rt.migrate(conn)
                rt.insert_source(conn, source())
                rt.append_event(conn, event())
                rt.migrate(conn)
            finally:
                conn.close()
        after = {path: hashlib.sha256(path.read_bytes()).hexdigest() for path in originals}
        self.assertEqual(before, after)
        for path in originals:
            ro = sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)
            try:
                ro.execute('PRAGMA query_only=ON')
                rows = ro.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'").fetchall()
                self.assertTrue(rows, str(path))
                ro.execute('SELECT COUNT(*) FROM ' + rows[0][0]).fetchone()
            finally:
                ro.close()

    def test_realtime_db_name_does_not_match_pipeline_glob(self):
        import fnmatch
        self.assertFalse(fnmatch.fnmatch(rt.DB_NAME, 'news*.sqlite3'))


if __name__ == '__main__':
    unittest.main()
