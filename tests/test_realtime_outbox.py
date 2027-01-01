"""TEST ONLY: stage-three offline Outbox consumer. Temporary databases only.

No network, no OpenAI, no real messaging, no writes to the 20 production DBs.
"""
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from market_intelligence import realtime as rt, realtime_events as re, realtime_outbox as ro
from tests.test_realtime_events import sample

FIXED_NOW = '2026-12-03T12:00:00+00:00'


class Base(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / 'realtime.sqlite3'
        self.conn = rt.connect(self.path)
        self.addCleanup(self.conn.close)
        rt.migrate(self.conn)
        re.migrate_v2(self.conn)
        ro.migrate_v3(self.conn)
        ro.migrate_v4(self.conn)

    def ingest(self, **overrides):
        values = dict(source_event_id='test-' + str(self.count('realtime_events') + 1))
        values.update(overrides)
        return re.ingest(self.conn, sample(**values), now=FIXED_NOW)

    def count(self, table):
        return self.conn.execute('SELECT COUNT(*) FROM ' + table).fetchone()[0]

    def outbox(self, message_id):
        row = self.conn.execute('SELECT * FROM realtime_outbox WHERE message_id=?',
                                (message_id,)).fetchone()
        return dict(row) if row else None

    def consumer(self, adapter=None, consumer_id='c1', **kwargs):
        return ro.RealtimeOutboxConsumer(self.conn, adapter, consumer_id=consumer_id,
                                         clock=lambda: FIXED_NOW, **kwargs)


class V3MigrationTests(Base):
    def test_forward_is_additive_and_idempotent(self):
        tables = {r[0] for r in self.conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        indexes = {r[0] for r in self.conn.execute("SELECT name FROM sqlite_master WHERE type='index'")}
        self.assertIn(ro.V3_TABLE, tables)
        self.assertIn(ro.V3_INDEX, indexes)
        self.assertTrue(set(rt.TABLES).issubset(tables))
        self.assertIn(re.V2_TABLE, tables)
        self.assertEqual(self.conn.execute('PRAGMA user_version').fetchone()[0], 1)
        self.assertFalse(ro.migrate_v3(self.conn))
        ro.verify_v3(self.conn)

    def test_downgrade_refuses_active_lease_and_allows_confirmed_empty(self):
        self.ingest()
        consumer = self.consumer()
        consumer.claim()
        with self.assertRaises(ro.OutboxError):
            ro.downgrade_v3(self.conn)
        # Release the lease without changing message state.
        self.conn.execute('DELETE FROM ' + ro.V3_TABLE)
        self.conn.commit()
        self.assertTrue(ro.downgrade_v3(self.conn))
        self.assertNotIn(ro.V3_TABLE, {r[0] for r in self.conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")})
        self.assertTrue(ro.migrate_v3(self.conn))
        ro.verify_v3(self.conn)

    def test_consumer_fails_closed_without_v2_or_v3(self):
        folder = tempfile.TemporaryDirectory()
        conn = rt.connect(Path(folder.name) / 'partial.sqlite3')
        try:
            rt.migrate(conn)
            re.migrate_v2(conn)
            with self.assertRaises(ro.OutboxError):
                ro.RealtimeOutboxConsumer(conn, consumer_id='c', clock=lambda: FIXED_NOW)
            self.assertTrue(ro.migrate_v3(conn))
            with self.assertRaises(ro.OutboxError):
                ro.RealtimeOutboxConsumer(conn, consumer_id='c', clock=lambda: FIXED_NOW)
            self.assertTrue(ro.migrate_v4(conn))
            ro.RealtimeOutboxConsumer(conn, consumer_id='c', clock=lambda: FIXED_NOW)
        finally:
            conn.close()
            folder.cleanup()


class LeaseAndConcurrencyTests(Base):
    def test_two_consumers_claim_same_message_only_one_wins(self):
        self.ingest()
        a = self.consumer(consumer_id='a')
        b = self.consumer(consumer_id='b')
        first = a.claim()
        second = b.claim()
        self.assertEqual(len(first), 1)
        self.assertEqual(second, [])
        self.assertEqual(self.count(ro.V3_TABLE), 1)
        self.assertEqual(self.outbox(first[0]['message_id'])['status'], 'SENDING')

    def test_leased_message_is_skipped_even_after_processing_by_owner(self):
        self.ingest()
        a = self.consumer(ro.ScriptedFakeChannelAdapter(['SUCCESS']), consumer_id='a')
        b = self.consumer(consumer_id='b')
        claimed = a.claim()
        a.process_one(claimed[0])
        self.assertEqual(b.claim(), [])
        self.assertEqual(self.count('realtime_delivery_attempts'), 1)

    def test_clock_boundary_on_next_attempt_at(self):
        self.ingest()
        a = self.consumer(ro.ScriptedFakeChannelAdapter(['UNKNOWN_OUTCOME']), consumer_id='a')
        claimed = a.claim(now=FIXED_NOW)
        result = a.process_one(claimed[0], now=FIXED_NOW)
        due = self.outbox(result['message_id'])['next_attempt_at']
        before = ro._iso(ro._parse(due) - __import__('datetime').timedelta(seconds=1))
        self.assertEqual(a.claim(now=before), [])
        self.assertEqual(len(a.claim(now=due)), 1)

    def test_only_fake_adapter_is_accepted(self):
        class NotFake:
            name = 'real'
        with self.assertRaises(ro.OutboxError):
            ro.RealtimeOutboxConsumer(self.conn, NotFake(), consumer_id='c',
                                      clock=lambda: FIXED_NOW)
        with self.assertRaises(ro.OutboxError):
            ro.RealtimeOutboxConsumer(self.conn, rt.FakeChannelAdapter({'test_only': False}),
                                      consumer_id='c', clock=lambda: FIXED_NOW)

    def test_non_test_payload_is_blocked(self):
        self.ingest()
        payload = json.loads(self.conn.execute('SELECT payload FROM realtime_outbox').fetchone()[0])
        payload.pop('marker')
        self.conn.execute('UPDATE realtime_outbox SET payload=?', (json.dumps(payload),))
        self.conn.commit()
        consumer = self.consumer(consumer_id='c')
        claimed = consumer.claim()
        with self.assertRaises(ro.OutboxError):
            consumer.process_one(claimed[0])
        self.assertEqual(self.count('realtime_delivery_attempts'), 0)


class RecoveryTests(Base):
    def test_expired_sending_is_reclaimed_to_retry_wait_never_success(self):
        self.ingest()
        consumer = self.consumer(consumer_id='a')
        claimed = consumer.claim()
        message_id = claimed[0]['message_id']
        expired = ro._iso(ro._parse(FIXED_NOW) + __import__('datetime').timedelta(seconds=301))
        self.assertEqual(consumer.recover(now=FIXED_NOW), [])
        self.assertEqual(consumer.recover(now=expired), [message_id])
        row = self.outbox(message_id)
        self.assertEqual(row['status'], 'RETRY_WAIT')
        self.assertEqual(row['last_error_type'], 'LEASE_EXPIRED')
        self.assertIsNone(row['sent_at'])
        self.assertIsNone(row['delivered_at'])
        self.assertEqual(self.count(ro.V3_TABLE), 0)

    def test_restart_continues_after_abandoned_lease(self):
        self.ingest()
        first = self.consumer(ro.ScriptedFakeChannelAdapter([]), consumer_id='old-process')
        claimed = first.claim()
        message_id = claimed[0]['message_id']
        # Simulated process death: lease and SENDING status are left behind.
        expired = ro._iso(ro._parse(FIXED_NOW) + __import__('datetime').timedelta(seconds=301))
        second = self.consumer(ro.ScriptedFakeChannelAdapter(['SUCCESS']), consumer_id='new-process')
        self.assertEqual(second.recover(now=expired), [message_id])
        redone = second.claim(now=expired)
        self.assertEqual(len(redone), 1)
        result = second.process_one(redone[0], now=expired)
        self.assertEqual(result['status'], 'SENT')
        self.assertEqual(self.outbox(message_id)['status'], 'SENT')
        self.assertEqual(self.count('realtime_delivery_attempts'), 1)


class DeliveryTests(Base):
    def test_success_reaches_sent_then_delivered(self):
        self.ingest()
        consumer = self.consumer(ro.ScriptedFakeChannelAdapter([
            {'outcome': 'SUCCESS', 'provider_message_id': 'provider-1'}]))
        claimed = consumer.claim()
        result = consumer.process_one(claimed[0])
        row = self.outbox(result['message_id'])
        self.assertEqual(row['status'], 'SENT')
        self.assertEqual(row['provider_message_id'], 'provider-1')
        self.assertIsNotNone(row['sent_at'])
        self.assertEqual(consumer.confirm_delivery(result['message_id'],
                         provider_message_id='receipt-1'), 'DELIVERED')
        row = self.outbox(result['message_id'])
        self.assertEqual(row['status'], 'DELIVERED')
        self.assertIsNotNone(row['delivered_at'])
        attempt = self.conn.execute('SELECT * FROM realtime_delivery_attempts').fetchone()
        self.assertEqual(attempt['outcome'], 'SUCCESS')

    def test_unknown_outcome_never_enters_success_state(self):
        self.ingest()
        adapter = ro.ScriptedFakeChannelAdapter(['UNKNOWN_OUTCOME', 'UNKNOWN_OUTCOME'])
        consumer = self.consumer(adapter)
        first = consumer.claim()
        result = consumer.process_one(first[0])
        self.assertEqual(result['status'], 'RETRY_WAIT')
        row = self.outbox(result['message_id'])
        self.assertIsNone(row['sent_at'])
        self.assertIsNone(row['delivered_at'])
        self.assertEqual(row['last_error_type'], 'UNKNOWN_OUTCOME')
        self.assertIsNotNone(row['next_attempt_at'])
        # It is retried, never marked delivered, even on a later successful receipt attempt.
        consumer.confirm_delivery(result['message_id'])
        self.assertEqual(self.outbox(result['message_id'])['status'], 'RETRY_WAIT')

    def test_retryable_failure_schedules_deterministic_backoff(self):
        self.ingest()
        adapter = ro.ScriptedFakeChannelAdapter([
            {'outcome': 'FAILURE', 'error_type': 'timeout'}])
        consumer = self.consumer(adapter)
        result = consumer.process_one(consumer.claim()[0])
        row = self.outbox(result['message_id'])
        self.assertEqual(row['status'], 'RETRY_WAIT')
        self.assertEqual(row['last_error_type'], 'timeout')
        self.assertEqual(row['next_attempt_at'],
                         adapter.next_retry_at(1, FIXED_NOW) if adapter.outcomes else
                         ro._iso(ro._parse(FIXED_NOW) + __import__('datetime').timedelta(seconds=60)))

    def test_permanent_failure_goes_to_dead_letter(self):
        self.ingest()
        consumer = self.consumer(ro.ScriptedFakeChannelAdapter([
            {'outcome': 'FAILURE', 'permanent': True}]))
        result = consumer.process_one(consumer.claim()[0])
        row = self.outbox(result['message_id'])
        self.assertEqual(row['status'], 'DEAD_LETTER')
        self.assertIsNone(row['next_attempt_at'])
        self.assertEqual(row['last_error_type'], 'PERMANENT_FAILURE')
        self.assertEqual(consumer.claim(), [])

    def test_max_attempts_reaches_dead_letter(self):
        self.ingest()
        consumer = self.consumer(ro.ScriptedFakeChannelAdapter(
            ['UNKNOWN_OUTCOME', 'UNKNOWN_OUTCOME', 'UNKNOWN_OUTCOME']), max_attempts=2)
        first = consumer.process_one(consumer.claim()[0])
        self.assertEqual(first['status'], 'RETRY_WAIT')
        due = self.outbox(first['message_id'])['next_attempt_at']
        second = consumer.process_one(consumer.claim(now=due)[0])
        self.assertEqual(second['status'], 'DEAD_LETTER')
        self.assertEqual(self.outbox(second['message_id'])['last_error_type'],
                         'MAX_ATTEMPTS_EXCEEDED')
        self.assertEqual(self.count('realtime_delivery_attempts'), 2)

    def test_repeated_collection_never_produces_duplicate_messages(self):
        result = re.ingest(self.conn, sample(), now=FIXED_NOW)
        self.assertTrue(result.enqueued)
        again = re.ingest(self.conn, sample(), now=FIXED_NOW)
        self.assertEqual(again.action, 'duplicate')
        self.assertFalse(again.enqueued)
        self.assertEqual(self.count('realtime_outbox'), 1)
        consumer = self.consumer(ro.ScriptedFakeChannelAdapter(['SUCCESS']))
        consumer.run_once()
        consumer.run_once()
        self.assertEqual(self.count('realtime_delivery_attempts'), 1)

    def test_failed_commit_rolls_back_audit_state_and_lease(self):
        self.ingest()
        consumer = self.consumer(ro.ScriptedFakeChannelAdapter(['SUCCESS']))
        claimed = consumer.claim()
        message_id = claimed[0]['message_id']
        consumer.set_test_commit_failure()
        with self.assertRaises(ro.OutboxError):
            consumer.process_one(claimed[0])
        self.assertEqual(self.outbox(message_id)['status'], 'SENDING')
        self.assertEqual(self.outbox(message_id)['attempt_count'], 0)
        self.assertEqual(self.count('realtime_delivery_attempts'), 0)
        self.assertEqual(self.count(ro.V3_TABLE), 1)
        expired = ro._iso(ro._parse(FIXED_NOW) + __import__('datetime').timedelta(seconds=301))
        self.assertEqual(consumer.recover(now=expired), [message_id])

    def test_run_once_processes_only_due_messages(self):
        self.ingest(source_event_id='one')
        self.ingest(source_event_id='two')
        consumer = self.consumer(ro.ScriptedFakeChannelAdapter(['SUCCESS', 'SUCCESS']))
        results = consumer.run_once(limit=10)
        self.assertEqual(len(results), 2)
        self.assertEqual({r['status'] for r in results}, {'SENT'})
        self.assertEqual(consumer.run_once(), [])
        self.assertEqual(self.count('realtime_delivery_attempts'), 2)


class V4FencingMigrationTests(Base):
    def test_forward_is_additive_idempotent_and_fail_closed(self):
        tables = {r[0] for r in self.conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        self.assertIn(ro.V4_TABLE, tables)
        self.assertEqual(self.conn.execute('PRAGMA user_version').fetchone()[0], 1)
        self.assertFalse(ro.migrate_v4(self.conn))
        ro.verify_v4(self.conn)

    def test_downgrade_refuses_fencing_state_unless_confirmed(self):
        self.ingest()
        self.consumer().claim()
        with self.assertRaises(ro.OutboxError):
            ro.downgrade_v4(self.conn)
        self.assertTrue(ro.downgrade_v4(self.conn, confirm_empty=True))
        self.assertNotIn(ro.V4_TABLE, {r[0] for r in self.conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")})
        self.assertTrue(ro.migrate_v4(self.conn))
        ro.verify_v4(self.conn)


class FencingTests(Base):
    def _generation(self, message_id):
        return self.conn.execute('SELECT generation FROM ' + ro.V4_TABLE +
                                 ' WHERE message_id=?', (message_id,)).fetchone()[0]

    def test_expired_old_claim_never_calls_adapter(self):
        self.ingest()
        adapter = ro.ScriptedFakeChannelAdapter(['SUCCESS'])
        old = self.consumer(adapter, consumer_id='old')
        claimed = old.claim(now=FIXED_NOW)
        message_id = claimed[0]['message_id']
        expired = ro._iso(ro._parse(FIXED_NOW) + __import__('datetime').timedelta(seconds=301))
        with self.assertRaises(ro.OutboxError):
            old.process_one(claimed[0], now=expired)
        self.assertEqual(adapter.calls, [])
        self.assertEqual(self.count('realtime_delivery_attempts'), 0)
        self.assertEqual(self.outbox(message_id)['status'], 'SENDING')

    def test_new_generation_reclaim_blocks_old_claim_and_delivers_once(self):
        self.ingest()
        old_adapter = ro.ScriptedFakeChannelAdapter(['SUCCESS'])
        old = self.consumer(old_adapter, consumer_id='old')
        old_claim = old.claim(now=FIXED_NOW)
        message_id = old_claim[0]['message_id']
        expired = ro._iso(ro._parse(FIXED_NOW) + __import__('datetime').timedelta(seconds=301))
        new_adapter = ro.ScriptedFakeChannelAdapter(['SUCCESS'])
        new = self.consumer(new_adapter, consumer_id='new')
        self.assertEqual(new.recover(now=expired), [message_id])
        new_claim = new.claim(now=expired)
        self.assertEqual(len(new_claim), 1)
        self.assertGreater(self._generation(message_id), 1)
        # The superseded claim is rejected before any adapter call.
        with self.assertRaises(ro.OutboxError):
            old.process_one(old_claim[0], now=expired)
        self.assertEqual(old_adapter.calls, [])
        result = new.process_one(new_claim[0], now=expired)
        self.assertEqual(result['status'], 'SENT')
        self.assertEqual(len(new_adapter.calls), 1)
        self.assertEqual(self.count('realtime_delivery_attempts'), 1)

    def test_stale_claim_result_cannot_write_new_claim_state_or_audit(self):
        self.ingest()
        claimed_holder = {}

        class TamperingAdapter(ro.ScriptedFakeChannelAdapter):
            def send(self, message):
                # A real second consumer cannot reclaim while send() holds the
                # write transaction. Simulate the claim token being superseded
                # mid-send to exercise the defensive write-side fence.
                claimed_holder['item']['_generation'] = -1
                return super().send(message)

        old_adapter = TamperingAdapter(['SUCCESS'])
        old = self.consumer(old_adapter, consumer_id='old')
        old_claim = old.claim(now=FIXED_NOW)
        claimed_holder['item'] = old_claim[0]
        message_id = old_claim[0]['message_id']
        with self.assertRaises(ro.OutboxError):
            old.process_one(old_claim[0], now=FIXED_NOW)
        # The stale SUCCESS must not advance state or create an audit row.
        self.assertEqual(self.outbox(message_id)['status'], 'SENDING')
        self.assertEqual(self.count('realtime_delivery_attempts'), 0)
        # A fresh consumer can still recover and deliver exactly once.
        expired = ro._iso(ro._parse(FIXED_NOW) + __import__('datetime').timedelta(seconds=301))
        new_adapter = ro.ScriptedFakeChannelAdapter(['SUCCESS'])
        new = self.consumer(new_adapter, consumer_id='new')
        self.assertEqual(new.recover(now=expired), [message_id])
        result = new.process_one(new.claim(now=expired)[0], now=expired)
        self.assertEqual(result['status'], 'SENT')
        self.assertEqual(self.count('realtime_delivery_attempts'), 1)

    def _thread_connection(self):
        # Connections created in the test thread must be usable by worker threads.
        conn = sqlite3.connect(str(self.path), timeout=10, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute('PRAGMA foreign_keys=ON')
        self.addCleanup(conn.close)
        return conn

    def test_concurrent_recover_blocks_until_send_commits_and_cannot_reclaim_sent(self):
        import threading
        self.ingest()
        entered = threading.Event()
        release = threading.Event()
        sender_outcome = {}
        recover_outcome = {}

        class BlockingAdapter(ro.ScriptedFakeChannelAdapter):
            def send(self, message):
                entered.set()
                if not release.wait(10):
                    raise AssertionError('release timeout')
                return super().send(message)

        sender_conn = self._thread_connection()
        old_adapter = BlockingAdapter(['SUCCESS'])
        old = ro.RealtimeOutboxConsumer(sender_conn, old_adapter, consumer_id='old',
                                        clock=lambda: FIXED_NOW)
        claimed = old.claim(now=FIXED_NOW)
        message_id = claimed[0]['message_id']
        expired = ro._iso(ro._parse(FIXED_NOW) + __import__('datetime').timedelta(seconds=301))

        other_conn = self._thread_connection()
        new_adapter = ro.ScriptedFakeChannelAdapter(['SUCCESS'])
        new = ro.RealtimeOutboxConsumer(other_conn, new_adapter, consumer_id='new',
                                        clock=lambda: FIXED_NOW)

        def run_send():
            try:
                sender_outcome['value'] = old.process_one(claimed[0], now=FIXED_NOW)
            except BaseException as exc:
                sender_outcome['error'] = exc

        def run_recover():
            try:
                recover_outcome['result'] = new.recover(now=expired)
            except BaseException as exc:
                recover_outcome['error'] = exc

        sender = threading.Thread(target=run_send)
        sender.start()
        recover = None
        try:
            self.assertTrue(entered.wait(5))
            recover = threading.Thread(target=run_recover)
            recover.start()
            recover.join(timeout=0.3)
            self.assertTrue(recover.is_alive(), 'recover must block while send holds the lock')
            self.assertNotIn('result', recover_outcome)
        finally:
            release.set()
            sender.join(timeout=10)
            if recover is not None:
                recover.join(timeout=10)

        self.assertNotIn('error', sender_outcome, sender_outcome.get('error'))
        self.assertEqual(sender_outcome['value']['status'], 'SENT')
        self.assertNotIn('error', recover_outcome, recover_outcome.get('error'))
        self.assertEqual(recover_outcome['result'], [])
        self.assertEqual(len(old_adapter.calls), 1)
        self.assertEqual(new_adapter.calls, [])
        self.assertEqual(self.outbox(message_id)['status'], 'SENT')
        self.assertEqual(self.count('realtime_delivery_attempts'), 1)

    def test_failed_commit_leaves_generation_untouched(self):
        self.ingest()
        consumer = self.consumer(ro.ScriptedFakeChannelAdapter(['SUCCESS']))
        claimed = consumer.claim()
        message_id = claimed[0]['message_id']
        before = self._generation(message_id)
        consumer.set_test_commit_failure()
        with self.assertRaises(ro.OutboxError):
            consumer.process_one(claimed[0])
        self.assertEqual(self._generation(message_id), before)
        self.assertEqual(self.count('realtime_delivery_attempts'), 0)
        self.assertEqual(self.outbox(message_id)['status'], 'SENDING')


if __name__ == '__main__':
    unittest.main()
