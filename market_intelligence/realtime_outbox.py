"""TEST ONLY: offline Outbox consumer with leasing, recovery and retry.

Stage three (task 4). Only the local FakeChannelAdapter is accepted; every message
is marked TEST ONLY. No network, no OpenAI, no real messaging, no writes to the
20 production databases. Leases live in a separate additive v3 table so neither
v1 nor v2 history is ever rewritten.
"""
import json
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple

from market_intelligence import realtime as rt, realtime_events as re

V3_MIGRATION_NAME = 'realtime_outbox_v3'
V3_TABLE = 'realtime_outbox_leases'
V3_INDEX = 'idx_realtime_outbox_lease_expiry'
V3_DDL = (
    'CREATE TABLE IF NOT EXISTS ' + V3_TABLE + ''' (
        message_id TEXT PRIMARY KEY REFERENCES realtime_outbox(message_id),
        consumer_id TEXT NOT NULL,
        leased_at TEXT NOT NULL,
        lease_expires_at TEXT NOT NULL
    )''',
    'CREATE INDEX IF NOT EXISTS ' + V3_INDEX + ' ON ' + V3_TABLE + '(lease_expires_at)',
)

# v4 fences an old claim from delivering after a newer claim/recovery. The token is
# a monotonic per-message generation; it lives in its own additive table so v1-v3
# rows and history are never rewritten.
V4_MIGRATION_NAME = 'realtime_outbox_v4_fencing'
V4_TABLE = 'realtime_outbox_fencing'
V4_DDL = (
    'CREATE TABLE IF NOT EXISTS ' + V4_TABLE + ''' (
        message_id TEXT PRIMARY KEY REFERENCES realtime_outbox(message_id),
        generation INTEGER NOT NULL DEFAULT 0
    )''',
)

CLAIMABLE_STATUSES = ('PENDING', 'RETRY_WAIT')
MAX_ATTEMPTS_DEFAULT = 5
LEASE_SECONDS_DEFAULT = 300
TEST_MARKER = 'TEST ONLY'


class OutboxError(ValueError):
    """Contract violation in the offline delivery path."""


# ---------------------------------------------------------------------------
# Additive, reversible v3 migration (lease table only; user_version stays v1)
# ---------------------------------------------------------------------------

def v3_issues(connection) -> Tuple[str, ...]:
    rt.verify_schema(connection)
    if re.v2_issues(connection):
        return ('v2_incomplete',)
    objects = {row[0] for row in connection.execute(
        "SELECT name FROM sqlite_master WHERE type IN ('table','index')")}
    applied = bool(connection.execute(
        'SELECT 1 FROM ' + rt.LEDGER_TABLE + ' WHERE name=?', (V3_MIGRATION_NAME,)).fetchone())
    issues = []
    if V3_TABLE not in objects:
        issues.append('missing_table:' + V3_TABLE)
    if V3_INDEX not in objects:
        issues.append('missing_index:' + V3_INDEX)
    if not applied:
        issues.append('ledger_missing:' + V3_MIGRATION_NAME)
    return tuple(issues)


def verify_v3(connection) -> None:
    issues = v3_issues(connection)
    if issues:
        raise OutboxError('inconsistent_v3_schema:' + ','.join(issues))


def migrate_v3(connection) -> bool:
    """Idempotent forward migration. Only ADDs objects; never edits v1/v2 history."""
    rt.verify_schema(connection)
    re.verify_v2(connection)
    if not v3_issues(connection):
        return False
    objects = {row[0] for row in connection.execute(
        "SELECT name FROM sqlite_master WHERE type IN ('table','index')")}
    if V3_TABLE in objects or V3_INDEX in objects:
        raise OutboxError('partial_v3_schema')
    connection.execute('BEGIN IMMEDIATE')
    try:
        for statement in V3_DDL:
            connection.execute(statement)
        connection.execute('INSERT INTO ' + rt.LEDGER_TABLE + '(name, applied_at) VALUES (?, ?)',
                           (V3_MIGRATION_NAME, rt.utc_now()))
        connection.commit()
    except BaseException:
        connection.rollback()
        raise
    verify_v3(connection)
    return True


def downgrade_v3(connection, *, confirm_empty=False) -> bool:
    """Reverse v3 only. Refuses to drop active leases unless explicitly confirmed."""
    if v3_issues(connection):
        return False
    active = connection.execute('SELECT 1 FROM ' + V3_TABLE + ' LIMIT 1').fetchone()
    if active and not confirm_empty:
        raise OutboxError('v3_downgrade_would_drop_active_leases')
    connection.execute('BEGIN IMMEDIATE')
    try:
        connection.execute('DROP TABLE IF EXISTS ' + V3_TABLE)
        connection.execute('DELETE FROM ' + rt.LEDGER_TABLE + ' WHERE name=?', (V3_MIGRATION_NAME,))
        connection.commit()
    except BaseException:
        connection.rollback()
        raise
    return True


# ---------------------------------------------------------------------------
# Additive, reversible v4 migration (monotonic fencing generation)
# ---------------------------------------------------------------------------

def v4_issues(connection) -> Tuple[str, ...]:
    issues = list(v3_issues(connection))
    objects = {row[0] for row in connection.execute(
        "SELECT name FROM sqlite_master WHERE type IN ('table','index')")}
    applied = bool(connection.execute(
        'SELECT 1 FROM ' + rt.LEDGER_TABLE + ' WHERE name=?', (V4_MIGRATION_NAME,)).fetchone())
    if V4_TABLE not in objects:
        issues.append('missing_table:' + V4_TABLE)
    if not applied:
        issues.append('ledger_missing:' + V4_MIGRATION_NAME)
    return tuple(issues)


def verify_v4(connection) -> None:
    issues = v4_issues(connection)
    if issues:
        raise OutboxError('inconsistent_v4_schema:' + ','.join(issues))


def migrate_v4(connection) -> bool:
    """Idempotent forward migration. Adds only the fencing table; no v1-v3 rewrites."""
    verify_v3(connection)
    if not v4_issues(connection):
        return False
    objects = {row[0] for row in connection.execute(
        "SELECT name FROM sqlite_master WHERE type IN ('table','index')")}
    if V4_TABLE in objects:
        raise OutboxError('partial_v4_schema')
    connection.execute('BEGIN IMMEDIATE')
    try:
        for statement in V4_DDL:
            connection.execute(statement)
        connection.execute('INSERT INTO ' + rt.LEDGER_TABLE + '(name, applied_at) VALUES (?, ?)',
                           (V4_MIGRATION_NAME, rt.utc_now()))
        connection.commit()
    except BaseException:
        connection.rollback()
        raise
    verify_v4(connection)
    return True


def downgrade_v4(connection, *, confirm_empty=False) -> bool:
    """Reverse v4 only. Refuses to drop fencing state unless explicitly confirmed."""
    if v4_issues(connection):
        return False
    active = connection.execute('SELECT 1 FROM ' + V4_TABLE + ' LIMIT 1').fetchone()
    if active and not confirm_empty:
        raise OutboxError('v4_downgrade_would_drop_fencing_state')
    connection.execute('BEGIN IMMEDIATE')
    try:
        connection.execute('DROP TABLE IF EXISTS ' + V4_TABLE)
        connection.execute('DELETE FROM ' + rt.LEDGER_TABLE + ' WHERE name=?', (V4_MIGRATION_NAME,))
        connection.commit()
    except BaseException:
        connection.rollback()
        raise
    return True


# ---------------------------------------------------------------------------
# Clock helpers. ISO-8601 UTC strings compare lexicographically in the right order.
# ---------------------------------------------------------------------------

def _parse(value: str) -> datetime:
    return datetime.fromisoformat(value.replace('Z', '+00:00'))


def _iso(value: datetime) -> str:
    return value.isoformat()


def _error_type(result: Dict[str, Any], classification: str) -> str:
    if result.get('error_type'):
        return str(result['error_type'])
    if result.get('outcome') == 'UNKNOWN_OUTCOME':
        return 'UNKNOWN_OUTCOME'
    return {
        'RETRYABLE': 'RETRYABLE_FAILURE',
        'PERMANENT': 'PERMANENT_FAILURE',
        'SUCCESS': '',
    }[classification]


class ScriptedFakeChannelAdapter(rt.FakeChannelAdapter):
    """TEST ONLY: replays a local outcome script. Zero network, same interface."""

    def __init__(self, outcomes=None, config=None):
        super().__init__(config)
        self.outcomes = list(outcomes or [])
        self.calls: List[Dict[str, Any]] = []

    def send(self, message: Dict[str, Any]) -> Dict[str, Any]:
        self.calls.append(dict(message))
        if not self.outcomes:
            return super().send(message)
        item = self.outcomes.pop(0)
        if isinstance(item, str):
            item = {'outcome': item}
        return {
            'outcome': item.get('outcome', 'UNKNOWN_OUTCOME'),
            'provider_message_id': item.get('provider_message_id'),
            'error_type': item.get('error_type'),
            'permanent': bool(item.get('permanent', False)),
            'marker': self.MARKER,
            'network_requests': 0,
        }


# ---------------------------------------------------------------------------
# Consumer
# ---------------------------------------------------------------------------

class RealtimeOutboxConsumer:
    """Offline, single-process-safe Outbox consumer. All messages are TEST ONLY."""

    def __init__(self, connection, adapter=None, *, consumer_id: str,
                 max_attempts: int = MAX_ATTEMPTS_DEFAULT,
                 lease_seconds: int = LEASE_SECONDS_DEFAULT,
                 clock=None):
        verify_v4(connection)
        if not isinstance(consumer_id, str) or not consumer_id.strip():
            raise OutboxError('consumer_id_missing')
        if not isinstance(max_attempts, int) or isinstance(max_attempts, bool) or max_attempts < 1:
            raise OutboxError('max_attempts_invalid')
        if not isinstance(lease_seconds, int) or isinstance(lease_seconds, bool) or lease_seconds < 1:
            raise OutboxError('lease_seconds_invalid')
        adapter = adapter or rt.FakeChannelAdapter()
        # Only the local fake adapter is accepted in this stage; real channels stay off.
        if not isinstance(adapter, rt.FakeChannelAdapter):
            raise OutboxError('non_test_adapter_blocked')
        if not adapter.validate_configuration():
            raise OutboxError('adapter_config_invalid')
        self.connection = connection
        self.adapter = adapter
        self.consumer_id = consumer_id
        self.max_attempts = max_attempts
        self.lease_seconds = lease_seconds
        self.clock = clock
        self._test_commit_failure = False

    def set_test_commit_failure(self, enabled: bool = True) -> None:
        """TEST ONLY: force a rollback inside process_one to prove atomicity."""
        self._test_commit_failure = bool(enabled)

    def _now(self, now: Optional[str] = None) -> str:
        if now is not None:
            return now
        return self.clock() if self.clock else rt.utc_now()

    def _bump_generation(self, connection, message_id: str) -> int:
        """Monotonic fencing token for one successful claim of one message."""
        connection.execute(
            'INSERT INTO ' + V4_TABLE + ' (message_id, generation) VALUES (?, 1) '
            'ON CONFLICT(message_id) DO UPDATE SET generation = generation + 1',
            (message_id,))
        return connection.execute('SELECT generation FROM ' + V4_TABLE +
                                  ' WHERE message_id=?', (message_id,)).fetchone()[0]

    def _assert_claim_current_locked(self, message_id: str, generation: Any, now: str) -> None:
        """Final fence immediately before the adapter call.

        The caller MUST hold a BEGIN IMMEDIATE write transaction. This check never
        releases the lock: the lock is held continuously from here through
        adapter.send(), the audit write, the state advance and the lease release.
        That removes the 'verified -> unlocked -> reclaimed -> sent' window where
        a stale claim could produce an external side effect after being fenced.
        """
        connection = self.connection
        lease = connection.execute(
            'SELECT consumer_id, lease_expires_at FROM ' + V3_TABLE +
            ' WHERE message_id=?', (message_id,)).fetchone()
        if not lease or lease['consumer_id'] != self.consumer_id:
            raise OutboxError('lease_lost_before_send')
        if lease['lease_expires_at'] <= now:
            raise OutboxError('lease_expired_before_send')
        fence = connection.execute('SELECT generation FROM ' + V4_TABLE +
                                   ' WHERE message_id=?', (message_id,)).fetchone()
        if not fence or fence['generation'] != generation:
            raise OutboxError('claim_generation_stale_before_send')
        row = connection.execute('SELECT status FROM realtime_outbox WHERE message_id=?',
                                 (message_id,)).fetchone()
        if not row or row['status'] != 'SENDING':
            raise OutboxError('message_not_sending_before_send')

    def claim(self, limit: int = 1, *, now: Optional[str] = None) -> List[Dict[str, Any]]:
        """Atomically claim due messages with a lease. Competing consumers skip leased rows."""
        if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
            raise OutboxError('limit_invalid')
        now = self._now(now)
        expires = _iso(_parse(now) + timedelta(seconds=self.lease_seconds))
        claimed: List[Dict[str, Any]] = []
        connection = self.connection
        connection.execute('BEGIN IMMEDIATE')
        try:
            rows = connection.execute('''SELECT * FROM realtime_outbox
                WHERE status IN ('PENDING','RETRY_WAIT')
                  AND (next_attempt_at IS NULL OR next_attempt_at <= ?)
                ORDER BY created_at, message_id LIMIT ?''', (now, limit)).fetchall()
            for row in rows:
                cur = connection.execute('''INSERT OR IGNORE INTO ''' + V3_TABLE + '''
                    (message_id, consumer_id, leased_at, lease_expires_at) VALUES (?,?,?,?)''',
                    (row['message_id'], self.consumer_id, now, expires))
                if cur.rowcount == 0:
                    continue  # another consumer holds the lease
                if row['status'] not in CLAIMABLE_STATUSES or not rt.can_transition(row['status'], 'SENDING'):
                    raise OutboxError('illegal_claim_transition')
                generation = self._bump_generation(connection, row['message_id'])
                connection.execute('''UPDATE realtime_outbox SET status='SENDING', updated_at=?
                    WHERE message_id=?''', (now, row['message_id']))
                item = dict(row)
                item['_generation'] = generation
                claimed.append(item)
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
        return claimed

    def recover(self, *, now: Optional[str] = None) -> List[str]:
        """Reclaim SENDING messages whose lease expired. Never moves to a success state."""
        now = self._now(now)
        reclaimed: List[str] = []
        connection = self.connection
        connection.execute('BEGIN IMMEDIATE')
        try:
            rows = connection.execute('''SELECT o.message_id FROM realtime_outbox o
                LEFT JOIN ''' + V3_TABLE + ''' l ON l.message_id=o.message_id
                WHERE o.status='SENDING'
                  AND (l.lease_expires_at IS NULL OR l.lease_expires_at <= ?)''', (now,)).fetchall()
            for row in rows:
                if not rt.can_transition('SENDING', 'RETRY_WAIT'):
                    raise OutboxError('illegal_recovery_transition')
                connection.execute('''UPDATE realtime_outbox
                    SET status='RETRY_WAIT', last_error_type='LEASE_EXPIRED', updated_at=?
                    WHERE message_id=? AND status='SENDING' ''', (now, row['message_id']))
                connection.execute('DELETE FROM ' + V3_TABLE + ' WHERE message_id=?', (row['message_id'],))
                # Fence any in-flight claim from this generation before it can deliver.
                self._bump_generation(connection, row['message_id'])
                reclaimed.append(row['message_id'])
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
        return reclaimed

    def process_one(self, claimed: Dict[str, Any], *, now: Optional[str] = None) -> Dict[str, Any]:
        """Fence, send, audit, advance and release in ONE write-locked transaction.

        BEGIN IMMEDIATE is acquired before the final fence and held continuously
        through adapter.send(), the audit write, the state advance and the lease
        release. A competing recover()/claim() therefore cannot create a new
        generation between validation and the external side effect. This stage is
        Fake-only and zero-network, so holding the lock across send is acceptable.
        On error or crash the whole transaction rolls back: the message stays
        SENDING with its lease and recovery handles it. The delivery guarantee is
        at-least-once, never strictly exactly-once.
        """
        now = self._now(now)
        message_id = claimed['message_id']
        connection = self.connection
        payload = json.loads(claimed['payload'])
        if payload.get('marker') != TEST_MARKER:
            raise OutboxError('non_test_payload_blocked')

        connection.execute('BEGIN IMMEDIATE')
        try:
            # Final fence under the lock. An expired/superseded claim never reaches
            # the adapter, and no second consumer can reclaim while send() runs.
            self._assert_claim_current_locked(message_id, claimed.get('_generation'), now)
            result = self.adapter.send(payload)

            outcome = result.get('outcome', 'UNKNOWN_OUTCOME')
            if outcome not in rt.DELIVERY_OUTCOMES:
                raise OutboxError('unknown_delivery_outcome')
            if outcome == 'SUCCESS':
                classification = 'SUCCESS'
            elif result.get('permanent') or outcome == 'DEAD_LETTER':
                classification = 'PERMANENT'
            elif outcome in ('FAILURE', 'RETRY_WAIT', 'UNKNOWN_OUTCOME'):
                classification = 'RETRYABLE'
            else:
                raise OutboxError('unclassifiable_outcome')

            attempt_number = claimed['attempt_count'] + 1
            if classification == 'SUCCESS':
                target = 'SENT'
            elif classification == 'PERMANENT' or attempt_number >= self.max_attempts:
                target = 'DEAD_LETTER'
            else:
                target = 'RETRY_WAIT'
            # UNKNOWN_OUTCOME is retryable only; it can never reach a success state.
            if classification != 'SUCCESS' and target in ('SENT', 'DELIVERED'):
                raise OutboxError('unknown_outcome_cannot_succeed')
            if not rt.can_transition('SENDING', target):
                raise OutboxError('illegal_delivery_transition')

            error_type = _error_type(result, classification)
            if classification == 'PERMANENT':
                error_type = 'PERMANENT_FAILURE'
            elif attempt_number >= self.max_attempts and classification != 'SUCCESS':
                error_type = 'MAX_ATTEMPTS_EXCEEDED'

            # Defensive write-side re-check, still inside the same transaction.
            self._assert_claim_current_locked(message_id, claimed.get('_generation'), now)

            connection.execute('''INSERT INTO realtime_delivery_attempts
                (message_id, attempt_number, started_at, completed_at, outcome,
                 last_error_type, provider_message_id, response_diagnostics)
                VALUES (?,?,?,?,?,?,?,?)''',
                (message_id, attempt_number, now, now, outcome,
                 error_type or None, result.get('provider_message_id'),
                 rt.encoded({'classification': classification, 'marker': TEST_MARKER,
                             'network_requests': 0})))

            fields = {'status': target, 'attempt_count': attempt_number,
                      'last_error_type': error_type or None, 'updated_at': now}
            if target == 'SENT':
                fields['sent_at'] = now
                fields['provider_message_id'] = result.get('provider_message_id')
            elif target == 'RETRY_WAIT':
                fields['next_attempt_at'] = self.adapter.next_retry_at(attempt_number, now)
            elif target == 'DEAD_LETTER':
                fields['next_attempt_at'] = None
            assignment = ', '.join(key + '=?' for key in fields)
            connection.execute('UPDATE realtime_outbox SET ' + assignment + ' WHERE message_id=?',
                               (*fields.values(), message_id))
            connection.execute('DELETE FROM ' + V3_TABLE + ' WHERE message_id=?', (message_id,))

            if self._test_commit_failure:
                raise OutboxError('test_commit_failure')  # rolls back everything above
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
        return {'message_id': message_id, 'outcome': outcome,
                'classification': classification, 'status': target,
                'attempt_number': attempt_number}

    def confirm_delivery(self, message_id: str, *, now: Optional[str] = None,
                         provider_message_id: Optional[str] = None) -> str:
        """SENT -> DELIVERED on receipt. UNKNOWN receipts are rejected."""
        now = self._now(now)
        connection = self.connection
        connection.execute('BEGIN IMMEDIATE')
        try:
            row = connection.execute('SELECT status FROM realtime_outbox WHERE message_id=?',
                                     (message_id,)).fetchone()
            if not row:
                raise OutboxError('message_missing')
            if row['status'] == 'SENT':
                if not rt.can_transition('SENT', 'DELIVERED'):
                    raise OutboxError('illegal_delivery_transition')
                fields = {'status': 'DELIVERED', 'delivered_at': now, 'updated_at': now}
                if provider_message_id:
                    fields['provider_message_id'] = provider_message_id
                assignment = ', '.join(key + '=?' for key in fields)
                connection.execute('UPDATE realtime_outbox SET ' + assignment + ' WHERE message_id=?',
                                   (*fields.values(), message_id))
                target = 'DELIVERED'
            else:
                target = row['status']  # idempotent: no illegal transition, no fake success
            connection.commit()
            return target
        except BaseException:
            connection.rollback()
            raise

    def run_once(self, limit: int = 10, *, now: Optional[str] = None) -> List[Dict[str, Any]]:
        """Claim due messages and process each; a no-op when nothing is due."""
        now = self._now(now)
        results = []
        for claimed in self.claim(limit, now=now):
            results.append(self.process_one(claimed, now=now))
        return results
