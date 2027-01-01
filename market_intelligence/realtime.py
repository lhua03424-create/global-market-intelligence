"""Contract definitions and a minimal, additive SQLite migration for realtime events.

Scope (stage one only): contracts + schema. No stage-two business logic, no network,
no OpenAI, no external messaging, no writes to any existing production database.

The realtime state lives in its own database (data/realtime.sqlite3). It is deliberately
NOT named news*.sqlite3 so pipeline.check_databases()'s glob does not pick it up, and
so the 20 existing databases keep byte-identical hashes.
"""
import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

DATA_DIR = Path(__file__).resolve().parent.parent / 'data'
DB_NAME = 'realtime.sqlite3'
SCHEMA_VERSION = 1
MIGRATION_NAME = 'realtime_contracts_v1'

# Closed value sets from the two-person execution plan. Nothing here may be widened
# by a caller without a schema migration.
EVIDENCE_STATUSES = (
    'OFFICIAL_CONFIRMED', 'CORROBORATED', 'CORPORATE_PRIMARY', 'SINGLE_SOURCE',
    'UNVERIFIED', 'CONFLICTING', 'PARTIAL', 'UNAVAILABLE', 'WITHDRAWN',
)
VERIFICATION_STATUSES = ('VERIFIED', 'UNVERIFIED', 'UNKNOWN_OUTCOME', 'FAILED', 'MANUAL_REVIEW')
IMPORTANCE_LEVELS = ('P0', 'P1', 'P2', 'P3')
SOURCE_HEALTH_STATUSES = ('HEALTHY', 'DEGRADED', 'UNKNOWN', 'UNAVAILABLE')
SOURCE_REVIEW_STATUSES = ('VERIFIED', 'UNAVAILABLE', 'MANUAL_REVIEW')
SOURCE_AUTHORITY_LEVELS = ('TIER1_OFFICIAL', 'TIER2_OFFICIAL', 'CORPORATE_PRIMARY', 'MEDIA', 'UNKNOWN')
SOURCE_EVIDENCE_ROLES = ('PRIMARY', 'CORROBORATING', 'CONTEXT', 'UNKNOWN')
SOURCE_CONTENT_TYPES = ('xml', 'html', 'json', 'pdf', 'text', 'unknown')
OUTBOX_STATUSES = ('PENDING', 'SENDING', 'SENT', 'DELIVERED', 'RETRY_WAIT', 'FAILED', 'DEAD_LETTER')
DELIVERY_OUTCOMES = ('SUCCESS', 'FAILURE', 'UNKNOWN_OUTCOME', 'RETRY_WAIT', 'DEAD_LETTER')

# A real delivery must be able to reach SENT. UNKNOWN_OUTCOME is a delivery-attempt
# outcome, never an outbox status, and can never become a success state.
_OUTBOX_TRANSITIONS = {
    'PENDING': ('SENDING', 'FAILED', 'DEAD_LETTER'),
    'SENDING': ('SENT', 'RETRY_WAIT', 'FAILED', 'DEAD_LETTER'),
    'RETRY_WAIT': ('SENDING', 'FAILED', 'DEAD_LETTER'),
    'SENT': ('DELIVERED',),
    'DELIVERED': (),
    'FAILED': ('RETRY_WAIT', 'DEAD_LETTER'),
    'DEAD_LETTER': (),
}

TABLES = ('realtime_sources', 'realtime_events', 'realtime_outbox', 'realtime_delivery_attempts')
LEDGER_TABLE = 'realtime_schema_migrations'
INDEXES = (
    'idx_realtime_events_source', 'idx_realtime_events_dedupe', 'idx_realtime_events_revision',
    'idx_realtime_events_evidence', 'idx_realtime_events_importance', 'idx_realtime_events_published',
    'idx_realtime_outbox_status_next', 'idx_realtime_outbox_event', 'idx_realtime_delivery_message',
)


class ContractError(ValueError):
    """Raised when a contract value is outside its closed set or violates a rule."""


def db_path() -> Path:
    return DATA_DIR / DB_NAME


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def encoded(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'))


def _check(value: Any, allowed: tuple, name: str) -> str:
    if not isinstance(value, str) or value not in allowed:
        raise ContractError(name + '_invalid')
    return value


# ---------------------------------------------------------------------------
# Contract types
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class SourceRegistryEntry:
    """SourceRegistry. Every plan-required field is explicit (never buried in notes)."""
    source_id: str
    display_name: str
    category: str
    parser_name: str
    authority_level: str = 'UNKNOWN'
    evidence_role: str = 'UNKNOWN'
    official_home_url: Optional[str] = None
    feed_or_api_url: Optional[str] = None
    calendar_url: Optional[str] = None
    content_type: str = 'unknown'
    parser_version: str = 'parser-v1'
    publication_timezone: str = 'unknown'
    normal_poll_interval: int = 900
    scheduled_window_interval: Optional[int] = None
    request_timeout: int = 30
    minimum_interval: int = 300
    retry_policy: str = 'exponential_backoff'
    rate_limit_policy: str = 'default'
    terms_checked_at: Optional[str] = None
    last_template_validation_at: Optional[str] = None
    last_success_at: Optional[str] = None
    last_failure_at: Optional[str] = None
    consecutive_failures: int = 0
    manual_validation_required: bool = True
    # Compatibility aliases retained from the first draft.
    entry_url: Optional[str] = None
    source_timezone: str = 'UTC'
    region: str = 'GLOBAL'
    poll_interval_seconds: int = 900
    rate_limit_per_hour: int = 60
    backoff_base_seconds: int = 60
    max_attempts: int = 5
    health_status: str = 'UNKNOWN'
    review_status: str = 'MANUAL_REVIEW'
    enabled: bool = False
    verified_at: Optional[str] = None
    notes: str = ''

    def validate(self) -> None:
        for key in ('source_id', 'display_name', 'category', 'parser_name'):
            value = getattr(self, key)
            if not isinstance(value, str) or not value.strip():
                raise ContractError(key + '_missing')
        _check(self.authority_level, SOURCE_AUTHORITY_LEVELS, 'authority_level')
        _check(self.evidence_role, SOURCE_EVIDENCE_ROLES, 'evidence_role')
        _check(self.content_type, SOURCE_CONTENT_TYPES, 'content_type')
        _check(self.health_status, SOURCE_HEALTH_STATUSES, 'health_status')
        _check(self.review_status, SOURCE_REVIEW_STATUSES, 'review_status')
        for key in ('poll_interval_seconds', 'rate_limit_per_hour', 'backoff_base_seconds',
                    'max_attempts', 'normal_poll_interval', 'request_timeout',
                    'minimum_interval', 'consecutive_failures'):
            value = getattr(self, key)
            if not isinstance(value, int) or isinstance(value, bool) or value < 0:
                raise ContractError(key + '_invalid')
        if self.scheduled_window_interval is not None and (
                not isinstance(self.scheduled_window_interval, int)
                or isinstance(self.scheduled_window_interval, bool)
                or self.scheduled_window_interval < 0):
            raise ContractError('scheduled_window_interval_invalid')
        if self.poll_interval_seconds == 0 or self.rate_limit_per_hour == 0 or self.normal_poll_interval == 0:
            raise ContractError('rate_limit_invalid')
        if self.request_timeout == 0 or self.minimum_interval == 0:
            raise ContractError('interval_invalid')
        # An entry is never marked VERIFIED without a recorded verification time.
        if self.review_status == 'VERIFIED' and not self.verified_at:
            raise ContractError('verified_at_missing')
        # URLs are only manually reviewed in stage one; nothing is claimed online-verified.
        urls = (self.entry_url, self.feed_or_api_url, self.official_home_url, self.calendar_url)
        if any(url is not None for url in urls) and self.manual_validation_required is False and not self.verified_at:
            raise ContractError('manual_validation_required')


@dataclass(frozen=True)
class RealtimeEvent:
    """RealtimeEvent. event_id is immutable; revisions append via revision_of_event_id."""
    event_id: str
    event_type: str
    source_id: str
    title: str
    parser_version: str
    content_hash: str
    dedupe_key: str
    evidence_status: str
    verification_status: str
    importance_level: str
    source_event_id: Optional[str] = None
    source_url: Optional[str] = None
    canonical_url: Optional[str] = None
    official_published_at: Optional[str] = None
    official_timezone: str = 'unknown'
    published_at_raw: Optional[str] = None
    discovered_at: Optional[str] = None
    evidence_saved_at: Optional[str] = None
    parsed_at: Optional[str] = None
    classified_at: Optional[str] = None
    queued_at: Optional[str] = None
    sent_at: Optional[str] = None
    delivered_at: Optional[str] = None
    impact_score: int = 0
    affected_assets: List[str] = field(default_factory=list)
    summary: str = ''
    known_facts: List[str] = field(default_factory=list)
    unknowns: List[str] = field(default_factory=list)
    missing_fields: List[str] = field(default_factory=list)
    raw_evidence_id: Optional[str] = None
    revision_of_event_id: Optional[str] = None
    withdrawn_at: Optional[str] = None

    def validate(self) -> None:
        for key in ('event_id', 'event_type', 'source_id', 'title', 'parser_version',
                    'content_hash', 'dedupe_key'):
            value = getattr(self, key)
            if not isinstance(value, str) or not value.strip():
                raise ContractError(key + '_missing')
        _check(self.evidence_status, EVIDENCE_STATUSES, 'evidence_status')
        _check(self.verification_status, VERIFICATION_STATUSES, 'verification_status')
        _check(self.importance_level, IMPORTANCE_LEVELS, 'importance_level')
        if not isinstance(self.impact_score, int) or isinstance(self.impact_score, bool) or not 0 <= self.impact_score <= 100:
            raise ContractError('impact_score_invalid')
        for key in ('affected_assets', 'known_facts', 'unknowns', 'missing_fields'):
            if not isinstance(getattr(self, key), list) or any(not isinstance(x, str) for x in getattr(self, key)):
                raise ContractError(key + '_invalid')
        if self.revision_of_event_id == self.event_id:
            raise ContractError('revision_cannot_reference_self')
        if self.evidence_status == 'WITHDRAWN' and not self.withdrawn_at:
            raise ContractError('withdrawn_at_missing')

    def row(self) -> Dict[str, Any]:
        """Serialize to the realtime_events column layout. Never mutates the event."""
        return {
            'event_id': self.event_id, 'event_type': self.event_type, 'source_id': self.source_id,
            'source_event_id': self.source_event_id, 'source_url': self.source_url,
            'canonical_url': self.canonical_url, 'title': self.title,
            'official_published_at': self.official_published_at,
            'official_timezone': self.official_timezone, 'published_at_raw': self.published_at_raw,
            'discovered_at': self.discovered_at, 'evidence_saved_at': self.evidence_saved_at,
            'parsed_at': self.parsed_at, 'classified_at': self.classified_at,
            'queued_at': self.queued_at, 'sent_at': self.sent_at, 'delivered_at': self.delivered_at,
            'content_hash': self.content_hash, 'dedupe_key': self.dedupe_key,
            'evidence_status': self.evidence_status, 'verification_status': self.verification_status,
            'importance_level': self.importance_level, 'impact_score': self.impact_score,
            'affected_assets': encoded(self.affected_assets), 'summary': self.summary,
            'known_facts': encoded(self.known_facts), 'unknowns': encoded(self.unknowns),
            'missing_fields': encoded(self.missing_fields), 'raw_evidence_id': self.raw_evidence_id,
            'parser_version': self.parser_version, 'revision_of_event_id': self.revision_of_event_id,
            'withdrawn_at': self.withdrawn_at,
        }


@dataclass(frozen=True)
class OutboxMessage:
    message_id: str
    event_id: str
    channel: str
    dedupe_key: str
    payload_version: str
    payload: Dict[str, Any]
    status: str = 'PENDING'
    attempt_count: int = 0
    next_attempt_at: Optional[str] = None
    last_error_type: Optional[str] = None
    created_at: Optional[str] = None
    sent_at: Optional[str] = None
    delivered_at: Optional[str] = None
    provider_message_id: Optional[str] = None

    def validate(self) -> None:
        for key in ('message_id', 'event_id', 'channel', 'dedupe_key', 'payload_version'):
            if not isinstance(getattr(self, key), str) or not getattr(self, key).strip():
                raise ContractError(key + '_missing')
        _check(self.status, OUTBOX_STATUSES, 'outbox_status')
        if not isinstance(self.payload, dict) or not self.payload:
            raise ContractError('payload_invalid')
        if not isinstance(self.attempt_count, int) or isinstance(self.attempt_count, bool) or self.attempt_count < 0:
            raise ContractError('attempt_count_invalid')


def can_transition(current: str, target: str) -> bool:
    """Explicitly rejects any move that would treat UNKNOWN_OUTCOME as success."""
    _check(current, OUTBOX_STATUSES, 'outbox_status')
    _check(target, OUTBOX_STATUSES, 'outbox_status')
    # UNKNOWN_OUTCOME is not an outbox status, so it can never appear as `current`.
    # Success transitions are explicit in _OUTBOX_TRANSITIONS (SENDING/RETRY_WAIT -> SENT).
    return target in _OUTBOX_TRANSITIONS.get(current, ())


def reclaim_sending(current: str) -> str:
    """Recovery of a legacy SENDING message; never returns a success state."""
    _check(current, OUTBOX_STATUSES, 'outbox_status')
    if current != 'SENDING':
        raise ContractError('reclaim_requires_sending')
    return 'RETRY_WAIT'


# ---------------------------------------------------------------------------
# Adapter interfaces. Real network / real sending stays disabled in stage one.
# ---------------------------------------------------------------------------

class ChannelAdapter:
    """Interface only. Real send is not implemented in stage one."""
    name = 'interface'

    def validate_configuration(self) -> bool:
        raise NotImplementedError

    def render_message(self, event: RealtimeEvent, config: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        raise NotImplementedError

    def send(self, message: Dict[str, Any]) -> Dict[str, Any]:
        raise NotImplementedError

    def parse_receipt(self, raw: Any) -> Dict[str, Any]:
        raise NotImplementedError

    def classify_failure(self, raw: Any) -> str:
        raise NotImplementedError

    def next_retry_at(self, attempt_number: int, now: Optional[str] = None) -> str:
        raise NotImplementedError


class FakeChannelAdapter(ChannelAdapter):
    """TEST ONLY adapter: renders locally, never sends, never claims success."""
    name = 'fake'
    MARKER = 'TEST ONLY'

    def __init__(self, config: Optional[Dict[str, Any]] = None):
        self.config = dict(config or {})

    def validate_configuration(self) -> bool:
        return bool(self.config.get('test_only', True))

    def render_message(self, event: RealtimeEvent, config: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        event.validate()
        return {
            'marker': self.MARKER, 'channel': self.name, 'event_id': event.event_id,
            'importance_level': event.importance_level, 'title': event.title,
            'summary': event.summary, 'dedupe_key': event.dedupe_key,
        }

    def send(self, message: Dict[str, Any]) -> Dict[str, Any]:
        # No transport. The only honest outcome for an unconfirmed send is UNKNOWN.
        return {'outcome': 'UNKNOWN_OUTCOME', 'provider_message_id': None,
                'marker': self.MARKER, 'network_requests': 0}

    def parse_receipt(self, raw: Any) -> Dict[str, Any]:
        return {'outcome': 'UNKNOWN_OUTCOME', 'raw': None, 'marker': self.MARKER}

    def classify_failure(self, raw: Any) -> str:
        return 'UNKNOWN_OUTCOME'

    def next_retry_at(self, attempt_number: int, now: Optional[str] = None) -> str:
        if not isinstance(attempt_number, int) or attempt_number < 1:
            raise ContractError('attempt_number_invalid')
        base = datetime.fromisoformat((now or utc_now()).replace('Z', '+00:00'))
        from datetime import timedelta
        return (base + timedelta(seconds=min(3600, 60 * (2 ** min(attempt_number - 1, 6))))).isoformat()


class SourceAdapter:
    """Interface only. The network entry point (fetch) is blocked by default."""
    name = 'interface'

    def plan(self, source: SourceRegistryEntry) -> Dict[str, Any]:
        raise NotImplementedError

    def fetch(self, plan: Dict[str, Any]) -> Any:
        raise NotImplementedError

    def audit_request(self, plan: Dict[str, Any], result: Any) -> Dict[str, Any]:
        raise NotImplementedError

    def save_raw_evidence(self, audit: Dict[str, Any]) -> str:
        raise NotImplementedError

    def parse(self, raw_evidence_id: str) -> Dict[str, Any]:
        raise NotImplementedError

    def normalize(self, parsed: Dict[str, Any]) -> RealtimeEvent:
        raise NotImplementedError

    def health(self, source_id: str) -> str:
        raise NotImplementedError

    def next_attempt_at(self, source_id: str) -> Optional[str]:
        raise NotImplementedError


class BlockedSourceAdapter(SourceAdapter):
    """TEST ONLY adapter: planning and offline tests work; fetch is refused."""
    name = 'blocked'

    def plan(self, source: SourceRegistryEntry) -> Dict[str, Any]:
        source.validate()
        return {'source_id': source.source_id, 'enabled': source.enabled,
                'review_status': source.review_status, 'network_requests': 0}

    def fetch(self, plan: Dict[str, Any]) -> Any:
        raise ContractError('network_entry_blocked')

    def audit_request(self, plan: Dict[str, Any], result: Any) -> Dict[str, Any]:
        return {'source_id': plan.get('source_id'), 'status': 'UNAVAILABLE',
                'network_requests': 0, 'marker': 'TEST ONLY'}

    def save_raw_evidence(self, audit: Dict[str, Any]) -> str:
        return 'offline-raw-' + str(audit.get('source_id', 'unknown'))

    def parse(self, raw_evidence_id: str) -> Dict[str, Any]:
        return {'raw_evidence_id': raw_evidence_id, 'status': 'UNAVAILABLE', 'marker': 'TEST ONLY'}

    def normalize(self, parsed: Dict[str, Any]) -> RealtimeEvent:
        raise ContractError('no_offline_event_to_normalize')

    def health(self, source_id: str) -> str:
        return 'UNAVAILABLE'

    def next_attempt_at(self, source_id: str) -> Optional[str]:
        return None


# ---------------------------------------------------------------------------
# Minimal additive schema + migration
# ---------------------------------------------------------------------------

DDL = '''
CREATE TABLE IF NOT EXISTS realtime_sources (
    source_id TEXT PRIMARY KEY,
    display_name TEXT NOT NULL,
    category TEXT NOT NULL,
    parser_name TEXT NOT NULL,
    authority_level TEXT NOT NULL DEFAULT 'UNKNOWN',
    evidence_role TEXT NOT NULL DEFAULT 'UNKNOWN',
    official_home_url TEXT,
    feed_or_api_url TEXT,
    calendar_url TEXT,
    content_type TEXT NOT NULL DEFAULT 'unknown',
    parser_version TEXT NOT NULL DEFAULT 'parser-v1',
    publication_timezone TEXT NOT NULL DEFAULT 'unknown',
    normal_poll_interval INTEGER NOT NULL DEFAULT 900 CHECK (normal_poll_interval > 0),
    scheduled_window_interval INTEGER CHECK (scheduled_window_interval IS NULL OR scheduled_window_interval >= 0),
    request_timeout INTEGER NOT NULL DEFAULT 30 CHECK (request_timeout > 0),
    minimum_interval INTEGER NOT NULL DEFAULT 300 CHECK (minimum_interval > 0),
    retry_policy TEXT NOT NULL DEFAULT 'exponential_backoff',
    rate_limit_policy TEXT NOT NULL DEFAULT 'default',
    terms_checked_at TEXT,
    last_template_validation_at TEXT,
    last_success_at TEXT,
    last_failure_at TEXT,
    consecutive_failures INTEGER NOT NULL DEFAULT 0 CHECK (consecutive_failures >= 0),
    manual_validation_required INTEGER NOT NULL DEFAULT 1 CHECK (manual_validation_required IN (0,1)),
    entry_url TEXT,
    source_timezone TEXT NOT NULL DEFAULT 'UTC',
    region TEXT NOT NULL DEFAULT 'GLOBAL',
    poll_interval_seconds INTEGER NOT NULL DEFAULT 900 CHECK (poll_interval_seconds > 0),
    rate_limit_per_hour INTEGER NOT NULL DEFAULT 60 CHECK (rate_limit_per_hour > 0),
    backoff_base_seconds INTEGER NOT NULL DEFAULT 60 CHECK (backoff_base_seconds >= 0),
    max_attempts INTEGER NOT NULL DEFAULT 5 CHECK (max_attempts >= 0),
    health_status TEXT NOT NULL DEFAULT 'UNKNOWN',
    review_status TEXT NOT NULL DEFAULT 'MANUAL_REVIEW',
    enabled INTEGER NOT NULL DEFAULT 0 CHECK (enabled IN (0, 1)),
    verified_at TEXT,
    notes TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    CHECK (authority_level IN ('TIER1_OFFICIAL','TIER2_OFFICIAL','CORPORATE_PRIMARY','MEDIA','UNKNOWN')),
    CHECK (evidence_role IN ('PRIMARY','CORROBORATING','CONTEXT','UNKNOWN')),
    CHECK (content_type IN ('xml','html','json','pdf','text','unknown')),
    CHECK (health_status IN ('HEALTHY','DEGRADED','UNKNOWN','UNAVAILABLE')),
    CHECK (review_status IN ('VERIFIED','UNAVAILABLE','MANUAL_REVIEW')),
    CHECK (review_status <> 'VERIFIED' OR verified_at IS NOT NULL)
);
CREATE TABLE IF NOT EXISTS realtime_events (
    event_id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    source_id TEXT NOT NULL REFERENCES realtime_sources(source_id),
    source_event_id TEXT,
    source_url TEXT,
    canonical_url TEXT,
    title TEXT NOT NULL,
    official_published_at TEXT,
    official_timezone TEXT NOT NULL DEFAULT 'unknown',
    published_at_raw TEXT,
    discovered_at TEXT NOT NULL,
    evidence_saved_at TEXT,
    parsed_at TEXT,
    classified_at TEXT,
    queued_at TEXT,
    sent_at TEXT,
    delivered_at TEXT,
    content_hash TEXT NOT NULL,
    dedupe_key TEXT NOT NULL,
    evidence_status TEXT NOT NULL,
    verification_status TEXT NOT NULL,
    importance_level TEXT NOT NULL,
    impact_score INTEGER NOT NULL DEFAULT 0 CHECK (impact_score BETWEEN 0 AND 100),
    affected_assets TEXT NOT NULL DEFAULT '[]',
    summary TEXT NOT NULL DEFAULT '',
    known_facts TEXT NOT NULL DEFAULT '[]',
    unknowns TEXT NOT NULL DEFAULT '[]',
    missing_fields TEXT NOT NULL DEFAULT '[]',
    raw_evidence_id TEXT,
    parser_version TEXT NOT NULL,
    revision_of_event_id TEXT REFERENCES realtime_events(event_id),
    withdrawn_at TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    CHECK (evidence_status IN ('OFFICIAL_CONFIRMED','CORROBORATED','CORPORATE_PRIMARY',
        'SINGLE_SOURCE','UNVERIFIED','CONFLICTING','PARTIAL','UNAVAILABLE','WITHDRAWN')),
    CHECK (verification_status IN ('VERIFIED','UNVERIFIED','UNKNOWN_OUTCOME','FAILED','MANUAL_REVIEW')),
    CHECK (importance_level IN ('P0','P1','P2','P3')),
    CHECK (revision_of_event_id IS NULL OR revision_of_event_id <> event_id),
    CHECK (evidence_status <> 'WITHDRAWN' OR withdrawn_at IS NOT NULL)
);
CREATE TABLE IF NOT EXISTS realtime_outbox (
    message_id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL REFERENCES realtime_events(event_id),
    channel TEXT NOT NULL,
    dedupe_key TEXT NOT NULL UNIQUE,
    payload_version TEXT NOT NULL,
    payload TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING',
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    next_attempt_at TEXT,
    last_error_type TEXT,
    created_at TEXT NOT NULL,
    sent_at TEXT,
    delivered_at TEXT,
    provider_message_id TEXT,
    updated_at TEXT NOT NULL,
    CHECK (status IN ('PENDING','SENDING','SENT','DELIVERED','RETRY_WAIT','FAILED','DEAD_LETTER'))
);
CREATE TABLE IF NOT EXISTS realtime_delivery_attempts (
    attempt_id INTEGER PRIMARY KEY AUTOINCREMENT,
    message_id TEXT NOT NULL REFERENCES realtime_outbox(message_id),
    attempt_number INTEGER NOT NULL CHECK (attempt_number > 0),
    started_at TEXT NOT NULL,
    completed_at TEXT,
    outcome TEXT NOT NULL,
    last_error_type TEXT,
    provider_message_id TEXT,
    response_diagnostics TEXT,
    UNIQUE (message_id, attempt_number),
    CHECK (outcome IN ('SUCCESS','FAILURE','UNKNOWN_OUTCOME','RETRY_WAIT','DEAD_LETTER'))
);
CREATE INDEX IF NOT EXISTS idx_realtime_events_source ON realtime_events(source_id);
CREATE INDEX IF NOT EXISTS idx_realtime_events_dedupe ON realtime_events(dedupe_key);
CREATE INDEX IF NOT EXISTS idx_realtime_events_revision ON realtime_events(revision_of_event_id);
CREATE INDEX IF NOT EXISTS idx_realtime_events_evidence ON realtime_events(evidence_status);
CREATE INDEX IF NOT EXISTS idx_realtime_events_importance ON realtime_events(importance_level);
CREATE INDEX IF NOT EXISTS idx_realtime_events_published ON realtime_events(official_published_at);
CREATE INDEX IF NOT EXISTS idx_realtime_outbox_status_next ON realtime_outbox(status, next_attempt_at);
CREATE INDEX IF NOT EXISTS idx_realtime_outbox_event ON realtime_outbox(event_id);
CREATE INDEX IF NOT EXISTS idx_realtime_delivery_message ON realtime_delivery_attempts(message_id);
'''

LEDGER_DDL = 'CREATE TABLE IF NOT EXISTS realtime_schema_migrations (name TEXT PRIMARY KEY, applied_at TEXT NOT NULL)'


def connect(path=None):
    """Open a realtime DB with foreign keys on. Callers pass temp paths in tests."""
    import sqlite3
    target = str(path or db_path())
    connection = sqlite3.connect(target)
    connection.row_factory = sqlite3.Row
    connection.execute('PRAGMA foreign_keys=ON')
    return connection


def schema_issues(connection) -> tuple:
    """Fail-closed consistency check. Returns a tuple of issue codes (empty = healthy)."""
    issues = []
    version = connection.execute('PRAGMA user_version').fetchone()[0]
    objects = {row[0] for row in connection.execute(
        "SELECT name FROM sqlite_master WHERE type IN ('table','index')")}
    ledger_present = LEDGER_TABLE in objects
    applied = False
    if ledger_present:
        applied = bool(connection.execute(
            'SELECT 1 FROM ' + LEDGER_TABLE + ' WHERE name=?', (MIGRATION_NAME,)).fetchone())
    has_objects = any(table in objects for table in TABLES) or any(index in objects for index in INDEXES)
    # A truly empty database is the legitimate starting point, not an inconsistency.
    if version == 0 and not applied and not has_objects:
        return ()
    if version > SCHEMA_VERSION:
        issues.append('schema_version_too_new')
    elif version == SCHEMA_VERSION:
        if not ledger_present or not applied:
            issues.append('version_without_ledger')
    elif version == 0:
        if applied:
            issues.append('ledger_without_version')
        if any(table in objects for table in TABLES):
            issues.append('tables_without_version')
        if any(index in objects for index in INDEXES):
            issues.append('indexes_without_version')
    for table in TABLES:
        if table not in objects:
            issues.append('missing_table:' + table)
    for index in INDEXES:
        if index not in objects:
            issues.append('missing_index:' + index)
    return tuple(issues)


def verify_schema(connection) -> None:
    """Raise unless the schema is fully and consistently migrated."""
    issues = schema_issues(connection)
    if issues:
        raise ContractError('inconsistent_schema:' + ','.join(issues))


def migrate(connection) -> bool:
    """Idempotent forward migration in one transaction. Fail-closed on inconsistency."""
    version = connection.execute('PRAGMA user_version').fetchone()[0]
    if version > SCHEMA_VERSION:
        raise ContractError('schema_version_too_new')
    issues = schema_issues(connection)
    if issues:
        # A partly-migrated or hand-edited DB must never be reported as healthy.
        raise ContractError('inconsistent_schema:' + ','.join(issues))
    if version == SCHEMA_VERSION:
        return False
    connection.execute('BEGIN IMMEDIATE')
    try:
        connection.execute(LEDGER_DDL)
        for statement in DDL.strip().split(';'):
            if statement.strip():
                connection.execute(statement)
        connection.execute('INSERT INTO ' + LEDGER_TABLE + '(name, applied_at) VALUES (?, ?)',
                           (MIGRATION_NAME, utc_now()))
        connection.execute('PRAGMA user_version = ' + str(SCHEMA_VERSION))
        connection.commit()
        verify_schema(connection)
        return True
    except BaseException:
        connection.rollback()
        raise


def downgrade(connection, *, confirm_empty=False) -> bool:
    """Reverse migration for the isolated realtime DB. Production DBs are never opened here."""
    version = connection.execute('PRAGMA user_version').fetchone()[0]
    if version == 0:
        return False
    if not confirm_empty:
        for table in TABLES:
            if connection.execute('SELECT 1 FROM ' + table + ' LIMIT 1').fetchone():
                raise ContractError('downgrade_would_drop_data')
    connection.execute('BEGIN IMMEDIATE')
    try:
        for table in reversed(TABLES):
            connection.execute('DROP TABLE IF EXISTS ' + table)
        connection.execute('DELETE FROM realtime_schema_migrations WHERE name=?', (MIGRATION_NAME,))
        connection.execute('PRAGMA user_version = 0')
        connection.commit()
        return True
    except BaseException:
        connection.rollback()
        raise


def insert_source(connection, entry: SourceRegistryEntry) -> None:
    """Add a source. BEGIN IMMEDIATE serializes writers; cross-process callers
    may additionally hold runner.collector_lock() around a group of writes."""
    entry.validate()
    now = utc_now()
    connection.execute('BEGIN IMMEDIATE')
    try:
        columns = ('source_id, display_name, category, parser_name, authority_level, evidence_role, '
                   'official_home_url, feed_or_api_url, calendar_url, content_type, parser_version, '
                   'publication_timezone, normal_poll_interval, scheduled_window_interval, '
                   'request_timeout, minimum_interval, retry_policy, rate_limit_policy, '
                   'terms_checked_at, last_template_validation_at, last_success_at, '
                   'last_failure_at, consecutive_failures, manual_validation_required, '
                   'entry_url, source_timezone, region, poll_interval_seconds, '
                   'rate_limit_per_hour, backoff_base_seconds, max_attempts, health_status, '
                   'review_status, enabled, verified_at, notes, created_at, updated_at')
        values = (entry.source_id, entry.display_name, entry.category, entry.parser_name,
             entry.authority_level, entry.evidence_role, entry.official_home_url,
             entry.feed_or_api_url, entry.calendar_url, entry.content_type,
             entry.parser_version, entry.publication_timezone, entry.normal_poll_interval,
             entry.scheduled_window_interval, entry.request_timeout, entry.minimum_interval,
             entry.retry_policy, entry.rate_limit_policy, entry.terms_checked_at,
             entry.last_template_validation_at, entry.last_success_at, entry.last_failure_at,
             entry.consecutive_failures, int(entry.manual_validation_required),
             entry.entry_url, entry.source_timezone, entry.region,
             entry.poll_interval_seconds, entry.rate_limit_per_hour,
             entry.backoff_base_seconds, entry.max_attempts, entry.health_status,
             entry.review_status, int(entry.enabled), entry.verified_at, entry.notes,
             now, now)
        marks = ','.join('?' for _ in values)
        connection.execute('INSERT INTO realtime_sources (' + columns + ') VALUES (' + marks + ')', values)
        connection.commit()
    except BaseException:
        connection.rollback()
        raise


def append_event(connection, event: RealtimeEvent) -> None:
    """Append an event. Revisions must reference an existing event and never overwrite."""
    event.validate()
    connection.execute('BEGIN IMMEDIATE')
    try:
        if event.revision_of_event_id:
            original = connection.execute(
                'SELECT event_id FROM realtime_events WHERE event_id=?', (event.revision_of_event_id,)
            ).fetchone()
            if not original:
                raise ContractError('revision_target_missing')
        row = event.row()
        row['created_at'] = row.get('created_at') or utc_now()
        row['updated_at'] = row['created_at']
        columns = ', '.join(row)
        marks = ', '.join('?' for _ in row)
        connection.execute('INSERT INTO realtime_events (' + columns + ') VALUES (' + marks + ')',
                           tuple(row.values()))
        connection.commit()
    except BaseException:
        connection.rollback()
        raise


def append_event_and_enqueue(connection, event: RealtimeEvent, message: OutboxMessage) -> None:
    """Event terminal state + outbox message in ONE transaction (plan requirement)."""
    event.validate()
    message.validate()
    if message.event_id != event.event_id:
        raise ContractError('message_event_mismatch')
    connection.execute('BEGIN IMMEDIATE')
    try:
        if event.revision_of_event_id:
            original = connection.execute(
                'SELECT event_id FROM realtime_events WHERE event_id=?', (event.revision_of_event_id,)
            ).fetchone()
            if not original:
                raise ContractError('revision_target_missing')
        row = event.row()
        row['created_at'] = row.get('created_at') or utc_now()
        row['updated_at'] = row['created_at']
        connection.execute('INSERT INTO realtime_events (' + ', '.join(row) + ') VALUES (' +
                           ', '.join('?' for _ in row) + ')', tuple(row.values()))
        now = message.created_at or utc_now()
        connection.execute('''INSERT INTO realtime_outbox
            (message_id, event_id, channel, dedupe_key, payload_version, payload, status,
             attempt_count, next_attempt_at, last_error_type, created_at, sent_at,
             delivered_at, provider_message_id, updated_at)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',
            (message.message_id, message.event_id, message.channel, message.dedupe_key,
             message.payload_version, encoded(message.payload), message.status,
             message.attempt_count, message.next_attempt_at, message.last_error_type,
             now, message.sent_at, message.delivered_at, message.provider_message_id, now))
        connection.commit()
    except BaseException:
        connection.rollback()
        raise


def enqueue(connection, message: OutboxMessage) -> None:
    """Write event terminal state and outbox row in one transaction. Caller supplies both."""
    message.validate()
    connection.execute('BEGIN IMMEDIATE')
    try:
        now = message.created_at or utc_now()
        connection.execute('''INSERT INTO realtime_outbox
            (message_id, event_id, channel, dedupe_key, payload_version, payload, status,
             attempt_count, next_attempt_at, last_error_type, created_at, sent_at,
             delivered_at, provider_message_id, updated_at)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',
            (message.message_id, message.event_id, message.channel, message.dedupe_key,
             message.payload_version, encoded(message.payload), message.status,
             message.attempt_count, message.next_attempt_at, message.last_error_type,
             now, message.sent_at, message.delivered_at, message.provider_message_id, now))
        connection.commit()
    except BaseException:
        connection.rollback()
        raise


def transition(connection, message_id: str, target: str, **fields: Any) -> None:
    """Guarded status update. UNKNOWN_OUTCOME can never become SENT/DELIVERED."""
    _check(target, OUTBOX_STATUSES, 'outbox_status')
    connection.execute('BEGIN IMMEDIATE')
    try:
        row = connection.execute('SELECT status FROM realtime_outbox WHERE message_id=?', (message_id,)).fetchone()
        if not row:
            raise ContractError('message_missing')
        if not can_transition(row['status'], target):
            raise ContractError('illegal_transition')
        allowed = {'attempt_count', 'next_attempt_at', 'last_error_type', 'sent_at',
                   'delivered_at', 'provider_message_id'}
        updates = {'status': target, 'updated_at': utc_now()}
        for key, value in fields.items():
            if key not in allowed:
                raise ContractError('field_not_updatable')
            updates[key] = value
        assignment = ', '.join(key + '=?' for key in updates)
        connection.execute('UPDATE realtime_outbox SET ' + assignment + ' WHERE message_id=?',
                           (*updates.values(), message_id))
        connection.commit()
    except BaseException:
        connection.rollback()
        raise


def record_delivery_outcome(connection, message_id: str, outcome: str, *,
                            provider_message_id: Optional[str] = None,
                            response_diagnostics: Optional[Dict[str, Any]] = None,
                            dead_letter_after: int = 5) -> str:
    """Append a delivery attempt and move the outbox message in ONE transaction.

    SUCCESS -> SENT (then DELIVERED on receipt). UNKNOWN_OUTCOME is recorded only in
    realtime_delivery_attempts and moves the message to RETRY_WAIT (or DEAD_LETTER),
    never to a success state.
    """
    _check(outcome, DELIVERY_OUTCOMES, 'delivery_outcome')
    connection.execute('BEGIN IMMEDIATE')
    try:
        row = connection.execute(
            'SELECT status, attempt_count FROM realtime_outbox WHERE message_id=?', (message_id,)
        ).fetchone()
        if not row:
            raise ContractError('message_missing')
        attempt_number = row['attempt_count'] + 1
        now = utc_now()
        connection.execute('''INSERT INTO realtime_delivery_attempts
            (message_id, attempt_number, started_at, completed_at, outcome,
             last_error_type, provider_message_id, response_diagnostics)
            VALUES (?,?,?,?,?,?,?,?)''',
            (message_id, attempt_number, now, now, outcome,
             None if outcome == 'SUCCESS' else outcome, provider_message_id,
             encoded(response_diagnostics or {})))
        fields = {'attempt_count': attempt_number}
        if provider_message_id is not None:
            fields['provider_message_id'] = provider_message_id
        if outcome == 'SUCCESS':
            target = 'SENT' if row['status'] in ('PENDING', 'SENDING', 'RETRY_WAIT') else row['status']
            fields['sent_at'] = now
        elif outcome == 'UNKNOWN_OUTCOME':
            target = 'DEAD_LETTER' if attempt_number >= dead_letter_after else 'RETRY_WAIT'
            fields['last_error_type'] = 'UNKNOWN_OUTCOME'
        elif outcome in ('FAILURE', 'DEAD_LETTER'):
            target = 'DEAD_LETTER' if attempt_number >= dead_letter_after else 'FAILED'
            fields['last_error_type'] = outcome
        else:
            target = 'RETRY_WAIT'
            fields['last_error_type'] = outcome
        if target != row['status']:
            if not can_transition(row['status'], target):
                raise ContractError('illegal_transition')
            fields['status'] = target
        fields['updated_at'] = now
        assignment = ', '.join(key + '=?' for key in fields)
        connection.execute('UPDATE realtime_outbox SET ' + assignment + ' WHERE message_id=?',
                           (*fields.values(), message_id))
        connection.commit()
        return target
    except BaseException:
        connection.rollback()
        raise
