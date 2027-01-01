"""Stage-two realtime event core: offline mapping, normalization, dedupe, scoring, Outbox.

TEST ONLY boundary: this module reads existing local fixtures / saved parser output,
never opens a network connection, never calls OpenAI, never sends a real message and
never writes any of the 20 existing production databases. All state lives in an
isolated realtime.sqlite3 (see realtime.py), and tests use temporary copies of it.

Stage-one contracts in realtime.py are reused unchanged. The only schema adjustment
is a forward, reversible v2 migration that ADDS realtime_score_basis; it never edits
the v1 tables or the v1 history.
"""
import hashlib
import re
import sqlite3
import unicodedata
from dataclasses import dataclass, field
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import parse_qsl, unquote, urlencode, urlsplit, urlunsplit

from . import news, realtime as rt, sources as source_registry

FIXTURES_DIR = Path(__file__).resolve().parent.parent / 'tests' / 'fixtures'
FIXTURE_FETCHED_AT = '2026-12-03T00:00:00+00:00'
RULE_TEMPLATE_VERSION = 'rule-template-v1'
CHANNEL = 'fake'
TEST_MARKER = 'TEST ONLY'

V2_MIGRATION_NAME = 'realtime_scoring_v2'
V2_TABLE = 'realtime_score_basis'
V2_INDEX = 'idx_realtime_score_basis_total'
V2_DDL = (
    'CREATE TABLE IF NOT EXISTS realtime_score_basis ('
    ' event_id TEXT PRIMARY KEY REFERENCES realtime_events(event_id),'
    ' authority INTEGER NOT NULL, breadth INTEGER NOT NULL, surprise INTEGER,'
    ' urgency INTEGER NOT NULL, evidence_completeness INTEGER NOT NULL,'
    ' historical_sensitivity INTEGER NOT NULL, total INTEGER NOT NULL,'
    ' importance_level TEXT NOT NULL, forced_trigger TEXT,'
    ' basis TEXT NOT NULL, created_at TEXT NOT NULL)',
    'CREATE INDEX IF NOT EXISTS ' + V2_INDEX + ' ON realtime_score_basis(total)',
)

# Nine offline sources. All metadata other than the fixture name and content type
# comes from the existing sources.SOURCES registry -- no duplicate registry.
SOURCE_META = {
    'FED': dict(fixture='sample.xml', content_type='xml', timezone='America/New_York',
                authority='TIER1_OFFICIAL', role='PRIMARY', parser='fed_evidence'),
    'ECB': dict(fixture='ecb.xml', content_type='xml', timezone='Europe/Frankfurt',
                authority='TIER1_OFFICIAL', role='PRIMARY', parser='ecb_evidence'),
    'BOJ': dict(fixture='boj.xml', content_type='xml', timezone='Asia/Tokyo',
                authority='TIER1_OFFICIAL', role='PRIMARY', parser='boj_pdf'),
    'EIA': dict(fixture='eia.xml', content_type='xml', timezone='America/New_York',
                authority='TIER1_OFFICIAL', role='PRIMARY', parser='eia_wpsr'),
    'OFAC': dict(fixture='ofac.html', content_type='html', timezone='America/New_York',
                 authority='TIER1_OFFICIAL', role='PRIMARY', parser='ofac_evidence'),
    'CFTC': dict(fixture='cftc.html', content_type='html', timezone='America/New_York',
                 authority='TIER1_OFFICIAL', role='PRIMARY', parser='list_pages'),
    'BEA': dict(fixture='bea.xml', content_type='xml', timezone='America/New_York',
                authority='TIER1_OFFICIAL', role='PRIMARY', parser='news_feed'),
    'WHITEHOUSE': dict(fixture='whitehouse.xml', content_type='xml', timezone='America/New_York',
                       authority='TIER1_OFFICIAL', role='PRIMARY', parser='news_feed'),
    'EU_COMMISSION': dict(fixture='eu_commission.xml', content_type='xml', timezone='Europe/Brussels',
                          authority='TIER1_OFFICIAL', role='PRIMARY', parser='news_feed'),
}
NINE_SOURCES = tuple(sorted(SOURCE_META))

# Deterministic category -> event type. Only these event types are hard triggers;
# free-text titles are never used to assert importance.
EVENT_TYPE_BY_CATEGORY = {
    'central_bank': 'rate_decision',
    'sanctions': 'sanctions',
    'energy': 'energy_supply',
    'economic_statistics': 'macro_indicator',
    'derivatives_regulation': 'regulation',
    'government_policy': 'government_policy',
    'eu_policy': 'eu_policy',
}
TRIGGER_EVENT_TYPES = {
    'rate_decision': 'central_bank_decision',
    'macro_indicator': 'key_macro_data',
    'sanctions': 'sanctions_export_control',
    'energy_supply': 'energy_supply_policy',
    'systemic_failure': 'systemic_failure',
    'ai_semiconductor': 'ai_semiconductor_policy',
}
ASSETS_BY_CATEGORY = {
    'central_bank': ['global_rates', 'fx'],
    'sanctions': ['global_equities', 'commodities'],
    'energy': ['crude_oil', 'natural_gas', 'energy_equities'],
    'economic_statistics': ['global_rates', 'us_equities'],
    'derivatives_regulation': ['derivatives', 'us_equities'],
    'government_policy': ['us_equities'],
    'eu_policy': ['eu_equities', 'eur'],
}
BREADTH_BY_CATEGORY = {
    'central_bank': 20, 'sanctions': 18, 'energy': 16, 'economic_statistics': 16,
    'derivatives_regulation': 14, 'government_policy': 14, 'eu_policy': 14,
}
URGENCY_BY_CATEGORY = {
    'central_bank': 12, 'sanctions': 12, 'energy': 10, 'economic_statistics': 10,
    'derivatives_regulation': 8, 'government_policy': 8, 'eu_policy': 8,
}
SENSITIVITY_BY_CATEGORY = {
    'central_bank': 10, 'sanctions': 9, 'energy': 8, 'economic_statistics': 8,
    'derivatives_regulation': 7, 'government_policy': 6, 'eu_policy': 6,
}
AUTHORITY_POINTS = {
    'TIER1_OFFICIAL': 25, 'TIER2_OFFICIAL': 18, 'CORPORATE_PRIMARY': 20,
    'MEDIA': 10, 'UNKNOWN': 0,
}
ENQUEUE_EVIDENCE = ('OFFICIAL_CONFIRMED', 'CORPORATE_PRIMARY', 'CORROBORATED')
TRACKING_PARAMS = {'fbclid', 'gclid', 'ref', 'source'}


@dataclass(frozen=True)
class OfflineInput:
    """Normalized, offline-only input. `transport_ok` is recorded but never used to
    upgrade evidence -- HTTP/local existence is not official confirmation."""
    source_id: str
    title: str
    url: str
    source_event_id: Optional[str] = None
    canonical_url: Optional[str] = None
    published_at_raw: Optional[str] = None
    official_published_at: Optional[str] = None
    official_timezone: str = 'unknown'
    body: str = ''
    summary: str = ''
    withdrawn: bool = False
    withdrawn_at: Optional[str] = None
    evidence_saved: bool = False
    transport_ok: bool = False
    raw_evidence_id: Optional[str] = None
    fetched_at: Optional[str] = None
    category: Optional[str] = None
    event_type: Optional[str] = None
    affected_assets: List[str] = field(default_factory=list)
    facts: List[str] = field(default_factory=list)
    unknowns: List[str] = field(default_factory=list)
    missing_fields: List[str] = field(default_factory=list)
    market_expected: Optional[float] = None
    market_actual: Optional[float] = None
    emergency: bool = False
    systemic_impact: bool = False


@dataclass(frozen=True)
class IngestResult:
    action: str  # inserted | duplicate | revised | withdrawn
    event_id: str
    enqueued: bool = False


@dataclass(frozen=True)
class ScoreResult:
    authority: int
    breadth: int
    surprise: Optional[int]
    urgency: int
    evidence_completeness: int
    historical_sensitivity: int
    total: int
    importance_level: str
    forced_trigger: Optional[str]
    basis: Dict[str, str]


class RealtimeEventError(ValueError):
    """Raised for an invalid stage-two input or an inconsistent v2 schema."""


def profile_for(source_id: str):
    """SourceProfile is just the existing Source plus offline metadata."""
    meta = SOURCE_META.get(source_id)
    if not meta:
        raise RealtimeEventError('unknown_source')
    existing = source_registry.get_source(source_id)
    return {
        'source_id': source_id,
        'name': existing.name,
        'hosts': existing.hosts,
        'category': existing.category,
        'feed_url': existing.feed_url,
        'fixture': meta['fixture'],
        'content_type': meta['content_type'],
        'timezone': meta['timezone'],
        'authority_level': meta['authority'],
        'evidence_role': meta['role'],
        'parser_version': meta['parser'] + '-v1',
    }


# ---------------------------------------------------------------------------
# Deterministic normalization (documented in docs/REALTIME_EVENTS.md)
# ---------------------------------------------------------------------------

def normalize_title(value: Optional[str]) -> str:
    """NFKC + whitespace collapse + casefold. Used ONLY for dedup keys."""
    if not value:
        return ''
    text = unicodedata.normalize('NFKC', str(value))
    return re.sub(r'\s+', ' ', text).strip().casefold()


def normalize_text(value: Optional[str]) -> str:
    """NFKC + whitespace collapse, preserving case for display."""
    if not value:
        return ''
    return re.sub(r'\s+', ' ', unicodedata.normalize('NFKC', str(value))).strip()


def canonicalize_url(value: Optional[str]) -> str:
    """Lowercase scheme/host, drop default port, collapse slashes, drop fragment,
    strip tracking params, sort remaining query params. Deterministic, offline."""
    if not value:
        return ''
    raw = str(value).strip()
    parts = urlsplit(raw)
    scheme = parts.scheme.lower()
    if scheme not in ('http', 'https'):
        return raw
    host = (parts.hostname or '').lower()
    try:
        port = parts.port
    except ValueError:
        port = None
    if (scheme == 'http' and port == 80) or (scheme == 'https' and port == 443):
        port = None
    netloc = host + ((':' + str(port)) if port else '')
    path = re.sub(r'/+', '/', unquote(parts.path or ''))
    if len(path) > 1 and path.endswith('/'):
        path = path[:-1]
    pairs = []
    for key, val in parse_qsl(parts.query, keep_blank_values=True):
        lower = key.lower()
        if lower.startswith('utm_') or lower in TRACKING_PARAMS:
            continue
        pairs.append((key, val))
    query = urlencode(sorted(pairs))
    return urlunsplit((scheme, netloc, path, query, ''))


def normalize_time(value: Optional[str]) -> Tuple[Optional[str], str]:
    """Return (UTC ISO with +00:00, state). Naive/absent/unparseable => unknown;
    never assume a timezone and never substitute fetch time for publish time."""
    if value is None or str(value).strip() == '':
        return None, 'missing'
    text = str(value).strip()
    parsed = None
    try:
        parsed = datetime.fromisoformat(text.replace('Z', '+00:00'))
    except ValueError:
        try:
            parsed = parsedate_to_datetime(text)
        except (TypeError, ValueError, OverflowError):
            return None, 'unparseable'
    if parsed is None or parsed.tzinfo is None:
        return None, 'naive_timezone_unknown'
    return parsed.astimezone(timezone.utc).isoformat(), 'ok'


def digest(value: str) -> str:
    return hashlib.sha256(value.encode('utf-8')).hexdigest()


def stable_identity(inp: OfflineInput, profile=None) -> str:
    """Version-FAMILY identity. The exact version is content_digest(), never here.

    Keeping family and exact fingerprint separate is what allows a title or time
    change to become a revision instead of a brand-new event. With source_event_id
    we use source_id + source_event_id; without one we use source_id + canonical_url
    (a stable event family). Only when the URL is missing do we fall back to the
    conservative source_id + UTC time + normalized title combination.
    """
    canonical = canonicalize_url(inp.canonical_url or inp.url)
    if inp.source_event_id:
        return 'sid:' + inp.source_id + ':' + inp.source_event_id
    if canonical:
        return 'fam:' + inp.source_id + ':' + canonical
    return ('fam-conservative:' + inp.source_id + '|'
            + (inp.official_published_at or 'unknown') + '|' + normalize_title(inp.title))


def content_digest(inp: OfflineInput) -> str:
    """Content change detector. Title/time/body/withdrawal are all content."""
    canonical = canonicalize_url(inp.canonical_url or inp.url)
    payload = rt.encoded([
        normalize_title(inp.title), canonical, inp.official_published_at or 'unknown',
        normalize_text(inp.body), bool(inp.withdrawn),
    ])
    return digest(payload)


def event_id_for(dedupe_key: str, content_hash: str) -> str:
    return 'ev_' + digest(dedupe_key + '|' + content_hash)[:32]


# ---------------------------------------------------------------------------
# Offline input mapping -- reuse existing parsers, never rewrite them
# ---------------------------------------------------------------------------

def from_parsed_record(record: Dict[str, Any], source_id: str, **overrides) -> OfflineInput:
    """Map one record from news.parse_feed() into OfflineInput.

    `news.parse_feed` already validates official links, parses UTC times, and
    preserves raw time text. We only re-key identity onto the canonical URL so
    equivalent URLs from different formats dedupe together.
    """
    profile = profile_for(source_id)
    canonical = canonicalize_url(record.get('url') or '')
    source_event_id = record.get('source_guid') or (
        'url-' + digest(canonical)[:32] if canonical else None)
    published_at = record.get('published_at')
    published_utc, _ = normalize_time(published_at)
    raw_time = record.get('published_at_raw') or published_at
    body = (record.get('body') or record.get('summary') or record.get('description')
            or record.get('statement_body') or '')
    raw_id = record.get('raw_evidence_id') or (
        'offline-' + source_id.lower() + '-' + digest(canonical)[:16])
    withdrawn = bool(record.get('withdrawal_evidence')) or normalize_title(
        record.get('title')).startswith('[withdrawn]')
    values = dict(
        source_id=source_id,
        title=normalize_text(record.get('title')),
        url=record.get('url') or '',
        source_event_id=source_event_id,
        canonical_url=canonical,
        published_at_raw=raw_time,
        official_published_at=published_utc,
        official_timezone=profile['timezone'],
        body=body,
        summary=record.get('summary') or normalize_text(record.get('title')),
        withdrawn=withdrawn,
        withdrawn_at=record.get('withdrawn_at'),
        evidence_saved=True,
        transport_ok=True,
        raw_evidence_id=raw_id,
        fetched_at=record.get('fetched_at'),
        category=record.get('category') or profile['category'],
    )
    values.update(overrides)
    return OfflineInput(**values)


def offline_sample(source_id: str, *, fixtures_dir=None) -> List[OfflineInput]:
    """One or more normal offline samples for a source, from TEST ONLY fixtures."""
    profile = profile_for(source_id)
    folder = Path(fixtures_dir) if fixtures_dir else FIXTURES_DIR
    payload = (folder / profile['fixture']).read_bytes()
    records, _warnings = news.parse_feed(payload, FIXTURE_FETCHED_AT, source_id)
    if not records:
        raise RealtimeEventError('no_offline_records:' + source_id)
    return [from_parsed_record(record, source_id) for record in records]


# ---------------------------------------------------------------------------
# Evidence + six-dimension deterministic scoring
# ---------------------------------------------------------------------------

def ensure_source(connection, profile) -> None:
    """Register the source row that realtime_events.source_id references."""
    if connection.execute(
            'SELECT 1 FROM realtime_sources WHERE source_id=?',
            (profile['source_id'],)).fetchone():
        return
    entry = rt.SourceRegistryEntry(
        source_id=profile['source_id'], display_name=profile['name'],
        category=profile['category'], parser_name=profile['parser_version'],
        authority_level=profile['authority_level'], evidence_role=profile['evidence_role'],
        feed_or_api_url=profile['feed_url'] or None,
        content_type=profile['content_type'], parser_version=profile['parser_version'],
        publication_timezone=profile['timezone'], manual_validation_required=True,
        review_status='MANUAL_REVIEW', health_status='UNKNOWN')
    try:
        rt.insert_source(connection, entry)
    except sqlite3.IntegrityError:
        pass  # concurrent registration; the row we need already exists


def determine_evidence(inp: OfflineInput, profile=None) -> str:
    """HTTP 200 / local fixture existence alone never produces OFFICIAL_CONFIRMED."""
    if inp.withdrawn:
        return 'WITHDRAWN'
    if profile is None:
        return 'UNVERIFIED'
    host = urlsplit(canonicalize_url(inp.url)).hostname or ''
    checks = {
        'official_domain': host in profile['hosts'],
        'source_identity': profile['source_id'] in NINE_SOURCES,
        'content_type': profile['content_type'] in ('xml', 'html', 'json', 'pdf', 'text'),
        'structure': bool(inp.title and inp.url),
        'evidence_saved': bool(inp.evidence_saved and inp.raw_evidence_id),
    }
    if not all(checks.values()):
        return 'UNVERIFIED'
    # Official time is one of the plan's confirmation checks. Missing time is not
    # fabricated: it downgrades to PARTIAL and is listed in missing_fields.
    if not inp.official_published_at:
        return 'PARTIAL'
    if profile['authority_level'] == 'CORPORATE_PRIMARY':
        return 'CORPORATE_PRIMARY'
    return 'OFFICIAL_CONFIRMED'


def _surprise_points(inp: OfflineInput) -> Tuple[Optional[int], str]:
    if inp.market_expected is None or inp.market_actual is None:
        return None, 'no_reliable_expectation:surprise_unknown_not_guessed'
    expected = float(inp.market_expected)
    actual = float(inp.market_actual)
    if expected == 0:
        return None, 'zero_expectation_baseline:surprise_unknown'
    deviation = abs(actual - expected) / abs(expected)
    points = max(0, min(20, round(deviation * 100)))
    return points, 'expectation_deviation={:.4f}->{}'.format(deviation, points)


def score_event(inp: OfflineInput, profile=None, evidence_status: str = 'UNVERIFIED') -> ScoreResult:
    """Six deterministic dimensions from plan lines 325-332, total 0-100."""
    category = inp.category or (profile or {}).get('category') or 'unknown'
    authority_points = AUTHORITY_POINTS.get(
        (profile or {}).get('authority_level', 'UNKNOWN'), 0)
    breadth = BREADTH_BY_CATEGORY.get(category, 8)
    surprise, surprise_basis = _surprise_points(inp)
    urgency = URGENCY_BY_CATEGORY.get(category, 8)
    if inp.emergency or inp.systemic_impact:
        urgency = 15
    complete_fields = sum(bool(value) for value in (
        inp.title, inp.official_published_at, inp.body, inp.url,
        inp.raw_evidence_id, inp.source_event_id))
    evidence_points = min(10, complete_fields * 2)
    sensitivity = SENSITIVITY_BY_CATEGORY.get(category, 3)
    total = authority_points + breadth + (surprise or 0) + urgency + evidence_points + sensitivity
    total = max(0, min(100, total))

    event_type = inp.event_type or EVENT_TYPE_BY_CATEGORY.get(category, 'other')
    trigger = TRIGGER_EVENT_TYPES.get(event_type)
    level = 'P0' if total >= 85 else 'P1' if total >= 70 else 'P2' if total >= 50 else 'P3'
    # Lower rank number = higher priority. A forced-trigger event cannot be
    # demoted below P1 by the numeric score.
    if trigger and _level_rank(level) > _level_rank('P1'):
        level = 'P1'
        total = max(total, 70)
    if inp.emergency or inp.systemic_impact:
        level = 'P0'
        total = max(total, 85)
        trigger = trigger or 'emergency_override'
    if evidence_status in ('UNVERIFIED', 'UNAVAILABLE'):
        # Low evidence never upgrades: score is retained but the level is capped
        # so a low-evidence item cannot masquerade as an immediate push.
        if _level_rank(level) < _level_rank('P2'):
            level = 'P2'
    basis = {
        'authority': '{}->{}'.format((profile or {}).get('authority_level', 'UNKNOWN'), authority_points),
        'breadth': '{}->{}'.format(category, breadth),
        'surprise': surprise_basis,
        'urgency': 'emergency={} systemic={} category={}->{}'.format(
            inp.emergency, inp.systemic_impact, category, urgency),
        'evidence_completeness': '{} fields present->{}'.format(complete_fields, evidence_points),
        'historical_sensitivity': '{}->{}'.format(category, sensitivity),
        'forced_trigger': str(trigger),
        'level': 'total={} level={}'.format(total, level),
    }
    return ScoreResult(authority_points, breadth, surprise, urgency, evidence_points,
                       sensitivity, total, level, trigger, basis)


def _level_rank(level: str) -> int:
    return {'P0': 0, 'P1': 1, 'P2': 2, 'P3': 3}[level]


def should_enqueue(event: rt.RealtimeEvent) -> bool:
    """P0/P1 + trusted evidence + at least one traceable fact. P2/P3 only stored.

    A rule-template message with no confirmed fact would be an empty push, so it
    is deliberately not enqueued.
    """
    return (event.importance_level in ('P0', 'P1')
            and event.evidence_status in ENQUEUE_EVIDENCE
            and bool(event.known_facts))


def render_rule_template_message(event: rt.RealtimeEvent) -> Dict[str, Any]:
    """Rule-based degraded message: no AI, no advice, no fabricated facts."""
    event.validate()
    if not event.known_facts:
        raise RealtimeEventError('message_without_confirmed_fact')
    payload = {
        'marker': TEST_MARKER,
        'payload_version': RULE_TEMPLATE_VERSION,
        'level': event.importance_level,
        'source': event.source_id,
        'event_short_id': event.event_id[:12],
        'title': event.title,
        'facts': list(event.known_facts),
        'mechanism_or_unknowns': list(event.unknowns),
        'verification': event.evidence_status + '/' + event.verification_status,
        'missing_fields': list(event.missing_fields),
        'official_url': event.canonical_url or event.source_url,
        'affected_assets': list(event.affected_assets),
        'ai_used': False,
        'trading_advice': None,
    }
    forbidden = {'recommendation', 'trade', 'advice', 'price_target', 'action'}
    if forbidden.intersection(payload):
        raise RealtimeEventError('forbidden_message_field')
    return payload


# ---------------------------------------------------------------------------
# Forward, reversible v2 migration (adds one table, never edits v1 history)
# ---------------------------------------------------------------------------

def v2_issues(connection) -> Tuple[str, ...]:
    issues = []
    rt.verify_schema(connection)  # v2 is only valid on a healthy v1 schema
    objects = {row[0] for row in connection.execute(
        "SELECT name FROM sqlite_master WHERE type IN ('table','index')")}
    applied = bool(connection.execute(
        'SELECT 1 FROM ' + rt.LEDGER_TABLE + ' WHERE name=?', (V2_MIGRATION_NAME,)).fetchone())
    if V2_TABLE not in objects:
        issues.append('missing_table:' + V2_TABLE)
    if V2_INDEX not in objects:
        issues.append('missing_index:' + V2_INDEX)
    if not applied:
        issues.append('ledger_missing:' + V2_MIGRATION_NAME)
    return tuple(issues)


def verify_v2(connection) -> None:
    issues = v2_issues(connection)
    if issues:
        raise RealtimeEventError('inconsistent_v2_schema:' + ','.join(issues))


def migrate_v2(connection) -> bool:
    """Idempotent forward migration. Only ADDs objects; user_version stays at v1."""
    rt.verify_schema(connection)
    if not v2_issues(connection):
        return False
    objects = {row[0] for row in connection.execute(
        "SELECT name FROM sqlite_master WHERE type IN ('table','index')")}
    if V2_TABLE in objects or V2_INDEX in objects:
        raise RealtimeEventError('partial_v2_schema')
    connection.execute('BEGIN IMMEDIATE')
    try:
        for statement in V2_DDL:
            connection.execute(statement)
        connection.execute('INSERT INTO ' + rt.LEDGER_TABLE + '(name, applied_at) VALUES (?, ?)',
                           (V2_MIGRATION_NAME, rt.utc_now()))
        connection.commit()
    except BaseException:
        connection.rollback()
        raise
    verify_v2(connection)
    return True


def downgrade_v2(connection, *, confirm_empty=False) -> bool:
    """Reverse v2 only. Refuses to drop score data unless explicitly confirmed."""
    if not v2_issues(connection):
        if not confirm_empty and connection.execute(
                'SELECT 1 FROM ' + V2_TABLE + ' LIMIT 1').fetchone():
            raise RealtimeEventError('v2_downgrade_would_drop_data')
        connection.execute('BEGIN IMMEDIATE')
        try:
            connection.execute('DROP TABLE IF EXISTS ' + V2_TABLE)
            connection.execute('DELETE FROM ' + rt.LEDGER_TABLE + ' WHERE name=?', (V2_MIGRATION_NAME,))
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
        return True
    return False


# ---------------------------------------------------------------------------
# Atomic write: event (+ optional outbox) + score basis in ONE transaction
# ---------------------------------------------------------------------------

def _write_atomically(connection, event: rt.RealtimeEvent,
                      message: Optional[rt.OutboxMessage], score: ScoreResult) -> None:
    event.validate()
    if message is not None:
        message.validate()
        if message.event_id != event.event_id:
            raise RealtimeEventError('message_event_mismatch')
    connection.execute('BEGIN IMMEDIATE')
    try:
        if event.revision_of_event_id:
            original = connection.execute(
                'SELECT event_id FROM realtime_events WHERE event_id=?',
                (event.revision_of_event_id,)).fetchone()
            if not original:
                raise RealtimeEventError('revision_target_missing')
        row = event.row()
        row['created_at'] = row.get('created_at') or rt.utc_now()
        row['updated_at'] = row['created_at']
        connection.execute('INSERT INTO realtime_events (' + ', '.join(row) + ') VALUES (' +
                           ', '.join('?' for _ in row) + ')', tuple(row.values()))
        if message is not None:
            now = message.created_at or rt.utc_now()
            connection.execute('''INSERT INTO realtime_outbox
                (message_id, event_id, channel, dedupe_key, payload_version, payload,
                 status, attempt_count, next_attempt_at, last_error_type, created_at,
                 sent_at, delivered_at, provider_message_id, updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',
                (message.message_id, message.event_id, message.channel, message.dedupe_key,
                 message.payload_version, rt.encoded(message.payload), message.status,
                 message.attempt_count, message.next_attempt_at, message.last_error_type,
                 now, message.sent_at, message.delivered_at, message.provider_message_id, now))
        connection.execute('''INSERT INTO realtime_score_basis
            (event_id, authority, breadth, surprise, urgency, evidence_completeness,
             historical_sensitivity, total, importance_level, forced_trigger, basis, created_at)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?)''',
            (event.event_id, score.authority, score.breadth, score.surprise, score.urgency,
             score.evidence_completeness, score.historical_sensitivity, score.total,
             score.importance_level, score.forced_trigger, rt.encoded(score.basis), rt.utc_now()))
        connection.commit()
    except BaseException:
        connection.rollback()
        raise


def ingest(connection, raw: Any, *, profile=None, now=None) -> IngestResult:
    """Normalize -> dedupe -> revise -> score -> atomically store (+ optional Outbox).

    `raw` is an OfflineInput or a dict of its fields. Repeated collection of an
    identical input returns the existing event and writes nothing.
    """
    verify_v2(connection)
    inp = raw if isinstance(raw, OfflineInput) else OfflineInput(**dict(raw))
    if not inp.source_id or not inp.title or not inp.url:
        raise RealtimeEventError('input_missing_required_fields')
    if profile is None:
        try:
            profile = profile_for(inp.source_id)
        except RealtimeEventError:
            # Unknown source: store an UNVERIFIED event, never upgrade it.
            profile = {'source_id': inp.source_id, 'name': inp.source_id, 'hosts': (),
                       'category': 'unknown', 'feed_url': '', 'fixture': '',
                       'content_type': 'unknown', 'timezone': 'unknown',
                       'authority_level': 'UNKNOWN', 'evidence_role': 'UNKNOWN',
                       'parser_version': 'unknown-v1'}
    now = now or rt.utc_now()
    ensure_source(connection, profile)

    dedupe_key = stable_identity(inp, profile)
    content_hash = content_digest(inp)
    event_id = event_id_for(dedupe_key, content_hash)
    existing = connection.execute(
        'SELECT event_id, content_hash FROM realtime_events WHERE dedupe_key=? '
        'ORDER BY created_at DESC, event_id DESC', (dedupe_key,)).fetchall()
    if existing:
        # An older version may be re-collected after a newer revision landed.
        # Match the exact fingerprint anywhere in the family; otherwise we would
        # try to re-insert a colliding event_id instead of returning duplicate.
        exact = next((row for row in existing if row['content_hash'] == content_hash), None)
        if exact:
            return IngestResult('duplicate', exact['event_id'], False)
    revision_of = existing[0]['event_id'] if existing else None
    action = 'withdrawn' if inp.withdrawn else 'revised' if revision_of else 'inserted'

    evidence = determine_evidence(inp, profile)
    score = score_event(inp, profile, evidence)
    category = inp.category or profile['category']
    event_type = inp.event_type or EVENT_TYPE_BY_CATEGORY.get(category, 'other')
    known_facts = list(inp.facts)
    unknowns = list(inp.unknowns)
    missing_fields = list(inp.missing_fields)
    if not known_facts and evidence in ENQUEUE_EVIDENCE:
        # Traceable, non-inferred fact: a trusted official source published this
        # exact title. Never infer market impact from the body text.
        known_facts.append('官方来源 {} 发布标题：{}'.format(
            inp.source_id, normalize_text(inp.title)))
    if not known_facts and 'known_facts' not in missing_fields:
        missing_fields.append('known_facts')
    if not inp.official_published_at:
        if 'official_published_at' not in missing_fields:
            missing_fields.append('official_published_at')
        unknowns.append('official_published_time_unknown')
    if not inp.body and 'body' not in missing_fields:
        missing_fields.append('body')
    if score.surprise is None:
        unknowns.append('surprise_unknown_no_reliable_expectation')

    event = rt.RealtimeEvent(
        event_id=event_id, event_type=event_type, source_id=inp.source_id,
        title=normalize_text(inp.title), parser_version=profile['parser_version'],
        content_hash=content_hash, dedupe_key=dedupe_key, evidence_status=evidence,
        verification_status='VERIFIED' if evidence in ('OFFICIAL_CONFIRMED', 'CORPORATE_PRIMARY') else 'UNVERIFIED',
        importance_level=score.importance_level, source_event_id=inp.source_event_id,
        source_url=inp.url, canonical_url=canonicalize_url(inp.canonical_url or inp.url),
        official_published_at=inp.official_published_at,
        official_timezone=inp.official_timezone or profile['timezone'],
        published_at_raw=inp.published_at_raw, discovered_at=now,
        evidence_saved_at=now if inp.evidence_saved else None, parsed_at=now, classified_at=now,
        impact_score=score.total,
        affected_assets=list(inp.affected_assets or ASSETS_BY_CATEGORY.get(category, [])),
        summary=normalize_text(inp.summary or inp.title), known_facts=known_facts,
        unknowns=unknowns, missing_fields=missing_fields,
        raw_evidence_id=inp.raw_evidence_id, revision_of_event_id=revision_of,
        withdrawn_at=inp.withdrawn_at or (now if inp.withdrawn else None))
    if inp.withdrawn:
        event.validate()  # WITHDRAWN requires withdrawn_at; enforced by contract too

    message = None
    if should_enqueue(event):
        message = rt.OutboxMessage(
            message_id='msg_' + event_id[:32], event_id=event_id, channel=CHANNEL,
            dedupe_key='outbox:' + event_id, payload_version=RULE_TEMPLATE_VERSION,
            payload=render_rule_template_message(event), created_at=now)
    _write_atomically(connection, event, message, score)
    return IngestResult(action, event_id, message is not None)
