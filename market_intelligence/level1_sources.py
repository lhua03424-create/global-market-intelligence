"""Task 6 rework (authoritative plan stage three): first-batch level-1 source registration.

Hard boundary (Codex #125, rework #133): strictly offline. This module is STATIC DATA
plus a small deterministic fixture normalizer. It opens no connection, reads no
credential, makes no network request, calls no model and sends no message.

Two modelling rules govern this file after review #133:

1. ONE ENTRY == ONE INSTITUTION. ``AI_SEMI_OFFICIAL`` in plan line 615 is a SCOPE
   GROUP, not a single auditable source. It is recorded in ``AI_SEMI_CANDIDATE_PLAN``
   (independent candidates, government official and CORPORATE_PRIMARY separated)
   and is NOT counted in ``REGISTRATIONS``.

2. SOURCE FACTS != LOCAL PLAN. Every value that cannot be confirmed offline -- format,
   parser, timezone, rate limit and legal status -- is held at an explicit sentinel
   and is forbidden by ``validate_registration_facts()`` from being read as verified.
   Local scheduling recommendations (poll/window/acceleration) live only in
   ``CALENDAR_PLAN`` / ``ADAPTER_GAPS``. In particular ``rate_limit_per_hour`` is a
   sentinel, never derived from a poll interval.
"""
from dataclasses import dataclass
from typing import Any, Dict, Optional, Tuple

from . import realtime as rt

MARKER = 'TEST ONLY'

# 15 single-institution sources. The plan's 16th item ("key AI and semiconductor
# official sources") is a scope group and is deliberately NOT a registered source.
FIRST_BATCH_SOURCE_IDS: Tuple[str, ...] = (
    'FED', 'ECB', 'BOJ', 'PBOC', 'BOE', 'EIA', 'OPEC', 'SEC',
    'CFTC', 'OFAC', 'BLS', 'BEA', 'BIS', 'IMF', 'US_BIS_EXPORT_CONTROLS',
)

# --- Explicit sentinels for fields the schema cannot express as null -------------
# SourceRegistryEntry.validate() requires these to be positive integers, so the
# schema-minimum value 1 is used as a marker: "value unknown, NOT a provider fact
# and NOT a local schedule recommendation". validate_registration_facts() below
# forbids interpreting any of them as verified.
UNVERIFIED_NUMERIC_SENTINEL = 1
UNVERIFIED_POLICY = 'UNVERIFIED_MANUAL_REVIEW'
UNVERIFIED_PARSER = 'not_implemented'
UNVERIFIED_PARSER_VERSION = 'unregistered-v0'
UNVERIFIED_CONTENT_TYPE = 'unknown'
UNVERIFIED_TIMEZONE = 'unknown'
UNVERIFIED_REVIEW_STATUS = 'MANUAL_REVIEW'
# Local-plan (not source-fact) fields on the registry entry, kept schema-compatible.
LOCAL_PLAN_FIELDS: frozenset = frozenset({
    'normal_poll_interval', 'scheduled_window_interval', 'request_timeout',
    'minimum_interval', 'retry_policy', 'backoff_base_seconds', 'max_attempts',
    'poll_interval_seconds', 'rate_limit_per_hour', 'rate_limit_policy',
})

MAX_FIXTURE_TEXT_BYTES = 2048
EXPECTED_PARSER_VERSION = 'level1-parser-v1'


def _entry(
    source_id: str, *, display_name: str, category: str,
    authority_level: str = 'TIER1_OFFICIAL', evidence_role: str = 'PRIMARY',
    official_home_url: Optional[str] = None, feed_or_api_url: Optional[str] = None,
    region: str = 'GLOBAL', health_status: str = 'UNKNOWN', notes: str = '',
) -> rt.SourceRegistryEntry:
    """Build one fully explicit entry; unverifiable facts stay at unknown sentinels.

    Deliberately NO poll/timeout/rate-limit arguments: those are local plan, not
    source facts, and callers cannot smuggle a provider claim into the registry.
    """
    return rt.SourceRegistryEntry(
        source_id=source_id,
        display_name=display_name,
        category=category,
        parser_name=UNVERIFIED_PARSER,
        authority_level=authority_level,
        evidence_role=evidence_role,
        official_home_url=official_home_url,
        feed_or_api_url=feed_or_api_url,
        calendar_url=None,
        content_type=UNVERIFIED_CONTENT_TYPE,
        parser_version=UNVERIFIED_PARSER_VERSION,
        publication_timezone=UNVERIFIED_TIMEZONE,
        # Local-plan knobs: schema-valid sentinels, never provider facts.
        normal_poll_interval=UNVERIFIED_NUMERIC_SENTINEL,
        scheduled_window_interval=UNVERIFIED_NUMERIC_SENTINEL,
        request_timeout=UNVERIFIED_NUMERIC_SENTINEL,
        minimum_interval=UNVERIFIED_NUMERIC_SENTINEL,
        retry_policy=UNVERIFIED_POLICY,
        rate_limit_policy=UNVERIFIED_POLICY,
        # Verification / observation fields stay unset this round.
        terms_checked_at=None,
        last_template_validation_at=None,
        last_success_at=None,
        last_failure_at=None,
        consecutive_failures=0,
        manual_validation_required=True,
        # Compatibility aliases kept consistent with project-book fields.
        entry_url=feed_or_api_url,
        source_timezone=UNVERIFIED_TIMEZONE,
        region=region,
        poll_interval_seconds=UNVERIFIED_NUMERIC_SENTINEL,
        rate_limit_per_hour=UNVERIFIED_NUMERIC_SENTINEL,  # NOT 3600 // poll
        backoff_base_seconds=UNVERIFIED_NUMERIC_SENTINEL,
        max_attempts=UNVERIFIED_NUMERIC_SENTINEL,
        health_status=health_status,
        review_status=UNVERIFIED_REVIEW_STATUS,
        enabled=False,
        verified_at=None,
        notes=notes,
    )


def validate_registration_facts(entry: rt.SourceRegistryEntry) -> None:
    """Forbid reading any sentinel as a verified provider/source fact (review #133).

    Raises rt.ContractError when an entry asserts an offline-unverifiable format,
    parser, timezone, rate limit or legal status, or when its rate limit was
    derived from a poll interval.
    """
    entry.validate()
    if entry.review_status != UNVERIFIED_REVIEW_STATUS or entry.verified_at is not None:
        raise rt.ContractError('unverified_entry_must_stay_manual_review')
    if entry.enabled or not entry.manual_validation_required:
        raise rt.ContractError('unverified_entry_must_be_disabled')
    if entry.content_type != UNVERIFIED_CONTENT_TYPE:
        raise rt.ContractError('content_type_must_be_unknown')
    if entry.parser_name != UNVERIFIED_PARSER:
        raise rt.ContractError('parser_must_be_unverified')
    if entry.parser_version != UNVERIFIED_PARSER_VERSION:
        raise rt.ContractError('parser_version_must_be_unverified')
    if entry.publication_timezone != UNVERIFIED_TIMEZONE:
        raise rt.ContractError('timezone_must_be_unknown')
    if entry.calendar_url is not None:
        raise rt.ContractError('calendar_url_must_be_unverified')
    if entry.rate_limit_policy != UNVERIFIED_POLICY or entry.retry_policy != UNVERIFIED_POLICY:
        raise rt.ContractError('policy_must_be_unverified')
    # Provider rate limit is a sentinel, never a number inferred from local polling.
    if entry.rate_limit_per_hour != UNVERIFIED_NUMERIC_SENTINEL:
        raise rt.ContractError('provider_rate_limit_must_be_unverified')
    if entry.rate_limit_per_hour == 3600 // entry.normal_poll_interval:
        raise rt.ContractError('provider_rate_limit_derived_from_poll')
    for field in ('normal_poll_interval', 'scheduled_window_interval', 'request_timeout',
                  'minimum_interval', 'poll_interval_seconds', 'rate_limit_per_hour',
                  'backoff_base_seconds', 'max_attempts'):
        if getattr(entry, field) != UNVERIFIED_NUMERIC_SENTINEL:
            raise rt.ContractError(field + '_must_be_unverified_sentinel')


_UNVERIFIED_NOTE = (
    '首批静态登记：官方入口、格式、解析器、时区、限流与法律条款未经受控真实验收确认；'
    '本轮零网络，可核实字段保持 null/unknown/MANUAL_REVIEW，数值字段用 sentinel 标记，'
    '不得宣称在线可用；轮询/加速建议见 CalendarPlan/AdapterGap。'
)

REGISTRATIONS: Tuple[rt.SourceRegistryEntry, ...] = (
    # --- entries with URLs taken from the existing local registry (not live-verified)
    _entry('FED', display_name='Federal Reserve Board / FOMC', category='central_bank',
           official_home_url='https://www.federalreserve.gov/',
           feed_or_api_url='https://www.federalreserve.gov/feeds/press_all.xml',
           region='US',
           notes='URL 来自既有本地来源注册表；格式/解析器/时区/限流未核实。' + _UNVERIFIED_NOTE),
    _entry('ECB', display_name='European Central Bank', category='central_bank',
           official_home_url='https://www.ecb.europa.eu/',
           feed_or_api_url='https://www.ecb.europa.eu/rss/press.html',
           region='EURO_AREA',
           notes='URL 来自既有本地来源注册表；格式/解析器/时区/限流未核实。' + _UNVERIFIED_NOTE),
    _entry('BOJ', display_name='Bank of Japan', category='central_bank',
           official_home_url='https://www.boj.or.jp/',
           feed_or_api_url='https://www.boj.or.jp/en/rss/whatsnew.xml',
           region='JP',
           notes='URL 来自既有本地来源注册表；格式/解析器/时区/限流未核实。' + _UNVERIFIED_NOTE),
    _entry('PBOC', display_name='People\'s Bank of China', category='central_bank',
           region='CN', notes=_UNVERIFIED_NOTE),
    _entry('BOE', display_name='Bank of England', category='central_bank',
           region='UK', notes=_UNVERIFIED_NOTE),
    _entry('EIA', display_name='U.S. Energy Information Administration', category='energy',
           official_home_url='https://www.eia.gov/',
           feed_or_api_url='https://www.eia.gov/rss/todayinenergy.xml',
           region='US',
           notes='URL 来自既有本地来源注册表；格式/解析器/时区/限流未核实。' + _UNVERIFIED_NOTE),
    _entry('OPEC', display_name='Organization of the Petroleum Exporting Countries',
           category='energy', official_home_url='https://www.opec.org/',
           feed_or_api_url='https://www.opec.org/press-releases.html',
           region='MULTINATIONAL', health_status='UNAVAILABLE',
           notes='既有注册记录为 HTTP 403 / blocked_by_upstream，保留 UNAVAILABLE；'
                 + _UNVERIFIED_NOTE),
    _entry('SEC', display_name='U.S. Securities and Exchange Commission',
           category='company_filing', official_home_url='https://www.sec.gov/',
           feed_or_api_url='https://www.sec.gov/Archives/edgar/xbrlrss.all.xml',
           region='US',
           notes='URL 来自既有本地来源注册表；格式/解析器/时区/限流未核实。' + _UNVERIFIED_NOTE),
    _entry('CFTC', display_name='U.S. Commodity Futures Trading Commission',
           category='derivatives_regulation', official_home_url='https://www.cftc.gov/',
           feed_or_api_url='https://www.cftc.gov/PressRoom/PressReleases',
           region='US',
           notes='既有注册记录：RSS 停用、改官方列表页；本轮未联网复核。' + _UNVERIFIED_NOTE),
    _entry('OFAC', display_name='U.S. Office of Foreign Assets Control',
           category='sanctions', official_home_url='https://ofac.treasury.gov/',
           feed_or_api_url='https://ofac.treasury.gov/recent-actions',
           region='US',
           notes='既有注册记录：RSS 已停用；本轮未联网复核。' + _UNVERIFIED_NOTE),
    _entry('BLS', display_name='U.S. Bureau of Labor Statistics',
           category='employment', official_home_url='https://www.bls.gov/',
           feed_or_api_url='https://www.bls.gov/feed/empsit.rss',
           region='US', health_status='UNAVAILABLE',
           notes='旧端点反复 403 已冻结，保留 UNAVAILABLE；替代入口另在 sources.py 登记。'
                 + _UNVERIFIED_NOTE),
    _entry('BEA', display_name='U.S. Bureau of Economic Analysis',
           category='economic_statistics', official_home_url='https://www.bea.gov/',
           feed_or_api_url='https://apps.bea.gov/rss/rss.xml',
           region='US',
           notes='URL 来自既有本地来源注册表；格式/解析器/时区/限流未核实。' + _UNVERIFIED_NOTE),
    # --- new entries: no verified endpoint, no adapter, explicitly manual-review
    _entry('BIS', display_name='Bank for International Settlements',
           category='central_bank', region='GLOBAL', notes=_UNVERIFIED_NOTE),
    _entry('IMF', display_name='International Monetary Fund',
           category='economic_statistics', region='GLOBAL', notes=_UNVERIFIED_NOTE),
    _entry('US_BIS_EXPORT_CONTROLS',
           display_name='U.S. Bureau of Industry and Security - export controls',
           category='export_control', region='US',
           notes='美国商务部工业与安全局出口管制正式公告；入口未在受控真实验收确认。'
                 + _UNVERIFIED_NOTE),
)

REGISTRATION_BY_ID = {entry.source_id: entry for entry in REGISTRATIONS}


# --- AI / semiconductor: a SCOPE GROUP, not a registered source (review #133) ----
@dataclass(frozen=True)
class CandidateSource:
    """One candidate institution. NOT a SourceRegistryEntry and NOT counted as a source."""
    candidate_id: str
    institution_name: str
    category: str              # government_official | corporate_primary
    authority_level: str       # TIER1_OFFICIAL | CORPORATE_PRIMARY
    evidence_role: str
    region: str
    status: str = 'CANDIDATE_MANUAL_REVIEW'
    note: str = ''


_AI_CANDIDATE_NOTE = '候选机构；端点/格式/解析器/时区/限流均未核实，未登记、不计入来源数。'

AI_SEMI_CANDIDATE_PLAN: Tuple[CandidateSource, ...] = (
    CandidateSource('AI_SEMI_US_BIS', 'U.S. Bureau of Industry and Security',
                    'government_official', 'TIER1_OFFICIAL', 'PRIMARY', 'US', note=_AI_CANDIDATE_NOTE),
    CandidateSource('AI_SEMI_WH_OSTP', 'White House Office of Science and Technology Policy',
                    'government_official', 'TIER1_OFFICIAL', 'PRIMARY', 'US', note=_AI_CANDIDATE_NOTE),
    CandidateSource('AI_SEMI_EU_COMMISSION', 'European Commission (digital / chips act)',
                    'government_official', 'TIER1_OFFICIAL', 'PRIMARY', 'EURO_AREA', note=_AI_CANDIDATE_NOTE),
    CandidateSource('AI_SEMI_CN_CAC', 'Cyberspace Administration of China',
                    'government_official', 'TIER1_OFFICIAL', 'PRIMARY', 'CN', note=_AI_CANDIDATE_NOTE),
    CandidateSource('AI_SEMI_CN_MIIT', 'Ministry of Industry and Information Technology (CN)',
                    'government_official', 'TIER1_OFFICIAL', 'PRIMARY', 'CN', note=_AI_CANDIDATE_NOTE),
    CandidateSource('AI_SEMI_CN_MOFCOM', 'Ministry of Commerce (CN)',
                    'government_official', 'TIER1_OFFICIAL', 'PRIMARY', 'CN', note=_AI_CANDIDATE_NOTE),
    CandidateSource('AI_SEMI_JP_METI', 'Ministry of Economy, Trade and Industry (JP)',
                    'government_official', 'TIER1_OFFICIAL', 'PRIMARY', 'JP', note=_AI_CANDIDATE_NOTE),
    CandidateSource('AI_SEMI_CORP_NVIDIA', 'NVIDIA (corporate primary announcements)',
                    'corporate_primary', 'CORPORATE_PRIMARY', 'PRIMARY', 'US', note=_AI_CANDIDATE_NOTE),
    CandidateSource('AI_SEMI_CORP_AMD', 'AMD (corporate primary announcements)',
                    'corporate_primary', 'CORPORATE_PRIMARY', 'PRIMARY', 'US', note=_AI_CANDIDATE_NOTE),
    CandidateSource('AI_SEMI_CORP_TSMC', 'TSMC (corporate primary announcements)',
                    'corporate_primary', 'CORPORATE_PRIMARY', 'PRIMARY', 'TW', note=_AI_CANDIDATE_NOTE),
    CandidateSource('AI_SEMI_CORP_ASML', 'ASML (corporate primary announcements)',
                    'corporate_primary', 'CORPORATE_PRIMARY', 'PRIMARY', 'NL', note=_AI_CANDIDATE_NOTE),
)
CANDIDATE_BY_ID = {c.candidate_id: c for c in AI_SEMI_CANDIDATE_PLAN}
# US BIS export controls is already a single registered source; candidates must not duplicate it.
DUPLICATE_CANDIDATE_IDS = frozenset({'AI_SEMI_US_BIS'})


@dataclass(frozen=True)
class AdapterGap:
    source_id: str
    existing_adapter: str
    gap: str
    status: str


ADAPTER_GAPS: Tuple[AdapterGap, ...] = (
    AdapterGap('FED', 'market_intelligence.fed_evidence',
               '静态登记补全 28 字段；现有适配器仅在本地注册，未做在线解析验证', 'CONTRACT_GAP_RECORDED'),
    AdapterGap('ECB', 'market_intelligence.ecb_evidence',
               '静态登记补全 28 字段；现有适配器仅在本地注册，未做在线解析验证', 'CONTRACT_GAP_RECORDED'),
    AdapterGap('BOJ', 'market_intelligence.boj_pdf / boj_evidence',
               '静态登记补全 28 字段；现有适配器仅在本地注册，未做在线解析验证', 'CONTRACT_GAP_RECORDED'),
    AdapterGap('EIA', 'market_intelligence.eia_wpsr',
               '静态登记补全 28 字段；现有适配器仅在本地注册，未做在线解析验证', 'CONTRACT_GAP_RECORDED'),
    AdapterGap('OPEC', 'none',
               '无可用适配器；既有 403 记录保留，未联网复核', 'NO_ADAPTER_MANUAL_REVIEW'),
    AdapterGap('SEC', 'market_intelligence.news (official RSS)',
               '静态登记补全 28 字段；现有适配器仅在本地注册，未做在线解析验证', 'CONTRACT_GAP_RECORDED'),
    AdapterGap('CFTC', 'market_intelligence.list_pages',
               '静态登记补全 28 字段；现有适配器仅在本地注册，未做在线解析验证', 'CONTRACT_GAP_RECORDED'),
    AdapterGap('OFAC', 'market_intelligence.ofac_evidence',
               '静态登记补全 28 字段；现有适配器仅在本地注册，未做在线解析验证', 'CONTRACT_GAP_RECORDED'),
    AdapterGap('BLS', 'market_intelligence.bls_employment',
               '旧端点 403 冻结；静态登记补全 28 字段', 'CONTRACT_GAP_RECORDED'),
    AdapterGap('BEA', 'market_intelligence.news (official RSS)',
               '静态登记补全 28 字段；现有适配器仅在本地注册，未做在线解析验证', 'CONTRACT_GAP_RECORDED'),
    AdapterGap('PBOC', 'none', '无适配器；端点未核实', 'NO_ADAPTER_MANUAL_REVIEW'),
    AdapterGap('BOE', 'none', '无适配器；端点未核实', 'NO_ADAPTER_MANUAL_REVIEW'),
    AdapterGap('BIS', 'none', '无适配器；端点未核实', 'NO_ADAPTER_MANUAL_REVIEW'),
    AdapterGap('IMF', 'none', '无适配器；端点未核实', 'NO_ADAPTER_MANUAL_REVIEW'),
    AdapterGap('US_BIS_EXPORT_CONTROLS', 'none', '无适配器；端点未核实', 'NO_ADAPTER_MANUAL_REVIEW'),
)

GAP_BY_ID = {gap.source_id: gap for gap in ADAPTER_GAPS}


@dataclass(frozen=True)
class CalendarPlan:
    source_id: str
    calendar_url: Optional[str]
    normal_poll_hint_seconds: int   # LOCAL PLAN recommendation, never a source fact
    scheduled_window_interval: int
    window_seconds_before: int
    window_seconds_after: int
    accelerated_poll_seconds: int
    status: str


# Local poll recommendations removed from the registry live here only (review #133).
# Project book 391-397: 15-minute window, 30-120 second accelerated poll.
_LOCAL_POLL_HINTS: Dict[str, int] = {
    'FED': 900, 'ECB': 900, 'BOJ': 900, 'PBOC': 900, 'BOE': 900,
    'EIA': 900, 'OPEC': 1800, 'SEC': 900, 'CFTC': 1800, 'OFAC': 1800,
    'BLS': 900, 'BEA': 900, 'BIS': 900, 'IMF': 900,
    'US_BIS_EXPORT_CONTROLS': 900,
}
CALENDAR_PLAN: Tuple[CalendarPlan, ...] = tuple(
    CalendarPlan(
        source_id=source_id,
        calendar_url=None,
        normal_poll_hint_seconds=_LOCAL_POLL_HINTS[source_id],
        scheduled_window_interval=900,
        window_seconds_before=900,
        window_seconds_after=900,
        accelerated_poll_seconds=60 if source_id in (
            'FED', 'ECB', 'BOJ', 'PBOC', 'BOE', 'BIS', 'BLS', 'BEA', 'IMF') else 120,
        status='PLAN_ONLY_MANUAL_REVIEW',
    )
    for source_id in FIRST_BATCH_SOURCE_IDS
)
CALENDAR_BY_ID = {plan.source_id: plan for plan in CALENDAR_PLAN}


# Fixed offline fixtures. Every case is TEST ONLY and carries no live evidence.
LEVEL1_FIXTURES: Dict[str, Dict[str, Any]] = {
    'normal': {
        'title': 'Policy rate decision announced',
        'text': 'Official statement text.',
        'official_published_at': '2026-12-07T10:00:00+00:00',
        'content_hash': 'a' * 64,
        'parser_version': EXPECTED_PARSER_VERSION,
    },
    'missing': {
        'title': '',
        'text': '',
        'official_published_at': None,
        'content_hash': 'b' * 64,
        'parser_version': EXPECTED_PARSER_VERSION,
    },
    'duplicate': {
        'title': 'Policy rate decision announced',
        'text': 'Official statement text.',
        'official_published_at': '2026-12-07T10:00:00+00:00',
        'content_hash': 'a' * 64,
        'parser_version': EXPECTED_PARSER_VERSION,
        'duplicate_of': 'normal',
    },
    'template_change': {
        'title': 'Policy rate decision announced',
        'text': 'Official statement text.',
        'official_published_at': '2026-12-07T10:00:00+00:00',
        'content_hash': 'c' * 64,
        'parser_version': 'level1-parser-v2',
    },
    'over_limit': {
        'title': 'Over long statement',
        'text': 'x' * (MAX_FIXTURE_TEXT_BYTES + 1),
        'official_published_at': '2026-12-07T10:00:00+00:00',
        'content_hash': 'd' * 64,
        'parser_version': EXPECTED_PARSER_VERSION,
    },
    'withdrawn': {
        'title': 'Withdrawn statement',
        'text': 'Official statement text.',
        'official_published_at': '2026-12-07T10:00:00+00:00',
        'content_hash': 'e' * 64,
        'parser_version': EXPECTED_PARSER_VERSION,
        'withdrawn': True,
    },
    'failure': {
        'title': 'Broken statement',
        'text': 'Official statement text.',
        'official_published_at': '2026-12-07T10:00:00+00:00',
        'content_hash': 'f' * 64,
        'parser_version': EXPECTED_PARSER_VERSION,
        'parse_error': 'malformed_payload',
    },
}


def normalize_level1_record(raw: Any, source_id: str) -> Dict[str, Any]:
    """Deterministically classify one offline fixture. Zero network, zero model.

    The seven statuses mirror the acceptance cases in plan line 715 plus withdrawal.
    An OK fixture stays UNVERIFIED: a local fixture can never produce an official
    confirmation (plan line 304).
    """
    result: Dict[str, Any] = {
        'source_id': source_id,
        'marker': MARKER,
        'status': 'FAILURE',
        'title': None,
        'official_published_at': None,
        'content_hash': None,
        'evidence_status': 'UNVERIFIED',
        'network_requests': 0,
    }
    if not isinstance(raw, dict):
        return result
    result['title'] = raw.get('title') if isinstance(raw.get('title'), str) else None
    result['official_published_at'] = raw.get('official_published_at')
    result['content_hash'] = raw.get('content_hash') if isinstance(raw.get('content_hash'), str) else None

    if raw.get('parse_error'):
        return result
    if raw.get('withdrawn'):
        result['status'] = 'WITHDRAWN'
        result['evidence_status'] = 'WITHDRAWN'
        return result
    if raw.get('duplicate_of'):
        result['status'] = 'DUPLICATE'
        return result
    if raw.get('parser_version') != EXPECTED_PARSER_VERSION:
        result['status'] = 'TEMPLATE_CHANGED'
        return result
    text = raw.get('text')
    if not isinstance(text, str) or not text.strip():
        result['status'] = 'MISSING_FIELDS'
        result['evidence_status'] = 'PARTIAL'
        return result
    if len(text.encode('utf-8')) > MAX_FIXTURE_TEXT_BYTES:
        result['status'] = 'OVER_LIMIT'
        result['evidence_status'] = 'PARTIAL'
        return result
    if not result['title'] or not result['official_published_at'] or not result['content_hash']:
        result['status'] = 'MISSING_FIELDS'
        result['evidence_status'] = 'PARTIAL'
        return result
    result['status'] = 'OK'
    return result
