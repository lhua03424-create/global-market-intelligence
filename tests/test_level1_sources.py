"""TEST ONLY: task 6 rework / plan stage-three first-batch level-1 source registration.

Strictly offline: temporary databases only, no network, no model, no external
message, no production database. Fixtures are fixed TEST ONLY constants.
"""
import re
import socket
import sqlite3
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from market_intelligence import level1_sources as l1
from market_intelligence import realtime as rt


# 15 single-institution sources. The plan's 16th item (key AI / semiconductor
# official sources) is a scope group, not a registrable source (review #133).
FIRST_BATCH = (
    'FED', 'ECB', 'BOJ', 'PBOC', 'BOE', 'EIA', 'OPEC', 'SEC',
    'CFTC', 'OFAC', 'BLS', 'BEA', 'BIS', 'IMF', 'US_BIS_EXPORT_CONTROLS',
)

# The 28 fields required by the project book's source registry (lines 213-244).
PLAN_FIELDS = (
    'source_id', 'institution_name', 'region', 'category', 'authority_level',
    'evidence_role', 'official_home_url', 'feed_or_api_url', 'calendar_url',
    'content_type', 'parser_name', 'parser_version', 'publication_timezone',
    'normal_poll_interval', 'scheduled_window_interval', 'request_timeout',
    'minimum_interval', 'retry_policy', 'rate_limit_policy', 'terms_checked_at',
    'last_template_validation_at', 'last_success_at', 'last_failure_at',
    'consecutive_failures', 'health_status', 'enabled',
    'manual_validation_required', 'notes',
)
ENTRY_FIELD = {'institution_name': 'display_name'}


class RegistrationTests(unittest.TestCase):
    def test_first_batch_scope_matches_plan_line_615_single_institutions(self):
        self.assertEqual(l1.FIRST_BATCH_SOURCE_IDS, FIRST_BATCH)
        self.assertEqual(tuple(e.source_id for e in l1.REGISTRATIONS), FIRST_BATCH)
        self.assertEqual(len(l1.REGISTRATIONS), 15)
        self.assertNotIn('AI_SEMI_OFFICIAL', l1.FIRST_BATCH_SOURCE_IDS)

    def test_every_entry_validates_and_has_all_28_plan_fields(self):
        for entry in l1.REGISTRATIONS:
            with self.subTest(source_id=entry.source_id):
                l1.validate_registration_facts(entry)
                for plan_field in PLAN_FIELDS:
                    self.assertTrue(hasattr(entry, ENTRY_FIELD.get(plan_field, plan_field)), plan_field)
                self.assertIsNone(entry.terms_checked_at)
                self.assertIsNone(entry.last_template_validation_at)
                self.assertIsNone(entry.last_success_at)
                self.assertIsNone(entry.last_failure_at)
                self.assertIsNone(entry.verified_at)
                self.assertEqual(entry.consecutive_failures, 0)
                self.assertFalse(entry.enabled)
                self.assertTrue(entry.manual_validation_required)
                self.assertEqual(entry.review_status, 'MANUAL_REVIEW')
                self.assertIn(entry.health_status, ('UNKNOWN', 'UNAVAILABLE'))

    def test_no_entry_claims_online_verified_state(self):
        for entry in l1.REGISTRATIONS:
            self.assertNotEqual(entry.review_status, 'VERIFIED')
            self.assertNotEqual(entry.health_status, 'HEALTHY')
            self.assertTrue('未核实' in entry.notes or '未联网复核' in entry.notes or
                            '受控真实验收' in entry.notes)

    def test_new_sources_have_no_asserted_endpoint(self):
        for source_id in ('PBOC', 'BOE', 'BIS', 'IMF', 'US_BIS_EXPORT_CONTROLS'):
            entry = l1.REGISTRATION_BY_ID[source_id]
            self.assertIsNone(entry.official_home_url)
            self.assertIsNone(entry.feed_or_api_url)
            self.assertIsNone(entry.calendar_url)
            self.assertEqual(entry.content_type, 'unknown')
            self.assertEqual(entry.parser_name, 'not_implemented')

    def test_existing_sources_reuse_known_urls_without_live_claim(self):
        for source_id in ('FED', 'ECB', 'BOJ', 'EIA', 'SEC', 'CFTC', 'OFAC', 'BEA'):
            entry = l1.REGISTRATION_BY_ID[source_id]
            self.assertTrue(str(entry.feed_or_api_url).startswith('https://'))
            self.assertEqual(entry.review_status, 'MANUAL_REVIEW')
            self.assertIsNone(entry.verified_at)


class ReworkBlockerTests(unittest.TestCase):
    """The three blockers from Codex review #133."""

    def test_no_grouped_pseudo_source_registered(self):
        # AI_SEMI_OFFICIAL merged many agencies/companies into one fake entry.
        self.assertNotIn('AI_SEMI_OFFICIAL', l1.REGISTRATION_BY_ID)
        self.assertNotIn('AI_SEMI_OFFICIAL', l1.GAP_BY_ID)
        self.assertNotIn('AI_SEMI_OFFICIAL', l1.CALENDAR_BY_ID)
        for entry in l1.REGISTRATIONS:
            lowered = entry.display_name.lower()
            for marker in ('group', '分组', '多机构', '等机构', 'multiple agencies'):
                self.assertNotIn(marker, lowered, entry.source_id)

    def test_candidate_plan_is_separate_from_registrations(self):
        self.assertTrue(l1.AI_SEMI_CANDIDATE_PLAN)
        self.assertEqual(len(l1.CANDIDATE_BY_ID), len(l1.AI_SEMI_CANDIDATE_PLAN))
        for candidate in l1.AI_SEMI_CANDIDATE_PLAN:
            self.assertNotIn(candidate.candidate_id, l1.REGISTRATION_BY_ID)
            self.assertNotIn(candidate.candidate_id, l1.FIRST_BATCH_SOURCE_IDS)
            self.assertEqual(candidate.status, 'CANDIDATE_MANUAL_REVIEW')
            self.assertIn(candidate.authority_level, ('TIER1_OFFICIAL', 'CORPORATE_PRIMARY'))
            self.assertEqual(candidate.evidence_role, 'PRIMARY')
            self.assertTrue('未登记' in candidate.note or '不计入' in candidate.note)
        # Government official and corporate primary candidates are separated.
        gov = {c.candidate_id for c in l1.AI_SEMI_CANDIDATE_PLAN
               if c.category == 'government_official'}
        corp = {c.candidate_id for c in l1.AI_SEMI_CANDIDATE_PLAN
                if c.category == 'corporate_primary'}
        self.assertTrue(gov)
        self.assertTrue(corp)
        self.assertFalse(gov & corp)
        for cid in corp:
            self.assertEqual(l1.CANDIDATE_BY_ID[cid].authority_level, 'CORPORATE_PRIMARY')
        # Overlap with the already-registered single source is flagged explicitly.
        self.assertTrue(l1.DUPLICATE_CANDIDATE_IDS)
        self.assertIn('AI_SEMI_US_BIS', l1.DUPLICATE_CANDIDATE_IDS)

    def test_provider_rate_limit_never_derived_from_poll(self):
        for entry in l1.REGISTRATIONS:
            with self.subTest(source_id=entry.source_id):
                self.assertEqual(entry.rate_limit_per_hour, l1.UNVERIFIED_NUMERIC_SENTINEL)
                self.assertNotEqual(entry.rate_limit_per_hour, 3600 // entry.normal_poll_interval)
                self.assertEqual(entry.rate_limit_policy, l1.UNVERIFIED_POLICY)
                self.assertEqual(entry.retry_policy, l1.UNVERIFIED_POLICY)

    def test_unverified_fact_fields_are_unknown_sentinels(self):
        for entry in l1.REGISTRATIONS:
            with self.subTest(source_id=entry.source_id):
                self.assertEqual(entry.content_type, 'unknown')
                self.assertEqual(entry.parser_name, 'not_implemented')
                self.assertEqual(entry.parser_version, 'unregistered-v0')
                self.assertEqual(entry.publication_timezone, 'unknown')
                self.assertIsNone(entry.calendar_url)
                self.assertIsNone(entry.terms_checked_at)
                self.assertIsNone(entry.verified_at)

    def test_each_registration_maps_to_single_institution_and_role(self):
        self.assertEqual(len({e.source_id for e in l1.REGISTRATIONS}), len(l1.REGISTRATIONS))
        for entry in l1.REGISTRATIONS:
            with self.subTest(source_id=entry.source_id):
                self.assertTrue(entry.display_name.strip())
                self.assertIn(entry.authority_level, rt.SOURCE_AUTHORITY_LEVELS)
                self.assertIn(entry.evidence_role, rt.SOURCE_EVIDENCE_ROLES)
                self.assertNotEqual(entry.authority_level, 'UNKNOWN')
                self.assertNotEqual(entry.evidence_role, 'UNKNOWN')

    def test_validation_forbids_interpreting_sentinels_as_verified(self):
        base = l1.REGISTRATION_BY_ID['FED']
        derived = replace(base, rate_limit_per_hour=3600 // base.normal_poll_interval)
        with self.assertRaises(rt.ContractError):
            l1.validate_registration_facts(derived)
        claimed = replace(base, content_type='xml')
        with self.assertRaises(rt.ContractError):
            l1.validate_registration_facts(claimed)
        verified = replace(base, review_status='VERIFIED', verified_at='2026-12-07T00:00:00+00:00')
        with self.assertRaises(rt.ContractError):
            l1.validate_registration_facts(verified)
        enabled = replace(base, enabled=True)
        with self.assertRaises(rt.ContractError):
            l1.validate_registration_facts(enabled)

    def test_local_poll_hints_live_only_in_calendar_plan(self):
        for entry in l1.REGISTRATIONS:
            for field in l1.LOCAL_PLAN_FIELDS:
                value = getattr(entry, field)
                self.assertIn(value, (l1.UNVERIFIED_NUMERIC_SENTINEL, l1.UNVERIFIED_POLICY))
        for plan in l1.CALENDAR_PLAN:
            with self.subTest(source_id=plan.source_id):
                self.assertIn(plan.normal_poll_hint_seconds, (900, 1800))
                self.assertIsNone(plan.calendar_url)
                self.assertIn(plan.accelerated_poll_seconds, (60, 120))
                self.assertEqual(plan.status, 'PLAN_ONLY_MANUAL_REVIEW')


class PersistenceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / 'level1.sqlite3'

    def test_all_entries_round_trip_into_temporary_database(self):
        conn = rt.connect(self.path)
        self.addCleanup(conn.close)
        self.assertTrue(rt.migrate(conn))
        for entry in l1.REGISTRATIONS:
            rt.insert_source(conn, entry)
        rows = conn.execute(
            'SELECT source_id, enabled, review_status, health_status, notes '
            'FROM realtime_sources ORDER BY source_id').fetchall()
        self.assertEqual(len(rows), 15)
        self.assertEqual({r[0] for r in rows}, set(FIRST_BATCH))
        for row in rows:
            self.assertEqual(row[1], 0)
            self.assertEqual(row[2], 'MANUAL_REVIEW')
            self.assertIn(row[3], ('UNKNOWN', 'UNAVAILABLE'))
            self.assertTrue(row[4])

    def test_duplicate_insert_is_rejected(self):
        conn = rt.connect(self.path)
        self.addCleanup(conn.close)
        rt.migrate(conn)
        rt.insert_source(conn, l1.REGISTRATION_BY_ID['FED'])
        with self.assertRaises(sqlite3.IntegrityError):
            rt.insert_source(conn, l1.REGISTRATION_BY_ID['FED'])
        self.assertEqual(conn.execute('SELECT COUNT(*) FROM realtime_sources').fetchone()[0], 1)


class GapAndCalendarTests(unittest.TestCase):
    def test_adapter_gaps_cover_all_sources(self):
        self.assertEqual(len(l1.ADAPTER_GAPS), 15)
        self.assertEqual({g.source_id for g in l1.ADAPTER_GAPS}, set(FIRST_BATCH))
        for gap in l1.ADAPTER_GAPS:
            self.assertIn(gap.status, ('CONTRACT_GAP_RECORDED', 'NO_ADAPTER_MANUAL_REVIEW'))
            self.assertTrue(gap.gap)
            self.assertTrue(gap.existing_adapter)
        for source_id in ('FED', 'ECB', 'BOJ', 'EIA', 'SEC', 'CFTC', 'OFAC', 'BLS', 'BEA'):
            self.assertEqual(l1.GAP_BY_ID[source_id].status, 'CONTRACT_GAP_RECORDED')
        for source_id in ('PBOC', 'BOE', 'BIS', 'IMF', 'US_BIS_EXPORT_CONTROLS'):
            self.assertEqual(l1.GAP_BY_ID[source_id].status, 'NO_ADAPTER_MANUAL_REVIEW')

    def test_calendar_plan_is_plan_only_with_no_asserted_url(self):
        self.assertEqual(len(l1.CALENDAR_PLAN), 15)
        self.assertEqual({p.source_id for p in l1.CALENDAR_PLAN}, set(FIRST_BATCH))
        for plan in l1.CALENDAR_PLAN:
            self.assertIsNone(plan.calendar_url)
            self.assertEqual(plan.scheduled_window_interval, 900)
            self.assertEqual(plan.window_seconds_before, 900)
            self.assertEqual(plan.window_seconds_after, 900)
            self.assertIn(plan.accelerated_poll_seconds, (60, 120))
            self.assertEqual(plan.status, 'PLAN_ONLY_MANUAL_REVIEW')


class FixtureTests(unittest.TestCase):
    EXPECTED = {
        'normal': 'OK',
        'missing': 'MISSING_FIELDS',
        'duplicate': 'DUPLICATE',
        'template_change': 'TEMPLATE_CHANGED',
        'over_limit': 'OVER_LIMIT',
        'withdrawn': 'WITHDRAWN',
        'failure': 'FAILURE',
    }

    def test_seven_acceptance_cases(self):
        self.assertEqual(set(l1.LEVEL1_FIXTURES), set(self.EXPECTED))
        for name, raw in l1.LEVEL1_FIXTURES.items():
            with self.subTest(case=name):
                result = l1.normalize_level1_record(raw, 'FED')
                self.assertEqual(result['status'], self.EXPECTED[name])
                self.assertEqual(result['marker'], 'TEST ONLY')
                self.assertEqual(result['network_requests'], 0)

    def test_fixture_never_produces_official_confirmation(self):
        for raw in l1.LEVEL1_FIXTURES.values():
            result = l1.normalize_level1_record(raw, 'FED')
            self.assertNotEqual(result['evidence_status'], 'OFFICIAL_CONFIRMED')

    def test_invalid_payload_and_boundary(self):
        self.assertEqual(l1.normalize_level1_record(None, 'FED')['status'], 'FAILURE')
        self.assertEqual(l1.normalize_level1_record([], 'FED')['status'], 'FAILURE')
        raw = dict(l1.LEVEL1_FIXTURES['normal'])
        raw['text'] = 'x' * l1.MAX_FIXTURE_TEXT_BYTES
        self.assertEqual(l1.normalize_level1_record(raw, 'FED')['status'], 'OK')


class OfflineBoundaryTests(unittest.TestCase):
    def test_no_network_socket_can_be_opened(self):
        def deny(*args, **kwargs):
            raise AssertionError('network access attempted')
        with patch.object(socket, 'socket', side_effect=deny), \
             patch.object(socket, 'create_connection', side_effect=deny):
            for entry in l1.REGISTRATIONS:
                l1.validate_registration_facts(entry)
            for raw in l1.LEVEL1_FIXTURES.values():
                l1.normalize_level1_record(raw, 'FED')

    def test_module_source_has_no_credential_literals(self):
        path = Path(l1.__file__)
        text = path.read_text(encoding='utf-8')
        forbidden = ('GMI_WECHAT_WEBHOOK_URL', 'OPENAI_API_KEY', 'Authorization:',
                     'Bearer ', 'qyapi.weixin.qq.com', 'key=')
        for token in forbidden:
            self.assertNotIn(token, text)

    def test_module_does_not_import_network_or_model_clients(self):
        path = Path(l1.__file__)
        text = path.read_text(encoding='utf-8')
        for pattern in (r'^\s*import\s+requests\b', r'^\s*from\s+requests\b',
                        r'^\s*import\s+http\.client\b', r'^\s*from\s+urllib\.request\b',
                        r'^\s*from\s+\.\s*import\s+openai_client\b'):
            self.assertIsNone(re.search(pattern, text, re.MULTILINE))


if __name__ == '__main__':
    unittest.main()
