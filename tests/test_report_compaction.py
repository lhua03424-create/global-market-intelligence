"""TEST ONLY synthetic compaction examples; never modify retained reports."""
import copy
import json
import os
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from market_intelligence import report_analysis as r, report_compaction as c, report_builder as rb
from test_report_analysis import fixture, spec, SID, TITLE, ID


def event(number, official=True, precision='exact'):
    e=fixture(official,precision)['events'][0]
    e['candidate_id']='TEST_%03d'%number;e['priority']=90-number
    record='RECORD_%03d'%number
    sid='src_'+rb.digest(['news',record])[:20]
    e['fact_summary'][0]['record_id']=record
    e['references'][0]['source_ids']=[sid];e['source_ids']=[sid]
    e['references'][0]['url']='https://www.federalreserve.gov/test-only/'+str(number)
    return e


def report(events):
    value=fixture();value['events']=events;return value


class CompactionTests(unittest.TestCase):
    def setUp(self):
        self.guard=rb.offline_guard();self.guard.__enter__()
        self.env=patch.dict(os.environ,{c.ENV:'120000'});self.env.start()

    def tearDown(self):self.env.stop();self.guard.__exit__(None,None,None)

    def test_358kb_snapshot_not_sent(self):
        p=r.construct(fixture(False));p['verified_energy_background']={'unused_snapshot':'TEST ONLY '+('x'*356000)}
        result=r.describe(p)
        self.assertGreater(result['compaction_manifest']['before_bytes'],358000)
        self.assertLess(result['input_bytes'],10000)
        self.assertNotIn('unused_snapshot',rb.encoded(result['input']))

    def test_insufficient_unchanged(self):
        p=r.construct(fixture(False));result=r.describe(p)
        self.assertEqual(result['eligibility']['eligibility_status'],'INSUFFICIENT_EVIDENCE')
        self.assertEqual(result['insufficient_evidence_result']['probability_questions'],[])

    def test_main_has_priority_over_gdelt(self):
        p=r.construct(report([event(i) for i in range(15)]+[event(i,False) for i in range(20,40)]))
        result=r.describe(p,budget=64000);m=result['compaction_manifest']
        self.assertEqual(m['categories']['main']['included'],15)
        self.assertEqual(m['categories']['gdelt']['included'],5)
        self.assertTrue(m['all_main_events_preserved']);self.assertLessEqual(result['input_bytes'],64000)

    def test_sixteen_main_events_refuse_incomplete_judgment(self):
        result=r.describe(r.construct(report([event(i) for i in range(16)])))
        self.assertEqual(result['eligibility']['eligibility_status'],'INPUT_TOO_LARGE')
        self.assertEqual(result['compaction_manifest']['categories']['main']['omitted'],1)
        self.assertFalse(result['compaction_manifest']['all_main_events_preserved'])

    def test_byte_budget_main_omission_blocks(self):
        p=r.construct(report([event(i) for i in range(15)]))
        for e in p['sections']['confirmed_facts']:
            sid=e['source_ids'][0]
            for i in range(7):p['allowed_facts'].append({'source_id':sid,'quote':('证'*560)+str(i)})
        result=r.describe(p,budget=64000)
        self.assertEqual(result['eligibility']['eligibility_status'],'INPUT_TOO_LARGE')
        self.assertLess(result['compaction_manifest']['categories']['main']['included'],15)
        self.assertTrue(result['compaction_manifest']['critical_evidence_lost'])
        self.assertEqual(result['compaction_manifest']['categories']['gdelt']['included'],0)

    def test_budget_does_not_cherry_pick_shorter_event(self):
        p=r.construct(report([event(0),event(1)]))
        first_id=p['sections']['confirmed_facts'][0]['source_ids'][0]
        for ref in p['citations']:
            if ref['source_id']==first_id:ref['references'][0]['url']='https://www.federalreserve.gov/'+('x'*65000)
        result=r.describe(p,budget=64000)
        self.assertEqual(result['compaction_manifest']['categories']['main']['included'],0)
        self.assertEqual(result['eligibility']['eligibility_status'],'INPUT_TOO_LARGE')

    def test_hard_limit_even_oversized_global_unknown(self):
        p=r.construct(fixture());p['unknown_information']=['不'*40000]
        result=r.describe(p,budget=64000)
        self.assertLessEqual(result['input_bytes'],64000)
        self.assertEqual(result['eligibility']['eligibility_status'],'INPUT_TOO_LARGE')

    def test_unicode_no_partial_word_cut(self):
        p=r.construct(fixture());p['sections']['confirmed_facts'][0]['title']='🚀'*301
        result=r.describe(p)
        self.assertEqual(result['eligibility']['eligibility_status'],'INPUT_TOO_LARGE')
        entry=next(t for t in result['compaction_manifest']['truncated_fields'] if t['path'].endswith('/title'))
        self.assertEqual(entry['omitted_characters'],301)
        self.assertEqual(entry['original_sha256'],c.text_hash('🚀'*301))
        self.assertEqual(entry['strategy'],'whole_field_omitted')
        self.assertNotIn('\ufffd',rb.encoded(result))

    def test_whitespace_only_safe_trimming(self):
        p=r.construct(fixture());p['sections']['confirmed_facts'][0]['title']=TITLE+' '*310
        result=r.describe(p);e=result['input']['sections']['confirmed_facts'][0]
        self.assertEqual(e['title'],TITLE);self.assertTrue(e['truncated'])
        self.assertFalse(result['compaction_manifest']['critical_evidence_lost'])

    def test_numbers_units_dates_negation_never_cut(self):
        p=r.construct(fixture());quote='TEST ONLY '+('内容'*290)+' not 12.50 percent on 2026-11-30'
        self.assertGreater(len(quote),600)
        p['allowed_facts'].append({'source_id':SID,'quote':quote})
        result=r.describe(p)
        self.assertEqual(result['eligibility']['eligibility_status'],'INPUT_TOO_LARGE')
        self.assertNotIn('12.50',rb.encoded(result['input']))
        self.assertTrue(any(t['original_sha256']==c.text_hash(quote) for t in result['compaction_manifest']['truncated_fields']))

    def test_short_fact_preserved_verbatim(self):
        p=r.construct(fixture());quote='TEST ONLY: not 12.50 percent, effective 2026-11-30.'
        p['allowed_facts'].append({'source_id':SID,'quote':quote})
        result=r.describe(p)
        self.assertIn(quote,[f['quote'] for f in result['input']['sections']['confirmed_facts'][0]['facts']])

    def test_reference_alias_dedup(self):
        p=r.construct(report([event(0),event(1)]))
        for ref in p['citations']:
            ref['references'][0]['url']='https://www.federalreserve.gov/test-only/same'
        result=r.describe(p)
        self.assertEqual(result['reference_count'],1)
        self.assertEqual(result['compaction_manifest']['reference_deduplication_count'],1)
        ids={x['source_id'] for x in result['input']['citations']}
        for e in result['input']['sections']['confirmed_facts']:self.assertTrue(set(e['source_ids'])<=ids)
        self.assertEqual(len(result['compaction_manifest']['reference_aliases']),1)

    def test_different_content_not_deduplicated(self):
        p=r.construct(report([event(0),event(1)]))
        for ref in p['citations']:ref['references'][0]['url']='https://www.federalreserve.gov/test-only/same'
        p['allowed_facts'][0]['quote']='different TEST ONLY content'
        self.assertEqual(r.describe(p)['reference_count'],2)

    def test_official_not_replaced_by_unverified(self):
        p=r.construct(report([event(0),event(1,False)]))
        for ref in p['citations']:ref['references'][0]['url']='https://www.federalreserve.gov/test-only/same'
        result=r.describe(p)
        self.assertEqual(result['reference_count'],2)
        self.assertEqual(sum(x['eligible_official'] for x in result['input']['citations']),1)

    def test_event_source_limit_and_manifest(self):
        p=r.construct(fixture());e=p['sections']['confirmed_facts'][0]
        for i in range(5):
            sid='z'+str(i);e['source_ids'].append(sid)
            p['citations'].append({'source_id':sid,'eligible_official':False,'candidate_ids':[e['candidate_id']],
                'references':[{'url':'https://example.invalid/'+str(i),'official':False,'source_names':['TEST ONLY']}]})
        result=r.describe(p)
        self.assertEqual(len(result['input']['sections']['confirmed_facts'][0]['source_ids']),3)
        self.assertTrue(any(o['reason']=='source_limit' for o in result['compaction_manifest']['omitted_fields']))

    def test_background_cap_counts(self):
        result=r.describe(r.construct(report([event(i,True,'date-only') for i in range(9)])))
        self.assertEqual(result['compaction_manifest']['categories']['official_background'],{'total':9,'included':5,'omitted':4,'limit':5})
        self.assertEqual(len(result['compaction_manifest']['omitted_events']),4)

    def test_unknown_fields_cap(self):
        p=r.construct(fixture());p['sections']['confirmed_facts'][0]['unknown_information']=['TEST ONLY '+str(i) for i in range(9)]
        result=r.describe(p)
        self.assertEqual(result['eligibility']['eligibility_status'],'INPUT_TOO_LARGE')
        self.assertEqual(len(result['input']['sections']['confirmed_facts'][0]['unknown_information']),8)

    def test_order_stable(self):
        p=r.construct(report([event(0),event(1),event(2,False)]));a=r.describe(p)
        for group in p['sections'].values():group.reverse()
        p['citations'].reverse();p['allowed_facts'].reverse()
        b=r.describe(dict(reversed(list(p.items()))))
        self.assertEqual(a['input_hash'],b['input_hash']);self.assertEqual(a['proposed_cache_key'],b['proposed_cache_key'])

    def test_budget_in_identity_even_same_selection(self):
        p=r.construct(fixture());a=r.describe(p,budget=120000);b=r.describe(p,budget=120001)
        self.assertEqual(a['input_hash'],b['input_hash'])
        self.assertNotEqual(a['proposed_cache_key'],b['proposed_cache_key'])

    def test_configuration_range(self):
        for value in (63999,256001,True,'invalid','1.2'):
            with self.assertRaises(ValueError):c.budget_config(value)
        for value in (64000,120000,256000):self.assertEqual(c.budget_config(value),value)
        with patch.dict(os.environ,{c.ENV:'64000'}):self.assertEqual(r.describe(r.construct(fixture()))['budget']['input_byte_limit'],64000)

    def test_cache_new_versions(self):
        result=r.describe(r.construct(fixture()))
        self.assertNotEqual(result['prompt_version'],'report-hypothesis-p1')
        self.assertEqual(result['compaction_manifest']['compaction_rule_version'],c.VERSION)
        with patch.object(c,'VERSION','TEST_ONLY-v2'):
            self.assertNotEqual(result['proposed_cache_key'],r.describe(r.construct(fixture()))['proposed_cache_key'])

    def test_audit_metadata_not_model_input(self):
        p=r.construct(fixture());p['sections']['confirmed_facts'][0]['request_audit']={'http_attempts':100,'sha256':'TEST ONLY'}
        result=r.describe(p)
        self.assertNotIn('request_audit',rb.encoded(result['input']))
        self.assertTrue(any(o['path'].endswith('/request_audit') for o in result['compaction_manifest']['omitted_fields']))

    def test_historical_probability_blocked(self):
        raw=fixture();raw['question_definitions']=[spec()]
        result=r.describe(r.construct(raw),as_of=datetime(2026,12,2,tzinfo=timezone.utc))
        self.assertEqual(result['replay_status'],'HISTORICAL_REPLAY_ONLY')
        self.assertEqual(result['eligibility']['eligibility_status'],'HISTORICAL_REPLAY_ONLY')
        self.assertFalse(result['eligibility']['probability_eligible'])
        self.assertEqual(result['input']['eligible_questions'],[])
        self.assertEqual(result['blocked_result']['probability_questions'],[])

    def test_historical_expiry_left_boundary(self):
        p=r.construct(fixture())
        a=r.describe(p,as_of=datetime(2026,12,1,tzinfo=timezone.utc))
        self.assertEqual(a['replay_status'],'HISTORICAL_REPLAY_ONLY')

    def test_replay_check_time_not_in_cache(self):
        p=r.construct(fixture())
        a=r.describe(p,as_of=datetime(2026,12,2,tzinfo=timezone.utc))
        b=r.describe(p,as_of=datetime(2026,12,3,tzinfo=timezone.utc))
        self.assertEqual(a['proposed_cache_key'],b['proposed_cache_key'])

    def test_replay_clock_must_have_timezone(self):
        with self.assertRaisesRegex(ValueError,'timezone'):
            r.describe(r.construct(fixture()),as_of=datetime(2026,12,2))

    def test_cli_budget_refusal_exit_code(self):
        import io
        from contextlib import redirect_stdout
        from market_intelligence.cli import main
        with patch.object(r,'preview',return_value={'eligibility':{'eligibility_status':'INPUT_TOO_LARGE'}}),redirect_stdout(io.StringIO()):
            self.assertEqual(main(['report-analysis-preview','--report-id',ID]),1)

    def test_unsupported_immutable_schema_not_repaired(self):
        with tempfile.TemporaryDirectory() as tmp,patch.object(rb,'DATA_DIR',Path(tmp)):
            value=fixture();value['metadata']['report_version']='unknown-v9';value.pop('report_content_hash')
            value['report_content_hash']=rb.digest(rb.semantic(value))
            path=Path(tmp)/'reports'/'history'/ID/'report.json';path.parent.mkdir(parents=True)
            path.write_text(json.dumps(value),encoding='utf-8');before=path.read_bytes()
            with self.assertRaisesRegex(ValueError,'unsupported_report_schema'):r.load_report(ID)
            self.assertEqual(before,path.read_bytes())

    def test_calendar_before_unverified(self):
        p=r.construct(report([event(0),event(1,False)]))
        p['calendar_availability']={'status':'AVAILABLE','events':[{'event_id':'TEST_CAL','source_code':'FED',
            'official_url':'https://www.federalreserve.gov/test-only','official_title':'TEST ONLY calendar',
            'utc':'2026-11-30T12:00:00+00:00','evidence_status':'official','importance':'high'}]}
        result=r.describe(p)
        self.assertEqual(result['compaction_manifest']['categories']['calendar']['included'],1)
        self.assertEqual(result['input']['calendar_availability']['events'][0]['event_id'],'TEST_CAL')

    def test_unavailable_calendar_cannot_be_selected(self):
        p=r.construct(fixture());p['calendar_availability']={'status':'UNAVAILABLE','events':[{'event_id':'TEST','utc':'2026-11-30T12:00:00Z'}]}
        result=r.describe(p)
        self.assertEqual(result['compaction_manifest']['categories']['calendar']['omitted'],1)
        self.assertEqual(result['input']['calendar_availability']['events'],[])

    def test_exact_rank_priority_time_id(self):
        a,b,d=event(0),event(1),event(2)
        a['priority']=b['priority']=d['priority']=90
        a['publication']['utc']='2026-11-29T09:00:00Z'
        p=r.construct(report([a,d,b]));result=r.describe(p)
        self.assertEqual([e['candidate_id'] for e in result['input']['sections']['confirmed_facts']],['TEST_001','TEST_002','TEST_000'])

    def test_omitted_source_cannot_be_cited(self):
        p=r.construct(fixture());result=r.describe(p);out=r.empty_result(result['input'])
        out['evidence_ids']=['not-sent']
        with self.assertRaisesRegex(ValueError,'evidence_set'):r.validate_output(out,result['input'])

    def test_success_only_for_main_and_counter_preserved(self):
        p=r.construct(fixture())
        p['sections']['existing_ai_hypotheses']=[{'candidate_id':'test_candidate','can_support_main_judgment':True,
            'analysis':{'summary_zh':{'text_zh':'TEST ONLY hypothesis','source_ids':[SID]},
                        'strongest_counter_evidence':{'text_zh':'TEST ONLY not confirmed','source_ids':[SID]}},'sources':[]}]
        result=r.describe(p)
        ai=result['input']['sections']['existing_ai_hypotheses'][0]
        self.assertEqual(ai['label'],'AI_ANALYSIS / hypothesis')
        self.assertEqual(ai['strongest_counter_evidence']['text'],'TEST ONLY not confirmed')
        self.assertNotIn('analysis',ai)
        p['sections']['existing_ai_hypotheses'][0]['candidate_id']='background'
        result=r.describe(p)
        self.assertEqual(result['compaction_manifest']['categories']['success']['omitted'],1)
        self.assertEqual(result['input']['sections']['existing_ai_hypotheses'],[])

    def test_success_summary_over_limit_blocks(self):
        p=r.construct(fixture())
        p['sections']['existing_ai_hypotheses']=[{'candidate_id':'test_candidate','can_support_main_judgment':True,
            'analysis':{'summary_zh':{'text_zh':'不'*1501,'source_ids':[SID]},
                        'strongest_counter_evidence':{'text_zh':'TEST ONLY counter','source_ids':[SID]}},'sources':[]}]
        result=r.describe(p)
        self.assertEqual(result['eligibility']['eligibility_status'],'INPUT_TOO_LARGE')
        self.assertTrue(any(t['omitted_characters']==1501 for t in result['compaction_manifest']['truncated_fields']))

    def test_missing_counter_reference_blocks(self):
        p=r.construct(fixture())
        p['sections']['existing_ai_hypotheses']=[{'candidate_id':'test_candidate','can_support_main_judgment':True,
            'analysis':{'summary_zh':{'text_zh':'TEST ONLY hypothesis','source_ids':[SID]},
                        'strongest_counter_evidence':{'text_zh':'TEST ONLY counter','source_ids':['not-provided']}},'sources':[]}]
        self.assertEqual(r.describe(p)['eligibility']['eligibility_status'],'INPUT_TOO_LARGE')

    def test_fact_count_and_negative_preservation(self):
        p=r.construct(fixture())
        for i in range(8):p['allowed_facts'].append({'source_id':SID,'quote':'TEST ONLY factual item '+str(i)})
        p['allowed_facts'].append({'source_id':SID,'quote':'TEST ONLY not confirmed'})
        result=r.describe(p);facts=result['input']['sections']['confirmed_facts'][0]['facts']
        self.assertEqual(len(facts),8)
        self.assertIn('TEST ONLY not confirmed',[f['quote'] for f in facts])
        self.assertEqual(result['eligibility']['eligibility_status'],'INPUT_TOO_LARGE')

    def test_reference_body_contains_no_audit_hash(self):
        result=r.describe(r.construct(fixture()))
        self.assertEqual(set(result['input']['citations'][0]),{'source_id','url','source_name','official','eligible_official'})
        self.assertEqual(result['input']['citations'][0]['url'],fixture()['events'][0]['references'][0]['url'])

    def test_original_payload_unchanged(self):
        p=r.construct(fixture());before=copy.deepcopy(p)
        r.describe(p);self.assertEqual(p,before)

    def test_expired_insufficient_stays_insufficient(self):
        result=r.describe(r.construct(fixture(False)),as_of=datetime(2026,12,3,tzinfo=timezone.utc))
        self.assertEqual(result['eligibility']['eligibility_status'],'INSUFFICIENT_EVIDENCE')
        self.assertFalse(result['eligibility']['probability_eligible'])

    def test_legacy_exact_source_mapping_without_mutation(self):
        raw=fixture();raw['events'][0]['publication'].pop('source_code')
        raw['events'][0]['publication']['record_id']='TEST_ONLY';before=copy.deepcopy(raw)
        p=r.construct(raw)
        self.assertEqual(len(p['sections']['confirmed_facts']),1);self.assertEqual(raw,before)
        raw['events'][0]['fact_summary'].append({'record_id':'TEST_ONLY','source_code':'EIA'})
        with self.assertRaisesRegex(ValueError,'ambiguous'):r.construct(raw)

    def test_historical_preview_no_current_database_enrichment(self):
        with tempfile.TemporaryDirectory() as tmp,patch.object(rb,'DATA_DIR',Path(tmp)):
            raw=fixture();raw['metadata'].update(cutoff='2020-01-02T00:00:00Z',window_end='2020-01-02T00:00:00Z',window_start='2020-01-01T00:00:00Z')
            raw['events'][0]['publication']['utc']='2020-01-01T12:00:00Z'
            raw.pop('report_content_hash');raw['report_content_hash']=rb.digest(rb.semantic(raw))
            path=Path(tmp)/'reports'/'history'/ID/'report.json';path.parent.mkdir(parents=True)
            path.write_text(json.dumps(raw),encoding='utf-8');before=path.read_bytes()
            with patch.object(rb,'load',side_effect=AssertionError('No hindsight DB reads')):
                result=r.preview(ID)
            self.assertEqual(result['replay_status'],'HISTORICAL_REPLAY_ONLY')
            self.assertEqual(path.read_bytes(),before)
            self.assertEqual((result['network_requests'],result['openai_requests'],result['database_writes']),(0,0,0))


if __name__=='__main__':unittest.main()
