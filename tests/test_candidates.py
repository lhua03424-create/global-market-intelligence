from contextlib import closing
import copy
import io
import json
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

from market_intelligence import candidates as c
from market_intelligence.cli import main
from market_intelligence.news import connect, parse_feed, save_news

NOW = '2026-11-23T00:00:00+00:00'
FIXTURES = Path(__file__).parent/'fixtures'


class CandidateTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.db = Path(directory.name)/'news.sqlite3'
        self.sample = json.loads((FIXTURES/'candidates.json').read_text())
        for row in self.sample:
            row['first_seen_at'] = row['fetched_at']
            row['last_seen_at'] = row['fetched_at']
            row['references'] = []
        blocker = patch('urllib.request.OpenerDirector.open',side_effect=AssertionError('Network forbidden'))
        blocker.start(); self.addCleanup(blocker.stop)

    def build(self, rows):
        return c.build(rows,NOW)[0]

    def test_official_upgrade_preserves_raw_and_all_links(self):
        media = self.sample[1:]
        before = copy.deepcopy(self.sample)
        first = self.build(media)[0]
        self.assertEqual(first['evidence_status'],'unverified')
        self.assertEqual(first['independent_source_count'],0)
        confirmed = self.build(self.sample)[0]
        self.assertEqual(confirmed['evidence_status'],'confirmed')
        self.assertEqual(first['candidate_id'],confirmed['candidate_id'])
        self.assertEqual(len(confirmed['evidence']),3)
        self.assertEqual({r['url'] for r in confirmed['evidence']},{r['url'] for r in self.sample})
        self.assertGreater(confirmed['priority'],first['priority'])
        self.assertEqual(self.sample,before)

    def test_single_gdelt_cannot_impersonate_official(self):
        row = dict(self.sample[1], evidence_type='official evidence',verification_status='confirmed')
        result = self.build([row])[0]
        self.assertEqual(result['evidence_status'],'unverified')
        self.assertEqual(result['evidence'][0]['evidence_type'],'discovery evidence')
        self.assertEqual(result['priority_components']['official_confirmation'],0)
        row['published_at']=None
        self.assertEqual(self.build([row])[0]['evidence_status'],'unverified')

    def test_reprints_count_once_not_independent_evidence(self):
        first=self.sample[1]
        copies=[dict(first,id='copy-'+str(i),url='https://example'+str(i)+'.org/copy') for i in range(5)]
        candidate=self.build(copies)[0]
        self.assertEqual(candidate['reference_count'],5)
        self.assertEqual(candidate['corroboration_count'],1)
        self.assertEqual(candidate['independent_source_count'],0)
        self.assertEqual(candidate['evidence_status'],'unverified')
        self.assertEqual(candidate['priority'],self.build([first])[0]['priority'])

    def test_transitive_reprint_and_explicit_attribution(self):
        rows=[c.evidence(dict(r,evidence_type='discovery evidence')) for r in self.sample[1:]]
        rows[0]['origin_hint']=rows[1]['origin_hint']='shared-agency'
        self.assertEqual(c.report_families(rows),1)

    def test_conflict_keeps_both_claims_and_blocks_confirmation(self):
        positive=self.sample[0]
        negative=dict(self.sample[2],title='Federal Reserve denies that raises interest rates by 25 basis points')
        candidate=self.build([positive,negative])[0]
        self.assertEqual(candidate['evidence_status'],'conflicting')
        self.assertEqual({e['stance'] for e in candidate['evidence']},{'asserted','denied'})
        self.assertEqual(candidate['priority_components']['official_confirmation'],0)

    def test_no_false_grouping_from_gdelt_cluster_actors_numbers_or_dates(self):
        base=dict(self.sample[0],cluster_id='same-incorrect-cluster')
        rows=[base,dict(base,id='different-actor',url='https://example.org/actor',title=base['title'].replace('Federal Reserve','Bank of Japan')),
              dict(base,id='different-number',url='https://example.org/number',title=base['title'].replace('25','50')),
              dict(base,id='old-event',published_at='2026-10-01T10:00:00+00:00')]
        self.assertEqual(len(self.build(rows)),4)

    def test_old_news_repeated_fetch_does_not_become_fresh(self):
        old=dict(self.sample[0],published_at='2020-11-22T10:00:00+00:00')
        first=self.build([old])[0]
        again=self.build([dict(old,fetched_at=NOW,last_seen_at=NOW)])[0]
        self.assertEqual(first['priority'],again['priority'])
        self.assertEqual(first['candidate_id'],again['candidate_id'])
        self.assertEqual(again['priority_components']['publication_recency'],0)

    def test_empty_titles_noise_themes_and_unknown_time(self):
        base=self.sample[1]
        rows=[dict(base,title=None),dict(base,title='Star Wars movie review',gdelt_themes=['ECON_CENTRALBANK']),
              dict(base,title='A beautiful sunset',gdelt_themes=['ECON_INTEREST_RATE']),dict(base,published_at=None)]
        results,stats=c.build(rows,NOW)
        self.assertEqual(stats['filtered_reasons'],{'empty_title':1,'entertainment_or_noise':1,'no_financial_rule_match':1})
        self.assertEqual(stats['financial_relevant_count'],1)
        self.assertEqual(results[0]['evidence_status'],'unverified')
        self.assertEqual(results[0]['priority_components']['publication_recency'],0)

    def test_unknown_time_cannot_upgrade_unrelated_discovery(self):
        media=dict(self.sample[2],published_at=None)
        self.assertEqual(len(self.build([self.sample[0],media])),2)
        # Exact same original URL and exact claim can link to the saved official publication.
        media['url']=self.sample[0]['url']
        candidate=self.build([self.sample[0],media])[0]
        self.assertEqual(candidate['evidence_status'],'confirmed')
        self.assertEqual(len(candidate['evidence']),2)

    def test_withdrawn_and_uncertain_official_are_not_confirmation(self):
        self.assertEqual(self.build([dict(self.sample[0],record_status='withdrawn')])[0]['evidence_status'],'unverified')
        self.assertNotEqual(self.build([dict(self.sample[0],title='Federal Reserve may raise interest rates')])[0]['evidence_status'],'confirmed')

    def test_priority_is_reproducible_and_explained(self):
        first=self.build(self.sample)
        second=self.build(list(reversed(self.sample)))
        self.assertEqual(first,second)
        for row in first:
            self.assertEqual(row['priority'],max(0,min(100,sum(row['priority_components'].values()))))
            self.assertTrue(set(row['asset_classes'])<=set(c.ASSETS))
            self.assertFalse({'direction','price_target','trade_advice','probability'} & row.keys())
        future=self.build([dict(self.sample[0],published_at='2030-01-01T00:00:00+00:00')])[0]
        self.assertEqual(future['priority_components']['publication_recency'],0)

    def test_all_twelve_categories(self):
        titles=['Federal Reserve interest rates','Consumer price inflation report','Government debt ceiling',
                'Export controls sanctions','Military strike war','Natural gas oil refinery','Shipping supply chain',
                'Artificial intelligence infrastructure','Semiconductor chips','Ransomware data breach',
                'Crypto regulation law','Company merger bankruptcy']
        results=self.build([dict(self.sample[1],id=str(i),url='https://example.org/'+str(i),title=title) for i,title in enumerate(titles)])
        self.assertEqual({category for row in results for category in row['categories']},set(c.RULES))

    def test_local_database_separate_atomic_batch_and_cli_filters(self):
        rows,_=parse_feed((FIXTURES/'sample.xml').read_bytes(),NOW)
        rows[0].update(title='TEST ONLY Federal Reserve interest rates',published_at=NOW)
        rows[1].update(title='TEST ONLY consumer price inflation',published_at=NOW)
        save_news(self.db,rows)
        original=self.db.read_bytes()
        result=c.generate(self.db,as_of=NOW)
        self.assertEqual(self.db.read_bytes(),original)
        output=self.db.with_name('news.candidates.sqlite3')
        self.assertTrue(output.exists())
        repeated=c.generate(self.db,as_of=NOW)
        self.assertEqual(result,repeated)
        with closing(sqlite3.connect(str(output))) as conn, conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM candidate_batches').fetchone()[0],1)
        with redirect_stdout(io.StringIO()) as text:
            self.assertEqual(main(['--db',str(self.db),'candidates','--category','monetary_policy','--asset','gold','--evidence-status','confirmed','--min-priority','50','--limit','1']),0)
        selected=json.loads(text.getvalue())
        self.assertEqual(selected['returned_count'],1)
        self.assertEqual(selected['matching_count'],1)
        self.assertEqual(selected['statistics']['candidate_count'],2)
        for row in selected['candidates']:
            self.assertIn('monetary_policy',row['categories']); self.assertIn('gold',row['asset_classes'])
            self.assertEqual(row['evidence_status'],'confirmed'); self.assertGreaterEqual(row['priority'],50)
        with self.assertRaises(ValueError): c.generate(self.db,self.db)
        with self.assertRaises(ValueError): c.generate(self.db,min_priority=101)
        self.assertEqual(c.generate(self.db,min_priority=100,as_of=NOW)['returned_count'],0)

    def test_failure_rolls_back_derived_batch_and_never_touches_raw(self):
        connect(self.db).close()
        original=self.db.read_bytes()
        output=self.db.with_name('derived.sqlite3')
        with closing(sqlite3.connect(str(output))) as conn, conn:
            conn.execute('CREATE TABLE candidate_results (incompatible TEXT)')
        with self.assertRaises(sqlite3.Error): c.generate(self.db,output,as_of=NOW)
        self.assertEqual(self.db.read_bytes(),original)
        with closing(sqlite3.connect(str(output))) as conn, conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM candidate_batches').fetchone()[0],0)

    def test_language_and_institution_name_do_not_create_false_events(self):
        german=dict(self.sample[1],title='Es war ein Dorffest',language='deu')
        results,stats=c.build([german],NOW)
        self.assertEqual(results,[])
        self.assertEqual(stats['filtered_reasons'],{'unsupported_language':1})
        enforcement=dict(self.sample[0],title='Federal Reserve issues enforcement action with Example Bank')
        self.assertEqual(self.build([enforcement])[0]['categories'],['sanctions_regulation'])
        sec=dict(self.sample[0],source_code='SEC',input_table='sec_filings',title='Example Oil Company (Filer)',cik='123')
        self.assertEqual(self.build([sec])[0]['categories'],['major_company'])
        self.assertEqual(c.claim('No indication of a cyberattack')[1],'denied')

    def test_sec_same_company_same_day_different_filings_do_not_merge(self):
        base=dict(self.sample[0],source_code='SEC',input_table='sec_filings',title='Example Corp (Filer)',accession_number='0000000001-26-000001',form_type='8-K')
        other=dict(base,id='second-filing',url='https://www.sec.gov/test-only-2',accession_number='0000000001-26-000002',form_type='10-Q')
        results=self.build([base,other])
        self.assertEqual(len(results),2)
        self.assertEqual({r['evidence'][0]['filing_metadata']['form_type'] for r in results},{'8-K','10-Q'})

    def test_chinese_game_noise_and_forecast_are_not_confirmed_events(self):
        game=dict(self.sample[1],title='全面战争：战锤40K迷你战役',language='zho')
        results,stats=c.build([game],NOW)
        self.assertEqual(results,[])
        self.assertEqual(stats['filtered_reasons'],{'entertainment_or_noise':1})
        forecast=dict(self.sample[1],title='美国债务上限可能触顶',language='zho')
        row=self.build([forecast])[0]
        self.assertEqual(row['evidence_status'],'unverified')
        self.assertIn('US',row['countries_regions'])

    def test_passive_voice_does_not_merge_opposite_acquisitions(self):
        left=dict(self.sample[1],title='Acquisition: Alpha acquired by Beta')
        right=dict(self.sample[2],title='Acquisition: Alpha acquired Beta')
        self.assertEqual(len(self.build([left,right])),2)

    def test_country_rule_does_not_treat_pronoun_as_country(self):
        row=dict(self.sample[1],title='Oil supply matters to us')
        self.assertNotIn('US',self.build([row])[0]['countries_regions'])
        row['title']='US oil supply report'
        self.assertIn('US',self.build([row])[0]['countries_regions'])
