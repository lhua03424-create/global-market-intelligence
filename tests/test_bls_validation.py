"""TEST ONLY signed synthetic receipts in isolated temp stores. Never production data."""
from contextlib import closing
import json
import sqlite3
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from market_intelligence import bls_validation as v, bls_employment as b, runner, news, pipeline
from tests import test_bls_employment as fixtures
NOW=fixtures.NOW


class GateTests(unittest.TestCase):
    setUp=fixtures.BLSEmploymentTests.setUp
    run_feed=fixtures.BLSEmploymentTests.run_feed
    directory=fixtures.BLSEmploymentTests.directory
    rss=fixtures.BLSEmploymentTests.rss
    def approve_fixture(self):
        assert str(self.db.resolve()).startswith(str(Path(self.tmp.name).resolve()))
        assert Path(__file__).resolve().parent.parent/'data' not in self.db.resolve().parents
        self.run_feed([self.directory(),self.rss()])
        c=runner.state_connection(self.db)
        ids=[r[0] for r in c.execute('SELECT id FROM bls_employment_requests ORDER BY id DESC LIMIT 2')][::-1]
        with c:v.certify(c,self.db,[{'id':i,'live_transport':True} for i in ids],NOW,[{'TEST ONLY':True}])
        c.close()

    def test_collect_gate_no_network_or_history_change(self):
        before=runner.read_state(self.db,b.CODE);fetch=Mock(side_effect=AssertionError('Network forbidden'))
        out=runner.collect_sources(self.db,900,(b.CODE,),fetch=fetch)['sources'][b.CODE]
        self.assertEqual(out['status'],'UNAVAILABLE');self.assertEqual(out['skipped'],'manual_validation_required')
        self.assertEqual(out['request_count'],0);fetch.assert_not_called()
        self.assertEqual(before,runner.read_state(self.db,b.CODE))

    def test_pipeline_gate_no_network(self):
        with patch.object(pipeline,'DATA_DIR',Path(self.tmp.name)),patch.object(pipeline,'SOURCES',{b.CODE:news.get_source(b.CODE)}):
            out=pipeline.collect_cycle(lambda:__import__('datetime').datetime.fromisoformat(NOW),lambda:None,fetch=Mock(side_effect=AssertionError('Forbidden')))
        self.assertEqual(out[b.CODE]['request_count'],0)
        self.assertEqual(out[b.CODE]['skipped'],'manual_validation_required')

    def test_mock_success_and_last_success_cannot_unlock(self):
        self.run_feed([self.directory(),self.rss()])
        self.assertTrue(b.view(self.db)['state']['last_success_at'])
        self.assertFalse(b.view(self.db)['gate']['automatic_allowed'])

    def test_success_persists_and_is_bound_to_database(self):
        self.approve_fixture()
        self.assertTrue(b.view(self.db)['gate']['automatic_allowed'])
        # A temporary TEST ONLY receipt cannot unlock the real main database.
        with closing(sqlite3.connect(self.db)) as c, c:
            c.row_factory=sqlite3.Row
            actual=Path(__file__).resolve().parent.parent/'data/news.sqlite3'
            self.assertFalse(v.gate(c,actual)['automatic_allowed'])

    def test_edit_document_cannot_unlock(self):
        self.approve_fixture()
        c=runner.state_connection(self.db)
        row=c.execute('SELECT document FROM bls_employment_validations').fetchone()
        document=json.loads(row[0]);document['completed_at']='forged'
        with c:c.execute('UPDATE bls_employment_validations SET document=?',(json.dumps(document),))
        c.close();self.assertFalse(b.view(self.db)['gate']['automatic_allowed'])

    def test_missing_url_or_hash_blocks(self):
        self.approve_fixture()
        c=runner.state_connection(self.db)
        with c:c.execute("UPDATE bls_employment_requests SET sha256=NULL WHERE kind='rss'")
        self.assertFalse(v.gate(c,self.db)['automatic_allowed']);c.close()

    def test_corrupt_receipt_blocks(self):
        self.approve_fixture();c=runner.state_connection(self.db)
        with c:c.execute("UPDATE bls_employment_validations SET protected_receipt=x'0000'")
        c.close();self.assertFalse(b.view(self.db)['gate']['automatic_allowed'])

    def test_rss_failure_never_approves(self):
        self.run_feed([self.directory(),self.rss(b'<invalid')])
        self.assertFalse(b.view(self.db)['gate']['automatic_allowed'])

    def test_later_failure_retains_signed_success(self):
        self.approve_fixture();c=runner.state_connection(self.db)
        receipt=tuple(c.execute('SELECT * FROM bls_employment_validations').fetchone())
        c.close()
        with runner.collector_lock(self.db):
            result=runner.attempt(self.db,900,fetch=Mock(side_effect=TimeoutError()),
                                  now=lambda:'2026-01-03T00:00:00+00:00',source_code=b.CODE)
        self.assertEqual(result['error'],'request_timeout')
        c=runner.state_connection(self.db)
        self.assertEqual(receipt,tuple(c.execute('SELECT * FROM bls_employment_validations').fetchone()));c.close()
        state=b.view(self.db);self.assertTrue(state['gate']['automatic_allowed']);self.assertEqual(state['status'],'UNAVAILABLE')

    def test_manual_backoff_preserved(self):
        c=runner.state_connection(self.db)
        with c:c.execute("UPDATE source_state SET next_attempt_at='2099-01-01T00:00:00+00:00',last_error='request_timeout',consecutive_failures=1 WHERE source_code=?",(b.CODE,))
        c.close();before=runner.read_state(self.db,b.CODE)
        with patch.object(news,'urlopen',side_effect=AssertionError('Forbidden')):
            result=b.refresh(self.db)
        self.assertEqual(result['sources'][b.CODE]['skipped'],'waiting')
        self.assertEqual(before,runner.read_state(self.db,b.CODE))
