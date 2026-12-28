import sqlite3
import unittest
from pipeline import SCHEMA, apply

class CDC(unittest.TestCase):
    def setUp(self):
        self.db=sqlite3.connect(":memory:")
        self.db.executescript(SCHEMA)
        self.addCleanup(self.db.close)
    def event(self, offset, version=1, op="upsert", balance=100):
        return dict(partition=0,offset=offset,account="A",version=version,op=op,balance_cents=balance)
    def test_replay(self):
        self.assertEqual(apply(self.db,self.event(0)),"processed")
        self.assertEqual(apply(self.db,self.event(0)),"replay")
    def test_stale_and_delete(self):
        apply(self.db,self.event(0,2))
        apply(self.db,self.event(1,3,"delete"))
        apply(self.db,self.event(2,2))
        self.assertEqual(self.db.execute("SELECT deleted,version FROM ledger").fetchone(),(1,3))
    def test_gap(self):
        with self.assertRaises(ValueError):
            apply(self.db,self.event(1))
        self.assertEqual(self.db.execute("SELECT count(*) FROM checkpoint").fetchone()[0],0)
    def test_quarantine(self):
        self.assertEqual(apply(self.db,self.event(0,balance=-1)),"quarantined")
        self.assertEqual(self.db.execute("SELECT offset_id FROM checkpoint").fetchone()[0],0)
    def test_atomic_rollback(self):
        self.db.execute("CREATE TRIGGER fail_checkpoint BEFORE INSERT ON checkpoint BEGIN SELECT RAISE(ABORT,'failure'); END")
        with self.assertRaises(sqlite3.IntegrityError):
            apply(self.db,self.event(0))
        self.assertEqual(self.db.execute("SELECT count(*) FROM ledger").fetchone()[0],0)
if __name__=="__main__":
    unittest.main()
