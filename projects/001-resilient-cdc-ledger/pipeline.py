"""Transactional CDC materializer using SQLite as a local reference sink."""
import argparse
import json
import sqlite3
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS checkpoint(partition_id INTEGER PRIMARY KEY, offset_id INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS ledger(account TEXT PRIMARY KEY, balance_cents INTEGER NOT NULL, version INTEGER NOT NULL, deleted INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS quarantine(partition_id INTEGER, offset_id INTEGER, reason TEXT NOT NULL, PRIMARY KEY(partition_id, offset_id));
"""
def apply(conn, event):
    p, o = event["partition"], event["offset"]
    if type(p) is not int or type(o) is not int or min(p,o)<0:
        raise ValueError("Invalid envelope")
    conn.execute("BEGIN IMMEDIATE")
    try:
        row = conn.execute("SELECT offset_id FROM checkpoint WHERE partition_id=?", (p,)).fetchone()
        last = row[0] if row else -1
        if o <= last:
            conn.rollback()
            return "replay"
        if o != last + 1:
            raise ValueError("Offset gap: replay missing events before continuing")
        a,v,b,op = (event.get(k) for k in ("account","version","balance_cents","op"))
        valid = isinstance(a,str) and bool(a) and type(v) is int and 0 <= v < 2**63 and op in ("upsert","delete") and (op=="delete" or type(b) is int and 0<=b<2**63)
        if not valid:
            conn.execute("INSERT INTO quarantine VALUES (?,?,?)",(p,o,"invalid payload"))
            status="quarantined"
        else:
            conn.execute("""INSERT INTO ledger VALUES (?,?,?,?)
            ON CONFLICT(account) DO UPDATE SET balance_cents=excluded.balance_cents,
            version=excluded.version,deleted=excluded.deleted WHERE excluded.version>ledger.version""",
            (a,0 if op=="delete" else b,v,int(op=="delete")))
            status="processed"
        conn.execute("INSERT INTO checkpoint VALUES (?,?) ON CONFLICT(partition_id) DO UPDATE SET offset_id=excluded.offset_id",(p,o))
        conn.commit()
        return status
    except BaseException:
        conn.rollback()
        raise

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--input",default="data/events.jsonl")
    parser.add_argument("--db",default="ledger.db")
    args=parser.parse_args()
    with sqlite3.connect(args.db) as conn:
        conn.executescript(SCHEMA)
        with Path(args.input).open() as stream:
            for line in stream:
                print(apply(conn,json.loads(line)))
        print(conn.execute("SELECT account,balance_cents FROM ledger WHERE deleted=0 ORDER BY account").fetchall())
if __name__=="__main__":
    main()
