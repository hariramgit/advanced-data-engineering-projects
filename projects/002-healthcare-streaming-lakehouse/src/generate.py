import argparse, json, random, time, uuid
from pathlib import Path
from datetime import datetime, timezone
def main():
    p=argparse.ArgumentParser()
    p.add_argument("--root",default="lake")
    p.add_argument("--batches",type=int,default=20)
    p.add_argument("--interval",type=float,default=2)
    a=p.parse_args()
    root=Path(a.root)/"incoming"
    root.mkdir(parents=True,exist_ok=True)
    rng=random.Random(42)
    for _ in range(a.batches):
        batch=uuid.uuid4().hex
        rows=[dict(event_id=f"{batch}-{i}",lab_id=f"LAB-{rng.randrange(1,5)}",test_code=rng.choice(["CBC","TSH","HBA1C"]),event_time=datetime.now(timezone.utc).isoformat(),turnaround_minutes=rng.randrange(10,240)) for i in range(50)]
        rows.append(rows[0])
        rows.append(dict(rows[1],event_id=batch+"-invalid",turnaround_minutes=-1))
        tmp=root.parent/(batch+".tmp")
        tmp.write_text("".join(json.dumps(r)+"\n" for r in rows))
        tmp.replace(root/(batch+".json"))
        time.sleep(a.interval)
if __name__=="__main__":
    main()
