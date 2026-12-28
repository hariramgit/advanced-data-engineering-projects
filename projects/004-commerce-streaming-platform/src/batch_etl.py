import argparse
from pyspark.sql import functions as F
from src.stream import session
def run(s,root):
    state=s.read.format("delta").load(root+"/gold/order_state")
    daily=state.filter("ordered_at IS NOT NULL").withColumn("order_date",F.to_date("ordered_at")).groupBy("order_date").agg(F.count("*").alias("orders"),F.sum("order_cents").alias("gross_order_cents"),F.sum(F.when(F.col("status")=="FULFILLED",F.col("paid_cents")).otherwise(0)).alias("fulfilled_cents"),F.sum(F.when(F.col("status")=="FULFILLED",1).otherwise(0)).alias("fulfilled_orders"))
    daily.write.format("delta").mode("overwrite").save(root+"/gold/daily_kpis")
if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--root",default="lake");a=p.parse_args()
    s=session()
    try: run(s,a.root)
    finally: s.stop()
