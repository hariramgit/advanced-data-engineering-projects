import argparse
from pyspark.sql import SparkSession, functions as F
p=argparse.ArgumentParser()
p.add_argument("--root",default="lake")
p.add_argument("--rows",type=int,default=1000000)
p.add_argument("--batch",type=int,default=0)
a=p.parse_args()
assert a.rows>0 and a.batch>=0
s=SparkSession.builder.appName("retail-generator").getOrCreate()
r=s.range(a.rows).withColumn("order_id",F.col("id")+F.lit(a.batch*a.rows)).withColumn("customer_id",F.pmod("order_id",F.lit(100000))).withColumn("product_id",F.pmod("order_id",F.lit(10000))).withColumn("event_date",F.date_add(F.lit("2026-01-01").cast("date"),F.pmod("order_id",F.lit(365)).cast("int"))).withColumn("quantity",F.when(F.pmod("order_id",F.lit(101))==0,-1).otherwise(F.pmod("order_id",F.lit(5))+1)).withColumn("unit_cents",F.pmod("order_id",F.lit(20000))+100).withColumn("version",F.lit(1)).drop("id")
r.unionByName(r.filter(F.pmod("order_id",F.lit(97))==0)).write.mode("errorifexists").parquet(f"{a.root}/landing/batch={a.batch}")
s.stop()
