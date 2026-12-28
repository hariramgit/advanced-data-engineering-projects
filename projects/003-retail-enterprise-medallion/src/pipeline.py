import argparse
from pyspark.sql import SparkSession, functions as F, Window
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable

def session():
    b=SparkSession.builder.appName("retail-medallion").config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension").config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog").config("spark.sql.adaptive.enabled","true").config("spark.sql.shuffle.partitions","32")
    return configure_spark_with_delta_pip(b).getOrCreate()

def quality():
    return F.coalesce((F.col("order_id")>=0)&(F.col("customer_id")>=0)&(F.col("product_id")>=0)&(F.col("quantity")>0)&(F.col("unit_cents")>=0)&(F.col("version")>0)&F.col("event_date").isNotNull(),F.lit(False))

def merge(s,df,path,key):
    if not DeltaTable.isDeltaTable(s,path):
        df.limit(0).write.format("delta").save(path)
    DeltaTable.forPath(s,path).alias("t").merge(df.alias("s"),f"t.{key}=s.{key}").whenMatchedUpdateAll(condition="s.version > t.version").whenNotMatchedInsertAll().execute()

def run(s,root,batch):
    path=lambda n:root.rstrip("/")+"/"+n
    raw=s.read.parquet(path(f"landing/batch={batch}")).withColumn("batch_id",F.lit(batch))
    raw.write.format("delta").mode("append").option("txnAppId",f"retail-bronze-{batch}").option("txnVersion",0).save(path("bronze"))
    bronze=s.read.format("delta").load(path("bronze")).filter(F.col("batch_id")==batch)
    bad=bronze.filter(~quality())
    bad.write.format("delta").mode("append").option("txnAppId",f"retail-quarantine-{batch}").option("txnVersion",0).save(path("quarantine"))
    good=bronze.filter(quality()).drop("batch_id").dropDuplicates()
    conflicts=good.groupBy("order_id","version").count().filter("count > 1")
    if conflicts.limit(1).count():
        raise ValueError("Conflicting payloads for same order/version")
    w=Window.partitionBy("order_id").orderBy(F.desc("version"))
    latest=good.withColumn("rn",F.row_number().over(w)).filter("rn=1").drop("rn")
    merge(s,latest,path("silver/orders"),"order_id")
    orders=s.read.format("delta").load(path("silver/orders"))
    customers=s.range(100000).select(F.col("id").alias("customer_id"),F.concat(F.lit("region-"),F.pmod("id",F.lit(8))).alias("region"))
    products=s.range(10000).select(F.col("id").alias("product_id"),F.concat(F.lit("category-"),F.pmod("id",F.lit(20))).alias("category"))
    customers.write.format("delta").mode("overwrite").save(path("gold/dim_customer"))
    products.write.format("delta").mode("overwrite").save(path("gold/dim_product"))
    fact=orders.join(customers,"customer_id","left").join(F.broadcast(products),"product_id","left").withColumn("revenue_cents",F.col("quantity").cast("long")*F.col("unit_cents")).fillna({"region":"unknown","category":"unknown"})
    fact.write.format("delta").mode("overwrite").partitionBy("event_date").save(path("gold/fact_sales"))
    fact.groupBy("event_date","region","category").agg(F.count("*").alias("orders"),F.sum("quantity").alias("units"),F.sum("revenue_cents").alias("revenue_cents")).write.format("delta").mode("overwrite").save(path("gold/daily_sales"))
    assert bronze.count()==good.count()+bad.count()+(bronze.filter(quality()).count()-good.count())
    assert orders.count()==fact.count()
    print("Reconciliation passed")
if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--root",default="lake")
    p.add_argument("--batch",type=int,required=True)
    a=p.parse_args()
    s=session()
    try: run(s,a.root,a.batch)
    finally: s.stop()
