import argparse
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable

SCHEMA=StructType([StructField("event_id",StringType()),StructField("lab_id",StringType()),StructField("test_code",StringType()),StructField("event_time",TimestampType()),StructField("turnaround_minutes",IntegerType()),StructField("_corrupt_record",StringType())])
def valid():
    return F.coalesce(F.col("event_id").isNotNull() & (F.length("event_id")>0) & F.col("lab_id").isNotNull() & F.col("test_code").isin("CBC","TSH","HBA1C") & F.col("event_time").isNotNull() & F.col("turnaround_minutes").between(0,1440) & F.col("_corrupt_record").isNull(),F.lit(False))
def session():
    b=SparkSession.builder.appName("healthcare-lakehouse").config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension").config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog").config("spark.sql.session.timeZone","UTC").config("spark.sql.shuffle.partitions","8")
    return configure_spark_with_delta_pip(b).getOrCreate()
def run(spark,root,available=False):
    path=lambda x:root.rstrip("/")+"/"+x
    raw=spark.readStream.schema(SCHEMA).option("columnNameOfCorruptRecord","_corrupt_record").json(path("incoming")).withColumn("ingested_at",F.current_timestamp())
    def bronze(batch,epoch):
        batch.write.format("delta").mode("append").option("txnAppId","healthcare-bronze-v1").option("txnVersion",epoch).save(path("bronze"))
    def curate(batch,epoch):
        batch.persist()
        try:
            bad=batch.filter(~valid())
            bad.write.format("delta").mode("append").option("txnAppId","healthcare-quarantine-v1").option("txnVersion",epoch).save(path("quarantine"))
            good=batch.filter(valid()).drop("_corrupt_record","ingested_at").dropDuplicates(["event_id"])
            if not DeltaTable.isDeltaTable(spark,path("silver")):
                good.limit(0).write.format("delta").save(path("silver"))
            DeltaTable.forPath(spark,path("silver")).alias("t").merge(good.alias("s"),"t.event_id=s.event_id").whenNotMatchedInsertAll().execute()
            gold=spark.read.format("delta").load(path("silver")).groupBy(F.to_date("event_time").alias("event_date"),"lab_id","test_code").agg(F.count("*").alias("test_count"),F.avg("turnaround_minutes").alias("avg_tat_minutes"),F.sum(F.when(F.col("turnaround_minutes")>120,1).otherwise(0)).alias("sla_breaches"))
            gold.write.format("delta").mode("overwrite").save(path("gold"))
        finally:
            batch.unpersist()
    def start(df,fn,name):
        w=df.writeStream.foreachBatch(fn).option("checkpointLocation",path("checkpoints/"+name))
        return (w.trigger(availableNow=True) if available else w.trigger(processingTime="10 seconds")).start()
    q=start(raw,bronze,"bronze")
    if available:
        q.awaitTermination()
    else:
        import time
        while not DeltaTable.isDeltaTable(spark,path("bronze")):
            if not q.isActive:
                q.awaitTermination()
                raise RuntimeError("Bronze stopped before initialization")
            time.sleep(1)
    s=start(spark.readStream.format("delta").load(path("bronze")),curate,"silver")
    if available:
        s.awaitTermination()
    else:
        spark.streams.awaitAnyTermination()
if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--root",default="lake")
    p.add_argument("--available-now",action="store_true")
    a=p.parse_args()
    run(session(),a.root,a.available_now)
