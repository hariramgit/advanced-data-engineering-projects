import argparse
from pyspark.sql import SparkSession,functions as F
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from src.contracts import SCHEMA,valid

def session():
    b=SparkSession.builder.appName("commerce-stream").config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension").config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog").config("spark.sql.session.timeZone","UTC").config("spark.sql.shuffle.partitions","24")
    return configure_spark_with_delta_pip(b,extra_packages=["org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"]).getOrCreate()

def append(df,path,app,epoch):
    df.write.format("delta").mode("append").option("txnAppId",app).option("txnVersion",epoch).save(path)

def merge_events(s,df,path):
    if not DeltaTable.isDeltaTable(s,path):
        df.limit(0).write.format("delta").save(path)
    target=DeltaTable.forPath(s,path)
    target.alias("t").merge(df.alias("s"),"t.event_id=s.event_id").whenNotMatchedInsertAll().execute()

def run(s,root,bootstrap):
    path=lambda x:root.rstrip("/")+"/"+x
    raw=s.readStream.format("kafka").option("kafka.bootstrap.servers",bootstrap).option("subscribe","commerce.events").option("startingOffsets","earliest").option("failOnDataLoss","true").option("maxOffsetsPerTrigger",100000).load().selectExpr("CAST(key AS STRING) AS kafka_key","CAST(value AS STRING) AS payload","topic","partition","offset","timestamp AS broker_time")
    def process(batch,epoch):
        batch.persist()
        try:
            append(batch,path("bronze"),"commerce-bronze-v1",epoch)
            parsed=batch.select("*",F.from_json("payload",SCHEMA).alias("event")).select("*","event.*").drop("event")
            accepted=valid() & F.coalesce(F.col("kafka_key")==F.col("order_id"),F.lit(False))
            append(parsed.filter(~accepted),path("quarantine"),"commerce-dlq-v1",epoch)
            good=parsed.filter(accepted).select(*SCHEMA.fieldNames()).dropDuplicates()
            conflicts=good.groupBy("event_id").count().filter("count>1")
            if conflicts.limit(1).count(): raise ValueError("Conflicting event IDs in batch")
            merge_events(s,good,path("silver/events"))
            # Recompute only affected orders, including late arrivals from prior batches.
            affected=good.select("order_id").distinct()
            history=s.read.format("delta").load(path("silver/events")).join(affected,"order_id","inner")
            state=history.groupBy("order_id").agg(F.max(F.when(F.col("kind")=="ORDER",F.col("amount_cents"))).alias("order_cents"),F.max(F.when(F.col("kind")=="PAYMENT",F.col("amount_cents"))).alias("paid_cents"),F.max(F.when(F.col("kind")=="INVENTORY",1).otherwise(0)).alias("reserved"),F.max(F.when(F.col("kind")=="SHIPMENT",1).otherwise(0)).alias("shipped"),F.min(F.when(F.col("kind")=="ORDER",F.col("event_time"))).alias("ordered_at"))
            state=state.withColumn("status",F.when(F.col("order_cents").isNull(),"PENDING_ORDER").when(F.col("paid_cents").isNull(),"PENDING_PAYMENT").when(F.col("paid_cents")!=F.col("order_cents"),"PAYMENT_MISMATCH").when(F.col("reserved")==0,"PENDING_INVENTORY").when(F.col("shipped")==0,"PENDING_SHIPMENT").otherwise("FULFILLED"))
            if not DeltaTable.isDeltaTable(s,path("gold/order_state")):
                state.limit(0).write.format("delta").save(path("gold/order_state"))
            DeltaTable.forPath(s,path("gold/order_state")).alias("t").merge(state.alias("s"),"t.order_id=s.order_id").whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
        finally: batch.unpersist()
    raw.writeStream.foreachBatch(process).option("checkpointLocation",path("checkpoints/commerce")).trigger(processingTime="10 seconds").start().awaitTermination()
if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--root",default="lake")
    p.add_argument("--bootstrap",default="localhost:9092")
    a=p.parse_args()
    run(session(),a.root,a.bootstrap)
