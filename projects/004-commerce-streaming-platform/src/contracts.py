from pyspark.sql import functions as F
from pyspark.sql.types import *
SCHEMA=StructType([StructField("event_id",StringType()),StructField("order_id",StringType()),StructField("kind",StringType()),StructField("version",IntegerType()),StructField("event_time",TimestampType()),StructField("amount_cents",LongType()),StructField("sku",StringType())])
def valid():
    return F.coalesce(F.col("event_id").isNotNull() & F.col("order_id").isNotNull() & F.col("sku").isNotNull() & F.col("event_time").isNotNull() & (F.col("amount_cents")>=0) & (((F.col("kind")=="ORDER")&(F.col("version")==1))|((F.col("kind")=="PAYMENT")&(F.col("version")==2))|((F.col("kind")=="INVENTORY")&(F.col("version")==3))|((F.col("kind")=="SHIPMENT")&(F.col("version")==4))),F.lit(False))
