import unittest
from datetime import date
from pyspark.sql import SparkSession
from src.pipeline import quality
class Quality(unittest.TestCase):
    def test_invalid_and_null(self):
        s=SparkSession.builder.master("local[2]").getOrCreate()
        try:
            d=s.createDataFrame([(1,1,1,2,100,1,date(2026,1,1)),(2,1,1,-1,100,1,date(2026,1,1)),(3,1,1,None,100,1,date(2026,1,1))],"order_id long, customer_id long, product_id long, quantity long, unit_cents long, version long, event_date date")
            self.assertEqual(d.filter(quality()).count(),1)
            self.assertEqual(d.filter(~quality()).count(),2)
        finally: s.stop()
