import unittest
from datetime import datetime
from pyspark.sql import SparkSession
from src.contracts import SCHEMA,valid
class Contracts(unittest.TestCase):
    def test_valid_and_invalid(self):
        s=SparkSession.builder.master("local[2]").getOrCreate()
        try:
            t=datetime(2026,1,1)
            d=s.createDataFrame([("a","o","ORDER",1,t,100,"sku"),("b","o","PAYMENT",1,t,100,"sku"),("c","o","ORDER",1,t,-1,"sku"),("d","o",None,1,t,100,"sku")],SCHEMA)
            self.assertEqual(d.filter(valid()).count(),1)
            self.assertEqual(d.filter(~valid()).count(),3)
        finally:s.stop()
