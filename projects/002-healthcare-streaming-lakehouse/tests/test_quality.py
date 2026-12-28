import unittest
from datetime import datetime
from pyspark.sql import SparkSession
from src.pipeline import SCHEMA, valid
class Quality(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark=SparkSession.builder.master("local[2]").appName("quality-test").getOrCreate()
    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
    def test_validity(self):
        rows=[("a","L","CBC",datetime(2026,1,1),30,None),("b","L","CBC",datetime(2026,1,1),-1,None),("c","L",None,datetime(2026,1,1),30,None)]
        df=self.spark.createDataFrame(rows,SCHEMA)
        self.assertEqual(df.filter(valid()).count(),1)
        self.assertEqual(df.filter(~valid()).count(),2)
if __name__=="__main__":
    unittest.main()
