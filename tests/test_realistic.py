import unittest
from datetime import date
from pyspark.sql import SparkSession, functions as F
from scenarios import customer_events, expected, KEYS, CURSOR, ATTRIBUTES
from transformations import merge_events, scd1, scd2, union_additive


class RealisticTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("realistic-transformation")
                     .config("spark.sql.shuffle.partitions", "4")
                     .config("spark.ui.enabled", "false").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_history_and_replay(self):
        previous, incoming = customer_events(self.spark, 1000)
        entities, events, versions = expected(1000)
        merged = merge_events(previous, incoming, KEYS, CURSOR).cache()
        try:
            self.assertEqual(merged.count(), events)
            self.assertEqual(merge_events(merged, incoming, KEYS, CURSOR).count(), events)
            current = scd1(merged, KEYS, *CURSOR)
            self.assertEqual(current.count(), entities)
            self.assertEqual(current.where(F.col("status") != "SUSPENDED").count(), 0)
            history = scd2(merged, KEYS, *CURSOR, ATTRIBUTES).cache()
            try:
                self.assertEqual(history.count(), versions)
                self.assertEqual(history.where("is_current").count(), entities)
                rows = history.where("customer_id = 0").orderBy("valid_from").collect()
                self.assertEqual([r.status for r in rows], ["NEW", "ACTIVE", "SUSPENDED"])
                self.assertEqual([r.valid_from for r in rows], [date(2025,1,1), date(2025,1,4), date(2025,1,8)])
                self.assertEqual([r.valid_to for r in rows], [date(2025,1,4), date(2025,1,8), None])
                self.assertTrue(all(r.email is None for r in rows))
            finally:
                history.unpersist()
        finally:
            merged.unpersist()

    def test_additive_schema(self):
        previous, incoming = customer_events(self.spark, 100)
        new = incoming.withColumn("preferred_language", F.lit("pt-BR"))
        merged = union_additive(previous, new)
        self.assertEqual(merged.where("preferred_language is not null").count(), incoming.count())
        self.assertEqual(merged.where("preferred_language is null").count(), previous.count())
