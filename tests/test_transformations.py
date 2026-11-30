from datetime import datetime
import unittest

from pyspark.sql import SparkSession
from transformations import latest, latest_aggregate, merge_events, scd1, scd2, union_additive


class TransformationsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master('local[2]').appName('testes')
                     .config('spark.sql.shuffle.partitions', '2')
                     .config('spark.ui.enabled', 'false').getOrCreate())
        cls.spark.sparkContext.setLogLevel('ERROR')

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def events(self, rows):
        return self.spark.createDataFrame(rows, 'id long, effective_at timestamp, event_id long, status string')

    def test_latest_and_tie_breaker(self):
        t = datetime(2025, 1, 1)
        df = self.events([(1, t, 1, 'novo'), (1, t, 2, 'ativo')])
        a = latest(df, ['id'], ['effective_at', 'event_id']).collect()
        b = latest_aggregate(df, ['id'], ['effective_at', 'event_id']).collect()
        self.assertEqual(a, b)
        self.assertEqual(a[0].status, 'ativo')
        self.assertEqual(scd1(df, ['id'], 'effective_at', 'event_id').first().status, 'ativo')

    def test_conflicting_cursor(self):
        t = datetime(2025, 1, 1)
        df = self.events([(1, t, 1, 'a'), (1, t, 1, 'b')])
        with self.assertRaises(ValueError):
            latest(df, ['id'], ['effective_at', 'event_id'])

    def test_scd2_late_event_and_null(self):
        t1, t2, t3 = [datetime(2025, 1, day) for day in (1, 2, 3)]
        previous = self.events([(1, t1, 1, None), (1, t3, 3, None)])
        incoming = self.events([(1, t2, 2, 'ativo'), (1, t2, 2, 'ativo')])
        merged = merge_events(previous, incoming, ['id'], ['effective_at', 'event_id'])
        history = scd2(merged, ['id'], 'effective_at', 'event_id', ['status']).orderBy('valid_from').collect()
        self.assertEqual([r.status for r in history], [None, 'ativo', None])
        self.assertEqual([r.valid_to for r in history], [t2, t3, None])
        self.assertEqual(sum(r.is_current for r in history), 1)

    def test_scd2_unchanged(self):
        df = self.events([(1, datetime(2025, 1, 1), 1, None), (1, datetime(2025, 1, 2), 2, None)])
        self.assertEqual(scd2(df, ['id'], 'effective_at', 'event_id', ['status']).count(), 1)

    def test_schema_evolution(self):
        a = self.spark.createDataFrame([(1,)], 'id long')
        b = self.spark.createDataFrame([(2, 'novo')], 'id long, status string')
        self.assertIsNone(union_additive(a, b).orderBy('id').first().status)
        with self.assertRaises(ValueError):
            union_additive(a, self.spark.createDataFrame([('1',)], 'id string'))

    def test_empty_keys(self):
        df = self.events([(1, datetime(2025, 1, 1), 1, 'novo')])
        with self.assertRaises(ValueError):
            latest(df, [], ['event_id'])
