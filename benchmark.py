"""Compara estratégias equivalentes de deduplicação em Spark local."""
import argparse
import json
import platform
from statistics import median
from time import perf_counter

from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F
from transformations import latest, latest_aggregate


def measure(spark, n: int, repeats: int, partitions: int) -> dict:
    spark.conf.set('spark.sql.shuffle.partitions', partitions)
    source = (spark.range(n).select((F.col('id') % max(1, n // 5)).alias('entity_id'),
                                  F.col('id').alias('event_id'),
                                  (F.col('id') % 7).cast('string').alias('status'))
              .persist(StorageLevel.MEMORY_AND_DISK))
    source.count()
    methods = {'window': latest, 'aggregate': latest_aggregate}
    samples = {name: [] for name in methods}

    def result(name):
        return methods[name](source, ['entity_id'], ['event_id'], validate=False)

    def materialize(name):
        return result(name).agg(F.count('*'), F.sum('event_id'), F.sum(F.length('status'))).collect()

    try:
        a, b = result('window'), result('aggregate')
        if a.exceptAll(b).limit(1).count() or b.exceptAll(a).limit(1).count():
            raise RuntimeError('As estratégias produziram resultados diferentes.')
        for name in methods:
            materialize(name)
        for iteration in range(repeats):
            order = list(methods) if iteration % 2 == 0 else list(reversed(methods))
            for name in order:
                start = perf_counter()
                materialize(name)
                samples[name].append(perf_counter() - start)
        return {'rows': n, 'shuffle_partitions': partitions, 'samples_seconds': samples,
                'median_seconds': {name: median(values) for name, values in samples.items()}}
    finally:
        source.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--sizes', nargs='+', type=int, default=[10000, 100000, 1000000])
    parser.add_argument('--partitions', nargs='+', type=int, default=[4, 16])
    parser.add_argument('--repeats', type=int, default=3)
    args = parser.parse_args()
    if min(args.sizes) < 1 or min(args.partitions) < 1 or args.repeats < 1:
        parser.error('Todos os parâmetros devem ser positivos.')
    spark = (SparkSession.builder.master('local[2]').appName('benchmark-deduplicacao')
             .config('spark.sql.adaptive.enabled', 'false').config('spark.ui.enabled', 'false').getOrCreate())
    try:
        spark.sparkContext.setLogLevel('ERROR')
        print(json.dumps({'spark': spark.version, 'master': spark.sparkContext.master,
                          'python': platform.python_version(), 'platform': platform.platform(), 'aqe': False}), flush=True)
        for n in args.sizes:
            for partitions in args.partitions:
                print(json.dumps(measure(spark, n, args.repeats, partitions)), flush=True)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
