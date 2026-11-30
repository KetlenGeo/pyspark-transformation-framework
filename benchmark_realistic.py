"""Deduplicação com múltiplos atributos e chaves desbalanceadas; reconstrução SCD2."""
import argparse
import json
import platform
from statistics import median
from time import perf_counter
from pyspark.sql import SparkSession, functions as F
from scenarios import customer_events, expected, KEYS, CURSOR, ATTRIBUTES
from transformations import latest, latest_aggregate, merge_events, scd2


def measure(spark: SparkSession, size: int, repeats: int) -> dict:
    previous, incoming = customer_events(spark, size)
    entities, events, versions = expected(size)
    merged = merge_events(previous, incoming, KEYS, CURSOR).cache()
    try:
        if merged.count() != events:
            raise RuntimeError("Quantidade de eventos divergente.")
        methods = {
            "window": lambda: latest(merged, KEYS, CURSOR, validate=False),
            "aggregate": lambda: latest_aggregate(merged, KEYS, CURSOR, validate=False),
            "scd2": lambda: scd2(merged, KEYS, *CURSOR, ATTRIBUTES),
        }
        a, b = methods["window"](), methods["aggregate"]()
        if a.exceptAll(b).limit(1).count() or b.exceptAll(a).limit(1).count():
            raise RuntimeError("Estratégias não equivalentes.")

        def execute(name):
            result = methods[name]()
            # O hash força a avaliação de todos os campos, inclusive textos e datas.
            fields = [F.col(c) for c in result.columns]
            summary = result.agg(F.count("*").alias("n"),
                                 F.sum(F.xxhash64(*fields).cast("decimal(38,0)")).alias("checksum")).first()
            if summary.n != (versions if name == "scd2" else entities):
                raise RuntimeError("Quantidade de linhas divergente.")
            return summary.checksum

        checksums = {name: execute(name) for name in methods}
        if checksums["window"] != checksums["aggregate"]:
            raise RuntimeError("Checksums divergentes.")
        samples = {name: [] for name in methods}
        for i in range(repeats):
            for name in (list(methods) if i % 2 == 0 else list(reversed(methods))):
                start = perf_counter()
                checksum = execute(name)
                samples[name].append(perf_counter() - start)
                if checksum != checksums[name]:
                    raise RuntimeError("Resultado não determinístico.")
        history = methods["scd2"]()
        if history.where("is_current").count() != entities:
            raise RuntimeError("Versões atuais divergentes.")
        return {"base_rows": size, "unique_events": events, "entities": entities, "history_rows": versions,
                "samples_seconds": samples, "median_seconds": {k: median(v) for k,v in samples.items()}}
    finally:
        merged.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sizes", nargs="+", type=int, default=[10000,100000,1000000])
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if args.repeats < 1 or any(n < 10 or n % 10 for n in args.sizes):
        parser.error("Volumes múltiplos de dez e repetições positivas.")
    spark = (SparkSession.builder.master("local[2]").appName("benchmark-realistic")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.adaptive.enabled", "true")
             .config("spark.ui.enabled", "false").getOrCreate())
    try:
        spark.sparkContext.setLogLevel("ERROR")
        print(json.dumps({"scenario": "customer_history", "spark": spark.version,
                          "python": platform.python_version(), "platform": platform.platform(),
                          "master": spark.sparkContext.master, "aqe": True, "shuffle_partitions": 4}), flush=True)
        for n in args.sizes:
            print(json.dumps(measure(spark, n, args.repeats)), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
