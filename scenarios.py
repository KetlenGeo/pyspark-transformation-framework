"""Histórico sintético determinístico de clientes, com alterações e reenvios."""
from pyspark.sql import DataFrame, SparkSession, functions as F

KEYS = ["customer_id"]
CURSOR = ["effective_at", "event_id"]
ATTRIBUTES = ["status", "segment", "city", "credit_limit", "email", "channel"]


def customer_events(spark: SparkSession, size: int) -> tuple[DataFrame, DataFrame]:
    if size < 10 or size % 10:
        raise ValueError("O volume deve ser múltiplo de dez.")
    source = spark.range(size)
    i = F.col("id")
    step = i % 10
    customer = F.floor(i / 10).cast("long")
    # Uma chave concentra eventos adicionais, sem alterar o contrato de identidade.
    df = source.select(
        customer.alias("customer_id"),
        i.alias("event_id"),
        F.date_add(F.lit("2025-01-01").cast("date"), step.cast("int")).alias("effective_at"),
        F.when(step < 3, "NEW").when(step < 7, "ACTIVE").otherwise("SUSPENDED").alias("status"),
        F.when(customer % 2 == 0, "RETAIL").otherwise("BUSINESS").alias("segment"),
        F.concat(F.lit("cidade-"), customer % 30).alias("city"),
        ((customer % 1000 + 100) * 10).cast("decimal(12,2)").alias("credit_limit"),
        F.when(customer % 5 == 0, F.lit(None).cast("string")).otherwise(
            F.concat(F.lit("cliente-"), customer, F.lit("@example.invalid"))).alias("email"),
        F.when(step < 7, "WEB").otherwise("APP").alias("channel"),
        F.concat(F.lit("origem-"), customer % 4).alias("source_system"),
        F.concat(F.lit("evento-"), i).alias("reference"),
    )
    # Eventos repetidos do cliente zero, com identidade distinta e mesma vigência.
    extra = (df.where(F.col("customer_id") == 0)
             .crossJoin(spark.range(1, max(2, size // 100)).withColumnRenamed("id", "copy_id"))
             .withColumn("event_id", F.col("event_id") + F.col("copy_id") * size)
             .withColumn("reference", F.concat(F.lit("extra-"), F.col("event_id")))
             .drop("copy_id"))
    history = df.unionByName(extra)
    previous = history.where(F.dayofmonth("effective_at") != 4)
    late = history.where(F.dayofmonth("effective_at") == 4)
    replay = previous.where(F.col("event_id") % 100 == 0)
    return previous, late.unionByName(replay)


def expected(size: int) -> tuple[int, int, int]:
    entities = size // 10
    unique_events = size + 10 * (max(2, size // 100) - 1)
    return entities, unique_events, 3 * entities
