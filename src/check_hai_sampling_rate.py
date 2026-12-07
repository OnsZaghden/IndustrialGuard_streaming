from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    lag,
    unix_timestamp,
    min as spark_min,
    max as spark_max,
    avg,
    stddev,
    count,
)

from pyspark.sql.window import Window


BASE_DIR = Path(__file__).resolve().parents[1]
INPUT_PATH = BASE_DIR / "data" / "silver" / "hai_test1"


spark = (
    SparkSession.builder
    .appName("IndustrialGuard-Check-Sampling-Rate")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


print("=" * 60)
print("ANALYSE DE LA FREQUENCE DES OBSERVATIONS HAI")
print("=" * 60)

df = (
    spark.read.parquet(str(INPUT_PATH))
    .select("timestamp")
    .orderBy("timestamp")
)

print(f"Nombre total d'observations : {df.count()}")

print()
print("=" * 60)
print("PERIODE")
print("=" * 60)

df.select(
    spark_min("timestamp").alias("min_timestamp"),
    spark_max("timestamp").alias("max_timestamp"),
).show(truncate=False)


# ------------------------------------------------------------
# DIFFERENCE ENTRE OBSERVATIONS
# ------------------------------------------------------------

window = Window.orderBy("timestamp")

df_diff = (
    df
    .withColumn(
        "previous_timestamp",
        lag("timestamp").over(window)
    )
    .withColumn(
        "delta_seconds",
        unix_timestamp("timestamp")
        - unix_timestamp("previous_timestamp")
    )
    .filter(col("delta_seconds").isNotNull())
)


print()
print("=" * 60)
print("STATISTIQUES SUR L'INTERVALLE")
print("=" * 60)

df_diff.select(
    count("delta_seconds").alias("nb_intervalles"),
    avg("delta_seconds").alias("moyenne_secondes"),
    stddev("delta_seconds").alias("ecart_type_secondes"),
    spark_min("delta_seconds").alias("minimum_secondes"),
    spark_max("delta_seconds").alias("maximum_secondes"),
).show(truncate=False)


print()
print("=" * 60)
print("DISTRIBUTION DES INTERVALLES")
print("=" * 60)

(
    df_diff
    .groupBy("delta_seconds")
    .count()
    .orderBy(col("count").desc())
    .show(20, truncate=False)
)


spark.stop()