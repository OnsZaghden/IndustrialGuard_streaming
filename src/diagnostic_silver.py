from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    from_unixtime,
    isnan,
    max as spark_max,
    min as spark_min,
    when,
)

# ==================================================
# INDUSTRIALGUARD - DIAGNOSTIC QUALITE SILVER (v2)
# Correction : controle de continuite temporelle SANS Window
# (plus de lag() sur une partition unique)
# ==================================================

BASE_DIR = Path(__file__).resolve().parent.parent

BRONZE_DIR = BASE_DIR / "data" / "bronze" / "hai_test1_stream"

# 1. Creation de SparkSession
spark = (
    SparkSession.builder
    .appName("IndustrialGuard_Silver_Diagnostic")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("=" * 65)
print("INDUSTRIALGUARD - DIAGNOSTIC QUALITE DES DONNEES")
print("=" * 65)

# 2. Lecture des donnees Bronze (mise en cache : lue plusieurs fois)
df = spark.read.parquet(str(BRONZE_DIR)).persist()

total_rows = df.count()

print("\n1. INFORMATIONS GENERALES")
print("Nombre de lignes :", total_rows)
print("Nombre de colonnes :", len(df.columns))

# 3. Valeurs manquantes
print("\n2. VALEURS MANQUANTES")

dtypes = dict(df.dtypes)

missing_exprs = [
    count(
        when(
            col(c).isNull()
            | (isnan(col(c)) if dtypes[c] in ("double", "float") else False),
            c,
        )
    ).alias(c)
    for c in df.columns
]

df.agg(*missing_exprs).show(truncate=False)

# 4. Doublons
print("\n3. DOUBLONS")

distinct_rows = df.dropDuplicates().count()

print("Nombre total de lignes :", total_rows)
print("Nombre de lignes distinctes :", distinct_rows)
print("Nombre de doublons exacts :", total_rows - distinct_rows)

# 5. Timestamps
print("\n4. CONTROLE DES TIMESTAMPS")

distinct_ts = df.select("timestamp").distinct().count()

print("Nombre de timestamps distincts :", distinct_ts)
print("Timestamps dupliques :", total_rows - distinct_ts)

bounds = df.agg(
    spark_min(col("timestamp").cast("long")).alias("t_min"),
    spark_max(col("timestamp").cast("long")).alias("t_max"),
).first()

t_min, t_max = bounds["t_min"], bounds["t_max"]

print("Premier timestamp :", df.agg(spark_min("timestamp")).first()[0])
print("Dernier timestamp :", df.agg(spark_max("timestamp")).first()[0])

# 6. Continuite temporelle (sans Window)
#    Principe : on genere la sequence theorique t_min..t_max (1 ligne / seconde)
#    et on cherche les secondes absentes avec un left_anti join.
print("\n5. CONTROLE DE LA CONTINUITE TEMPORELLE")

expected_rows = t_max - t_min + 1
print("Nombre de secondes attendues :", expected_rows)
print("Nombre de timestamps distincts :", distinct_ts)

present = df.select(col("timestamp").cast("long").alias("ts")).distinct()

missing_seconds = (
    spark.range(t_min, t_max + 1)
    .withColumnRenamed("id", "ts")
    .join(present, on="ts", how="left_anti")
)

missing_count = missing_seconds.count()
print("Nombre de secondes manquantes :", missing_count)

if missing_count > 0:
    missing_seconds.select(
        from_unixtime("ts").alias("missing_timestamp")
    ).orderBy("missing_timestamp").show(20, truncate=False)

# 7. Labels
print("\n6. CONTROLE DES LABELS")

df.groupBy("label").count().orderBy("label").show()

# 8. Statistiques descriptives
print("\n7. STATISTIQUES DES CAPTEURS")

df.select("P1_FT01", "P1_FT02", "P1_LIT01", "P1_PIT01").describe().show()

# 9. Valeurs infinies
print("\n8. DETECTION DES VALEURS INFINIES")

numeric_columns = [
    field.name
    for field in df.schema.fields
    if field.dataType.typeName() in ("double", "float")
]

infinite_exprs = [
    count(when(col(c).isin(float("inf"), float("-inf")), 1)).alias(c)
    for c in numeric_columns
]

df.agg(*infinite_exprs).show(truncate=False)

print("\nDIAGNOSTIC TERMINE")

df.unpersist()
spark.stop()