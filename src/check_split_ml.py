from pyspark.sql import SparkSession
from pyspark.sql.functions import col


# ============================================================
# CONFIGURATION
# ============================================================

DATASETS = {
    "TRAIN": "data/ml/train_86_features",
    "VALIDATION": "data/ml/validation_86_features",
    "TEST": "data/ml/test_86_features"
}


# ============================================================
# SPARK
# ============================================================

spark = (
    SparkSession.builder
    .appName("IndustrialGuard-Check-ML-Split")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# ============================================================
# VERIFICATION
# ============================================================

print("=" * 70)
print("INDUSTRIALGUARD - VERIFICATION DATASETS ML")
print("=" * 70)

for name, path in DATASETS.items():

    print("\n" + "=" * 70)
    print(f"{name}")
    print("=" * 70)

    df = spark.read.parquet(path)

    print(f"Nombre de lignes : {df.count()}")
    print(f"Nombre de colonnes : {len(df.columns)}")

    print("\nColonnes :")
    print(df.columns)

    print("\nDistribution du label :")
    df.groupBy("label").count().orderBy("label").show()

    print("\nNombre de valeurs nulles :")

    null_count = (
        df.select([
            col(c).isNull().cast("int").alias(c)
            for c in df.columns
        ])
        .groupBy()
        .sum()
    )

    null_count.show(truncate=False)


# ============================================================
# FIN
# ============================================================

print("\n" + "=" * 70)
print("VERIFICATION TERMINEE")
print("=" * 70)

spark.stop()