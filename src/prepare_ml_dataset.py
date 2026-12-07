from pyspark.sql import SparkSession
from pyspark.sql.functions import col
import os


# ============================================================
# CONFIGURATION
# ============================================================

INPUT_PATH = "data/silver/hai_test1"
OUTPUT_PATH = "data/ml/hai_86_features"

TARGET = "label"

NON_FEATURE_COLUMNS = [
    "timestamp",
    "label",
    "event_date"
]


# ============================================================
# SPARK
# ============================================================

spark = (
    SparkSession.builder
    .appName("IndustrialGuard-Prepare-ML-Dataset")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# ============================================================
# LECTURE DU DATASET SILVER
# ============================================================

print("=" * 70)
print("INDUSTRIALGUARD - PREPARATION DATASET ML")
print("=" * 70)

print(f"\nLecture : {INPUT_PATH}")

df = spark.read.parquet(INPUT_PATH)

print(f"Nombre de lignes initial : {df.count()}")
print(f"Nombre de colonnes initial : {len(df.columns)}")


# ============================================================
# IDENTIFICATION DES FEATURES
# ============================================================

feature_columns = [
    c for c in df.columns
    if c not in NON_FEATURE_COLUMNS
]

print("\n" + "=" * 70)
print("VARIABLES ML")
print("=" * 70)

print(f"Nombre de variables utilisées : {len(feature_columns)}")

for i, feature in enumerate(feature_columns, 1):
    print(f"{i:02d}. {feature}")


# ============================================================
# CONSTRUCTION DU DATASET ML
# ============================================================

ml_df = df.select(
    *feature_columns,
    col(TARGET)
)

print("\n" + "=" * 70)
print("VERIFICATION DATASET ML")
print("=" * 70)

print(f"Nombre de lignes : {ml_df.count()}")
print(f"Nombre de colonnes : {len(ml_df.columns)}")

print("\nSchema :")
ml_df.printSchema()


# ============================================================
# VERIFICATION LABEL
# ============================================================

print("\n" + "=" * 70)
print("DISTRIBUTION DU LABEL")
print("=" * 70)

ml_df.groupBy(TARGET).count().orderBy(TARGET).show()


# ============================================================
# SAUVEGARDE
# ============================================================

os.makedirs("data/ml", exist_ok=True)

print("\n" + "=" * 70)
print("SAUVEGARDE")
print("=" * 70)

print(f"Destination : {OUTPUT_PATH}")

(
    ml_df.write
    .mode("overwrite")
    .parquet(OUTPUT_PATH)
)

print("\nDataset ML sauvegardé avec succès.")


spark.stop()