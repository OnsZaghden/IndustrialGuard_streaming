from pyspark.sql import SparkSession
from pyspark.sql.functions import col


# ============================================================
# CONFIGURATION
# ============================================================

INPUT_PATH = "data/silver/hai_test1"

OUTPUT_TRAIN = "data/ml/train_86_features"
OUTPUT_VALIDATION = "data/ml/validation_86_features"
OUTPUT_TEST = "data/ml/test_86_features"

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
    .appName("IndustrialGuard-Temporal-Split")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# ============================================================
# LECTURE
# ============================================================

print("=" * 70)
print("INDUSTRIALGUARD - TEMPORAL TRAIN / VALIDATION / TEST SPLIT")
print("=" * 70)

df = spark.read.parquet(INPUT_PATH)

df = df.orderBy("timestamp")

print(f"\nNombre total de lignes : {df.count()}")

print("\nPériode temporelle :")
df.select(
    col("timestamp")
).agg(
    {"timestamp": "min"}
).show()

df.select(
    col("timestamp")
).agg(
    {"timestamp": "max"}
).show()


# ============================================================
# CALCUL DES LIMITES TEMPORELLES
# ============================================================

from pyspark.sql.functions import unix_timestamp

# Conversion temporaire du timestamp en secondes
df_with_epoch = df.withColumn(
    "timestamp_epoch",
    unix_timestamp("timestamp")
)

quantiles = df_with_epoch.select("timestamp_epoch").approxQuantile(
    "timestamp_epoch",
    [0.70, 0.85],
    0.0
)

# Conversion des limites en timestamp
train_end = quantiles[0]
validation_end = quantiles[1]

print("\n" + "=" * 70)
print("LIMITES TEMPORELLES")
print("=" * 70)

print(
    "Fin TRAIN :",
    df_with_epoch.filter(
        col("timestamp_epoch") == train_end
    ).select("timestamp").first()[0]
)

print(
    "Fin VALIDATION :",
    df_with_epoch.filter(
        col("timestamp_epoch") == validation_end
    ).select("timestamp").first()[0]
)

print("\n" + "=" * 70)
print("LIMITES TEMPORELLES")
print("=" * 70)

print(f"Fin TRAIN       : {train_end}")
print(f"Fin VALIDATION  : {validation_end}")

# ============================================================
# SPLIT TEMPOREL
# ============================================================

train_df = df_with_epoch.filter(
    col("timestamp_epoch") <= train_end
)

validation_df = df_with_epoch.filter(
    (col("timestamp_epoch") > train_end) &
    (col("timestamp_epoch") <= validation_end)
)

test_df = df_with_epoch.filter(
    col("timestamp_epoch") > validation_end
)
feature_columns = [
    c for c in df.columns
    if c not in NON_FEATURE_COLUMNS
]

columns_ml = feature_columns + [TARGET]

train_ml = train_df.select(*columns_ml)
validation_ml = validation_df.select(*columns_ml)
test_ml = test_df.select(*columns_ml)


# ============================================================
# STATISTIQUES
# ============================================================

print("\n" + "=" * 70)
print("TAILLE DES DATASETS")
print("=" * 70)

print(f"TRAIN       : {train_ml.count()} lignes")
print(f"VALIDATION  : {validation_ml.count()} lignes")
print(f"TEST        : {test_ml.count()} lignes")


# ============================================================
# DISTRIBUTION DU LABEL
# ============================================================

print("\n" + "=" * 70)
print("DISTRIBUTION LABEL - TRAIN")
print("=" * 70)

train_ml.groupBy("label").count().orderBy("label").show()


print("\n" + "=" * 70)
print("DISTRIBUTION LABEL - VALIDATION")
print("=" * 70)

validation_ml.groupBy("label").count().orderBy("label").show()


print("\n" + "=" * 70)
print("DISTRIBUTION LABEL - TEST")
print("=" * 70)

test_ml.groupBy("label").count().orderBy("label").show()


# ============================================================
# SAUVEGARDE
# ============================================================

print("\n" + "=" * 70)
print("SAUVEGARDE")
print("=" * 70)

train_ml.write.mode("overwrite").parquet(OUTPUT_TRAIN)
validation_ml.write.mode("overwrite").parquet(OUTPUT_VALIDATION)
test_ml.write.mode("overwrite").parquet(OUTPUT_TEST)

print("\nDatasets Train / Validation / Test sauvegardés.")

spark.stop()