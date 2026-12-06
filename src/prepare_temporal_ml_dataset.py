from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    lag,
    avg,
    stddev,
    min as spark_min,
    max as spark_max,
)
from pyspark.sql.window import Window


# ============================================================
# CONFIGURATION
# ============================================================

BASE_DIR = Path(__file__).resolve().parents[1]

INPUT_PATH = BASE_DIR / "data" / "silver" / "hai_test1"
OUTPUT_PATH = BASE_DIR / "data" / "ml" / "hai_temporal_86"

WINDOW_SIZE = 60


# ============================================================
# SPARK
# ============================================================

spark = (
    SparkSession.builder
    .appName("IndustrialGuard-Temporal-Features")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# ============================================================
# CHARGEMENT
# ============================================================

print("=" * 60)
print("CHARGEMENT DU DATASET ORIGINAL")
print("=" * 60)

df = spark.read.parquet(str(INPUT_PATH))

original_count = df.count()

print(f"Nombre de lignes : {original_count}")
print(f"Nombre de colonnes : {len(df.columns)}")


# ============================================================
# IDENTIFICATION DES CAPTEURS
# ============================================================

excluded_columns = {
    "timestamp",
    "label",
    "event_date",
}

feature_columns = [
    c for c in df.columns
    if c not in excluded_columns
]

print()
print("=" * 60)
print("IDENTIFICATION DES FEATURES")
print("=" * 60)

print(f"Nombre de capteurs : {len(feature_columns)}")

if len(feature_columns) != 86:
    raise ValueError(
        f"Nombre inattendu de capteurs : {len(feature_columns)}"
    )


# ============================================================
# TRI TEMPOREL
# ============================================================

print()
print("=" * 60)
print("TRI TEMPOREL")
print("=" * 60)

df = df.orderBy("timestamp")


# ============================================================
# FENETRES
# ============================================================

previous_window = Window.orderBy("timestamp")

rolling_window = (
    Window
    .orderBy("timestamp")
    .rowsBetween(-(WINDOW_SIZE - 1), 0)
)


# ============================================================
# CREATION DES EXPRESSIONS
# ============================================================

print()
print("=" * 60)
print("CREATION DES FEATURES TEMPORELLES")
print("=" * 60)

# IMPORTANT :
# On construit toutes les expressions AVANT de faire le select().
# Cela évite de créer un arbre Spark extrêmement profond avec
# des centaines de withColumn() successifs.

feature_expressions = []

# Valeurs originales
for sensor in feature_columns:
    feature_expressions.append(
        col(sensor).alias(sensor)
    )

# Différences
for sensor in feature_columns:
    feature_expressions.append(
        (
            col(sensor)
            - lag(col(sensor), 1).over(previous_window)
        ).alias(f"{sensor}_diff")
    )

# Moyennes glissantes
for sensor in feature_columns:
    feature_expressions.append(
        avg(col(sensor))
        .over(rolling_window)
        .alias(f"{sensor}_mean_{WINDOW_SIZE}")
    )

# Écarts-types glissants
for sensor in feature_columns:
    feature_expressions.append(
        stddev(col(sensor))
        .over(rolling_window)
        .alias(f"{sensor}_std_{WINDOW_SIZE}")
    )

# Minimums glissants
for sensor in feature_columns:
    feature_expressions.append(
        spark_min(col(sensor))
        .over(rolling_window)
        .alias(f"{sensor}_min_{WINDOW_SIZE}")
    )

# Maximums glissants
for sensor in feature_columns:
    feature_expressions.append(
        spark_max(col(sensor))
        .over(rolling_window)
        .alias(f"{sensor}_max_{WINDOW_SIZE}")
    )


# ============================================================
# CONSTRUCTION EN UNE SEULE OPERATION
# ============================================================

result = df.select(
    col("timestamp"),
    *feature_expressions,
    col("label"),
)


# ============================================================
# SUPPRESSION DES PREMIERES LIGNES
# ============================================================

print()
print("=" * 60)
print("SUPPRESSION DES LIGNES INCOMPLETES")
print("=" * 60)

# Les premières observations n'ont pas de valeur précédente.
# On filtre uniquement sur un capteur diff : le même nombre
# de premières lignes est concerné pour tous les capteurs.

result = result.filter(
    col(f"{feature_columns[0]}_diff").isNotNull()
)


# ============================================================
# VERIFICATION
# ============================================================

print()
print("=" * 60)
print("VERIFICATION")
print("=" * 60)

row_count = result.count()
column_count = len(result.columns)

expected_columns = 1 + 86 + (86 * 5) + 1

print(f"Nombre de lignes finales : {row_count}")
print(f"Nombre de colonnes finales : {column_count}")
print(f"Nombre de colonnes attendu : {expected_columns}")

if column_count != expected_columns:
    raise ValueError(
        f"Nombre de colonnes incorrect : {column_count}. "
        f"Attendu : {expected_columns}"
    )


# ============================================================
# LABELS
# ============================================================

print()
print("=" * 60)
print("DISTRIBUTION DES LABELS")
print("=" * 60)

result.groupBy("label").count().orderBy("label").show()


# ============================================================
# VERIFICATION DES NULLS
# ============================================================

print()
print("=" * 60)
print("VERIFICATION DES VALEURS NULL")
print("=" * 60)

# On vérifie uniquement les colonnes ML.
ml_columns = [
    c for c in result.columns
    if c not in {"timestamp"}
]

null_rows = (
    result
    .filter(
        " OR ".join(
            [f"`{c}` IS NULL" for c in ml_columns]
        )
    )
    .count()
)

print(f"Lignes contenant au moins un NULL : {null_rows}")

if null_rows != 0:
    raise ValueError(
        "Des valeurs nulles sont encore présentes."
    )


# ============================================================
# SAUVEGARDE
# ============================================================

print()
print("=" * 60)
print("SAUVEGARDE")
print("=" * 60)

result.write.mode("overwrite").parquet(
    str(OUTPUT_PATH)
)

print()
print(f"Dataset sauvegardé dans :")
print(OUTPUT_PATH)


# ============================================================
# FIN
# ============================================================

print()
print("=" * 60)
print("ETAPE TERMINEE")
print("=" * 60)

spark.stop()