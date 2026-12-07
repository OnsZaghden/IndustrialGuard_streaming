
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    isnan,
    max as spark_max,
    min as spark_min,
    row_number,
    sum as spark_sum,
    to_date,
)
from pyspark.sql.window import Window

# ==========================================================
# INDUSTRIALGUARD - PREPARATION DE LA COUCHE SILVER
#
# Bronze -> Silver
#
# Silver :
# - Controle qualite
# - Deduplication par timestamp
# - Conservation de la reception la plus recente
# - Partitionnement par event_date
# ==========================================================

BASE_DIR = Path(__file__).resolve().parent.parent

BRONZE_DIR = BASE_DIR / "data" / "bronze" / "hai_test1_stream"
SILVER_DIR = BASE_DIR / "data" / "silver" / "hai_test1"

METADATA_COLUMNS = [
    "ingestion_timestamp",
    "kafka_offset",
    "kafka_partition",
]

# ==========================================================
# SESSION SPARK
# ==========================================================

spark = (
    SparkSession.builder
    .appName("IndustrialGuard_Bronze_To_Silver")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    print("=" * 65)
    print("INDUSTRIALGUARD - PREPARATION SILVER")
    print("=" * 65)

    # ======================================================
    # 1. LECTURE BRONZE
    # ======================================================

    if not BRONZE_DIR.exists():
        raise FileNotFoundError(
            f"Dossier Bronze introuvable : {BRONZE_DIR}"
        )

    bronze_df = spark.read.parquet(str(BRONZE_DIR)).persist()

    required_columns = [
        "timestamp",
        "label",
        *METADATA_COLUMNS,
    ]

    missing_columns = [
        c for c in required_columns
        if c not in bronze_df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Colonnes obligatoires absentes de Bronze : {missing_columns}"
        )

    total_rows = bronze_df.count()

    print("\n1. INFORMATIONS GENERALES")
    print("Lignes Bronze   :", total_rows)
    print("Colonnes Bronze :", len(bronze_df.columns))

    # ======================================================
    # 2. VERIFICATION DES CLES ET METADONNEES
    # ======================================================

    print("\n2. VERIFICATION DES CLES ET METADONNEES")

    invalid_keys = bronze_df.filter(
        col("timestamp").isNull()
        | col("ingestion_timestamp").isNull()
        | col("kafka_offset").isNull()
        | col("kafka_partition").isNull()
    ).count()

    print("Lignes avec timestamp/metadonnees invalides :", invalid_keys)

    if invalid_keys > 0:
        raise ValueError(
            "Ecriture Silver annulee : timestamp ou metadonnees invalides."
        )

    # ======================================================
    # 3. DETECTION DES DOUBLONS
    # ======================================================

    print("\n3. DOUBLONS")

    distinct_ts = bronze_df.select("timestamp").distinct().count()
    duplicate_count = total_rows - distinct_ts

    print("Timestamps distincts :", distinct_ts)
    print("Lignes dupliquees     :", duplicate_count)

    # ======================================================
    # 4. DEDUPLICATION
    # ======================================================

    print("\n4. DEDUPLICATION")

    dedup_window = (
        Window
        .partitionBy("timestamp")
        .orderBy(
            col("ingestion_timestamp").desc(),
            col("kafka_offset").desc(),
            col("kafka_partition").desc(),
        )
    )

    silver_df = (
        bronze_df
        .withColumn("_row_number", row_number().over(dedup_window))
        .filter(col("_row_number") == 1)
        .drop("_row_number")
        .persist()
    )

    silver_count = silver_df.count()

    print("Lignes Bronze :", total_rows)
    print("Lignes Silver :", silver_count)
    print("Doublons retires :", total_rows - silver_count)

    # ======================================================
    # 5. VALEURS NULLLES / NaN APRES DEDUPLICATION
    # ======================================================

    print("\n5. VALEURS NULLES / NaN")

    dtypes = dict(silver_df.dtypes)

    def is_bad(c):
        if dtypes[c] in ("double", "float"):
            return col(c).isNull() | isnan(col(c))
        return col(c).isNull()

    null_row = silver_df.agg(
        *[
            spark_sum(is_bad(c).cast("long")).alias(c)
            for c in silver_df.columns
        ]
    ).first()

    total_nulls = sum(v or 0 for v in null_row)

    print("Total valeurs nulles/NaN :", total_nulls)

    # ======================================================
    # 6. LABELS
    # ======================================================

    print("\n6. LABELS")

    invalid_labels = silver_df.filter(
        col("label").isNull()
        | (~col("label").isin(0, 1))
    ).count()

    print("Labels invalides :", invalid_labels)

    silver_df.groupBy("label").count().orderBy("label").show()

    # ======================================================
    # 7. VALEURS INFINIES
    # ======================================================

    print("7. VALEURS INFINIES")

    float_cols = [
        c for c, t in dtypes.items()
        if t in ("double", "float")
    ]

    if float_cols:
        inf_row = silver_df.agg(
            *[
                spark_sum(
                    col(c).isin(
                        float("inf"),
                        float("-inf"),
                    ).cast("long")
                ).alias(c)
                for c in float_cols
            ]
        ).first()

        total_infinite = sum(v or 0 for v in inf_row)
    else:
        total_infinite = 0

    print("Total valeurs infinies :", total_infinite)

    # ======================================================
    # 8. CONTINUITE TEMPORELLE
    # ======================================================

    print("\n8. CONTINUITE TEMPORELLE")

    bounds = silver_df.agg(
        spark_min(col("timestamp").cast("long")).alias("t_min"),
        spark_max(col("timestamp").cast("long")).alias("t_max"),
    ).first()

    t_min = bounds["t_min"]
    t_max = bounds["t_max"]

    present = (
        silver_df
        .select(col("timestamp").cast("long").alias("ts"))
        .distinct()
    )

    missing_seconds = (
        spark.range(t_min, t_max + 1)
        .withColumnRenamed("id", "ts")
        .join(present, on="ts", how="left_anti")
        .count()
    )

    print("Secondes manquantes :", missing_seconds)

    # ======================================================
    # 9. VERIFICATION DE L'UNICITE
    # ======================================================

    print("\n9. UNICITE DES TIMESTAMPS")

    remaining_duplicates = (
        silver_df.groupBy("timestamp")
        .count()
        .filter(col("count") > 1)
        .count()
    )

    print("Timestamps encore dupliques :", remaining_duplicates)

    # ======================================================
    # 10. BILAN QUALITE
    # ======================================================

    print("\n" + "=" * 65)
    print("BILAN DES CONTROLES QUALITE")
    print("=" * 65)

    checks = {
        "Cles/metadonnees invalides": invalid_keys,
        "Valeurs nulles/NaN": total_nulls,
        "Labels invalides": invalid_labels,
        "Valeurs infinies": total_infinite,
        "Secondes manquantes": missing_seconds,
        "Doublons Silver": remaining_duplicates,
    }

    for name, errors in checks.items():
        status = "OK" if errors == 0 else "ECHEC"
        print(f"{name} : {errors} [{status}]")

    if any(errors != 0 for errors in checks.values()):
        raise ValueError(
            "Ecriture Silver annulee : controles qualite non valides."
        )

    # ======================================================
    # 11. ECRITURE SILVER
    # ======================================================

    print("\nECRITURE DES DONNEES SILVER")

    silver_output = (
        silver_df
        .withColumn("event_date", to_date(col("timestamp")))
        .repartition("event_date")
        .sortWithinPartitions("timestamp")
    )

    (
        silver_output.write
        .mode("overwrite")
        .partitionBy("event_date")
        .parquet(str(SILVER_DIR))
    )

    print("Ecriture Silver terminee avec succes.")
    print("Destination :", SILVER_DIR)
    print("Lignes Silver :", silver_count)

finally:
    spark.stop()
    print("\nSession Spark arretee.")
