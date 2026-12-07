
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, isnan, row_number, to_date
from pyspark.sql.window import Window

# ==========================================================
# INDUSTRIALGUARD - VALIDATION SILVER
#
# Controle :
# - Schema et metadonnees
# - Unicite des timestamps
# - Conservation de la reception la plus recente
# - Qualite des donnees
# ==========================================================

BASE_DIR = Path(__file__).resolve().parent.parent

BRONZE_DIR = BASE_DIR / "data" / "bronze" / "hai_test1_stream"
SILVER_DIR = BASE_DIR / "data" / "silver" / "hai_test1"

METADATA_COLUMNS = [
    "ingestion_timestamp",
    "kafka_offset",
    "kafka_partition",
]

spark = (
    SparkSession.builder
    .appName("IndustrialGuard_Validate_Silver")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    print("=" * 65)
    print("INDUSTRIALGUARD - VALIDATION SILVER")
    print("=" * 65)

    if not BRONZE_DIR.exists() or not SILVER_DIR.exists():
        raise FileNotFoundError(
            "Bronze ou Silver introuvable. "
            "Verifiez les dossiers avant la validation."
        )

    bronze_df = spark.read.parquet(str(BRONZE_DIR))
    silver_df = spark.read.parquet(str(SILVER_DIR))

    bronze_count = bronze_df.count()
    silver_count = silver_df.count()

    print("\n1. VOLUMES")
    print("Lignes Bronze :", bronze_count)
    print("Lignes Silver :", silver_count)
    print("Doublons retires :", bronze_count - silver_count)

    # ======================================================
    # 2. VERIFICATION DU SCHEMA
    # ======================================================

    print("\n2. SCHEMA ET METADONNEES")

    required_columns = [
        "timestamp",
        "label",
        *METADATA_COLUMNS,
    ]

    missing_bronze = [
        c for c in required_columns
        if c not in bronze_df.columns
    ]

    missing_silver = [
        c for c in required_columns + ["event_date"]
        if c not in silver_df.columns
    ]

    schema_ok = (
        not missing_bronze
        and not missing_silver
        and all(c in silver_df.columns for c in bronze_df.columns)
    )

    print("Colonnes manquantes Bronze :", missing_bronze)
    print("Colonnes manquantes Silver :", missing_silver)
    print("Schema conforme :", schema_ok)

    if not schema_ok:
        raise ValueError("Schema Bronze/Silver non conforme.")

    # ======================================================
    # 3. CLES ET METADONNEES VALIDES
    # ======================================================

    print("\n3. CLES ET METADONNEES")

    invalid_keys = silver_df.filter(
        col("timestamp").isNull()
        | col("ingestion_timestamp").isNull()
        | col("kafka_offset").isNull()
        | col("kafka_partition").isNull()
    ).count()

    print("Lignes avec cles/metadonnees invalides :", invalid_keys)

    # ======================================================
    # 4. UNICITE DES TIMESTAMPS
    # ======================================================

    print("\n4. UNICITE DES TIMESTAMPS")

    duplicate_count = (
        silver_df.groupBy("timestamp")
        .count()
        .filter(col("count") > 1)
        .count()
    )

    print("Timestamps dupliques dans Silver :", duplicate_count)

    # ======================================================
    # 5. VERIFICATION DE LA DERNIERE RECEPTION
    # ======================================================

    print("\n5. VERIFICATION DE LA DEDUPLICATION")

    dedup_window = (
        Window
        .partitionBy("timestamp")
        .orderBy(
            col("ingestion_timestamp").desc(),
            col("kafka_offset").desc(),
            col("kafka_partition").desc(),
        )
    )

    expected_silver = (
        bronze_df
        .withColumn("_row_number", row_number().over(dedup_window))
        .filter(col("_row_number") == 1)
        .drop("_row_number")
    )

    silver_core = silver_df.select(*bronze_df.columns)

    only_expected = (
        expected_silver
        .exceptAll(silver_core)
        .count()
    )

    only_silver = (
        silver_core
        .exceptAll(expected_silver)
        .count()
    )

    latest_reception_ok = (
        only_expected == 0
        and only_silver == 0
    )

    print("Lignes attendues absentes de Silver :", only_expected)
    print("Lignes Silver non attendues :", only_silver)
    print("Derniere reception conservee :", latest_reception_ok)

    # ======================================================
    # 6. CONTROLE DE event_date
    # ======================================================

    print("\n6. PARTITIONS TEMPORELLES")

    invalid_event_date = silver_df.filter(
        col("event_date").isNull()
        | (col("event_date") != to_date(col("timestamp")))
    ).count()

    print("Dates de partition invalides :", invalid_event_date)

    silver_df.groupBy("event_date").count().orderBy("event_date").show()

    # ======================================================
    # 7. LABELS
    # ======================================================

    print("\n7. LABELS")

    invalid_labels = silver_df.filter(
        col("label").isNull()
        | (~col("label").isin(0, 1))
    ).count()

    print("Labels invalides :", invalid_labels)
    silver_df.groupBy("label").count().orderBy("label").show()

    # ======================================================
    # 8. VALEURS NULLLES / NaN
    # ======================================================

    print("\n8. VALEURS NULLES / NaN")

    dtypes = dict(silver_df.dtypes)

    def is_bad(c):
        if dtypes[c] in ("double", "float"):
            return col(c).isNull() | isnan(col(c))
        return col(c).isNull()

    null_row = silver_df.agg(
        *[
            (
                __import__("pyspark.sql.functions", fromlist=["sum"])
                .sum(is_bad(c).cast("long"))
                .alias(c)
            )
            for c in silver_df.columns
            if c != "event_date"
        ]
    ).first()

    total_nulls = sum(v or 0 for v in null_row)

    print("Total valeurs nulles/NaN :", total_nulls)

    # ======================================================
    # 9. VALEURS INFINIES
    # ======================================================

    print("\n9. VALEURS INFINIES")

    float_cols = [
        c for c, t in dtypes.items()
        if t in ("double", "float")
    ]

    if float_cols:
        from pyspark.sql.functions import sum as spark_sum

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
    # 10. BILAN FINAL
    # ======================================================

    print("\n" + "=" * 65)
    print("BILAN DE VALIDATION SILVER")
    print("=" * 65)

    checks = {
        "Schema conforme": schema_ok,
        "Silver <= Bronze": silver_count <= bronze_count,
        "Cles/metadonnees valides": invalid_keys == 0,
        "Timestamps uniques": duplicate_count == 0,
        "Derniere reception conservee": latest_reception_ok,
        "event_date valide": invalid_event_date == 0,
        "Labels valides": invalid_labels == 0,
        "Valeurs nulles/NaN": total_nulls == 0,
        "Valeurs infinies": total_infinite == 0,
    }

    for name, status in checks.items():
        print(f"{name} : {'OK' if status else 'ECHEC'}")

    if all(checks.values()):
        print("\nVALIDATION SILVER : SUCCES")
    else:
        raise ValueError("\nVALIDATION SILVER : ECHEC")

finally:
    spark.stop()
    print("\nSession Spark arretee.")
