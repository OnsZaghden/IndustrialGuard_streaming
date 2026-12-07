
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, isnan, max as spark_max, min as spark_min,
    row_number, sum as spark_sum, to_date
)
from pyspark.sql.window import Window

BASE_DIR = Path(__file__).resolve().parent.parent

BRONZE_DIR = BASE_DIR / "data" / "bronze" / "industrialguard_live"
SILVER_DIR = BASE_DIR / "data" / "silver" / "industrialguard_live"

METADATA_COLUMNS = [
    "ingestion_timestamp",
    "kafka_offset",
    "kafka_partition",
]

if SILVER_DIR.exists():
    raise FileExistsError(
        f"Le dossier existe déjà : {SILVER_DIR}. "
        "Aucune donnée ne sera écrasée."
    )

if not BRONZE_DIR.exists():
    raise FileNotFoundError(f"Bronze introuvable : {BRONZE_DIR}")

spark = (
    SparkSession.builder
    .appName("IndustrialGuard_Live_Bronze_To_Silver")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

try:
    print("Lecture Bronze live...")
    bronze = spark.read.parquet(str(BRONZE_DIR)).persist()

    required = ["timestamp", "label", *METADATA_COLUMNS]
    missing = [c for c in required if c not in bronze.columns]
    if missing:
        raise ValueError(f"Colonnes manquantes : {missing}")

    total = bronze.count()
    print("Lignes Bronze :", total)

    invalid = bronze.filter(
        col("timestamp").isNull()
        | col("ingestion_timestamp").isNull()
        | col("kafka_offset").isNull()
        | col("kafka_partition").isNull()
    ).count()

    if invalid:
        raise ValueError(f"{invalid} lignes ont des métadonnées invalides.")

    window = (
        Window.partitionBy("timestamp")
        .orderBy(
            col("ingestion_timestamp").desc(),
            col("kafka_offset").desc(),
            col("kafka_partition").desc(),
        )
    )

    silver = (
        bronze
        .withColumn("_rn", row_number().over(window))
        .filter(col("_rn") == 1)
        .drop("_rn")
        .persist()
    )

    count = silver.count()
    print("Lignes Silver :", count)
    print("Doublons retirés :", total - count)

    dtypes = dict(silver.dtypes)

    def is_bad(name):
        if dtypes[name] in ("double", "float"):
            return col(name).isNull() | isnan(col(name))
        return col(name).isNull()

    nulls = silver.agg(
        *[
            spark_sum(is_bad(c).cast("long")).alias(c)
            for c in silver.columns
        ]
    ).first()

    total_nulls = sum(v or 0 for v in nulls)
    print("Valeurs nulles/NaN :", total_nulls)

    invalid_labels = silver.filter(
        col("label").isNull() | (~col("label").isin(0, 1))
    ).count()
    print("Labels invalides :", invalid_labels)

    float_cols = [
        c for c, t in dtypes.items()
        if t in ("double", "float")
    ]

    if float_cols:
        inf_row = silver.agg(
            *[
                spark_sum(
                    col(c).isin(float("inf"), float("-inf")).cast("long")
                ).alias(c)
                for c in float_cols
            ]
        ).first()
        total_inf = sum(v or 0 for v in inf_row)
    else:
        total_inf = 0

    print("Valeurs infinies :", total_inf)

    if total_nulls or invalid_labels or total_inf:
        raise ValueError("Contrôles qualité échoués. Silver non écrit.")

    bounds = silver.agg(
        spark_min(col("timestamp").cast("long")).alias("t_min"),
        spark_max(col("timestamp").cast("long")).alias("t_max"),
    ).first()

    present = silver.select(
        col("timestamp").cast("long").alias("ts")
    ).distinct()

    missing_seconds = (
        spark.range(bounds["t_min"], bounds["t_max"] + 1)
        .withColumnRenamed("id", "ts")
        .join(present, "ts", "left_anti")
        .count()
    )

    print("Secondes manquantes :", missing_seconds)

    if missing_seconds:
        raise ValueError(
            "Continuité temporelle non valide. Silver non écrit."
        )

    output = (
        silver
        .withColumn("event_date", to_date(col("timestamp")))
        .repartition("event_date")
        .sortWithinPartitions("timestamp")
    )

    output.write.mode("errorifexists") \
        .partitionBy("event_date") \
        .parquet(str(SILVER_DIR))

    print("\nSilver live créé avec succès.")
    print("Destination :", SILVER_DIR)
    print("Nombre de lignes :", count)

finally:
    spark.stop()
