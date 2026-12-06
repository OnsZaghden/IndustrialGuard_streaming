import argparse
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    count,
    max as spark_max,
    min as spark_min,
    stddev,
    sum as spark_sum,
    window,
)

if __package__:
    from .hai_schema import ALL_COLUMNS, bronze_schema
else:
    from hai_schema import ALL_COLUMNS, bronze_schema

# ==================================================
# INDUSTRIALGUARD - STREAMING GOLD : STATISTIQUES EN FENETRES
#
# Bronze (flux de fichiers Parquet) -> fenetres glissantes
# sur le temps de l'evenement + watermark -> Gold
#
# Par defaut : fenetres de 60 s qui avancent de 10 s,
# watermark de 30 s.
#
# Exemples :
#   python src/streaming_gold_windows.py --available-now
#   python src/streaming_gold_windows.py        # temps reel (Ctrl+C)
# ==================================================

BASE_DIR = Path(__file__).resolve().parent.parent

BRONZE_DIR = BASE_DIR / "data" / "bronze" / "hai_test1_stream"
GOLD_DIR = BASE_DIR / "data" / "gold" / "hai_test1_window_stats"
CHECKPOINT_DIR = BASE_DIR / "data" / "stream_checkpoint" / "hai_test1_gold_windows"

# Capteurs suivis (colonnes numeriques de la source)
KEY_SENSORS = [
    "P1_FT01",
    "P1_FT02",
    "P1_LIT01",
    "P1_PIT01",
    "P1_TIT01",
    "P2_VT01",
]


def parse_args():
    parser = argparse.ArgumentParser(description="IndustrialGuard Bronze -> Gold")
    parser.add_argument("--window", default="60 seconds")
    parser.add_argument("--slide", default="10 seconds")
    parser.add_argument("--watermark", default="30 seconds")
    parser.add_argument(
        "--max-files", type=int, default=1,
        help="fichiers Bronze lus par micro-batch",
    )
    parser.add_argument(
        "--available-now", action="store_true",
        help="traite les fichiers disponibles puis s'arrete",
    )
    return parser.parse_args()


def directory_has_files(path: Path) -> bool:
    return path.exists() and any(path.iterdir())


def check_consistent_state():
    """Gold et checkpoint doivent exister ensemble, ou pas du tout."""
    gold_has_data = directory_has_files(GOLD_DIR)
    checkpoint_exists = directory_has_files(CHECKPOINT_DIR)

    if gold_has_data != checkpoint_exists:
        raise RuntimeError(
            "Etat incoherent entre Gold et checkpoint.\n"
            f"  Gold       : {GOLD_DIR}  (donnees: {gold_has_data})\n"
            f"  Checkpoint : {CHECKPOINT_DIR}  (existe: {checkpoint_exists})\n"
            "Pour repartir de zero, supprimez les DEUX dossiers."
        )

    return checkpoint_exists


def build_aggregations():
    aggregations = [
        count("*").alias("n_points"),
        spark_sum("label").alias("attack_points"),
    ]

    for sensor in KEY_SENSORS:
        aggregations += [
            avg(sensor).alias(f"{sensor}_mean"),
            stddev(sensor).alias(f"{sensor}_std"),
            spark_min(sensor).alias(f"{sensor}_min"),
            spark_max(sensor).alias(f"{sensor}_max"),
        ]

    return aggregations


def main():
    args = parse_args()

    missing = [s for s in KEY_SENSORS if s not in ALL_COLUMNS]
    if missing:
        raise ValueError(f"Capteurs inconnus dans le schema : {missing}")

    if not BRONZE_DIR.exists():
        raise FileNotFoundError(
            f"Bronze introuvable : {BRONZE_DIR}\n"
            "Lancez d'abord streaming_kafka.py."
        )

    print("=" * 60)
    print("INDUSTRIALGUARD - BRONZE -> GOLD (FENETRES)")
    print("=" * 60)
    print("Fenetre    :", args.window, "/ pas :", args.slide)
    print("Watermark  :", args.watermark)
    print("Capteurs   :", ", ".join(KEY_SENSORS))
    print("Mode       :", "available-now" if args.available_now else "temps reel")

    resuming = check_consistent_state()
    print("Reprise    :", "oui (checkpoint existant)" if resuming else "non (premier demarrage)")

    spark = (
        SparkSession.builder
        .appName("IndustrialGuard_Gold_Windows")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    # 1. Source : fichiers Parquet de Bronze, lus comme un flux
    bronze_stream = (
        spark.readStream
        .schema(bronze_schema())
        .option("maxFilesPerTrigger", args.max_files)
        .parquet(str(BRONZE_DIR))
    )

    # 2. Fenetres glissantes sur le TEMPS DE L'EVENEMENT (colonne timestamp)
    #    Le watermark dit jusqu'ou on attend les retardataires : une fenetre
    #    n'est ecrite (mode append) qu'une fois le watermark depasse sa fin.
    stat_columns = [
        f"{sensor}_{suffix}"
        for sensor in KEY_SENSORS
        for suffix in ("mean", "std", "min", "max")
    ]

    gold_stream = (
        bronze_stream
        .withWatermark("timestamp", args.watermark)
        .groupBy(window(col("timestamp"), args.window, args.slide))
        .agg(*build_aggregations())
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            "n_points",
            "attack_points",
            (col("attack_points") > 0).alias("has_attack"),
            *stat_columns,
        )
    )

    # 3. Sink : Parquet (couche Gold)
    writer = (
        gold_stream.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", str(GOLD_DIR))
        .option("checkpointLocation", str(CHECKPOINT_DIR))
    )

    if args.available_now:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime="5 seconds")

    query = writer.start()

    print("\nStreaming demarre. Destination :", GOLD_DIR)

    # 4. Suivi
    try:
        if args.available_now:
            query.awaitTermination()
        else:
            last_batch = None
            while query.isActive:
                time.sleep(5)
                progress = query.lastProgress
                if progress and progress.get("batchId") != last_batch:
                    last_batch = progress.get("batchId")
                    watermark = progress.get("eventTime", {}).get("watermark")
                    print(
                        f"batch {last_batch} : "
                        f"{progress.get('numInputRows')} lignes lues, "
                        f"watermark = {watermark}"
                    )
    except KeyboardInterrupt:
        print("\nArret manuel du streaming...")
        query.stop()
    finally:
        if query.exception():
            print("ERREUR streaming :", query.exception())

    # 5. Verification finale
    if directory_has_files(GOLD_DIR):
        total = spark.read.parquet(str(GOLD_DIR)).count()
    else:
        total = 0

    print("\n" + "=" * 60)
    print("STREAMING GOLD TERMINE")
    print("Fenetres dans Gold :", total)
    print("=" * 60)

    spark.stop()


if __name__ == "__main__":
    main()
