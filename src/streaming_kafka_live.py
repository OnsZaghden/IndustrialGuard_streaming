
import argparse
import time
from pathlib import Path

import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    from_json,
    to_timestamp,
)

from checkpoint_store import stream_checkpoint_dir
from hai_schema import ALL_COLUMNS, TIMESTAMP_FORMAT, kafka_json_schema

# ==================================================
# INDUSTRIALGUARD LIVE - KAFKA -> SPARK -> BRONZE
#
# Architecture :
# Kafka -> Bronze -> Silver
#
# Bronze conserve :
# - Les colonnes metier HAI
# - ingestion_timestamp
# - kafka_offset
# - kafka_partition
# ==================================================

BASE_DIR = Path(__file__).resolve().parent.parent

BRONZE_DIR = BASE_DIR / "data" / "bronze" / "industrialguard_live"
CHECKPOINT_DIR = stream_checkpoint_dir("industrialguard_live_bronze")  # racine durable : IG_CHECKPOINT_ROOT


def parse_args():
    parser = argparse.ArgumentParser(
        description="IndustrialGuard Kafka -> Bronze"
    )

    parser.add_argument("--bootstrap", default="localhost:9094")
    parser.add_argument("--topic", default="industrialguard.live.events")

    parser.add_argument(
        "--max-offsets",
        type=int,
        default=5000,
        help="Nombre maximum de messages lus par micro-batch",
    )

    parser.add_argument(
        "--available-now",
        action="store_true",
        help="Traite les messages disponibles puis s'arrete",
    )

    return parser.parse_args()


def kafka_package() -> str:
    """Connecteur Spark-Kafka adapte a la version PySpark installee."""
    version = pyspark.__version__
    scala = "2.13" if int(version.split(".")[0]) >= 4 else "2.12"

    return (
        f"org.apache.spark:spark-sql-kafka-0-10_{scala}:{version}"
    )


def directory_has_files(path: Path) -> bool:
    return path.exists() and any(path.iterdir())


def check_consistent_state():
    """Bronze et checkpoint doivent exister ensemble, ou pas du tout."""

    bronze_has_data = directory_has_files(BRONZE_DIR)
    checkpoint_exists = directory_has_files(CHECKPOINT_DIR)

    if bronze_has_data != checkpoint_exists:
        raise RuntimeError(
            "Etat incoherent entre Bronze et checkpoint.\n"
            f"  Bronze     : {BRONZE_DIR} (donnees: {bronze_has_data})\n"
            f"  Checkpoint : {CHECKPOINT_DIR} (existe: {checkpoint_exists})\n"
            "Verifiez les deux dossiers avant de relancer le traitement."
        )

    return checkpoint_exists


def main():
    args = parse_args()

    if args.max_offsets <= 0:
        raise ValueError("--max-offsets doit etre strictement positif.")

    print("=" * 60)
    print("INDUSTRIALGUARD - KAFKA -> BRONZE")
    print("=" * 60)

    print("Broker     :", args.bootstrap)
    print("Topic      :", args.topic)
    print("Connecteur :", kafka_package())
    print("Mode       :", "available-now" if args.available_now else "temps reel")

    resuming = check_consistent_state()

    print(
        "Reprise    :",
        "oui (checkpoint existant)"
        if resuming
        else "non (premier demarrage)",
    )

    spark = (
        SparkSession.builder
        .appName("IndustrialGuard_Live_Kafka_To_Bronze")
        .master("local[*]")
        .config("spark.jars.packages", kafka_package())
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        # ==================================================
        # 1. SOURCE KAFKA
        # ==================================================

        raw_stream = (
            spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap)
            .option("subscribe", args.topic)
            .option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", args.max_offsets)
            .load()
        )

        # ==================================================
        # 2. DECODAGE JSON + METADONNEES KAFKA
        # ==================================================

        decoded_stream = (
            raw_stream
            .select(
                from_json(
                    col("value").cast("string"),
                    kafka_json_schema(),
                ).alias("data"),

                current_timestamp().alias("ingestion_timestamp"),

                col("offset").cast("long").alias("kafka_offset"),

                col("partition").cast("int").alias("kafka_partition"),
            )
            .select(
                "data.*",
                "ingestion_timestamp",
                "kafka_offset",
                "kafka_partition",
            )
        )

        # ==================================================
        # 3. CONVERSION DU TIMESTAMP METIER
        # ==================================================

        bronze_stream = (
            decoded_stream
            .withColumn(
                "timestamp",
                to_timestamp(col("timestamp"), TIMESTAMP_FORMAT),
            )
            .select(
                *ALL_COLUMNS,
                "ingestion_timestamp",
                "kafka_offset",
                "kafka_partition",
            )
        )

        # ==================================================
        # 4. ECRITURE BRONZE
        # ==================================================

        writer = (
            bronze_stream.writeStream
            .format("parquet")
            .outputMode("append")
            .option("path", str(BRONZE_DIR))
            .option("checkpointLocation", str(CHECKPOINT_DIR))
        )

        if args.available_now:
            writer = writer.trigger(availableNow=True)
        else:
            writer = writer.trigger(processingTime="5 seconds")

        query = writer.start()

        print("\nStreaming demarre.")
        print("Destination :", BRONZE_DIR)

        # ==================================================
        # 5. SUIVI DU STREAMING
        # ==================================================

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

                        print(
                            f"Batch {last_batch} : "
                            f"{progress.get('numInputRows')} messages, "
                            f"{progress.get('inputRowsPerSecond', 0):.0f} lignes/s"
                        )

        except KeyboardInterrupt:
            print("\nArret manuel du streaming...")
            query.stop()

        if query.exception():
            raise RuntimeError(
                f"Erreur streaming : {query.exception()}"
            )

        # ==================================================
        # 6. VERIFICATION BRONZE
        # ==================================================

        if directory_has_files(BRONZE_DIR):
            bronze_df = spark.read.parquet(str(BRONZE_DIR))

            total = bronze_df.count()

            print("\nColonnes Bronze :")
            print(bronze_df.columns)

            print("\nApercu des metadonnees :")
            bronze_df.select(
                "timestamp",
                "ingestion_timestamp",
                "kafka_offset",
                "kafka_partition",
            ).show(5, truncate=False)

        else:
            total = 0
            print("\nAucun message traite : Bronze est encore vide.")

        print("\n" + "=" * 60)
        print("STREAMING TERMINE")
        print("Lignes dans Bronze :", total)
        print("=" * 60)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()

