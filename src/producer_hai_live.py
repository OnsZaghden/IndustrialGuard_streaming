import argparse
import json
import math
import sys
import time
from pathlib import Path

from kafka import KafkaProducer
from kafka.errors import KafkaError
from pyspark.sql import SparkSession

from hai_schema import ALL_COLUMNS

# ==================================================
# INDUSTRIALGUARD - HAI LIVE KAFKA PRODUCER
#
# Architecture : Source brute -> Kafka -> Spark -> Bronze -> Silver
# Le producer lit la SOURCE BRUTE (Parquet issu du CSV HAI),
# et non plus la couche Silver.
#
# Exemples :
#   python src/producer_hai.py                  # 500 msg/s, tout le jeu
#   python src/producer_hai.py --limit 100      # test rapide
#   python src/producer_hai.py --rate 0         # sans limitation de debit
# ==================================================

BASE_DIR = Path(__file__).resolve().parent.parent
SOURCE_DIR = BASE_DIR / "data" / "output" / "hai_test1_parquet"

PYTHON_TS_FORMAT = "%Y-%m-%d %H:%M:%S"  # = TIMESTAMP_FORMAT de hai_schema.py


def parse_args():
    parser = argparse.ArgumentParser(description="IndustrialGuard Kafka producer")
    parser.add_argument("--bootstrap", default="localhost:9094")
    parser.add_argument("--topic", default="industrialguard.live.events")
    parser.add_argument(
        "--rate", type=float, default=50,
        help="messages par seconde (0 = sans limite)",
    )
    parser.add_argument(
        "--limit", type=int, default=None,
        help="nombre maximum de messages (test)",
    )
    return parser.parse_args()


def clean_value(value):
    """Garantit un JSON valide : NaN / inf deviennent null."""
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def build_message(row):
    record = {}
    for name in ALL_COLUMNS:
        value = row[name]
        if name == "timestamp":
            value = value.strftime(PYTHON_TS_FORMAT)
        record[name] = clean_value(value)
    return record


def main():
    args = parse_args()

    print("=" * 60)
    print("INDUSTRIALGUARD - HAI LIVE KAFKA PRODUCER")
    print("=" * 60)
    print("Source    :", SOURCE_DIR)
    print("Broker    :", args.bootstrap)
    print("Topic     :", args.topic)
    print("Debit     :", "illimite" if args.rate <= 0 else f"{args.rate:g} msg/s")

    # 1. Lecture de la source brute, triee par temps (un seul tri)
    spark = (
        SparkSession.builder
        .appName("IndustrialGuard_HAI_Live_Producer")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    df = spark.read.parquet(str(SOURCE_DIR)).select(*ALL_COLUMNS).orderBy("timestamp")

    if args.limit:
        df = df.limit(args.limit)

    # 2. Connexion Kafka
    try:
        producer = KafkaProducer(
            bootstrap_servers=args.bootstrap,
            acks="all",
            retries=5,
            linger_ms=20,
            compression_type="gzip",
        )
    except KafkaError as exc:
        spark.stop()
        print(f"\nERREUR : connexion Kafka impossible sur {args.bootstrap} ({type(exc).__name__}).")
        print("Verifiez : docker ps  (conteneur industrialguard-kafka 'Up')")
        sys.exit(1)

    print("Connexion Kafka etablie.\n")

    errors = []

    def on_error(exc):
        errors.append(exc)

    # 3. Publication progressive
    total_sent = 0
    start = time.monotonic()

    try:
        for row in df.toLocalIterator():
            message = build_message(row)

            # Serialisation manuelle (compatible toutes versions de kafka-python)
            key = message["timestamp"].encode("utf-8")
            value = json.dumps(
                message, allow_nan=False, separators=(",", ":")
            ).encode("utf-8")

            producer.send(args.topic, key=key, value=value).add_errback(on_error)

            total_sent += 1

            if total_sent % 5000 == 0:
                print(f"{total_sent} evenements envoyes")

            # Limitation de debit (horloge monotone, pas de sleep par message)
            if args.rate > 0:
                due = start + total_sent / args.rate
                delay = due - time.monotonic()
                if delay > 0:
                    time.sleep(delay)

        producer.flush()

    finally:
        producer.close()
        spark.stop()

    elapsed = time.monotonic() - start

    print("\n" + "=" * 60)
    print("PUBLICATION TERMINEE")
    print("Evenements envoyes :", total_sent)
    print("Erreurs d'envoi    :", len(errors))
    print(f"Duree              : {elapsed:.1f} s")
    print("Topic Kafka        :", args.topic)
    print("=" * 60)

    if errors:
        print("Premiere erreur :", errors[0])
        sys.exit(1)


if __name__ == "__main__":
    main()

