
from __future__ import annotations

import argparse
import os
import re
import time
from pathlib import Path

from checkpoint_store import stream_checkpoint_dir  # racine durable : IG_CHECKPOINT_ROOT

import joblib
import numpy as np
import pandas as pd

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StructField,
    StructType,
    TimestampType,
)

from detection_common import (
    PCA_MODEL_FILE,
    directory_has_files,
)

BASE_DIR = Path(__file__).resolve().parent.parent
FEATURES_DIR = BASE_DIR / "data" / "features" / "industrialguard_live"
LIVE_ALERTS_DIR = BASE_DIR / "data" / "alerts" / "industrialguard_live"
LIVE_ALERTS_CHECKPOINT_DIR = stream_checkpoint_dir("industrialguard_live_alerts")
LIVE_KAFKA_CHECKPOINT_DIR = stream_checkpoint_dir("industrialguard_live_predictions_kafka")

from hai_schema import SENSOR_COLUMNS

# Les workers Spark doivent pouvoir importer pca_residual_model (classe du modele pickle).
SRC_DIR = str(Path(__file__).resolve().parent)
os.environ["PYTHONPATH"] = SRC_DIR + os.pathsep + os.environ.get("PYTHONPATH", "")



# ============================================================
# TYPES DES FEATURES
# ============================================================

BASE_TYPE = {
    "double": DoubleType(),
    "float": DoubleType(),
    "integer": IntegerType(),
    "long": LongType(),
}

SENSOR_TYPES = {name: kind for name, kind in SENSOR_COLUMNS}

STAT_PATTERN = re.compile(
    r"^(?P<sensor>.+)_(?P<stat>mean|std|min|max)_60$"
)

DIFF_PATTERN = re.compile(
    r"^(?P<sensor>.+)_diff$"
)


# ============================================================
# ARGUMENTS
# ============================================================

def parse_args():
    parser = argparse.ArgumentParser(
        description="IndustrialGuard - detection PCA en streaming"
    )

    parser.add_argument(
        "--threshold",
        type=float,
        default=None,
        help="Seuil d'alerte; par defaut, celui du modele",
    )

    parser.add_argument(
        "--max-files",
        type=int,
        default=16,
    )

    parser.add_argument(
        "--available-now",
        action="store_true",
    )

    parser.add_argument(
        "--output-dir",
        type=Path,
        default=LIVE_ALERTS_DIR,
        help="Dossier de sortie Parquet",
    )

    parser.add_argument(
        "--checkpoint-dir",
        type=Path,
        default=LIVE_ALERTS_CHECKPOINT_DIR,
        help="Checkpoint de la sortie Parquet",
    )

    # Configuration Kafka
    parser.add_argument(
        "--kafka",
        action="store_true",
        help="Activer la publication dans Kafka",
    )

    parser.add_argument(
        "--kafka-bootstrap-servers",
        type=str,
        default="localhost:9094",
    )

    parser.add_argument(
        "--kafka-topic",
        type=str,
        default="industrialguard.live.predictions",
    )

    parser.add_argument(
        "--kafka-checkpoint-dir",
        type=Path,
        default=LIVE_KAFKA_CHECKPOINT_DIR,
    )

    return parser.parse_args()


# ============================================================
# SCHEMA DES FEATURES
# ============================================================

def feature_type(feature: str):
    match = STAT_PATTERN.match(feature)

    sensor = match["sensor"] if match else feature

    if match and match["stat"] in ("mean", "std"):
        return DoubleType()

    diff_match = DIFF_PATTERN.match(feature)

    if diff_match:
        sensor = diff_match["sensor"]

    if sensor not in SENSOR_TYPES:
        raise ValueError(
            f"Feature inconnue dans le modele : {feature}"
        )

    return BASE_TYPE[SENSOR_TYPES[sensor]]


def feature_schema(feature_columns: list[str]) -> StructType:
    return StructType(
        [
            StructField("timestamp", TimestampType(), False),
            StructField("n_points", LongType(), False),
            *[
                StructField(name, feature_type(name), True)
                for name in feature_columns
            ],
            StructField("label", IntegerType(), True),
        ]
    )


# ============================================================
# VERIFICATION DES CHECKPOINTS
# ============================================================

def check_consistent_state(
    alerts_dir: Path,
    checkpoint_dir: Path,
):
    alerts_has_data = directory_has_files(alerts_dir)
    checkpoint_exists = directory_has_files(checkpoint_dir)

    if alerts_has_data != checkpoint_exists:
        raise RuntimeError(
            "Etat incoherent entre alertes et checkpoint.\n"
            f"  Alertes    : {alerts_dir}\n"
            f"  Checkpoint : {checkpoint_dir}\n"
            "Verifier les deux dossiers avant de continuer."
        )

    return checkpoint_exists


# ============================================================
# MAIN
# ============================================================

def main():

    args = parse_args()

    alerts_dir = args.output_dir.resolve()
    checkpoint_dir = args.checkpoint_dir.resolve()
    kafka_checkpoint_dir = args.kafka_checkpoint_dir.resolve()

    # --------------------------------------------------------
    # Validations
    # --------------------------------------------------------

    if alerts_dir == checkpoint_dir:
        raise ValueError(
            "Le dossier des alertes et le checkpoint "
            "doivent etre differents."
        )

    if args.kafka:

        if not args.kafka_bootstrap_servers.strip():
            raise ValueError("Serveur Kafka vide.")

        if not args.kafka_topic.strip():
            raise ValueError("Topic Kafka vide.")

        if kafka_checkpoint_dir in (
            alerts_dir,
            checkpoint_dir,
        ):
            raise ValueError(
                "Le checkpoint Kafka doit etre independant "
                "des dossiers Parquet."
            )

    if not PCA_MODEL_FILE.exists():
        raise FileNotFoundError(
            f"Modele introuvable : {PCA_MODEL_FILE}"
        )

    if not FEATURES_DIR.exists():
        raise FileNotFoundError(
            f"Features introuvables : {FEATURES_DIR}"
        )

    if args.max_files <= 0:
        raise ValueError("--max-files doit etre positif.")

    # --------------------------------------------------------
    # Chargement du modele
    # --------------------------------------------------------

    model_bundle = joblib.load(PCA_MODEL_FILE)

    feature_columns = model_bundle["feature_cols"]

    threshold = (
        model_bundle["threshold"]
        if args.threshold is None
        else args.threshold
    )

    if not np.isfinite(threshold) or threshold < 0:
        raise ValueError("Seuil invalide.")

    # --------------------------------------------------------
    # Informations
    # --------------------------------------------------------

    print("=" * 65)
    print("INDUSTRIALGUARD - DETECTION PCA EN STREAMING")
    print("=" * 65)

    print("Modele       :", PCA_MODEL_FILE)
    print("Features     :", len(feature_columns))
    print("Seuil        :", threshold)

    print(
        "Mode         :",
        "available-now" if args.available_now else "temps reel",
    )

    print("Sortie       :", alerts_dir)
    print("Checkpoint   :", checkpoint_dir)
    print("Kafka        :", "active" if args.kafka else "desactive")

    if args.kafka:
        print("Kafka server :", args.kafka_bootstrap_servers)
        print("Kafka topic  :", args.kafka_topic)
        print("Kafka checkpoint :", kafka_checkpoint_dir)

    resuming = check_consistent_state(
        alerts_dir,
        checkpoint_dir,
    )

    print(
        "Reprise      :",
        "oui" if resuming else "non",
    )

    # --------------------------------------------------------
    # SparkSession et connecteur Kafka
    # --------------------------------------------------------

    builder = (
        SparkSession.builder
        .appName("IndustrialGuard_PCA_Detection")
        .master("local[1]")
        .config("spark.sql.shuffle.partitions", "8")
    )

    if args.kafka:
        builder = builder.config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0",
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    parquet_query = None
    kafka_query = None

    try:

        # ----------------------------------------------------
        # Broadcast du modele PCA
        # ----------------------------------------------------

        model_broadcast = spark.sparkContext.broadcast(
            model_bundle["detector"]
        )

        @pandas_udf(DoubleType())
        def reconstruction_score(vectors: pd.Series) -> pd.Series:

            matrix = np.vstack(vectors.to_numpy())

            return pd.Series(
                model_broadcast.value.score_samples(matrix)
            )

        # ----------------------------------------------------
        # Lecture des features temporelles
        # ----------------------------------------------------

        feature_stream = (
            spark.readStream
            .schema(feature_schema(feature_columns))
            .option("maxFilesPerTrigger", args.max_files)
            .parquet(str(FEATURES_DIR))
            .filter(F.col("n_points") >= 2)
        )

        # ----------------------------------------------------
        # Calcul PCA
        # ----------------------------------------------------

        scored = feature_stream.withColumn(
            "score",
            reconstruction_score(
                F.array(
                    *[
                        F.col(name).cast("double")
                        for name in feature_columns
                    ]
                )
            ),
        )

        # ----------------------------------------------------
        # Construction des prédictions
        # ----------------------------------------------------

        alerts = (
            scored
            .select(
                F.col("timestamp").alias("window_start"),
                (
                    F.col("timestamp")
                    + F.expr("INTERVAL 1 SECOND")
                ).alias("window_end"),
                "n_points",
                (F.col("label") == 1).alias("has_attack"),
                "score",
            )
            .withColumn(
                "is_alert",
                F.col("score") >= F.lit(float(threshold)),
            )
        )

        # ====================================================
        # SORTIE 1 : PARQUET
        # ====================================================

        parquet_writer = (
            alerts.writeStream
            .format("parquet")
            .outputMode("append")
            .option("path", str(alerts_dir))
            .option("checkpointLocation", str(checkpoint_dir))
        )

        if args.available_now:
            parquet_writer = parquet_writer.trigger(
                availableNow=True
            )
        else:
            parquet_writer = parquet_writer.trigger(
                processingTime="5 seconds"
            )

        parquet_query = parquet_writer.start()

        print("\n[PARQUET] Requete demarree.")
        print("Destination :", alerts_dir)

        # ====================================================
        # SORTIE 2 : KAFKA
        # ====================================================

        if args.kafka:

            # Le label has_attack est exclu :
            # il correspond a la verite terrain du dataset.

            kafka_predictions = alerts.select(
                F.col("window_start")
                .cast("string")
                .alias("key"),

                F.to_json(
                    F.struct(
                        "window_start",
                        "window_end",
                        "n_points",
                        "score",
                        "is_alert",
                    )
                ).alias("value"),
            )

            kafka_writer = (
                kafka_predictions.writeStream
                .format("kafka")
                .outputMode("append")
                .option(
                    "kafka.bootstrap.servers",
                    args.kafka_bootstrap_servers,
                )
                .option(
                    "topic",
                    args.kafka_topic,
                )
                .option(
                    "checkpointLocation",
                    str(kafka_checkpoint_dir),
                )
            )

            if args.available_now:
                kafka_writer = kafka_writer.trigger(
                    availableNow=True
                )
            else:
                kafka_writer = kafka_writer.trigger(
                    processingTime="5 seconds"
                )

            kafka_query = kafka_writer.start()

            print("\n[KAFKA] Requete demarree.")
            print("Serveur :", args.kafka_bootstrap_servers)
            print("Topic   :", args.kafka_topic)

        # ====================================================
        # SUIVI DES REQUETES
        # ====================================================

        print("\nIndustrialGuard : streaming demarre.")

        if args.available_now:

            parquet_query.awaitTermination()

            if kafka_query is not None:
                kafka_query.awaitTermination()

        else:

            last_batches = {
                "parquet": None,
                "kafka": None,
            }

            while True:

                queries = [
                    ("parquet", parquet_query),
                    ("kafka", kafka_query),
                ]

                active = False

                for name, current_query in queries:

                    if current_query is None:
                        continue

                    if current_query.exception() is not None:
                        raise RuntimeError(
                            f"Erreur dans la requete {name}."
                        )

                    if current_query.isActive:
                        active = True

                    progress = current_query.lastProgress

                    if progress:

                        batch_id = progress.get("batchId")

                        if batch_id != last_batches[name]:

                            last_batches[name] = batch_id

                            print(
                                f"[{name.upper()}] "
                                f"batch {batch_id} : "
                                f"{progress.get('numInputRows')} lignes"
                            )

                if not active:
                    break

                time.sleep(5)

    except KeyboardInterrupt:

        print("\nArret manuel du streaming...")

    finally:

        # ----------------------------------------------------
        # Arret des requetes
        # ----------------------------------------------------

        for current_query in (
            parquet_query,
            kafka_query,
        ):

            if current_query is not None and current_query.isActive:
                current_query.stop()

        # ----------------------------------------------------
        # Affichage des erreurs
        # ----------------------------------------------------

        for name, current_query in (
            ("Parquet", parquet_query),
            ("Kafka", kafka_query),
        ):

            if current_query is not None:

                exception = current_query.exception()

                if exception is not None:
                    print(f"ERREUR {name} :", exception)

        # ----------------------------------------------------
        # Bilan Parquet
        # ----------------------------------------------------

        if directory_has_files(alerts_dir):

            result = spark.read.parquet(str(alerts_dir))

            total = result.count()

            flagged = (
                result
                .filter(F.col("is_alert"))
                .count()
            )

        else:
            total = 0
            flagged = 0

        print("\n" + "=" * 65)
        print("DETECTION TERMINEE")
        print("Fenetres scorees :", total)
        print("Fenetres en alerte :", flagged)
        print("Sortie Parquet    : active")
        print("Sortie Kafka      :", "active" if args.kafka else "desactivee")
        print("=" * 65)

        spark.stop()


if __name__ == "__main__":
    main()
