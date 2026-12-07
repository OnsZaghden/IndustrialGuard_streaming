
from __future__ import annotations

from pathlib import Path

import joblib
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# ============================================================
# INDUSTRIALGUARD - FEATURES TEMPORELLES PCA
# Calcul historique batch à partir de Silver
# ============================================================

BASE_DIR = Path(__file__).resolve().parents[1]

SILVER_DIR = BASE_DIR / "data" / "silver" / "industrialguard_live"
MODEL_PATH = (
    BASE_DIR / "data" / "models" / "hai_pca_residual" / "model.joblib"
)
OUTPUT_DIR = (
    BASE_DIR / "data" / "features" / "industrialguard_live"
)

WINDOW_SIZE = 60
NULL_CHECK_CHUNK_SIZE = 25
EXPECTED_ROWS = 53999
EXPECTED_SENSORS = 86
EXPECTED_FEATURES = 516


def main():

    # --------------------------------------------------------
    # Vérification des chemins
    # --------------------------------------------------------

    if not SILVER_DIR.exists():
        raise FileNotFoundError(
            f"Silver introuvable : {SILVER_DIR}"
        )

    if not MODEL_PATH.exists():
        raise FileNotFoundError(
            f"Modèle introuvable : {MODEL_PATH}"
        )

    if OUTPUT_DIR.exists():
        raise FileExistsError(
            f"La destination existe déjà : {OUTPUT_DIR}"
        )

    # --------------------------------------------------------
    # Chargement du modèle et des features attendues
    # --------------------------------------------------------

    model = joblib.load(MODEL_PATH)
    expected_features = model["feature_cols"]

    if (
        len(expected_features) != EXPECTED_FEATURES
        or len(set(expected_features)) != EXPECTED_FEATURES
    ):
        raise ValueError(
            "Le modèle doit contenir exactement "
            f"{EXPECTED_FEATURES} features uniques."
        )

    # --------------------------------------------------------
    # Initialisation Spark
    # --------------------------------------------------------

    spark = (
        SparkSession.builder
        .appName("IndustrialGuard_Temporal_Features")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        print("=" * 65)
        print("INDUSTRIALGUARD - FEATURES TEMPORELLES PCA")
        print("=" * 65)

        # ----------------------------------------------------
        # Lecture de Silver
        # ----------------------------------------------------

        df = spark.read.parquet(str(SILVER_DIR))

        excluded = {
            "timestamp",
            "label",
            "event_date",
            "ingestion_timestamp",
            "kafka_offset",
            "kafka_partition",
        }

        sensors = [
            column
            for column in df.columns
            if column not in excluded
        ]

        if len(sensors) != EXPECTED_SENSORS:
            raise ValueError(
                f"{EXPECTED_SENSORS} capteurs attendus, "
                f"trouvé : {len(sensors)}"
            )

        silver_count = df.count()

        print("Lignes Silver :", silver_count)
        print("Capteurs :", len(sensors))
        print("Features attendues :", len(expected_features))

        if silver_count != 54000:
            raise ValueError(
                f"54000 lignes Silver attendues, obtenu : {silver_count}"
            )

        # ----------------------------------------------------
        # Tri chronologique et fenêtres temporelles
        # ----------------------------------------------------

        df = df.orderBy("timestamp")

        previous_window = Window.orderBy("timestamp")

        rolling_window = (
            Window.orderBy("timestamp")
            .rowsBetween(-(WINDOW_SIZE - 1), 0)
        )

        # Nombre de points disponibles dans la fenêtre.
        # Les valeurs vont de 1 à 60.
        point_count = F.count(F.lit(1)).over(rolling_window)

        # ----------------------------------------------------
        # Construction des 516 features
        # ----------------------------------------------------

        expressions = [
            F.col(sensor).alias(sensor)
            for sensor in sensors
        ]

        # 86 différences
        for sensor in sensors:
            expressions.append(
                (
                    F.col(sensor)
                    - F.lag(sensor, 1).over(previous_window)
                ).alias(f"{sensor}_diff")
            )

        # 86 moyennes glissantes
        for sensor in sensors:
            expressions.append(
                F.avg(sensor)
                .over(rolling_window)
                .alias(f"{sensor}_mean_60")
            )

        # 86 écarts-types glissants
        for sensor in sensors:
            expressions.append(
                F.stddev(sensor)
                .over(rolling_window)
                .alias(f"{sensor}_std_60")
            )

        # 86 minimums glissants
        for sensor in sensors:
            expressions.append(
                F.min(sensor)
                .over(rolling_window)
                .alias(f"{sensor}_min_60")
            )

        # 86 maximums glissants
        for sensor in sensors:
            expressions.append(
                F.max(sensor)
                .over(rolling_window)
                .alias(f"{sensor}_max_60")
            )

        # ----------------------------------------------------
        # Création du DataFrame des features
        # ----------------------------------------------------

        result = df.select(
            "timestamp",
            point_count.alias("n_points"),
            *expressions,
            "label",
        )

        # Suppression de la première ligne :
        # sa différence précédente est indisponible.
        result = result.filter(
            F.col(f"{sensors[0]}_diff").isNotNull()
        )

        # ----------------------------------------------------
        # Vérification des noms de features
        # ----------------------------------------------------

        missing = [
            column
            for column in expected_features
            if column not in result.columns
        ]

        if missing:
            raise ValueError(
                f"Features absentes : {missing[:10]}"
            )

        # ----------------------------------------------------
        # Réorganisation exacte des colonnes
        # ----------------------------------------------------

        result = result.select(
            "timestamp",
            "n_points",
            *[
                F.col(column)
                for column in expected_features
            ],
            "label",
        )

        print("Ordre des 516 features : conforme au modèle.")

        # ----------------------------------------------------
        # Vérification des valeurs nulles et NaN
        # par groupes de 25 colonnes
        # ----------------------------------------------------

        print("Vérification des valeurs nulles/NaN...")

        null_counts = []

        for start in range(
            0,
            len(expected_features),
            NULL_CHECK_CHUNK_SIZE,
        ):

            chunk = expected_features[
                start:start + NULL_CHECK_CHUNK_SIZE
            ]

            condition = None

            for name in chunk:

                current = (
                    F.col(name).isNull()
                    | F.isnan(F.col(name))
                )

                condition = (
                    current
                    if condition is None
                    else condition | current
                )

            count_null = result.filter(condition).count()

            if count_null > 0:
                null_counts.append(
                    (chunk, count_null)
                )

        if null_counts:

            for columns, count_null in null_counts:
                print("Colonnes concernées :", columns)
                print(
                    "Lignes contenant des valeurs nulles/NaN :",
                    count_null,
                )

            raise ValueError(
                "Des features contiennent des valeurs nulles ou NaN."
            )

        print("Valeurs nulles/NaN : 0")

        # ----------------------------------------------------
        # Vérification du nombre de lignes
        # ----------------------------------------------------

        row_count = result.count()

        print("Lignes finales :", row_count)
        print("Features finales :", len(expected_features))

        if row_count != EXPECTED_ROWS:
            raise ValueError(
                f"{EXPECTED_ROWS} lignes attendues, "
                f"obtenu : {row_count}"
            )

        # ----------------------------------------------------
        # Vérification de n_points
        # ----------------------------------------------------

        points_stats = result.agg(
            F.min("n_points").alias("min_points"),
            F.max("n_points").alias("max_points"),
        ).first()

        min_points = points_stats["min_points"]
        max_points = points_stats["max_points"]

        print("n_points minimum :", min_points)
        print("n_points maximum :", max_points)

        if min_points != 2 or max_points != WINDOW_SIZE:
            raise ValueError(
                "Valeurs n_points inattendues : "
                f"minimum={min_points}, maximum={max_points}"
            )

        # ----------------------------------------------------
        # Écriture après validation complète
        # ----------------------------------------------------

        result.write.mode("errorifexists").parquet(
            str(OUTPUT_DIR)
        )

        print("Destination :", OUTPUT_DIR)
        print("FEATURES TEMPORELLES : SUCCÈS")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
