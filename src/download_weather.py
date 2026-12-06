from pathlib import Path

import requests
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)

# ============================================================
# INDUSTRIALGUARD - RECUPERATION DES DONNEES METEO (v2)
# Corrections : chemin independant du dossier de lancement,
# valeurs manquantes (null) acceptees, timestamp type,
# code place dans main().
# ============================================================

BASE_DIR = Path(__file__).resolve().parent.parent

URL = "https://archive-api.open-meteo.com/v1/archive"

PARAMS = {
    "latitude": 36.3504,
    "longitude": 127.3845,
    "start_date": "2022-08-12",
    "end_date": "2022-08-13",
    "hourly": (
        "temperature_2m,"
        "relative_humidity_2m,"
        "precipitation,"
        "wind_speed_10m"
    ),
    "timezone": "Asia/Seoul",
}

OUTPUT_PATH = BASE_DIR / "data" / "raw" / "weather" / "open_meteo_parquet"

VARIABLES = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
]


def to_float(value):
    """Open-Meteo peut renvoyer null : on le conserve au lieu de planter."""
    return None if value is None else float(value)


def fetch_weather():
    response = requests.get(URL, params=PARAMS, timeout=30)
    response.raise_for_status()

    hourly = response.json()["hourly"]

    sizes = {len(hourly["time"])} | {len(hourly[v]) for v in VARIABLES}
    if len(sizes) != 1:
        raise ValueError(f"Colonnes meteo de tailles differentes : {sizes}")

    records = [
        (hourly["time"][i], *[to_float(hourly[v][i]) for v in VARIABLES])
        for i in range(len(hourly["time"]))
    ]

    return records


def main():
    print("=" * 60)
    print("INDUSTRIALGUARD - RECUPERATION DES DONNEES METEO (v2)")
    print("=" * 60)

    records = fetch_weather()

    print("API Open-Meteo : connexion reussie")
    print("Nombre d'observations :", len(records))

    schema = StructType(
        [StructField("timestamp", StringType(), False)]
        + [StructField(v, DoubleType(), True) for v in VARIABLES]
    )

    spark = (
        SparkSession.builder
        .appName("IndustrialGuard_Weather_Ingestion")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    try:
        # Heure locale (Asia/Seoul) -> timestamp, meme convention que les
        # donnees HAI : permettra une jointure directe avec Bronze/Silver.
        df = (
            spark.createDataFrame(records, schema=schema)
            .withColumn(
                "timestamp",
                to_timestamp(col("timestamp"), "yyyy-MM-dd'T'HH:mm"),
            )
        )

        print("\nSchema des donnees meteo :")
        df.printSchema()

        print("Apercu des donnees :")
        df.show(5, truncate=False)

        print("Nombre total de lignes :", df.count())

        df.write.mode("overwrite").parquet(str(OUTPUT_PATH))

        print("\nDonnees enregistrees avec succes !")
        print("Destination :", OUTPUT_PATH)

    finally:
        spark.stop()

    print("=" * 60)
    print("FIN DE LA RECUPERATION METEO")
    print("=" * 60)


if __name__ == "__main__":
    main()
