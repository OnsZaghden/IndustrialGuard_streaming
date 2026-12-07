import os
import shutil
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, floor, row_number
from pyspark.sql.window import Window

# ==================================================
# INDUSTRIALGUARD - SIMULATION DU FLUX PARQUET (v2)
# Correction : la Window est calculee UNE SEULE FOIS,
# le DataFrame est mis en cache, puis decoupe par _batch_id.
# ==================================================

BASE_DIR = Path(__file__).resolve().parent.parent

SOURCE_DIR = BASE_DIR / "data" / "output" / "hai_test1_parquet"
STREAM_DIR = BASE_DIR / "data" / "stream_source" / "hai_test1"
TEMP_DIR = BASE_DIR / "data" / "temp_batches"

BATCH_SIZE = 1000
DELAY_SECONDS = 3

spark = (
    SparkSession.builder
    .appName("IndustrialGuard_Parquet_Simulator")
    .master("local[*]")
    # 200 partitions de shuffle par defaut = inutile en local sur 54 000 lignes
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

print("=" * 60)
print("INDUSTRIALGUARD - PARQUET STREAM SIMULATOR (v2)")
print("=" * 60)

# --------------------------------------------------
# 1. Preparation des dossiers (repartir d'un etat propre)
# --------------------------------------------------
if STREAM_DIR.exists() and any(STREAM_DIR.iterdir()):
    raise RuntimeError(
        f"{STREAM_DIR} n'est pas vide : videz-le (et le checkpoint Bronze) "
        "avant de relancer la simulation."
    )

STREAM_DIR.mkdir(parents=True, exist_ok=True)

if TEMP_DIR.exists():
    shutil.rmtree(TEMP_DIR)
TEMP_DIR.mkdir(parents=True, exist_ok=True)

# --------------------------------------------------
# 2. Window + batch_id calcules UNE SEULE FOIS, puis cache
# --------------------------------------------------
df = spark.read.parquet(str(SOURCE_DIR))

window_spec = Window.orderBy("timestamp")  # tri global, volontaire, une seule fois

df = (
    df.withColumn(
        "_batch_id",
        floor((row_number().over(window_spec) - 1) / BATCH_SIZE).cast("int"),
    )
    .persist()
)

# Une seule action pour materialiser le cache ET obtenir les tailles de batch
batch_sizes = {
    row["_batch_id"]: row["count"]
    for row in df.groupBy("_batch_id").count().collect()
}

total_batches = len(batch_sizes)
total_rows = sum(batch_sizes.values())

print("Nombre total de lignes :", total_rows)
print("Taille d'un batch      :", BATCH_SIZE)
print("Nombre de batches      :", total_batches)

# --------------------------------------------------
# 3. Publication progressive des batches
# --------------------------------------------------
try:
    for batch_id in sorted(batch_sizes):
        number = batch_id + 1
        expected = batch_sizes[batch_id]
        name = f"batch_{number:03d}"

        temp_batch_dir = TEMP_DIR / name

        print(f"Preparation du batch {number}/{total_batches} ({expected} lignes)")

        (
            df.filter(col("_batch_id") == batch_id)
            .drop("_batch_id")
            .orderBy("timestamp")      # ordre temporel garanti dans le fichier
            .coalesce(1)
            .write
            .mode("overwrite")
            .parquet(str(temp_batch_dir))
        )

        parquet_files = list(temp_batch_dir.glob("part-*.parquet"))
        if len(parquet_files) != 1:
            raise RuntimeError(
                f"{name} : nombre inattendu de fichiers Parquet "
                f"({len(parquet_files)})"
            )

        # Publication atomique en 2 temps :
        # Spark ignore les fichiers commencant par '.' ou '_'
        hidden = STREAM_DIR / f".{name}.parquet.tmp"
        final = STREAM_DIR / f"{name}.parquet"

        shutil.move(str(parquet_files[0]), str(hidden))
        os.replace(hidden, final)

        # Nettoyage du dossier temporaire du batch
        shutil.rmtree(temp_batch_dir)

        print(f"Batch publie : {final.name}")

        time.sleep(DELAY_SECONDS)

finally:
    df.unpersist()
    spark.stop()

print("=" * 60)
print("SIMULATION TERMINEE")
print("=" * 60)