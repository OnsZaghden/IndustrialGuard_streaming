
from pathlib import Path

from pyspark.sql import SparkSession

# ==================================================
# INDUSTRIALGUARD - SPARK STRUCTURED STREAMING
# ==================================================

# 1. Définition des chemins du projet

BASE_DIR = Path(__file__).resolve().parent.parent

# Source contenant le schéma Parquet
SCHEMA_DIR = BASE_DIR / "data" / "output" / "hai_test1_parquet"

# Dossier contenant les fichiers Parquet entrants
STREAM_DIR = BASE_DIR / "data" / "stream_source" / "hai_test1"

# Destination de la couche Bronze
BRONZE_DIR = BASE_DIR / "data" / "bronze" / "hai_test1_stream"

# Dossier de checkpoint du streaming
BRONZE_CHECKPOINT = (
    BASE_DIR / "data" / "stream_checkpoint" / "hai_test1_bronze"
)


# 2. Création de SparkSession

spark = (
    SparkSession.builder
    .appName("IndustrialGuard_Bronze_Streaming")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("=" * 60)
print("INDUSTRIALGUARD - STRUCTURED STREAMING")
print("=" * 60)


# 3. Récupération du schéma depuis le Parquet préparé

schema = spark.read.parquet(str(SCHEMA_DIR)).schema

print("Schéma récupéré avec succès")
print("Nombre de colonnes :", len(schema.fields))


# 4. Déclaration de la source Streaming

stream_df = (
    spark.readStream
    .format("parquet")
    .schema(schema)
    .option("maxFilesPerTrigger", 1)
    .load(str(STREAM_DIR))
)

print("Source Streaming configurée")


# 5. Écriture du flux dans la couche Bronze

query = (
    stream_df.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", str(BRONZE_DIR))
    .option("checkpointLocation", str(BRONZE_CHECKPOINT))
    .trigger(processingTime="5 seconds")
    .start()
)

print("Streaming démarré")
print("Destination :", BRONZE_DIR)
print("Format : Parquet")
print("En attente du traitement des fichiers...")


# 6. Maintenir le traitement actif

try:
    query.awaitTermination()

except KeyboardInterrupt:
    print("Arrêt manuel du streaming...")

    query.stop()

finally:
    spark.stop()
    print("Session Spark arrêtée")
