
from pathlib import Path
from pyspark.sql import SparkSession

# Chemin du projet
BASE_DIR = Path(__file__).resolve().parent.parent
PARQUET_DIR = BASE_DIR / "data" / "output" / "hai_test1_parquet"

# Création de SparkSession
spark = (
    SparkSession.builder
    .appName("IndustrialGuard_Validate_Parquet")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# Lecture du fichier Parquet
df = spark.read.parquet(str(PARQUET_DIR))

print("=" * 60)
print("INDUSTRIALGUARD - VALIDATION PARQUET")
print("=" * 60)

print("Nombre de lignes :", df.count())
print("Nombre de colonnes :", len(df.columns))

print("\nSchéma des données :")
df.printSchema()

print("\nRépartition des labels :")
df.groupBy("label").count().orderBy("label").show()

print("\nExemple de données :")
df.select("timestamp", "P1_FT01", "label").show(5, truncate=False)

spark.stop()
