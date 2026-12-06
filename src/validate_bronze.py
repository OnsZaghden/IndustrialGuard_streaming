
from pathlib import Path
from pyspark.sql import SparkSession

BASE_DIR = Path(__file__).resolve().parent.parent

BRONZE_DIR = BASE_DIR / "data" / "bronze" / "hai_test1_stream"

spark = (
    SparkSession.builder
    .appName("IndustrialGuard_Validate_Bronze")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("=" * 60)
print("INDUSTRIALGUARD - VALIDATION BRONZE")
print("=" * 60)

# Lecture des données Parquet Bronze
df = spark.read.parquet(str(BRONZE_DIR))

# Vérification du volume de données
print("Nombre de lignes :", df.count())
print("Nombre de colonnes :", len(df.columns))

# Vérification du schéma
print("\nSchéma des données :")
df.printSchema()

# Vérification des labels
print("\nRépartition des labels :")
df.groupBy("label").count().orderBy("label").show()

# Affichage de quelques mesures
print("\nExemple de données :")
df.select(
    "timestamp",
    "P1_FT01",
    "label"
).show(5, truncate=False)

spark.stop()
