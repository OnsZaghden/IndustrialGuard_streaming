from pyspark.sql import SparkSession


spark = (
    SparkSession.builder
    .appName("IndustrialGuard-Check-ML-Dataset")
    .master("local[*]")
    .getOrCreate()
)

path = "data/silver/hai_test1"

df = spark.read.parquet(path)

print("=" * 60)
print("INDUSTRIALGUARD - VERIFICATION DATASET ML")
print("=" * 60)

print(f"Nombre de lignes : {df.count()}")
print(f"Nombre de colonnes : {len(df.columns)}")

print("\nColonnes :")
for i, col in enumerate(df.columns, 1):
    print(f"{i:02d}. {col}")

print("\nSchema :")
df.printSchema()

spark.stop()