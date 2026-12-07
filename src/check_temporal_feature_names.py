from pathlib import Path

from pyspark.sql import SparkSession


BASE_DIR = Path(__file__).resolve().parents[1]
INPUT_PATH = BASE_DIR / "data" / "ml" / "hai_temporal_86"


spark = (
    SparkSession.builder
    .appName("IndustrialGuard-Check-Temporal-Feature-Names")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


df = spark.read.parquet(str(INPUT_PATH))

print("=" * 60)
print("VERIFICATION DES NOMS DES FEATURES TEMPORELLES")
print("=" * 60)

expected_columns = [
    "P1_FT01_diff",
    "P1_FT01_mean_60",
    "P1_FT01_std_60",
    "P1_FT01_min_60",
    "P1_FT01_max_60",
]

for column in expected_columns:
    exists = column in df.columns
    print(f"{column:25} -> {'OK' if exists else 'ABSENT'}")

print()
print("=" * 60)
print("EXEMPLE DES FEATURES P1_FT01")
print("=" * 60)

for column in df.columns:
    if column.startswith("P1_FT01"):
        print(column)

spark.stop()