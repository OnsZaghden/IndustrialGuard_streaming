from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum


TRAIN_PATH = Path("data/ml/train_temporal_86")
VALIDATION_PATH = Path("data/ml/validation_temporal_86")
TEST_PATH = Path("data/ml/test_temporal_86")


def check_dataset(name, path):
    print("=" * 60)
    print(f"VERIFICATION : {name}")
    print("=" * 60)

    df = spark.read.parquet(str(path))

    print(f"Nombre de lignes : {df.count()}")
    print(f"Nombre de colonnes : {len(df.columns)}")

    print("\nPremieres colonnes :")
    print(df.columns[:10])

    print("\nDernieres colonnes :")
    print(df.columns[-10:])

    has_timestamp = "timestamp" in df.columns
    has_label = "label" in df.columns

    print(f"\nTimestamp present : {has_timestamp}")
    print(f"Label present     : {has_label}")

    feature_columns = [
        c for c in df.columns
        if c not in ["timestamp", "label"]
    ]

    print(f"Nombre de features ML : {len(feature_columns)}")

    print("\nDistribution des labels :")
    df.groupBy("label").count().orderBy("label").show()

    print("\nVerification des NULL :")

    null_expr = [
        spark_sum(
            col(c).isNull().cast("int")
        ).alias(c)
        for c in df.columns
    ]

    null_row = df.select(null_expr).first()

    total_nulls = sum(
        value for value in null_row
        if value is not None
    )

    print(f"Nombre total de valeurs NULL : {total_nulls}")

    if total_nulls == 0:
        print("OK : aucune valeur NULL.")

    print("\nVerification du schema :")
    df.printSchema()

    return df.columns


def main():

    global spark

    spark = (
        SparkSession.builder
        .appName("IndustrialGuard_Check_Temporal_ML")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    train_columns = check_dataset(
        "TRAIN",
        TRAIN_PATH
    )

    validation_columns = check_dataset(
        "VALIDATION",
        VALIDATION_PATH
    )

    test_columns = check_dataset(
        "TEST",
        TEST_PATH
    )

    print("=" * 60)
    print("VERIFICATION DE LA COHERENCE DES COLONNES")
    print("=" * 60)

    print(
        f"Train == Validation : "
        f"{train_columns == validation_columns}"
    )

    print(
        f"Train == Test       : "
        f"{train_columns == test_columns}"
    )

    if (
        train_columns == validation_columns
        and train_columns == test_columns
    ):
        print("\nOK : les trois datasets ont exactement les mêmes colonnes.")

    print("=" * 60)
    print("ETAPE TERMINEE")
    print("=" * 60)

    spark.stop()


if __name__ == "__main__":
    main()