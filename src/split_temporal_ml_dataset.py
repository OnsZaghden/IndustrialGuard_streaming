from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, unix_timestamp


INPUT_PATH = Path("data/ml/hai_temporal_86")

TRAIN_PATH = Path("data/ml/train_temporal_86")
VALIDATION_PATH = Path("data/ml/validation_temporal_86")
TEST_PATH = Path("data/ml/test_temporal_86")


def main():
    spark = (
        SparkSession.builder
        .appName("IndustrialGuard_Split_Temporal_ML")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print("=" * 60)
    print("CHARGEMENT DU DATASET TEMPOREL")
    print("=" * 60)

    df = spark.read.parquet(str(INPUT_PATH))

    total = df.count()

    print(f"Nombre total de lignes : {total}")
    print(f"Nombre total de colonnes : {len(df.columns)}")

    print("=" * 60)
    print("CALCUL DES BORNES TEMPORELLES")
    print("=" * 60)

    df = df.withColumn(
        "timestamp_epoch",
        unix_timestamp(col("timestamp"))
    )

    quantiles = df.approxQuantile(
        "timestamp_epoch",
        [0.70, 0.85],
        0.0
    )

    train_end = quantiles[0]
    validation_end = quantiles[1]

    print(f"Timestamp max : {df.selectExpr('max(timestamp)').first()[0]}")
    print(f"Timestamp min : {df.selectExpr('min(timestamp)').first()[0]}")

    print("=" * 60)
    print("CREATION DES SPLITS")
    print("=" * 60)

    train_df = (
        df.filter(col("timestamp_epoch") <= train_end)
        .drop("timestamp_epoch")
    )

    validation_df = (
        df.filter(
            (col("timestamp_epoch") > train_end)
            & (col("timestamp_epoch") <= validation_end)
        )
        .drop("timestamp_epoch")
    )

    test_df = (
        df.filter(col("timestamp_epoch") > validation_end)
        .drop("timestamp_epoch")
    )

    print(f"Train      : {train_df.count()} lignes")
    print(f"Validation : {validation_df.count()} lignes")
    print(f"Test       : {test_df.count()} lignes")

    print("=" * 60)
    print("VERIFICATION DES DATES")
    print("=" * 60)

    print("\nTRAIN")
    train_df.selectExpr(
        "min(timestamp) as min_timestamp",
        "max(timestamp) as max_timestamp"
    ).show(truncate=False)

    print("\nVALIDATION")
    validation_df.selectExpr(
        "min(timestamp) as min_timestamp",
        "max(timestamp) as max_timestamp"
    ).show(truncate=False)

    print("\nTEST")
    test_df.selectExpr(
        "min(timestamp) as min_timestamp",
        "max(timestamp) as max_timestamp"
    ).show(truncate=False)

    print("=" * 60)
    print("DISTRIBUTION DES LABELS")
    print("=" * 60)

    print("\nTRAIN")
    train_df.groupBy("label").count().orderBy("label").show()

    print("\nVALIDATION")
    validation_df.groupBy("label").count().orderBy("label").show()

    print("\nTEST")
    test_df.groupBy("label").count().orderBy("label").show()

    print("=" * 60)
    print("VERIFICATION DES CHEVAUCHEMENTS")
    print("=" * 60)

    train_max = train_df.selectExpr(
        "max(timestamp)"
    ).first()[0]

    validation_min = validation_df.selectExpr(
        "min(timestamp)"
    ).first()[0]

    validation_max = validation_df.selectExpr(
        "max(timestamp)"
    ).first()[0]

    test_min = test_df.selectExpr(
        "min(timestamp)"
    ).first()[0]

    print(f"Fin train        : {train_max}")
    print(f"Début validation : {validation_min}")
    print(f"Fin validation  : {validation_max}")
    print(f"Début test       : {test_min}")

    if train_max < validation_min and validation_max < test_min:
        print("\nOK : aucun chevauchement temporel.")
    else:
        print("\nERREUR : chevauchement temporel détecté.")

    print("=" * 60)
    print("SAUVEGARDE")
    print("=" * 60)

    train_df.write.mode("overwrite").parquet(str(TRAIN_PATH))
    validation_df.write.mode("overwrite").parquet(str(VALIDATION_PATH))
    test_df.write.mode("overwrite").parquet(str(TEST_PATH))

    print(f"\nTrain sauvegardé dans : {TRAIN_PATH}")
    print(f"Validation sauvegardée dans : {VALIDATION_PATH}")
    print(f"Test sauvegardé dans : {TEST_PATH}")

    print("=" * 60)
    print("ETAPE TERMINEE")
    print("=" * 60)

    spark.stop()


if __name__ == "__main__":
    main()