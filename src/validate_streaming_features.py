from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from streaming_temporal_features import OUTPUT_DIR, load_feature_spec

# ==================================================
# INDUSTRIALGUARD - VALIDATION DES FEATURES EN STREAMING
#
# Compare, seconde par seconde, les features calculees en streaming
# (streaming_temporal_features.py) avec celles du jeu batch utilise pour
# entrainer le modele (prepare_temporal_ml_dataset.py).
#
# Si les valeurs sont identiques, le modele entraine en batch peut etre
# applique tel quel aux features du streaming.
# ==================================================

BASE_DIR = Path(__file__).resolve().parent.parent
BATCH_DIR = BASE_DIR / "data" / "ml" / "hai_temporal_86"

TOLERANCE = 1e-6  # ecart relatif admis (ordre de sommation different)


def main():
    spec = load_feature_spec()
    names = [feature for feature, _, _ in spec]

    print("=" * 60)
    print("INDUSTRIALGUARD - VALIDATION DES FEATURES EN STREAMING")
    print("=" * 60)

    spark = (
        SparkSession.builder
        .appName("IndustrialGuard_Validate_Stream_Features")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    try:
        stream = spark.read.parquet(str(OUTPUT_DIR))

        batch = spark.read.parquet(str(BATCH_DIR)).select(
            "timestamp", "label", *names
        )

        joined = stream.alias("s").join(
            batch.alias("b"), "timestamp", "inner"
        )

        n_stream, n_batch = stream.count(), batch.count()
        print("\n1. VOLUMES")
        print("Lignes streaming :", n_stream)
        print("Lignes batch     :", n_batch)
        print("Timestamps dupliques (streaming) :",
              n_stream - stream.select("timestamp").distinct().count())

        joined = stream.alias("s").join(batch.alias("b"), "timestamp", "inner").persist()
        matched = joined.count()
        print("Lignes communes  :", matched)

        only_batch = batch.join(stream.select("timestamp"), "timestamp", "left_anti")
        only_stream = stream.select("timestamp").join(batch.select("timestamp"), "timestamp", "left_anti")
        print("\n2. LIGNES ABSENTES")
        print("Seulement dans le batch (attendu : les dernieres secondes, watermark) :",
              only_batch.count())
        only_batch.orderBy("timestamp").show(5, truncate=False)
        print("Seulement dans le streaming :", only_stream.count())

        print("3. ECARTS PAR FEATURE (lignes communes)")
        worst = []
        for name in names:
            a, b = F.col(f"s.{name}"), F.col(f"b.{name}")
            # deux valeurs nulles = egales ; une seule nulle = ecart infini
            diff = (
                F.when(a.isNull() & b.isNull(), F.lit(0.0))
                .when(a.isNull() | b.isNull(), F.lit(float("inf")))
                .otherwise(F.abs(a - b) / F.greatest(F.lit(1.0), F.abs(b)))
            )
            worst.append(F.max(diff).alias(name))

        gaps = joined.agg(*worst).first().asDict()
        ranking = sorted(gaps.items(), key=lambda kv: -kv[1])

        print(f"{'feature':32s} ecart relatif max")
        for name, value in ranking[:5]:
            print(f"  {name:30s} {value:.3e}")

        label_gap = joined.filter(F.col("s.label") != F.col("b.label")).count()
        n_bad = sum(1 for _, v in gaps.items() if v > TOLERANCE)

        print("\n4. BILAN")
        print(f"Features hors tolerance ({TOLERANCE:g}) : {n_bad} / {len(names)}")
        print("Labels differents :", label_gap)
        print("Pire ecart relatif :", f"{ranking[0][1]:.3e}")

        ok = matched > 0 and n_bad == 0 and label_gap == 0 and only_stream.count() == 0
        print("\nVALIDATION FEATURES STREAMING :", "OK" if ok else "ECHEC")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
