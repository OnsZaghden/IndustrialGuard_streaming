from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, count, sum as spark_sum

# ==================================================
# INDUSTRIALGUARD - VALIDATION GOLD (FENETRES)
#
# Controles :
#   1. fenetres uniques, de taille constante
#   2. chaque fenetre "interieure" contient exactement 1 mesure/seconde
#      (sinon : donnees perdues ou ecartees comme retardataires)
#   3. recalcul d'une fenetre depuis Silver et comparaison
# ==================================================

BASE_DIR = Path(__file__).resolve().parent.parent

GOLD_DIR = BASE_DIR / "data" / "gold" / "hai_test1_window_stats"
SILVER_DIR = BASE_DIR / "data" / "silver" / "hai_test1"

CHECK_SENSOR = "P1_FT01"
TOLERANCE = 1e-6

spark = (
    SparkSession.builder
    .appName("IndustrialGuard_Validate_Gold")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    print("=" * 60)
    print("INDUSTRIALGUARD - VALIDATION GOLD")
    print("=" * 60)

    gold = spark.read.parquet(str(GOLD_DIR)).withColumn(
        "start_l", col("window_start").cast("long")
    ).withColumn(
        "end_l", col("window_end").cast("long")
    ).persist()

    silver = spark.read.parquet(str(SILVER_DIR))

    # ---------------------------------------------------
    print("\n1. VOLUMES ET FENETRES")
    n_windows = gold.count()
    print("Fenetres dans Gold :", n_windows)
    print("Colonnes Gold      :", len(gold.columns) - 2)

    sizes = [
        r["s"]
        for r in gold.select((col("end_l") - col("start_l")).alias("s")).distinct().collect()
    ]
    print("Tailles de fenetre (s) :", sizes)
    window_seconds = sizes[0] if len(sizes) == 1 else None

    duplicated = (
        gold.groupBy("window_start").count().filter(col("count") > 1).count()
    )
    print("Fenetres dupliquees :", duplicated)

    # ---------------------------------------------------
    print("\n2. COMPLETUDE DES FENETRES INTERIEURES")

    ts = silver.selectExpr(
        "min(timestamp) as t_min",
        "max(timestamp) as t_max",
        "cast(min(timestamp) as long) as first_l",
        "cast(max(timestamp) as long) as last_l",
    ).first()

    first_l, last_l = ts["first_l"], ts["last_l"]

    print("Donnees Silver :", ts["t_min"], "->", ts["t_max"])

    # fenetre entierement dans [first, last] (1 mesure par seconde)
    interior = gold.filter(
        (col("start_l") >= first_l) & (col("end_l") <= last_l + 1)
    )

    interior_count = interior.count()
    incomplete = (
        interior.filter(col("n_points") != window_seconds).count()
        if window_seconds
        else -1
    )

    print("Fenetres interieures          :", interior_count)
    print(f"Fenetres avec n_points != {window_seconds} :", incomplete)

    # ---------------------------------------------------
    print("\n3. RECALCUL D'UNE FENETRE DEPUIS SILVER")

    crosscheck_ok = False

    target = (
        interior.orderBy(col("attack_points").desc(), col("start_l"))
        .select("start_l", "end_l", "n_points", "attack_points", f"{CHECK_SENSOR}_mean")
        .first()
    )

    if target is not None:
        recomputed = (
            silver.filter(
                (col("timestamp").cast("long") >= target["start_l"])
                & (col("timestamp").cast("long") < target["end_l"])
            )
            .agg(
                count("*").alias("n"),
                spark_sum("label").alias("attacks"),
                avg(CHECK_SENSOR).alias("mean"),
            )
            .first()
        )

        mean_gold = target[f"{CHECK_SENSOR}_mean"]
        mean_diff = abs(mean_gold - recomputed["mean"])

        print("Fenetre testee (epoch)  :", target["start_l"], "->", target["end_l"])
        print("n_points      Gold/Silver :", target["n_points"], "/", recomputed["n"])
        print("attack_points Gold/Silver :", target["attack_points"], "/", recomputed["attacks"])
        print(f"{CHECK_SENSOR}_mean Gold/Silver :", mean_gold, "/", recomputed["mean"])
        print("Ecart absolu :", mean_diff)

        crosscheck_ok = (
            target["n_points"] == recomputed["n"]
            and target["attack_points"] == recomputed["attacks"]
            and mean_diff < TOLERANCE
        )

    # ---------------------------------------------------
    print("\n4. FENETRES CONTENANT UNE ATTAQUE")
    attack_windows = gold.filter(col("has_attack")).count()
    print("Fenetres avec attaque :", attack_windows, "/", n_windows)

    print("\n5. APERCU (5 fenetres avec le plus d'attaques)")
    (
        gold.select(
            "window_start", "window_end", "n_points", "attack_points",
            f"{CHECK_SENSOR}_mean", f"{CHECK_SENSOR}_std",
        )
        .orderBy(col("attack_points").desc(), "window_start")
        .show(5, truncate=False)
    )

    # ---------------------------------------------------
    print("6. BILAN")

    if (
        n_windows > 0
        and window_seconds is not None
        and duplicated == 0
        and interior_count > 0
        and incomplete == 0
        and crosscheck_ok
    ):
        print("VALIDATION GOLD : OK")
    else:
        print("VALIDATION GOLD : ECHEC")

    gold.unpersist()

finally:
    spark.stop()
    print("\nSession Spark arretee.")
