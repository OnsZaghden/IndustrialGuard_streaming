import argparse
import json

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from detection_common import (
    ALERTS_DIR,
    PCA_METADATA_FILE,
    SILVER_DIR,
    WINDOW_SECONDS,
)

# ==================================================
# INDUSTRIALGUARD - EVALUATION DU DETECTEUR
#
# Evalue UNIQUEMENT la periode de test (apres la periode
# d'apprentissage), en excluant les fenetres incompletes et
# les fenetres "ambigues" (proches d'une attaque).
#
# Niveau 1 - fenetres : precision, rappel, F1, AUC
# Niveau 2 - evenements : chaque attaque est-elle detectee, et en
#            combien de temps ? Combien de fausses alertes par heure ?
# ==================================================


def parse_args():
    parser = argparse.ArgumentParser(description="IndustrialGuard - evaluation")
    return parser.parse_args()


def roc_auc(scores, labels):
    """AUC-ROC par la statistique de Mann-Whitney (gestion des egalites)."""
    pairs = sorted(zip(scores, labels))
    n_pos = sum(1 for _, y in pairs if y)
    n_neg = len(pairs) - n_pos
    if n_pos == 0 or n_neg == 0:
        return float("nan")

    rank_sum = 0.0
    i = 0
    while i < len(pairs):
        j = i
        while j + 1 < len(pairs) and pairs[j + 1][0] == pairs[i][0]:
            j += 1
        average_rank = (i + j) / 2 + 1
        rank_sum += average_rank * sum(1 for k in range(i, j + 1) if pairs[k][1])
        i = j + 1

    return (rank_sum - n_pos * (n_pos + 1) / 2) / (n_pos * n_neg)


def average_precision(scores, labels):
    """Precision moyenne (aire sous la courbe precision-rappel)."""
    pairs = sorted(zip(scores, labels), key=lambda p: -p[0])
    n_pos = sum(1 for _, y in pairs if y)
    if n_pos == 0:
        return float("nan")

    hits = 0
    total = 0.0
    for rank, (_, y) in enumerate(pairs, start=1):
        if y:
            hits += 1
            total += hits / rank
    return total / n_pos


def confusion(rows, flag):
    tp = sum(1 for r in rows if flag(r) and r["attack"])
    fp = sum(1 for r in rows if flag(r) and not r["attack"])
    fn = sum(1 for r in rows if not flag(r) and r["attack"])
    tn = sum(1 for r in rows if not flag(r) and not r["attack"])
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    fpr = fp / (fp + tn) if fp + tn else 0.0
    return tp, fp, fn, tn, precision, recall, f1, fpr


def attack_events(silver):
    """Regroupe les secondes d'attaque consecutives en evenements."""
    seconds = [
        r["t"]
        for r in silver.filter(col("label") == 1)
        .select(col("timestamp").cast("long").alias("t"))
        .orderBy("t")
        .collect()
    ]
    if not seconds:
        return []

    events = []
    start = previous = seconds[0]
    for t in seconds[1:]:
        if t - previous > 1:
            events.append((start, previous))
            start = t
        previous = t
    events.append((start, previous))
    return events


def merge_episodes(windows):
    """Fusionne les fenetres d'alerte qui se chevauchent en 'episodes'."""
    episodes = 0
    current_end = None
    for start, end in sorted(windows):
        if current_end is None or start >= current_end:
            episodes += 1
            current_end = end
        else:
            current_end = max(current_end, end)
    return episodes


def main():
    parse_args()

    if not PCA_METADATA_FILE.exists():
        raise FileNotFoundError(f"Metadonnees PCA introuvables : {PCA_METADATA_FILE}")
    meta = json.loads(PCA_METADATA_FILE.read_text(encoding="utf-8"))
    train_end = meta.get("train_end", 0)
    margin = meta.get("margin_seconds", WINDOW_SECONDS)

    print("=" * 60)
    print("INDUSTRIALGUARD - EVALUATION DU DETECTEUR")
    print("=" * 60)

    spark = (
        SparkSession.builder
        .appName("IndustrialGuard_Evaluate_Detection")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    try:
        alerts = spark.read.parquet(str(ALERTS_DIR))
        score_column = (
            "smoothed_score"
            if "smoothed_score" in alerts.columns
            else "score"
        )

        windows = [
            {
                "start": r["s"],
                "end": r["e"],
                "attack": bool(r["has_attack"]),
                "score": float(r["model_score"]),
                "alert": bool(r["is_alert"]),
            }
            for r in alerts.filter(col("n_points") == WINDOW_SECONDS)
            .select(
                col("window_start").cast("long").alias("s"),
                col("window_end").cast("long").alias("e"),
                "has_attack",
                col(score_column).alias("model_score"),
                "is_alert",
            )
            .collect()
        ]

        events = attack_events(spark.read.parquet(str(SILVER_DIR)))
    finally:
        spark.stop()

    # Fenetres ambigues : sans attaque, mais proches d'une fenetre d'attaque
    attack_spans = [(w["start"], w["end"]) for w in windows if w["attack"]]
    for w in windows:
        w["ambiguous"] = (not w["attack"]) and any(
            w["start"] < a_end + margin and w["end"] > a_start - margin
            for a_start, a_end in attack_spans
        )

    test = [w for w in windows if w["start"] >= train_end and not w["ambiguous"]]

    print(f"Seuil PCA utilise : {meta['threshold']:.6g}")
    print(
        "Budget de calibration cible : "
        f"{meta.get('calibration', {}).get('false_alarms_per_hour', meta.get('max_false_alarms_per_hour', 0.0)):.2f} fa/h"
    )
    print("Fenetres de test evaluees :", len(test))
    print("  dont fenetres d'attaque :", sum(1 for w in test if w["attack"]))
    print("  ambigues exclues        :",
          sum(1 for w in windows if w["start"] >= train_end and w["ambiguous"]))

    if not test or not any(w["attack"] for w in test):
        print("Pas assez de donnees de test (aucune attaque).")
        return

    prevalence = sum(1 for w in test if w["attack"]) / len(test)
    scores = [w["score"] for w in test]
    labels = [w["attack"] for w in test]

    # ---------------- Niveau 1 : fenetres ----------------
    print("\n" + "-" * 60)
    print("NIVEAU 1 - FENETRES (periode de test)")
    print("-" * 60)

    print(f"Prevalence des attaques : {prevalence:.3f}  (reference d'un hasard)")
    print(f"AUC-ROC                 : {roc_auc(scores, labels):.3f}  (0.5 = hasard)")
    print(f"Precision moyenne (AP)  : {average_precision(scores, labels):.3f}"
          f"  (hasard = {prevalence:.3f})")

    tp, fp, fn, tn, p, r, f1, fpr = confusion(test, lambda w: w["alert"])
    print("\nAu seuil utilise par le streaming :")
    print(f"  TP={tp}  FP={fp}  FN={fn}  TN={tn}")
    print(f"  precision={p:.3f}  rappel={r:.3f}  F1={f1:.3f}  taux de fausses alertes={fpr:.3f}")

    # ---------------- Niveau 2 : evenements ----------------
    print("\n" + "-" * 60)
    print("NIVEAU 2 - EVENEMENTS D'ATTAQUE (periode de test)")
    print("-" * 60)

    first_second = min(w["start"] for w in windows)
    test_events = [(a, b) for a, b in events if a >= train_end]
    detected = 0
    delays = []

    print("  debut (min)  duree   detectee   delai")
    for start, end in test_events:
        hits = [
            w for w in windows
            if w["attack"] and w["alert"]
            and w["start"] < end + 1 and w["end"] > start
        ]
        if hits:
            detected += 1
            delay = min(w["end"] for w in hits) - start
            delays.append(delay)
            verdict = f"oui    {delay:4d} s"
        else:
            verdict = "non      -"
        print(f"  {(start - first_second) / 60:9.1f}  {end - start + 1:5d} s   {verdict}")

    print(f"\nEvenements detectes : {detected} / {len(test_events)}")
    if delays:
        delays.sort()
        print(f"Delai median de detection : {delays[len(delays) // 2]} s "
              "(fin de la premiere fenetre en alerte)")

    false_alarm_windows = [
        (w["start"], w["end"]) for w in test if w["alert"] and not w["attack"]
    ]
    span_hours = (max(w["end"] for w in test) - min(w["start"] for w in test)) / 3600
    episodes = merge_episodes(false_alarm_windows)

    print(f"Fausses alertes : {len(false_alarm_windows)} fenetres, "
          f"{episodes} episodes, soit {episodes / span_hours:.1f} par heure")


if __name__ == "__main__":
    main()
