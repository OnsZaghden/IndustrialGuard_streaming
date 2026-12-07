import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from detection_common import PCA_METADATA_FILE, SILVER_DIR, WINDOW_SECONDS
from evaluate_detection import (
    roc_auc,
    average_precision,
    confusion,
    attack_events,
    merge_episodes,
)

BASE_DIR = Path(__file__).resolve().parents[1]
ALERTS_DIR = BASE_DIR / "data" / "alerts" / "hai_test1_alerts_0155_replay"
THRESHOLD = 0.155


def main():
    if not ALERTS_DIR.exists():
        raise FileNotFoundError(f"Alertes introuvables : {ALERTS_DIR}")

    meta = json.loads(PCA_METADATA_FILE.read_text(encoding="utf-8"))
    train_end = int(meta.get("train_end", 0))
    margin = int(meta.get("margin_seconds", WINDOW_SECONDS))

    print("=" * 65)
    print("INDUSTRIALGUARD - EVALUATION DU REPLAY")
    print("=" * 65)
    print("Seuil opérationnel :", THRESHOLD)
    print("Conversion des timestamps : Spark vers secondes Unix")

    spark = (
        SparkSession.builder
        .appName("IndustrialGuard_Evaluate_Replay_0155")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    try:
        alerts_spark = spark.read.parquet(str(ALERTS_DIR))

        score_column = (
            "smoothed_score"
            if "smoothed_score" in alerts_spark.columns
            else "score"
        )

        rows = (
            alerts_spark
            .filter(col("n_points") == WINDOW_SECONDS)
            .select(
                col("window_start").cast("long").alias("start"),
                col("window_end").cast("long").alias("end"),
                "has_attack",
                col(score_column).alias("score"),
                "is_alert",
            )
            .collect()
        )

        windows = [
            {
                "start": int(r["start"]),
                "end": int(r["end"]),
                "attack": bool(r["has_attack"]),
                "score": float(r["score"]),
                "alert": bool(r["is_alert"]),
            }
            for r in rows
        ]

        silver = spark.read.parquet(str(SILVER_DIR))
        events = attack_events(silver)

    finally:
        spark.stop()

    # Fenêtres ambiguës proches d'une attaque.
    attack_spans = [
        (w["start"], w["end"])
        for w in windows if w["attack"]
    ]

    for w in windows:
        w["ambiguous"] = (not w["attack"]) and any(
            w["start"] < attack_end + margin
            and w["end"] > attack_start - margin
            for attack_start, attack_end in attack_spans
        )

    test = [
        w for w in windows
        if w["start"] >= train_end and not w["ambiguous"]
    ]

    print("\nFenêtres complètes :", len(windows))
    print("Fenêtres de test évaluées :", len(test))
    print("Fenêtres d'attaque :", sum(w["attack"] for w in test))
    print("Fenêtres ambiguës exclues :", sum(
        w["start"] >= train_end and w["ambiguous"] for w in windows
    ))

    if not test or not any(w["attack"] for w in test):
        print("Évaluation impossible : aucune attaque dans le test.")
        return

    labels = [w["attack"] for w in test]
    scores = [w["score"] for w in test]
    prevalence = sum(labels) / len(labels)

    print("\n--- NIVEAU 1 : FENÊTRES ---")
    print(f"Prévalence : {prevalence:.3f}")
    print(f"AUC-ROC : {roc_auc(scores, labels):.3f}")
    print(f"Average Precision : {average_precision(scores, labels):.3f}")

    tp, fp, fn, tn, precision, recall, f1, fpr = confusion(
        test, lambda w: w["alert"]
    )

    print("\nSeuil opérationnel :", THRESHOLD)
    print(f"TP={tp} FP={fp} FN={fn} TN={tn}")
    print(
        f"Precision={precision:.3f} "
        f"Rappel={recall:.3f} "
        f"F1={f1:.3f} "
        f"FPR={fpr:.3f}"
    )

    print("\n--- NIVEAU 2 : ÉVÉNEMENTS ---")
    test_events = [(a, b) for a, b in events if a >= train_end]

    detected = 0
    delays = []

    for start, end in test_events:
        hits = [
            w for w in windows
            if w["attack"] and w["alert"]
            and w["start"] < end + 1
            and w["end"] > start
        ]

        if hits:
            detected += 1
            delays.append(min(w["end"] for w in hits) - start)

    print(f"Événements détectés : {detected}/{len(test_events)}")

    if delays:
        delays.sort()
        print("Délai médian :", delays[len(delays) // 2], "secondes")

    false_windows = [
        (w["start"], w["end"])
        for w in test if w["alert"] and not w["attack"]
    ]

    span_hours = (
        max(w["end"] for w in test) - min(w["start"] for w in test)
    ) / 3600

    episodes = merge_episodes(false_windows)

    print(
        f"Fausses alertes : {len(false_windows)} fenêtres, "
        f"{episodes} épisodes, "
        f"{episodes / span_hours:.1f} par heure"
        if span_hours > 0 else "Durée de test invalide."
    )


if __name__ == "__main__":
    main()
