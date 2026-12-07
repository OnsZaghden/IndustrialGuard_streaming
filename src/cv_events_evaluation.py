from __future__ import annotations

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score, roc_auc_score

if __package__:
    from .pca_residual_model import PCAResidualDetector
else:
    from pca_residual_model import PCAResidualDetector

# ==================================================
# INDUSTRIALGUARD - VALIDATION CROISEE TEMPORELLE PAR EVENEMENTS
#
# Pourquoi : le test 70/15/15 ne contient qu'une seule vraie attaque
# (628 s) ; les metriques et le seuil en dependent trop.
#
# Principe :
#   - les attaques sont regroupees en EVENEMENTS (secondes consecutives)
#   - la timeline est coupee en K blocs ENTRE deux evenements : aucun
#     evenement n'est jamais coupe en deux
#   - chaque bloc sert une fois de test ; on s'entraine sur les autres,
#     en laissant un trou (--purge) autour du test, car les features
#     glissantes de 60 s empietent sur les lignes voisines
#   - le seuil est choisi sur des evenements d'entrainement mis de cote
#     (jamais sur le bloc de test)
#   - metriques par ligne ET par evenement
#
# Exemples :
#   python src/cv_events_evaluation.py
#   python src/cv_events_evaluation.py --folds 5
# ==================================================

BASE_DIR = Path(__file__).resolve().parents[1]

DATASET_PATH = BASE_DIR / "data" / "ml" / "hai_temporal_86"
OUTPUT_DIR = BASE_DIR / "data" / "models" / "cv_events"

EPISODE_GAP_SECONDS = 30  # alertes a moins de 30 s = meme episode


def parse_args():
    parser = argparse.ArgumentParser(description="IndustrialGuard - CV par evenements")
    parser.add_argument("--folds", type=int, default=5)
    parser.add_argument("--purge", type=int, default=120,
                        help="secondes ignorees autour d'un bloc (>= fenetre de 60 s)")
    parser.add_argument("--margin", type=int, default=60,
                        help="marge autour d'un evenement exclue du comptage des fausses alertes")
    parser.add_argument(
        "--max-false-alarms-per-hour",
        type=float,
        default=1.0,
        help="budget de fausses alertes (episodes) par heure pour choisir le seuil",
    )
    parser.add_argument("--smooth", type=int, default=1,
                        help="lissage causal du score sur N secondes (1 = aucun)")
    return parser.parse_args()


# ---------------------------------------------------------------
# Donnees
# ---------------------------------------------------------------
def load_dataset() -> pd.DataFrame:
    try:
        return pd.read_parquet(DATASET_PATH)
    except ImportError:
        # pyarrow absent : on lit via Spark comme les autres scripts du projet
        from pyspark.sql import SparkSession

        spark = SparkSession.builder.appName("IndustrialGuard_CV").getOrCreate()
        try:
            return spark.read.parquet(str(DATASET_PATH)).toPandas()
        finally:
            spark.stop()


def to_epoch_seconds(timestamps: pd.Series) -> np.ndarray:
    stamps = pd.to_datetime(timestamps, utc=True)
    return (stamps - pd.Timestamp("1970-01-01", tz="UTC")).dt.total_seconds().to_numpy().astype(np.int64)


def attack_events(ts: np.ndarray, y: np.ndarray) -> list[tuple[int, int]]:
    """Regroupe les secondes d'attaque consecutives en evenements (debut, fin)."""
    seconds = ts[y == 1]
    if len(seconds) == 0:
        return []

    events = []
    start = previous = int(seconds[0])
    for t in seconds[1:]:
        t = int(t)
        if t - previous > 1:
            events.append((start, previous))
            start = t
        previous = t
    events.append((start, previous))
    return events


# ---------------------------------------------------------------
# Decoupage en blocs, sans jamais couper un evenement
# ---------------------------------------------------------------
def midpoint(a_end: int, b_start: int) -> float:
    return (a_end + b_start) / 2


def make_folds(events, ts, n_folds):
    """Groupes d'evenements consecutifs + bornes situees entre deux evenements."""
    groups = [list(g) for g in np.array_split(np.arange(len(events)), n_folds)]
    groups = [g for g in groups if len(g)]

    cuts = [
        midpoint(events[groups[i][-1]][1], events[groups[i + 1][0]][0])
        for i in range(len(groups) - 1)
    ]
    fold_of_row = np.searchsorted(np.array(cuts), ts, side="right")
    return groups, fold_of_row


def event_region(events, index):
    """Zone de la timeline 'appartenant' a l'evenement (entre ses voisins)."""
    start = -np.inf if index == 0 else midpoint(events[index - 1][1], events[index][0])
    end = np.inf if index == len(events) - 1 else midpoint(events[index][1], events[index + 1][0])
    return start, end


def near_any(ts, regions, purge):
    mask = np.zeros(len(ts), dtype=bool)
    for lo, hi in regions:
        mask |= (ts >= lo - purge) & (ts <= hi + purge)
    return mask


def inside_any(ts, regions):
    mask = np.zeros(len(ts), dtype=bool)
    for lo, hi in regions:
        mask |= (ts >= lo) & (ts < hi)
    return mask


# ---------------------------------------------------------------
# Metriques
# ---------------------------------------------------------------
def smooth_scores(p: np.ndarray, window: int, ts: np.ndarray) -> np.ndarray:
    if window <= 1:
        return p

    smoothed = np.empty_like(p, dtype=float)
    boundaries = np.r_[0, np.flatnonzero(np.diff(ts) != 1) + 1, len(ts)]
    for start, end in zip(boundaries[:-1], boundaries[1:]):
        smoothed[start:end] = (
            pd.Series(p[start:end])
            .rolling(window, min_periods=1)
            .mean()
            .to_numpy()
        )
    return smoothed


def episodes(alert_ts: np.ndarray) -> int:
    if len(alert_ts) == 0:
        return 0
    return 1 + int((np.diff(np.sort(alert_ts)) > EPISODE_GAP_SECONDS).sum())


def select_operating_threshold(ts, y, scores, validation_events, margin, max_rate):
    """Maximise validation-event recall within the false-alarm episode budget."""
    clear = np.ones(len(ts), dtype=bool)
    for start, end in validation_events:
        clear &= ~((ts >= start - margin) & (ts <= end + margin))

    hours = clear.sum() / 3600
    if hours <= 0:
        raise ValueError("Aucune periode normale disponible pour calibrer le seuil.")

    candidates = np.unique(
        np.quantile(scores, np.linspace(0.0, 1.0, 501))
    )
    candidates = np.append(candidates, np.nextafter(scores.max(), np.inf))

    best = None
    for threshold in candidates:
        predicted = scores >= threshold
        false_alarm_ts = ts[predicted & clear & (y == 0)]
        false_alarms_per_hour = episodes(false_alarm_ts) / hours
        if false_alarms_per_hour > max_rate:
            continue

        detected = sum(
            bool(np.any(predicted & (ts >= start) & (ts <= end)))
            for start, end in validation_events
        )
        false_alarm_points = int((predicted & clear & (y == 0)).sum())
        candidate = (
            detected,
            -false_alarms_per_hour,
            -false_alarm_points,
            float(threshold),
        )
        if best is None or candidate[:3] > best[:3]:
            best = candidate

    if best is None:
        raise RuntimeError("Impossible de trouver un seuil sous le budget demande.")

    threshold = best[3]
    return {
        "threshold": threshold,
        "events_detected": best[0],
        "false_alarms_per_hour": -best[1],
        "false_alarm_points": -best[2],
        "normal_hours": hours,
    }


def evaluate_fold(ts, y, p, thr, fold_events, margin):
    pred = p >= thr
    tp = int((pred & (y == 1)).sum())
    fp = int((pred & (y == 0)).sum())
    fn = int((~pred & (y == 1)).sum())
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0

    alert_ts = ts[pred]

    detected, delays = 0, []
    for start, end in fold_events:
        hits = alert_ts[(alert_ts >= start) & (alert_ts <= end)]
        if len(hits):
            detected += 1
            delays.append(int(hits.min() - start))

    clear = np.ones(len(ts), dtype=bool)
    for start, end in fold_events:
        clear &= ~((ts >= start - margin) & (ts <= end + margin))

    false_alert_ts = ts[pred & clear]
    hours = clear.sum() / 3600
    n_episodes = episodes(false_alert_ts)

    return {
        "threshold": thr,
        "roc_auc": float(roc_auc_score(y, p)) if len(np.unique(y)) == 2 else float("nan"),
        "pr_auc": float(average_precision_score(y, p)) if y.sum() else float("nan"),
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "events": len(fold_events),
        "events_detected": detected,
        "delays": delays,
        "false_alarm_episodes": n_episodes,
        "false_alarms_per_hour": n_episodes / hours if hours else float("nan"),
    }


# ---------------------------------------------------------------
# Programme principal
# ---------------------------------------------------------------
def run_feature_set(name, X_all, y, ts, events, groups, fold_of_row, args):
    results = []
    oof = np.full(len(y), np.nan)

    for k, group in enumerate(groups):
        test_rows = fold_of_row == k
        test_events = [events[i] for i in group]

        lo, hi = ts[test_rows].min(), ts[test_rows].max()
        pool = ~near_any(ts, [(lo, hi)], args.purge)  # tout sauf test + trou

        # Evenements d'entrainement ; 1 sur 4 mis de cote pour choisir le seuil
        train_event_ids = [i for i in range(len(events)) if i not in group]
        held_out = [e for pos, e in enumerate(train_event_ids) if pos % 4 == 3]
        if not held_out:
            held_out = [train_event_ids[-1]]

        val_regions = [event_region(events, i) for i in held_out]
        val_rows = pool & inside_any(ts, val_regions)
        inner_train = pool & ~near_any(ts, val_regions, args.purge)

        normal_train = inner_train & (y == 0)
        if not normal_train.any():
            raise ValueError(f"Aucune ligne normale pour l'entrainement du bloc {k + 1}.")

        model = PCAResidualDetector(n_components=0.95).fit(X_all[normal_train])
        train_rows = normal_train

        def anomaly_score(rows):
            return model.score_samples(X_all[rows])

        p_val = smooth_scores(anomaly_score(val_rows), args.smooth, ts[val_rows])
        validation = select_operating_threshold(
            ts[val_rows],
            y[val_rows],
            p_val,
            [events[i] for i in held_out],
            args.margin,
            args.max_false_alarms_per_hour,
        )
        threshold = validation["threshold"]

        p_test = smooth_scores(anomaly_score(test_rows), args.smooth, ts[test_rows])
        oof[test_rows] = p_test

        result = evaluate_fold(ts[test_rows], y[test_rows], p_test, threshold,
                               test_events, args.margin)
        result["fold"] = k + 1
        result["train_rows"] = int(train_rows.sum())
        result["train_events"] = 0
        result["available_train_events"] = len(train_event_ids) - len(held_out)
        result["normal_only_training"] = True
        result["threshold_events"] = len(held_out)
        result["validation_events_detected"] = validation["events_detected"]
        result["validation_false_alarms_per_hour"] = validation["false_alarms_per_hour"]
        result["validation_false_alarm_points"] = validation["false_alarm_points"]
        result["validation_normal_hours"] = validation["normal_hours"]
        results.append(result)

        print(f"  [{name}] bloc {k + 1}/{len(groups)} : "
              f"seuil {threshold:.3f}  "
              f"validation {validation['events_detected']}/{len(held_out)} evenements, "
              f"{validation['false_alarms_per_hour']:.2f} fa/h  "
              f"AUC {result['roc_auc']:.3f}  "
              f"PR-AUC {result['pr_auc']:.3f}  evenements "
              f"{result['events_detected']}/{result['events']}", flush=True)

    return results, oof


def mean_std(values):
    values = np.array([v for v in values if not np.isnan(v)])
    return (float(values.mean()), float(values.std())) if len(values) else (float("nan"), float("nan"))


def print_report(name, results):
    print(f"\n{'=' * 78}\nJEU DE FEATURES : {name}\n{'=' * 78}")
    print(" bloc | seuil | ROC-AUC | PR-AUC | precision | rappel |   F1  | evenements | delai med. | fausses alertes/h")
    for r in results:
        delay = f"{int(np.median(r['delays']))} s" if r["delays"] else "-"
        print(f" {r['fold']:4d} | {r['threshold']:.2f}  | {r['roc_auc']:7.3f} | {r['pr_auc']:6.3f} | "
              f"{r['precision']:9.3f} | {r['recall']:6.3f} | {r['f1']:.3f} | "
              f"{r['events_detected']:5d}/{r['events']:<4d} | {delay:>10s} | {r['false_alarms_per_hour']:8.1f}")

    print("-" * 78)
    for label, key in [("ROC-AUC", "roc_auc"), ("PR-AUC", "pr_auc"),
                       ("precision", "precision"), ("rappel", "recall"), ("F1", "f1")]:
        m, s = mean_std([r[key] for r in results])
        print(f" {label:10s} moyenne {m:.3f}  (ecart-type entre blocs {s:.3f})")

    detected = sum(r["events_detected"] for r in results)
    total = sum(r["events"] for r in results)
    all_delays = [d for r in results for d in r["delays"]]
    fa_m, _ = mean_std([r["false_alarms_per_hour"] for r in results])
    print(f" evenements detectes : {detected} / {total}")
    if all_delays:
        print(f" delai median de detection : {int(np.median(all_delays))} s")
    print(f" fausses alertes (episodes) par heure : {fa_m:.1f} en moyenne")


def main():
    args = parse_args()

    print("=" * 78)
    print("INDUSTRIALGUARD - VALIDATION CROISEE TEMPORELLE PAR EVENEMENTS")
    print("=" * 78)

    df = load_dataset().sort_values("timestamp").reset_index(drop=True)
    ts = to_epoch_seconds(df["timestamp"])
    y = df["label"].to_numpy().astype(int)

    feature_columns = [c for c in df.columns if c not in ("timestamp", "label")]
    X_all = np.nan_to_num(df[feature_columns].to_numpy(dtype=np.float32))
    events = attack_events(ts, y)
    if len(events) < args.folds:
        raise SystemExit(f"Pas assez d'evenements ({len(events)}) pour {args.folds} blocs.")

    groups, fold_of_row = make_folds(events, ts, args.folds)
    t0 = ts.min()

    print(f"Lignes : {len(df)}   features : {len(feature_columns)}   evenements : {len(events)}")
    print("Modele : PCA normal-only")
    print(f"Lissage du score : {args.smooth} s   trou autour du test : {args.purge} s")
    print(f"Budget de calibration : {args.max_false_alarms_per_hour:g} fausses alertes/h\n")
    print(" bloc | debut (min) | fin (min) | lignes | lignes d'attaque | evenements")
    for k, group in enumerate(groups):
        rows = fold_of_row == k
        print(f" {k + 1:4d} | {(ts[rows].min() - t0) / 60:11.1f} | {(ts[rows].max() - t0) / 60:9.1f} | "
              f"{rows.sum():6d} | {int(y[rows].sum()):16d} | {len(group):5d}")
    print()

    feature_set_name = "516 features"
    results, oof = run_feature_set(
        feature_set_name, X_all, y, ts, events, groups, fold_of_row, args
    )
    print_report(feature_set_name, results)

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    report = {
        "folds": args.folds,
        "purge_seconds": args.purge,
        "smooth_seconds": args.smooth,
        "max_false_alarms_per_hour": args.max_false_alarms_per_hour,
        "events": [{"start": int(s), "end": int(e)} for s, e in events],
        "results": {
            feature_set_name: [
                {k: (v if not isinstance(v, np.generic) else v.item()) for k, v in r.items()}
                for r in results
            ]
        },
        "model": "pca-residual",
    }
    report_name = "cv_report_pca_residual.json"
    (OUTPUT_DIR / report_name).write_text(json.dumps(report, indent=2), encoding="utf-8")

    oof_df = pd.DataFrame({"epoch": ts, "label": y, "fold": fold_of_row + 1})
    oof_df["score_516"] = oof
    oof_name = "oof_predictions_pca_residual.csv"
    oof_df.to_csv(OUTPUT_DIR / oof_name, index=False)

    print(f"\nRapport : {OUTPUT_DIR / report_name}")
    print(f"Scores hors-echantillon : {OUTPUT_DIR / oof_name}")


if __name__ == "__main__":
    main()