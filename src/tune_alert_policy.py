from __future__ import annotations

import argparse
import json
from pathlib import Path

import joblib
import numpy as np
import pandas as pd

if __package__:
    from .alert_policy import (
        apply_persistence,
        calibrate_by_blocks,
        evaluate_policy,
    )
    from .cv_events_evaluation import attack_events, smooth_scores, to_epoch_seconds
    from .train_pca_residual_detector import (
        CALIBRATION_PATH,
        FEATURE_COLUMNS,
        TEST_DATA_PATH,
        TEST_LABEL_PATH,
        load_normal_features,
        load_test_data,
    )
else:
    from alert_policy import apply_persistence, calibrate_by_blocks, evaluate_policy
    from cv_events_evaluation import attack_events, smooth_scores, to_epoch_seconds
    from train_pca_residual_detector import (
        CALIBRATION_PATH,
        FEATURE_COLUMNS,
        TEST_DATA_PATH,
        TEST_LABEL_PATH,
        load_normal_features,
        load_test_data,
    )

# ==================================================
# INDUSTRIALGUARD - AJUSTEMENT DE LA POLITIQUE D'ALERTE (PCA)
#
# Le modele PCA n'est PAS reentraine. On cherche seulement
#   lissage x persistance -> seuil
# - le seuil est calibre sur hai-train4 (normal) par BLOCS de N heures
# - la selection de la politique se fait sur test1
#
#   python src/tune_alert_policy.py
# ==================================================

BASE_DIR = Path(__file__).resolve().parents[1]
MODEL_DIR = BASE_DIR / "data" / "models" / "hai_pca_residual"
MODEL_PATH = MODEL_DIR / "model.joblib"
CACHE_PATH = MODEL_DIR / "scores_cache.npz"
REPORT_PATH = MODEL_DIR / "alert_policy_report.json"
POLICY_PATH = MODEL_DIR / "alert_policy.json"


def parse_args():
    p = argparse.ArgumentParser(description="Ajuste lissage, persistance et seuil du PCA.")
    p.add_argument("--smooth-grid", type=int, nargs="+", default=[1, 5, 10, 20])
    p.add_argument("--persist-grid", type=int, nargs="+", default=[1, 5, 10, 20, 30])
    p.add_argument("--block-hours", type=float, default=6.0)
    p.add_argument("--block-stat", choices=["max", "p90"], default="max")
    p.add_argument("--max-false-alarms-per-hour", type=float, default=0.5)
    p.add_argument("--max-alert-seconds-per-hour", type=float, default=60.0)
    p.add_argument("--margin", type=int, default=120)
    p.add_argument("--refresh", action="store_true", help="recalcule les scores (sinon cache)")
    return p.parse_args()


def score_in_chunks(detector, X: np.ndarray, size: int = 20000) -> np.ndarray:
    return np.concatenate(
        [detector.score_samples(X[i : i + size]) for i in range(0, len(X), size)]
    )


def load_or_compute_scores(bundle: dict, refresh: bool) -> dict:
    if CACHE_PATH.exists() and not refresh:
        cache = np.load(CACHE_PATH)
        return {key: cache[key] for key in cache.files}

    detector = bundle["detector"]
    X, stamps = load_normal_features(CALIBRATION_PATH, 1)
    out = {
        "train4_ts": to_epoch_seconds(pd.Series(stamps)),
        "train4_score": score_in_chunks(detector, X),
    }
    del X
    X1, y1, ts1 = load_test_data(TEST_DATA_PATH, TEST_LABEL_PATH)
    out.update(test1_ts=ts1, test1_y=y1, test1_score=score_in_chunks(detector, X1))
    del X1
    np.savez_compressed(CACHE_PATH, **out)
    return out


def run_policy(ts, y, score, smooth, persist, threshold, margin):
    smoothed = smooth_scores(score, smooth, ts)
    alert = apply_persistence(smoothed >= threshold, ts, persist)
    return evaluate_policy(ts, y, alert, attack_events(ts, y), margin)


def main():
    args = parse_args()
    if not MODEL_PATH.exists():
        raise SystemExit(f"Modele introuvable : {MODEL_PATH} (lancez train_pca_residual_detector.py)")
    bundle = joblib.load(MODEL_PATH)
    if bundle["feature_cols"] != FEATURE_COLUMNS:
        raise SystemExit("Features du modele differentes du schema courant.")

    data = load_or_compute_scores(bundle, args.refresh)
    ts4, s4 = data["train4_ts"], data["train4_score"]
    zero4 = np.zeros(len(ts4), dtype=np.int8)

    results = []
    for smooth in args.smooth_grid:
        smoothed4 = smooth_scores(s4, smooth, ts4)
        for persist in args.persist_grid:
            row = {"smooth": smooth, "persist": persist}
            try:
                cal = calibrate_by_blocks(
                    ts4, smoothed4, persist,
                    args.max_false_alarms_per_hour,
                    args.max_alert_seconds_per_hour,
                    args.block_hours, args.block_stat,
                )
            except RuntimeError as exc:
                row.update(calibrated=False, error=str(exc))
                results.append(row)
                print(f"smooth={smooth:>2} persist={persist:>2} : calibration impossible")
                continue
            thr = cal["threshold"]
            row.update(
                calibrated=True,
                threshold=thr,
                calibration=cal,
                train4=run_policy(ts4, zero4, s4, smooth, persist, thr, args.margin),
                test1=run_policy(data["test1_ts"], data["test1_y"], data["test1_score"],
                                 smooth, persist, thr, args.margin),
            )
            results.append(row)

    # Reference : politique actuelle (aucun lissage, aucune persistance, seuil d'origine)
    base_thr = float(bundle["threshold"])
    baseline = {
        "threshold": base_thr,
        "test1": run_policy(data["test1_ts"], data["test1_y"], data["test1_score"], 1, 1, base_thr, args.margin),
    }

    def line(label, r):
        t1 = r["test1"]
        return (
            f"{label:<14} thr={r['threshold']:.4f} | "
            f"test1 {t1['events_detected']:>2}/{t1['events']} FA={t1['false_alarms_per_hour']:.2f}/h "
            f"alerte={100 * t1['alert_fraction_clear']:.2f}%"
        )

    print("=" * 110)
    print(line("ACTUEL", baseline))
    print("-" * 110)
    ok = [r for r in results if r["calibrated"]]
    for r in ok:
        print(line(f"s={r['smooth']} p={r['persist']}", r))

    selected = None
    if ok:
        # Selection sur test1 uniquement : plus d'evenements, puis moins de fausses alertes.
        selected = max(
            ok,
            key=lambda r: (
                r["test1"]["events_detected"],
                -r["test1"]["false_alarms_per_hour"],
                -r["persist"],
            ),
        )
        print("=" * 110)
        print(line(f"CHOISI s={selected['smooth']} p={selected['persist']}", selected))

    REPORT_PATH.write_text(
        json.dumps({"baseline": baseline, "grid": results, "args": vars(args)}, indent=2),
        encoding="utf-8",
    )
    if selected:
        POLICY_PATH.write_text(
            json.dumps(
                {
                    "smooth_seconds": selected["smooth"],
                    "persist_seconds": selected["persist"],
                    "threshold": selected["threshold"],
                    "calibration_file": CALIBRATION_PATH.name,
                    "block_hours": args.block_hours,
                    "block_stat": args.block_stat,
                    "selected_on": "hai-test1",
                },
                indent=2,
            ),
            encoding="utf-8",
        )
        print(f"Politique : {POLICY_PATH}")
    print(f"Rapport   : {REPORT_PATH}")


if __name__ == "__main__":
    main()
