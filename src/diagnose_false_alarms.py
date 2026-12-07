from __future__ import annotations

import argparse
from pathlib import Path

import joblib
import numpy as np
import pandas as pd

if __package__:
    from .alert_policy import clear_mask
    from .cv_events_evaluation import attack_events
    from .train_pca_residual_detector import (
        SENSORS,
        TEST_DATA_PATH,
        TEST_LABEL_PATH,
        load_test_data,
    )
else:
    from alert_policy import clear_mask
    from cv_events_evaluation import attack_events
    from train_pca_residual_detector import (
        SENSORS,
        TEST_DATA_PATH,
        TEST_LABEL_PATH,
        load_test_data,
    )

# ==================================================
# INDUSTRIALGUARD - QUELS CAPTEURS CAUSENT LES FAUSSES ALERTES ?
#
# Pour les fenetres normales (hors attaque + marge) dont le score depasse
# le seuil, on mesure la part de l'erreur de reconstruction portee par
# chaque capteur (somme sur ses 6 features : valeur, diff, mean, std, min, max).
#
#   python src/diagnose_false_alarms.py
# ==================================================

BASE_DIR = Path(__file__).resolve().parents[1]
MODEL_PATH = BASE_DIR / "data" / "models" / "hai_pca_residual" / "model.joblib"


def per_feature_error(detector, X: np.ndarray) -> np.ndarray:
    scaled = detector.scaler_.transform(np.asarray(X, dtype=np.float64))
    reconstructed = detector.pca_.inverse_transform(detector.pca_.transform(scaled))
    return np.square(scaled - reconstructed)


def main():
    argparse.ArgumentParser(description=__doc__).parse_args()
    bundle = joblib.load(MODEL_PATH)
    detector, threshold = bundle["detector"], float(bundle["threshold"])

    X, y, ts = load_test_data(TEST_DATA_PATH, TEST_LABEL_PATH)
    scores = detector.score_samples(X)
    clear = clear_mask(ts, attack_events(ts, y), 120)
    false_alert = (scores >= threshold) & clear
    print(f"Fenetres en fausse alerte (test1) : {int(false_alert.sum())}")
    if not false_alert.any():
        return

    err_alert = per_feature_error(detector, X[false_alert]).mean(axis=0)
    err_normal = per_feature_error(detector, X[clear & ~false_alert][::20]).mean(axis=0)

    n = len(SENSORS)  # 6 blocs de n features : valeur, diff, mean, std, min, max
    by_sensor = lambda e: e.reshape(6, n).sum(axis=0)
    share_alert = by_sensor(err_alert) / by_sensor(err_alert).sum()
    ratio = by_sensor(err_alert) / np.maximum(by_sensor(err_normal), 1e-12)

    table = pd.DataFrame(
        {"capteur": SENSORS, "part_erreur_alerte_%": 100 * share_alert, "x_vs_normal": ratio}
    ).sort_values("part_erreur_alerte_%", ascending=False)
    print(table.head(15).to_string(index=False, float_format=lambda v: f"{v:.2f}"))
    top5 = table["part_erreur_alerte_%"].head(5).sum()
    print(f"\nLes 5 premiers capteurs portent {top5:.1f} % de l'erreur des fausses alertes.")


if __name__ == "__main__":
    main()
