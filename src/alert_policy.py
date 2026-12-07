from __future__ import annotations

import numpy as np

if __package__:
    from .cv_events_evaluation import episodes
else:
    from cv_events_evaluation import episodes

# ==================================================
# INDUSTRIALGUARD - POLITIQUE D'ALERTE (post-traitement du score)
#
# score -> lissage causal -> seuil -> persistance -> episodes
#
# Tout est causal (aucune information du futur) : le meme traitement
# peut donc etre rejoue en streaming.
# ==================================================


def run_lengths(mask: np.ndarray, ts: np.ndarray) -> np.ndarray:
    """Pour chaque seconde, nombre de secondes consecutives a True qui se
    terminent ici (0 si mask est False). Une rupture de temps remet a zero."""
    n = len(mask)
    if n == 0:
        return np.zeros(0, dtype=np.int64)
    mask = np.asarray(mask, dtype=bool)
    previous_true = np.r_[False, mask[:-1]]
    time_break = np.r_[True, np.diff(ts) != 1]
    run_start = mask & (~previous_true | time_break)
    positions = np.arange(n)
    last_start = np.maximum.accumulate(np.where(run_start, positions, 0))
    runs = positions - last_start + 1
    runs[~mask] = 0
    return runs


def apply_persistence(raw_alert: np.ndarray, ts: np.ndarray, min_seconds: int) -> np.ndarray:
    """N'alerte que si le score depasse le seuil pendant min_seconds de suite."""
    if min_seconds <= 1:
        return np.asarray(raw_alert, dtype=bool).copy()
    return run_lengths(raw_alert, ts) >= min_seconds


def clear_mask(ts: np.ndarray, events: list[tuple[int, int]], margin: int) -> np.ndarray:
    """Secondes situees hors des attaques et de leur marge."""
    clear = np.ones(len(ts), dtype=bool)
    for start, end in events:
        clear &= ~((ts >= start - margin) & (ts <= end + margin))
    return clear


def evaluate_policy(
    ts: np.ndarray,
    y: np.ndarray,
    alert: np.ndarray,
    events: list[tuple[int, int]],
    margin: int,
) -> dict:
    """Metriques par evenement + volume d'alertes (duree et fraction du temps)."""
    alert = np.asarray(alert, dtype=bool)
    alert_ts = ts[alert]

    detected, delays = 0, []
    for start, end in events:
        hits = alert_ts[(alert_ts >= start) & (alert_ts <= end)]
        if len(hits):
            detected += 1
            delays.append(int(hits.min() - start))

    clear = clear_mask(ts, events, margin)
    clear_hours = clear.sum() / 3600
    false_alert = alert & clear
    n_episodes = episodes(ts[false_alert])
    attack = y == 1

    return {
        "events": len(events),
        "events_detected": detected,
        "median_delay_s": float(np.median(delays)) if delays else None,
        "false_alarm_episodes": int(n_episodes),
        "false_alarms_per_hour": float(n_episodes / clear_hours) if clear_hours else float("nan"),
        "false_alert_seconds_per_hour": float(false_alert.sum() / clear_hours)
        if clear_hours
        else float("nan"),
        "alert_fraction_clear": float(false_alert.sum() / clear.sum()) if clear.any() else float("nan"),
        "alert_fraction_total": float(alert.mean()) if len(alert) else float("nan"),
        "attack_seconds_alerted": float((alert & attack).sum() / attack.sum())
        if attack.any()
        else float("nan"),
    }


def block_rates(
    ts: np.ndarray, alert: np.ndarray, block_hours: float
) -> list[dict]:
    """Taux de fausses alertes sur des blocs consecutifs de donnees normales."""
    block_seconds = int(block_hours * 3600)
    block_id = (ts - ts[0]) // block_seconds
    rates = []
    for bid in np.unique(block_id):
        rows = block_id == bid
        hours = rows.sum() / 3600
        if hours < block_hours * 0.5:  # bloc final trop court : ignore
            continue
        block_alert = alert[rows]
        rates.append(
            {
                "false_alarms_per_hour": episodes(ts[rows][block_alert]) / hours,
                "alert_seconds_per_hour": float(block_alert.sum() / hours),
                "hours": float(hours),
            }
        )
    if not rates:
        raise ValueError("Aucun bloc normal assez long pour la calibration.")
    return rates


def _aggregate(values: list[float], stat: str) -> float:
    return float(max(values)) if stat == "max" else float(np.percentile(values, 90))


def calibrate_by_blocks(
    ts: np.ndarray,
    scores: np.ndarray,
    persist_seconds: int,
    max_false_alarms_per_hour: float,
    max_alert_seconds_per_hour: float,
    block_hours: float = 6.0,
    stat: str = "max",
) -> dict:
    """Plus petit seuil dont le taux de fausses alertes respecte le budget
    sur CHAQUE bloc normal (stat='max') ou sur 90 % des blocs (stat='p90').

    Plus robuste qu'un seuil calibre sur la moyenne globale : si le normal
    derive d'un bloc a l'autre, le pire bloc fixe le seuil.
    """
    candidates = np.unique(np.quantile(scores, 1 - np.logspace(-5, -0.3, 250)))
    for threshold in candidates:
        alert = apply_persistence(scores >= threshold, ts, persist_seconds)
        rates = block_rates(ts, alert, block_hours)
        fa = _aggregate([r["false_alarms_per_hour"] for r in rates], stat)
        sec = _aggregate([r["alert_seconds_per_hour"] for r in rates], stat)
        if fa <= max_false_alarms_per_hour and sec <= max_alert_seconds_per_hour:
            return {
                "threshold": float(threshold),
                "block_stat": stat,
                "block_hours": block_hours,
                "n_blocks": len(rates),
                "block_false_alarms_per_hour": [r["false_alarms_per_hour"] for r in rates],
                "block_alert_seconds_per_hour": [r["alert_seconds_per_hour"] for r in rates],
            }
    raise RuntimeError("Aucun seuil ne respecte le budget sur les blocs normaux.")
