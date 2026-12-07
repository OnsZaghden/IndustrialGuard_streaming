"""IndustrialGuard - scorer temps reel (Kafka events -> Kafka predictions).

Lit chaque mesure du topic `industrialguard.live.events`, calcule les MEMES 516
features temporelles que le batch (valeur, diff, moyenne / ecart-type / min / max
sur 60 lignes), applique le detecteur PCA de `model.joblib` et publie UNE
prediction par seconde de donnees dans `industrialguard.live.predictions`.

Le message est celui que l'API attend, plus `top_sensors` (page Capteurs) :
  {"window_start", "window_end", "n_points", "score", "is_alert",
   "top_sensors": [{"sensor": "P1_PIT01", "error": 0.0123}, ...]}
`error` = part du score due au capteur (la somme sur tous les capteurs = le score).

Lancement (venv actif) :
  python src/live_scorer.py                 # suit le topic en continu
  python src/live_scorer.py --verify        # controle de parite avec le batch (sans Kafka)

Redemarrage sans doublon : au demarrage, le scorer relit les evenements depuis le
debut (il a besoin des 60 lignes precedentes) mais ne publie que ce qui est plus
recent que la derniere prediction deja presente dans le topic.
"""
from __future__ import annotations

import argparse
import json
import math
import re
import signal
import sys
import time
from collections import deque
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np

SRC_DIR = Path(__file__).resolve().parent
BASE_DIR = SRC_DIR.parent
if str(SRC_DIR) not in sys.path:  # joblib doit retrouver `pca_residual_model`
    sys.path.insert(0, str(SRC_DIR))

MODEL_PATH = BASE_DIR / "data" / "models" / "hai_pca_residual" / "model.joblib"
CACHE_PATH = BASE_DIR / "data" / "models" / "hai_pca_residual" / "scores_cache.npz"
SOURCE_DIR = BASE_DIR / "data" / "output" / "hai_test1_parquet"

WINDOW = 60
BLOCKS = ("", "diff", "mean_60", "std_60", "min_60", "max_60")  # ordre du modele
TS_FORMAT = "%Y-%m-%d %H:%M:%S"
REWIND_SECONDS = 600  # retour en arriere plus grand = nouveau rejeu du fichier
_SUFFIX = re.compile(r"_(diff|mean_60|std_60|min_60|max_60)$")


# ---------------------------------------------------------------
# Features : identiques a train_pca_residual_detector.temporal_features
# ---------------------------------------------------------------
class FeatureEngine:
    """Une ligne en entree -> 6 x n_capteurs features. Fenetre en LIGNES (comme le batch)."""

    def __init__(self, n_sensors: int, window: int = WINDOW):
        self.n = n_sensors
        self.window = window
        self.reset()

    def reset(self) -> None:
        self.rows: deque[np.ndarray] = deque(maxlen=self.window)
        self.prev: np.ndarray | None = None
        self.imputed = 0

    def push(self, values: np.ndarray) -> tuple[np.ndarray, int] | None:
        x = np.asarray(values, dtype=np.float64)
        bad = ~np.isfinite(x)
        if bad.any():  # valeur absente : on repart de la derniere valeur connue
            fill = self.prev if self.prev is not None else np.zeros(self.n)
            x = np.where(bad, fill, x)
            self.imputed += int(bad.sum())

        previous, self.prev = self.prev, x
        self.rows.append(x)
        if previous is None:
            return None  # 1re ligne : pas de diff, ignoree comme dans le batch

        w = np.asarray(self.rows)
        features = np.concatenate(
            [x, x - previous, w.mean(axis=0), w.std(axis=0, ddof=1), w.min(axis=0), w.max(axis=0)]
        )
        # le modele a ete entraine sur des features float32
        return features.astype(np.float32), len(self.rows)


# ---------------------------------------------------------------
# Score + contribution de chaque capteur
# ---------------------------------------------------------------
class Scorer:
    def __init__(self, bundle: dict):
        self.detector = bundle["detector"]
        self.threshold = float(bundle["threshold"])
        columns = list(bundle["feature_cols"])
        self.sensors = [c for c in columns if not _SUFFIX.search(c)]
        n = len(self.sensors)

        expected = list(self.sensors)
        for block in BLOCKS[1:]:
            expected += [f"{s}_{block}" for s in self.sensors]
        if columns != expected:
            raise ValueError("L'ordre des features du modele n'est pas celui attendu (6 blocs x capteurs).")
        self.n = n
        self.n_features = len(columns)

    def score(self, features: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        """(scores [m], contributions par capteur [m, n]) ; contributions.sum(1) == scores."""
        det = self.detector
        scaled = det.scaler_.transform(np.asarray(features, dtype=np.float64))
        reconstructed = det.pca_.inverse_transform(det.pca_.transform(scaled))
        error = np.square(scaled - reconstructed)
        scores = error.mean(axis=1)
        contributions = error.reshape(len(error), len(BLOCKS), self.n).sum(axis=1) / self.n_features
        return scores, contributions

    def top_sensors(self, contribution: np.ndarray, k: int = 5) -> list[dict]:
        best = np.argsort(contribution)[::-1][:k]
        return [{"sensor": self.sensors[i], "error": round(float(contribution[i]), 8)} for i in best]


def load_model(path: Path = MODEL_PATH) -> Scorer:
    import joblib

    return Scorer(joblib.load(path))


# ---------------------------------------------------------------
# Messages
# ---------------------------------------------------------------
def to_number(value) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return math.nan
    return number if math.isfinite(number) else math.nan


def parse_event(payload: bytes, sensors: list[str]):
    """-> (datetime naif, vecteur capteurs) ou None si le message est inexploitable."""
    try:
        record = json.loads(payload.decode("utf-8"))
        moment = datetime.strptime(str(record["timestamp"]).strip(), TS_FORMAT)
    except (ValueError, KeyError, TypeError, UnicodeDecodeError, AttributeError):
        return None
    if not isinstance(record, dict):
        return None
    return moment, np.array([to_number(record.get(s)) for s in sensors], dtype=np.float64)


def iso_local(moment: datetime) -> str:
    """Heure naive HAI lue comme heure locale (comme Spark), ecrite avec son decalage."""
    return moment.astimezone().isoformat(timespec="seconds")


def prediction_message(scorer: Scorer, moment: datetime, n_points: int, score: float,
                       contribution: np.ndarray, top_k: int) -> dict:
    return {
        "window_start": iso_local(moment),
        "window_end": iso_local(moment + timedelta(seconds=1)),
        "n_points": int(n_points),
        "score": round(float(score), 8),
        "is_alert": bool(score >= scorer.threshold),
        "top_sensors": scorer.top_sensors(contribution, top_k),
    }


# ---------------------------------------------------------------
# Controle de parite avec le batch (sans Kafka)
# ---------------------------------------------------------------
def verify(scorer: Scorer) -> int:
    import pandas as pd
    from train_pca_residual_detector import temporal_features

    frame = pd.read_parquet(SOURCE_DIR).sort_values("timestamp").reset_index(drop=True)
    values = frame[scorer.sensors].astype(np.float64)

    reference = temporal_features(values)[1:]
    engine = FeatureEngine(scorer.n)
    live = np.array([out[0] for v in values.to_numpy() if (out := engine.push(v)) is not None])

    print(f"Lignes : {len(values)} | features comparees : {live.shape}")
    print(f"Ecart max des features live/batch : {np.nanmax(np.abs(live - reference)):.3e}")

    live_scores, _ = scorer.score(live)
    batch_scores, _ = scorer.score(reference)
    diff = float(np.max(np.abs(live_scores - batch_scores)))
    print(f"Ecart max des scores live/batch   : {diff:.3e}")
    print(f"Alertes brutes live/batch         : {int((live_scores >= scorer.threshold).sum())} / "
          f"{int((batch_scores >= scorer.threshold).sum())}")

    if CACHE_PATH.exists():
        cache = np.load(CACHE_PATH, allow_pickle=True)
        cached = cache["test1_score"]
        if len(cached) == len(live_scores):
            print(f"Ecart max avec scores_cache.npz   : {float(np.max(np.abs(live_scores - cached))):.3e}")
    ok = diff < 1e-6
    print("PARITE OK" if ok else "PARITE NON CONFORME : ne pas utiliser le scorer tel quel.")
    return 0 if ok else 1


# ---------------------------------------------------------------
# Boucle Kafka
# ---------------------------------------------------------------
def last_scored_epoch(kafka, bootstrap: str, topic: str) -> int | None:
    """Horodatage de la derniere prediction deja publiee (None si topic vide)."""
    consumer = kafka.KafkaConsumer(bootstrap_servers=[bootstrap], enable_auto_commit=False)
    try:
        partitions = consumer.partitions_for_topic(topic)
        if not partitions:
            return None
        tp = kafka.TopicPartition(topic, sorted(partitions)[0])
        end = consumer.end_offsets([tp])[tp]
        begin = consumer.beginning_offsets([tp])[tp]
        if end <= begin:
            return None
        consumer.assign([tp])
        consumer.seek(tp, end - 1)
        for messages in consumer.poll(timeout_ms=3000, max_records=1).values():
            for message in messages:
                record = json.loads(message.value.decode("utf-8"))
                return int(datetime.fromisoformat(record["window_start"]).timestamp())
    except Exception as exc:  # noqa: BLE001
        print(f"[scorer] reprise impossible ({exc}) : on publie tout.", flush=True)
    finally:
        consumer.close()
    return None


def run(args, should_stop=lambda: False) -> int:
    import kafka

    scorer = load_model(args.model)
    engine = FeatureEngine(scorer.n)
    stop = {"flag": False}

    def request_stop(*_):
        stop["flag"] = True

    try:
        signal.signal(signal.SIGINT, request_stop)
        signal.signal(signal.SIGTERM, request_stop)
    except ValueError:  # pas dans le thread principal (tests)
        pass

    print(f"[scorer] modele charge : {scorer.n} capteurs, {scorer.n_features} features, "
          f"seuil brut {scorer.threshold:.4f}", flush=True)

    consumer = kafka.KafkaConsumer(bootstrap_servers=[args.bootstrap], enable_auto_commit=False)
    deadline = time.monotonic() + args.wait
    partitions = consumer.partitions_for_topic(args.events_topic)
    while not partitions:
        if time.monotonic() > deadline or stop["flag"] or should_stop():
            print(f"[scorer] topic introuvable : {args.events_topic}", flush=True)
            return 1
        time.sleep(2)
        consumer.close()
        consumer = kafka.KafkaConsumer(bootstrap_servers=[args.bootstrap], enable_auto_commit=False)
        partitions = consumer.partitions_for_topic(args.events_topic)

    assigned = [kafka.TopicPartition(args.events_topic, p) for p in sorted(partitions)]
    consumer.assign(assigned)
    consumer.seek_to_beginning(*assigned)

    producer = kafka.KafkaProducer(bootstrap_servers=[args.bootstrap], acks="all", retries=5, linger_ms=5)
    send_errors: list = []

    skip_until = last_scored_epoch(kafka, args.bootstrap, args.predictions_topic)
    if skip_until is not None:
        print(f"[scorer] reprise : predictions deja publiees jusqu'a "
              f"{datetime.fromtimestamp(skip_until).isoformat(timespec='seconds')}", flush=True)
    print("[scorer] pret", flush=True)

    last_epoch = None
    counters = dict(scored=0, skipped=0, duplicates=0, invalid=0, rewinds=0)
    last_report = time.monotonic()
    last_report_scored = 0
    last_activity = time.monotonic()
    last_moment = None

    while not (stop["flag"] or should_stop()):
        records = consumer.poll(timeout_ms=500, max_records=args.batch)
        feats, metas = [], []

        for messages in records.values():
            for message in messages:
                parsed = parse_event(message.value, scorer.sensors)
                if parsed is None:
                    counters["invalid"] += 1
                    continue
                moment, vector = parsed
                epoch = int(moment.timestamp())

                if last_epoch is not None and epoch <= last_epoch:
                    if last_epoch - epoch > REWIND_SECONDS:  # le fichier est rejoue depuis le debut
                        engine.reset()
                        skip_until = None
                        counters["rewinds"] += 1
                        print("[scorer] retour en arriere detecte : nouveau rejeu, etat remis a zero.", flush=True)
                    else:
                        counters["duplicates"] += 1
                        continue
                last_epoch = epoch

                out = engine.push(vector)
                if out is None:
                    continue
                if skip_until is not None and epoch <= skip_until:
                    counters["skipped"] += 1
                    continue
                feats.append(out[0])
                metas.append((moment, out[1]))

        if feats:
            last_activity = time.monotonic()
            scores, contributions = scorer.score(np.vstack(feats))
            for (moment, n_points), score, contribution in zip(metas, scores, contributions):
                body = prediction_message(scorer, moment, n_points, score, contribution, args.top_sensors)
                producer.send(
                    args.predictions_topic,
                    key=body["window_start"].encode("utf-8"),
                    value=json.dumps(body, separators=(",", ":")).encode("utf-8"),
                ).add_errback(send_errors.append)
                last_moment = moment
            producer.flush()
            counters["scored"] += len(feats)

        now = time.monotonic()
        if now - last_report >= args.report:
            rate = (counters["scored"] - last_report_scored) / (now - last_report)
            try:
                lag = sum(consumer.end_offsets(assigned)[tp] - consumer.position(tp) for tp in assigned)
            except Exception:  # noqa: BLE001
                lag = "?"
            print(f"[scorer] scores={counters['scored']} ({rate:.0f}/s) retard={lag} "
                  f"derniere={last_moment.isoformat(sep=' ') if last_moment else '-'} "
                  f"reprise_ignores={counters['skipped']} doublons={counters['duplicates']} "
                  f"invalides={counters['invalid']} imputes={engine.imputed} "
                  f"erreurs_envoi={len(send_errors)}", flush=True)
            last_report, last_report_scored = now, counters["scored"]

        if args.exit_after_idle and now - last_activity >= args.exit_after_idle:
            break

    producer.flush()
    producer.close()
    consumer.close()
    print(f"[scorer] arret : {counters['scored']} predictions publiees.", flush=True)
    return 1 if send_errors else 0


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="IndustrialGuard - scorer temps reel")
    p.add_argument("--bootstrap", default="localhost:9094")
    p.add_argument("--events-topic", default="industrialguard.live.events")
    p.add_argument("--predictions-topic", default="industrialguard.live.predictions")
    p.add_argument("--model", type=Path, default=MODEL_PATH)
    p.add_argument("--batch", type=int, default=500, help="messages lus par lot")
    p.add_argument("--top-sensors", type=int, default=5)
    p.add_argument("--report", type=float, default=5.0, help="secondes entre deux lignes de suivi")
    p.add_argument("--wait", type=float, default=60.0, help="attente maximale du topic events (s)")
    p.add_argument("--exit-after-idle", type=float, default=0.0,
                   help="s'arrete apres N s sans evenement (0 = tourne jusqu'a Ctrl+C)")
    p.add_argument("--verify", action="store_true", help="controle de parite avec le batch, sans Kafka")
    return p.parse_args(argv)


def main(argv=None) -> int:
    args = parse_args(argv)
    if args.verify:
        return verify(load_model(args.model))
    return run(args)


if __name__ == "__main__":
    sys.exit(main())
