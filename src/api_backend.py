from __future__ import annotations

import asyncio
import heapq
import json
import math
import os
import sqlite3
import threading
import time
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from kafka import KafkaConsumer, TopicPartition

from monitoring_api import router as monitoring_router, watchdog as pipeline_watchdog

# ==================================================
# INDUSTRIALGUARD - API LIVE (v2)
#
# Lit les predictions publiees dans Kafka et expose au frontend :
#   - les predictions (compatibles avec l'ancienne API)
#   - les INCIDENTS (alertes regroupees, avec acquittement)
#   - l'etat du PIPELINE (etages, debit, retard)
#   - les METRIQUES du modele (lues dans les fichiers, pas en dur)
#   - un flux temps reel SSE (/api/stream)
#
# Lancement :  uvicorn api_backend:app --app-dir src --port 8000
#
# Variables d'environnement (facultatives) :
#   IG_KAFKA_BOOTSTRAP, IG_PREDICTIONS_TOPIC, IG_EVENTS_TOPIC,
#   IG_CORS_ORIGINS (separes par des virgules), IG_DISABLE_KAFKA=1 (tests),
#   IG_MODE=live|replay (affiche le badge REPLAY dans le front)
#
# Champ facultatif des messages de prediction :
#   "top_sensors": [{"sensor": "P1_PIT01", "error": 0.31}, ...]
#   -> l'API cumule ces erreurs par incident (page "Capteurs").
# ==================================================

BASE_DIR = Path(os.environ.get("IG_BASE_DIR", Path(__file__).resolve().parents[1]))

KAFKA_BOOTSTRAP = os.environ.get("IG_KAFKA_BOOTSTRAP", "localhost:9094")
PREDICTIONS_TOPIC = os.environ.get("IG_PREDICTIONS_TOPIC", "industrialguard.live.predictions")
EVENTS_TOPIC = os.environ.get("IG_EVENTS_TOPIC", "industrialguard.live.events")
KAFKA_ENABLED = os.environ.get("IG_DISABLE_KAFKA", "0") != "1"
MODE = "replay" if os.environ.get("IG_MODE", "live").lower() == "replay" else "live"

CORS_ORIGINS = os.environ.get(
    "IG_CORS_ORIGINS", "http://localhost:5173,http://127.0.0.1:5173"
).split(",")

MODEL_DIR = BASE_DIR / "data" / "models" / "hai_pca_residual"
STATE_DB = BASE_DIR / "data" / "api" / "api_state.db"

LAYER_DIRS = {
    "bronze": BASE_DIR / "data" / "bronze" / "industrialguard_live",
    "silver": BASE_DIR / "data" / "silver" / "industrialguard_live",
    "features": BASE_DIR / "data" / "features" / "industrialguard_live",
    "alerts": BASE_DIR / "data" / "alerts" / "industrialguard_live",
}

INCIDENT_GAP_SECONDS = 30   # alertes separees de moins de 30 s = meme incident
REORDER_SECONDS = 20        # tolerance de desordre dans Kafka (temps de la mesure)
IDLE_FLUSH_SECONDS = 2.0    # sans nouveau message : on vide le tampon de reordonnancement
SERIES_SECONDS = 3600       # historique conserve pour le graphique
ACTIVE_SECONDS = 10         # un etage est "en cours" s'il a progresse dans ce delai
SEEN_KEYS_MAX = 100_000      # identifiants de predictions retenus pour ignorer les doublons (rejeu apres crash)
REWIND_SECONDS = 600         # retour en arriere plus grand = nouveau rejeu du fichier : on repart de zero


# ---------------------------------------------------------------
# Outils
# ---------------------------------------------------------------
def parse_epoch(value) -> int | None:
    """Horodatage ISO -> secondes (entier). Sans fuseau : lu comme UTC."""
    if value is None:
        return None
    try:
        moment = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return int(round(moment.timestamp()))


def iso(epoch: int | None) -> str | None:
    if epoch is None:
        return None
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def clean_json(value):
    """NaN / inf -> None (JSON valide)."""
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, dict):
        return {k: clean_json(v) for k, v in value.items()}
    if isinstance(value, list):
        return [clean_json(v) for v in value]
    return value


def read_json(path: Path):
    if not path.exists():
        return None
    return clean_json(json.loads(path.read_text(encoding="utf-8-sig")))


# ---------------------------------------------------------------
# Politique d'alerte causale : score -> lissage -> seuil -> persistance
# (identique a src/alert_policy.py, mais seconde par seconde)
# ---------------------------------------------------------------
class AlertPolicy:
    def __init__(self, threshold: float, smooth_seconds: int, persist_seconds: int):
        self.threshold = threshold
        self.smooth_seconds = max(1, int(smooth_seconds))
        self.persist_seconds = max(1, int(persist_seconds))
        self.window: deque[float] = deque(maxlen=self.smooth_seconds)
        self.run = 0
        self.last_t: int | None = None

    def update(self, t: int, score: float) -> tuple[float, bool]:
        if self.last_t is not None and t != self.last_t + 1:
            # rupture de temps : lissage ET persistance repartent de zero
            # (comme smooth_scores / run_lengths dans le traitement batch)
            self.window.clear()
            self.run = 0
        self.window.append(score)
        smoothed = sum(self.window) / len(self.window)
        self.run = self.run + 1 if smoothed >= self.threshold else 0
        self.last_t = t
        return smoothed, self.run >= self.persist_seconds


def load_policy() -> tuple[AlertPolicy, dict]:
    policy_file = read_json(MODEL_DIR / "alert_policy.json")
    metrics_file = read_json(MODEL_DIR / "metrics.json")

    if policy_file:
        info = {
            "source": "alert_policy.json",
            "threshold": float(policy_file["threshold"]),
            "smooth_seconds": int(policy_file["smooth_seconds"]),
            "persist_seconds": int(policy_file["persist_seconds"]),
        }
    elif metrics_file:
        info = {
            "source": "metrics.json (seuil seul)",
            "threshold": float(metrics_file["threshold"]),
            "smooth_seconds": 1,
            "persist_seconds": 1,
        }
    else:
        info = {"source": "defaut", "threshold": 0.241, "smooth_seconds": 1, "persist_seconds": 1}

    policy = AlertPolicy(info["threshold"], info["smooth_seconds"], info["persist_seconds"])
    return policy, info


# ---------------------------------------------------------------
# Incidents : secondes en alerte regroupees
# ---------------------------------------------------------------
class IncidentTracker:
    def __init__(self, gap_seconds: int):
        self.gap = gap_seconds
        self.current: dict | None = None
        self.closed: deque[dict] = deque(maxlen=500)
        self.total = 0

    def update(self, t: int, score: float, alert: bool, sensors: dict | None = None) -> None:
        if self.current and t - self.current["end_t"] > self.gap:
            self.current["status"] = "closed"
            self.closed.append(self.current)
            self.current = None

        if not alert:
            return

        if self.current is None:
            self.total += 1
            self.current = {
                "id": f"inc-{t}",
                "start_t": t,
                "end_t": t,
                "alert_seconds": 0,
                "peak_score": score,
                "peak_t": t,
                "status": "open",
                "sensor_sums": {},
            }

        current = self.current
        current["end_t"] = t
        current["alert_seconds"] += 1
        if score > current["peak_score"]:
            current["peak_score"], current["peak_t"] = score, t
        for name, error in (sensors or {}).items():
            current["sensor_sums"][name] = current["sensor_sums"].get(name, 0.0) + error

    def all(self) -> list[dict]:
        items = list(self.closed)
        if self.current:
            items.append(self.current)
        return items


def top_sensors(sums: dict[str, float], n: int = 3) -> list[dict]:
    total = sum(sums.values())
    ranked = sorted(sums.items(), key=lambda kv: kv[1], reverse=True)[:n]
    return [{"sensor": name, "share": round(value / total, 4) if total else 0.0}
            for name, value in ranked]


def parse_sensors(raw) -> dict[str, float] | None:
    """[{"sensor": s, "error": e}, ...] ou {s: e} -> {s: e} (valeurs finies >= 0)."""
    if not raw:
        return None
    pairs = raw.items() if isinstance(raw, dict) else (
        (i.get("sensor"), i.get("error")) for i in raw if isinstance(i, dict))
    out = {}
    for name, error in pairs:
        try:
            error = float(error)
        except (TypeError, ValueError):
            continue
        if name and math.isfinite(error) and error >= 0:
            out[str(name)] = error
    return out or None


def public_incident(incident: dict, acks: dict[str, str]) -> dict:
    return {
        "id": incident["id"],
        "status": incident["status"],
        "start": iso(incident["start_t"]),
        "end": iso(incident["end_t"]),
        "duration_s": incident["end_t"] - incident["start_t"] + 1,
        "alert_seconds": incident["alert_seconds"],
        "peak_score": round(incident["peak_score"], 5),
        "peak_time": iso(incident["peak_t"]),
        "acknowledged": incident["id"] in acks,
        "acknowledged_at": acks.get(incident["id"]),
        "top_sensors": top_sensors(incident.get("sensor_sums", {})),
    }


# ---------------------------------------------------------------
# Traitement des predictions (hors Kafka : testable seul)
# ---------------------------------------------------------------
class PredictionProcessor:
    def __init__(self):
        self.lock = threading.RLock()
        self.acks: dict[str, str] = {}
        self.runs = 0  # rejeux detectes (conserve entre deux reset)
        self.reset()

    def reset(self):
        with self.lock:
            self.policy, self.policy_info = load_policy()
            self.tracker = IncidentTracker(INCIDENT_GAP_SECONDS)
            self.heap: list = []
            self.counter = 0
            self.max_t: int | None = None
            self.last_released_t: int | None = None
            self.seq = 0
            self.series: deque[dict] = deque(maxlen=SERIES_SECONDS)
            self.total = 0
            self.raw_alert_seconds = 0
            self.policy_alert_seconds = 0
            self.late = 0
            self.duplicates = 0  # predictions deja recues (lot republie apres un crash)
            self.seen: set = set()
            self.seen_order: deque = deque()
            self.last_prediction_time: str | None = None

    # ---- entree
    def ingest_bytes(self, payload: bytes) -> None:
        try:
            message = json.loads(payload.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            return
        if isinstance(message, dict):  # un message JSON valide mais non-objet est ignore
            self.ingest(message)

    def ingest(self, message: dict) -> None:
        score = message.get("score")
        t = parse_epoch(message.get("window_start"))
        if t is None:
            end = parse_epoch(message.get("window_end"))
            t = None if end is None else end - 1
        if t is None or score is None:
            return

        item = {
            "t": t,
            "score": float(score),
            "raw_alert": bool(message.get("is_alert", False)),
            "n_points": message.get("n_points"),
            "sensors": parse_sensors(message.get("top_sensors")),
            "window_start": message.get("window_start"),
            "window_end": message.get("window_end"),
        }

        with self.lock:
            if self.max_t is not None and t < self.max_t - REWIND_SECONDS:
                # Le fichier HAI est rejoue depuis le debut (les horodatages repartent en arriere).
                # Sans ce reset, tous les nouveaux messages etaient comptes "late" et le front restait fige.
                runs = self.runs + 1
                self.reset()
                self.runs = runs

            # idempotence : un message deja vu (meme message_id) n'est compte qu'une fois
            key = message.get("message_id")  # anciens messages sans identifiant : comportement inchange
            if key is not None:
                if key in self.seen:
                    self.duplicates += 1
                    return
                self.seen.add(key)
                self.seen_order.append(key)
                if len(self.seen_order) > SEEN_KEYS_MAX:
                    self.seen.discard(self.seen_order.popleft())

            self.total += 1
            self.raw_alert_seconds += int(item["raw_alert"])
            self.last_prediction_time = item["window_end"]

            if self.last_released_t is not None and t <= self.last_released_t:
                self.late += 1  # arrive trop tard pour etre remis dans l'ordre
                return

            self.counter += 1
            heapq.heappush(self.heap, (t, self.counter, item))
            self.max_t = t if self.max_t is None else max(self.max_t, t)
            self._release(self.max_t - REORDER_SECONDS)

    def flush(self) -> None:
        with self.lock:
            self._release(None)

    def _release(self, upto: int | None) -> None:
        while self.heap and (upto is None or self.heap[0][0] <= upto):
            t, _, item = heapq.heappop(self.heap)
            if self.last_released_t is not None and t <= self.last_released_t:
                self.late += 1
                continue

            smoothed, alert = self.policy.update(t, item["score"])
            self.tracker.update(t, item["score"], alert, item.get("sensors"))
            self.policy_alert_seconds += int(alert)
            self.last_released_t = t
            self.seq += 1
            self.series.append({
                "seq": self.seq,
                "t": t,
                "time": iso(t),
                "window_start": item["window_start"],
                "window_end": item["window_end"],
                "n_points": item["n_points"],
                "score": round(item["score"], 6),
                "smoothed": round(smoothed, 6),
                "raw_alert": item["raw_alert"],
                "alert": alert,
            })

    # ---- lecture
    def metrics(self) -> dict:
        with self.lock:
            incidents = self.tracker.all()
            return {
                "total_predictions": self.total,
                "total_alerts": self.raw_alert_seconds,
                "normal_predictions": self.total - self.raw_alert_seconds,
                "alert_rate": round(self.raw_alert_seconds / self.total * 100, 2) if self.total else 0,
                "last_prediction_time": self.last_prediction_time,
                "policy_alert_seconds": self.policy_alert_seconds,
                "incidents_total": self.tracker.total,
                "incidents_open": sum(1 for i in incidents if i["status"] == "open"),
                "incidents_unacknowledged": sum(1 for i in incidents if i["id"] not in self.acks),
                "late_predictions": self.late,
                "duplicates_dropped": self.duplicates,
                "buffered": len(self.heap),
                "policy": self.policy_info,
            }

    def recent(self, limit: int = 100) -> list[dict]:
        with self.lock:
            points = list(self.series)[-limit:]
        return [
            {
                "window_start": p["window_start"], "window_end": p["window_end"],
                "n_points": p["n_points"], "score": p["score"],
                "is_alert": p["raw_alert"], "policy_alert": p["alert"],
            }
            for p in reversed(points)
        ]

    def points_since(self, cursor: int, limit: int = 600) -> tuple[list[dict], int, bool]:
        with self.lock:
            fresh = [p for p in self.series if p["seq"] > cursor]
            truncated = len(fresh) > limit
            fresh = fresh[-limit:]
            last = fresh[-1]["seq"] if fresh else max(cursor, 0)
            return fresh, last, truncated

    def last_seq(self) -> int:
        with self.lock:
            return self.seq

    def incidents(self, status: str = "all", limit: int = 50) -> list[dict]:
        with self.lock:
            items = [public_incident(i, self.acks) for i in self.tracker.all()]
        if status in ("open", "closed"):
            items = [i for i in items if i["status"] == status]
        return list(reversed(items))[:limit]

    def has_incident(self, incident_id: str) -> bool:
        with self.lock:
            return any(i["id"] == incident_id for i in self.tracker.all())


processor = PredictionProcessor()
stop_event = threading.Event()

connection = {"status": "Initialisation", "error": None}


def set_connection(status: str, error: str | None = None) -> None:
    connection["status"] = status
    connection["error"] = error


# ---------------------------------------------------------------
# Acquittements (SQLite : survivent a un redemarrage)
# ---------------------------------------------------------------
def db_connect() -> sqlite3.Connection:
    STATE_DB.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(STATE_DB)
    db.execute(
        "CREATE TABLE IF NOT EXISTS incident_acks "
        "(incident_id TEXT PRIMARY KEY, acknowledged_at TEXT NOT NULL)"
    )
    return db


def load_acks() -> None:
    with db_connect() as db:
        rows = db.execute("SELECT incident_id, acknowledged_at FROM incident_acks").fetchall()
    with processor.lock:
        processor.acks = dict(rows)


# ---------------------------------------------------------------
# Consommation Kafka
# ---------------------------------------------------------------
def consume_predictions():
    while not stop_event.is_set():
        consumer = None
        try:
            set_connection("Connexion à Kafka")
            consumer = KafkaConsumer(
                bootstrap_servers=[KAFKA_BOOTSTRAP],
                enable_auto_commit=False,
                auto_offset_reset="earliest",
                isolation_level="read_committed",
            )

            partitions = consumer.partitions_for_topic(PREDICTIONS_TOPIC)
            if not partitions:
                raise RuntimeError(f"Topic Kafka introuvable ou sans partition : {PREDICTIONS_TOPIC}")

            assigned = [TopicPartition(PREDICTIONS_TOPIC, p) for p in sorted(partitions)]
            consumer.assign(assigned)
            consumer.seek_to_beginning(*assigned)

            processor.reset()  # relecture complete : on reconstruit tout
            set_connection("Connecté")
            last_message = time.monotonic()

            while not stop_event.is_set():
                records = consumer.poll(timeout_ms=1000)
                received = False
                for messages in records.values():
                    for message in messages:
                        processor.ingest_bytes(message.value)
                        received = True

                if received:
                    last_message = time.monotonic()
                elif time.monotonic() - last_message >= IDLE_FLUSH_SECONDS:
                    processor.flush()

        except Exception as exc:  # noqa: BLE001 - on veut tout rattraper et reessayer
            set_connection("Déconnecté", str(exc))
            if not stop_event.is_set():
                time.sleep(5)
        finally:
            if consumer is not None:
                consumer.close()

    set_connection("Arrêté")


# ---------------------------------------------------------------
# Etat du pipeline : etages, debit, retard
# ---------------------------------------------------------------
pipeline_lock = threading.Lock()
pipeline_state: dict = {"updated_at": None, "stages": []}
_row_cache: dict[str, tuple[float, int, int]] = {}
_previous: dict[str, dict] = {}


def layer_stats(path: Path) -> tuple[int, int | None]:
    """(nombre de fichiers Parquet, nombre de lignes) d'une couche Spark."""
    if not path.exists():
        return 0, 0
    try:
        import pyarrow.parquet as pq
    except ImportError:
        return len(list(path.rglob("part-*.parquet"))), None

    files, rows = 0, 0
    for file in path.rglob("part-*.parquet"):
        try:
            stat = file.stat()
            cached = _row_cache.get(str(file))
            if cached is None or cached[0] != stat.st_mtime or cached[1] != stat.st_size:
                count = pq.ParquetFile(file).metadata.num_rows
                cached = (stat.st_mtime, stat.st_size, count)
                _row_cache[str(file)] = cached
            files += 1
            rows += cached[2]
        except (OSError, Exception):  # fichier en cours d'ecriture
            continue
    return files, rows


def topic_messages(consumer: KafkaConsumer, topic: str) -> int | None:
    partitions = consumer.partitions_for_topic(topic)
    if not partitions:
        return None
    assigned = [TopicPartition(topic, p) for p in partitions]
    end = consumer.end_offsets(assigned)
    begin = consumer.beginning_offsets(assigned)
    return int(sum(end[p] - begin[p] for p in assigned))


def stage_status(key: str, count: int | None, now: float) -> tuple[str, float]:
    previous = _previous.setdefault(key, {"count": None, "time": now, "changed": None, "rate": 0.0})

    rate = previous["rate"]
    if previous["count"] is not None and count is not None and now > previous["time"]:
        instant = (count - previous["count"]) / (now - previous["time"])
        rate = 0.5 * rate + 0.5 * max(instant, 0.0)
        if count != previous["count"]:
            previous["changed"] = now

    previous.update(count=count, time=now, rate=rate)

    if count is None:
        return "indisponible", 0.0
    if count == 0:
        return "en attente", 0.0
    if previous["changed"] is not None and now - previous["changed"] <= ACTIVE_SECONDS:
        return "en cours", round(rate, 1)
    return "terminé", 0.0


def compute_pipeline(consumer: KafkaConsumer | None) -> dict:
    now = time.monotonic()
    stages = []

    def add(key, label, kind, count, files=None, detail=None):
        status, rate = stage_status(key, count, now)
        stages.append({
            "id": key, "label": label, "kind": kind, "count": count,
            "files": files, "status": status, "rate_per_s": rate, "detail": detail,
        })

    events = predictions = None
    if consumer is not None:
        try:
            events = topic_messages(consumer, EVENTS_TOPIC)
            predictions = topic_messages(consumer, PREDICTIONS_TOPIC)
        except Exception:  # noqa: BLE001 - Kafka momentanement indisponible
            events = predictions = None

    add("events", "Kafka · événements", "kafka", events, detail=EVENTS_TOPIC)
    for key, label in (("bronze", "Bronze"), ("silver", "Silver"),
                       ("features", "Features 60 s"), ("alerts", "Scoring PCA")):
        files, rows = layer_stats(LAYER_DIRS[key])
        add(key, label, "layer", rows, files=files, detail=str(LAYER_DIRS[key].relative_to(BASE_DIR)))
    add("predictions", "Kafka · prédictions", "kafka", predictions, detail=PREDICTIONS_TOPIC)

    counts = processor.metrics()
    consumed = counts["total_predictions"]
    received = consumed + counts["duplicates_dropped"]  # le topic contient aussi les doublons ignores
    lag = None if predictions is None else max(predictions - received, 0)
    add("api", "API (consommation)", "api", consumed, detail=f"retard : {lag}" if lag is not None else None)

    return {"updated_at": iso(int(time.time())), "lag_predictions": lag, "stages": stages}


def poll_pipeline():
    consumer = None
    while not stop_event.is_set():
        try:
            if consumer is None and KAFKA_ENABLED:
                consumer = KafkaConsumer(bootstrap_servers=[KAFKA_BOOTSTRAP], enable_auto_commit=False)
        except Exception:  # noqa: BLE001
            consumer = None

        try:
            state = compute_pipeline(consumer)
            with pipeline_lock:
                pipeline_state.update(state)
        except Exception as exc:  # noqa: BLE001
            with pipeline_lock:
                pipeline_state["error"] = str(exc)

        stop_event.wait(2.0)

    if consumer is not None:
        consumer.close()


# ---------------------------------------------------------------
# Application
# ---------------------------------------------------------------
@asynccontextmanager
async def lifespan(app: FastAPI):
    stop_event.clear()
    load_acks()
    pipeline_watchdog.start()

    threads = [threading.Thread(target=poll_pipeline, daemon=True, name="ig-pipeline")]
    if KAFKA_ENABLED:
        threads.append(threading.Thread(target=consume_predictions, daemon=True, name="ig-kafka"))
    for thread in threads:
        thread.start()

    yield

    stop_event.set()
    pipeline_watchdog.stop()


app = FastAPI(title="IndustrialGuard Live API", lifespan=lifespan)
app.include_router(monitoring_router)

app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


def current_pipeline() -> dict:
    with pipeline_lock:
        return json.loads(json.dumps(pipeline_state))


@app.get("/")
def root():
    return {"application": "IndustrialGuard Live API", "status": "running"}


@app.get("/api/health")
def health():
    return {
        "api": "ok",
        "kafka": connection["status"],
        "kafka_enabled": KAFKA_ENABLED,
        "error": connection["error"],
        "bootstrap": KAFKA_BOOTSTRAP,
        "mode": MODE,
        "replays_detected": processor.runs,
    }


# ---- compatibilite avec l'ancien frontend
@app.get("/api/predictions/metrics")
def prediction_metrics():
    data = processor.metrics()
    return {
        "status": connection["status"],
        "connected": connection["status"] == "Connecté",
        "error": connection["error"],
        **data,
    }


@app.get("/api/predictions/recent")
def recent_predictions(limit: int = Query(100, ge=1, le=1000)):
    return {"status": connection["status"], "predictions": processor.recent(limit)}


# ---- nouveaux endpoints
@app.get("/api/predictions/series")
def prediction_series(minutes: int = Query(10, ge=1, le=60)):
    points, _, _ = processor.points_since(-1, limit=minutes * 60)
    return {
        "threshold": processor.policy.threshold,
        "points": points[-minutes * 60:],
    }


@app.get("/api/incidents")
def incidents(status: str = Query("all", pattern="^(all|open|closed)$"), limit: int = Query(50, ge=1, le=500)):
    return {"incidents": processor.incidents(status, limit)}


@app.post("/api/incidents/{incident_id}/ack")
def acknowledge(incident_id: str):
    if not processor.has_incident(incident_id):
        raise HTTPException(status_code=404, detail="Incident inconnu")

    moment = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    with db_connect() as db:
        db.execute(
            "INSERT OR REPLACE INTO incident_acks (incident_id, acknowledged_at) VALUES (?, ?)",
            (incident_id, moment),
        )
    with processor.lock:
        processor.acks[incident_id] = moment
    return {"id": incident_id, "acknowledged": True, "acknowledged_at": moment}


@app.get("/api/pipeline/status")
def pipeline_status():
    return current_pipeline()


@app.get("/api/model/metrics")
def model_metrics():
    metrics = read_json(MODEL_DIR / "metrics.json") or {}
    report = read_json(MODEL_DIR / "alert_policy_report.json") or {}
    policy = read_json(MODEL_DIR / "alert_policy.json") or {}

    chosen = None
    for entry in report.get("grid", []):
        if (entry.get("smooth") == policy.get("smooth_seconds")
                and entry.get("persist") == policy.get("persist_seconds")):
            chosen = entry
            break

    return {
        "model": metrics.get("model"),
        "protocol": {
            "train_files": metrics.get("train_files"),
            "calibration_file": metrics.get("calibration_file"),
            "false_alarm_budget_per_hour": metrics.get("max_false_alarms_per_hour"),
            "threshold": metrics.get("threshold"),
        },
        "test1": metrics.get("test"),
        "alert_policy": {
            **policy,
            "test1": chosen.get("test1") if chosen else None,
        } if policy else None,
        "note": "test1 : fichier utilise pour choisir la politique d'alerte.",
    }


# ---- flux temps reel (Server-Sent Events)
def build_tick(cursor: int) -> tuple[dict, int]:
    # Relecture Kafka : seq repart de 0. Un curseur « dans le futur » est invalide.
    reset = cursor > processor.last_seq()
    if reset:
        cursor = 0
    points, new_cursor, truncated = processor.points_since(cursor)
    pipeline = current_pipeline()
    payload = {
        "connection": {"status": connection["status"], "error": connection["error"]},
        "metrics": processor.metrics(),
        "mode": MODE,
        "reset": reset,
        "points": points,
        "truncated": truncated,
        "incidents": processor.incidents("all", 20),
        "pipeline": {"lag_predictions": pipeline.get("lag_predictions"),
                     "stages": pipeline.get("stages", [])},
    }
    return payload, new_cursor


async def event_stream(request: Request, cursor: int, interval: float = 1.0):
    while True:
        if await request.is_disconnected():
            break
        payload, cursor = build_tick(cursor)
        yield f"id: {cursor}\nevent: tick\ndata: {json.dumps(payload)}\n\n"
        await asyncio.sleep(interval)


@app.get("/api/stream")
async def stream(request: Request, after: int | None = Query(None, ge=0)):
    last_event_id = request.headers.get("last-event-id")
    if after is None and last_event_id and last_event_id.isdigit():
        after = int(last_event_id)
    cursor = after if after is not None else max(processor.last_seq() - 300, 0)

    return StreamingResponse(
        event_stream(request, cursor),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
