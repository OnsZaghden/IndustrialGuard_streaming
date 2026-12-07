from __future__ import annotations

import asyncio
import os
import sys
from pathlib import Path

import numpy as np
import pytest

os.environ["IG_DISABLE_KAFKA"] = "1"

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

import api_backend as api  # noqa: E402
from alert_policy import apply_persistence  # noqa: E402
from cv_events_evaluation import smooth_scores  # noqa: E402

T0 = 1_660_320_000


def message(t: int, score: float, raw_alert: bool = False) -> dict:
    return {
        "window_start": api.iso(T0 + t),
        "window_end": api.iso(T0 + t + 1),
        "n_points": 60,
        "score": score,
        "is_alert": raw_alert,
    }


def fresh_processor(threshold=0.5, smooth=1, persist=1) -> api.PredictionProcessor:
    processor = api.PredictionProcessor()
    processor.policy = api.AlertPolicy(threshold, smooth, persist)
    return processor


# ---------------------------------------------------------------
# La politique incrementale doit donner EXACTEMENT le meme resultat
# que le traitement batch valide (src/alert_policy.py)
# ---------------------------------------------------------------
@pytest.mark.parametrize(
    "smooth,persist,threshold",
    [(1, 1, 0.5), (10, 5, 0.4), (5, 10, 0.3), (20, 30, 0.45)],
)
def test_policy_matches_batch(smooth, persist, threshold):
    rng = np.random.default_rng(0)
    n = 600
    score = np.abs(rng.normal(0.3, 0.25, n))
    ts = np.arange(n)
    ts[300:] += 7  # trou de 7 s : la persistance doit repartir de zero

    batch = apply_persistence(smooth_scores(score, smooth, ts) >= threshold, ts, persist)

    policy = api.AlertPolicy(threshold, smooth, persist)
    live = np.array([policy.update(int(t), float(s))[1] for t, s in zip(ts, score)])

    assert (live == batch).all()


# ---------------------------------------------------------------
# Reordonnancement
# ---------------------------------------------------------------
def test_out_of_order_messages_are_reordered():
    processor = fresh_processor()
    order = list(range(100))
    for start in range(0, 100, 10):  # desordre local, dans chaque bloc de 10 s
        block = order[start:start + 10]
        order[start:start + 10] = block[::-1]

    for t in order:
        processor.ingest(message(t, 0.1))
    processor.flush()

    times = [p["t"] - T0 for p in processor.series]
    assert times == list(range(100))
    assert processor.late == 0


def test_too_late_message_is_counted_not_inserted():
    processor = fresh_processor()
    for t in range(100):
        processor.ingest(message(t, 0.1))
    processor.flush()

    processor.ingest(message(5, 0.9, raw_alert=True))  # deja depasse

    assert processor.late == 1
    assert len(processor.series) == 100
    assert processor.total == 101  # compte quand meme dans le total recu


def test_duplicate_timestamp_is_ignored():
    processor = fresh_processor()
    processor.ingest(message(10, 0.1))
    processor.ingest(message(10, 0.2))
    processor.flush()

    assert len(processor.series) == 1
    assert processor.late == 1


# ---------------------------------------------------------------
# Incidents
# ---------------------------------------------------------------
def test_alerts_are_grouped_into_incidents():
    processor = fresh_processor(threshold=0.5)
    for t in range(0, 120):
        high = (0 <= t <= 9) or (60 <= t <= 64)
        processor.ingest(message(t, 0.9 if t == 3 else (0.7 if high else 0.1)))
    processor.flush()

    incidents = processor.incidents("all")
    assert len(incidents) == 2

    first, second = incidents[1], incidents[0]  # le plus recent en premier
    assert first["status"] == "closed" and second["status"] == "closed"
    assert first["duration_s"] == 10 and first["alert_seconds"] == 10
    assert first["peak_score"] == 0.9
    assert second["duration_s"] == 5


def test_close_gap_merges_nearby_alerts():
    processor = fresh_processor(threshold=0.5)
    for t in range(45):
        high = t in (0, 1, 2) or t in (20, 21)  # 17 s d'ecart < 30 s : meme incident
        processor.ingest(message(t, 0.8 if high else 0.1))
    processor.flush()

    incidents = processor.incidents("all")
    assert len(incidents) == 1
    assert incidents[0]["alert_seconds"] == 5
    assert incidents[0]["duration_s"] == 22
    assert incidents[0]["status"] == "open"  # 23 s de calme seulement (< 30 s)


def test_incident_closes_after_30s_of_calm():
    processor = fresh_processor(threshold=0.5)
    for t in range(60):
        processor.ingest(message(t, 0.8 if t in (0, 1, 2) else 0.1))
    processor.flush()

    incident = processor.incidents("all")[0]
    assert incident["status"] == "closed"  # 57 s de calme > 30 s
    assert processor.incidents("open") == []


# ---------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------
@pytest.fixture()
def client(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    monkeypatch.setattr(api, "STATE_DB", tmp_path / "state.db")
    api.processor.reset()
    api.processor.policy = api.AlertPolicy(0.5, 1, 1)
    api.processor.acks = {}

    for t in range(90):
        api.processor.ingest(message(t, 0.8 if 10 <= t < 20 else 0.1, raw_alert=10 <= t < 20))
    api.processor.flush()

    with TestClient(api.app) as test_client:
        yield test_client


def test_legacy_endpoints_keep_their_shape(client):
    metrics = client.get("/api/predictions/metrics").json()
    for key in ("status", "total_predictions", "total_alerts", "normal_predictions",
                "alert_rate", "last_prediction_time", "error"):
        assert key in metrics
    assert metrics["total_predictions"] == 90
    assert metrics["total_alerts"] == 10

    recent = client.get("/api/predictions/recent").json()
    assert len(recent["predictions"]) == 90
    first = recent["predictions"][0]
    for key in ("window_start", "window_end", "n_points", "score", "is_alert"):
        assert key in first
    assert first["window_start"] > recent["predictions"][-1]["window_start"]  # recent d'abord


def test_incidents_and_acknowledgement(client):
    items = client.get("/api/incidents").json()["incidents"]
    assert len(items) == 1
    incident = items[0]
    assert incident["acknowledged"] is False

    assert client.post("/api/incidents/inconnu/ack").status_code == 404

    response = client.post(f"/api/incidents/{incident['id']}/ack")
    assert response.status_code == 200

    after = client.get("/api/incidents").json()["incidents"][0]
    assert after["acknowledged"] is True
    assert client.get("/api/predictions/metrics").json()["incidents_unacknowledged"] == 0

    # l'acquittement est conserve dans SQLite
    api.processor.acks = {}
    api.load_acks()
    assert incident["id"] in api.processor.acks


def test_series_contains_threshold_and_points(client):
    data = client.get("/api/predictions/series?minutes=1").json()
    assert data["threshold"] == 0.5  # seuil de la politique ACTIVE, pas celui du fichier
    assert len(data["points"]) == 60
    assert {"seq", "time", "score", "smoothed", "alert"} <= set(data["points"][0])


def test_model_metrics_reads_files_and_cleans_nan(client):
    data = client.get("/api/model/metrics").json()
    if data["model"] is None:
        pytest.skip("fichiers de modele absents")
    assert data["test1"]["events"] == 14
    assert data["test2"]["events"] == 38
    assert "note" in data


def test_pipeline_status_shape(client):
    status = client.get("/api/pipeline/status").json()
    assert "stages" in status


# ---------------------------------------------------------------
# Flux SSE
# ---------------------------------------------------------------
class FakeRequest:
    async def is_disconnected(self):
        return False


def test_sse_stream_sends_new_points_then_nothing_new():
    processor = api.processor
    processor.reset()
    processor.policy = api.AlertPolicy(0.5, 1, 1)
    for t in range(30):
        processor.ingest(message(t, 0.1))
    processor.flush()

    async def collect():
        events = []
        stream = api.event_stream(FakeRequest(), cursor=0, interval=0.01)
        for _ in range(2):
            events.append(await stream.__anext__())
        await stream.aclose()
        return events

    first, second = asyncio.run(collect())

    assert first.startswith("id: 30\nevent: tick\ndata: ")
    assert '"seq": 30' in first
    assert second.startswith("id: 30\n")           # rien de nouveau : meme curseur
    assert '"points": []' in second


def test_pipeline_stage_status_transitions():
    api._previous.clear()
    assert api.stage_status("x", 0, 0.0)[0] == "en attente"
    assert api.stage_status("x", 100, 1.0)[0] == "en cours"
    assert api.stage_status("x", 200, 2.0)[0] == "en cours"
    assert api.stage_status("x", 200, 20.0)[0] == "terminé"
    assert api.stage_status("y", None, 1.0)[0] == "indisponible"


def test_layer_stats_counts_parquet_rows(tmp_path):
    import pandas as pd

    (tmp_path / "part").mkdir()
    pd.DataFrame({"a": range(10)}).to_parquet(tmp_path / "part-0001.parquet")
    pd.DataFrame({"a": range(5)}).to_parquet(tmp_path / "part" / "part-0002.parquet")
    pd.DataFrame({"a": range(99)}).to_parquet(tmp_path / "autre.parquet")  # ignore

    assert api.layer_stats(tmp_path) == (2, 15)
    assert api.layer_stats(tmp_path / "absent") == (0, 0)


# ---------------------------------------------------------------
# Nouveautes : lissage apres trou, capteurs, curseur SSE, mode
# ---------------------------------------------------------------
def test_gap_resets_smoothing_window():
    policy = api.AlertPolicy(threshold=0.5, smooth_seconds=10, persist_seconds=1)
    for t in range(10):
        policy.update(t, 1.0)
    smoothed, _ = policy.update(100, 0.0)  # trou : l'historique a 1.0 ne doit plus compter
    assert smoothed == 0.0


def test_top_sensors_are_aggregated_per_incident():
    processor = fresh_processor(threshold=0.5)
    for t in range(40):
        msg = message(t, 0.8 if t < 10 else 0.1)
        if t < 10:
            msg["top_sensors"] = [{"sensor": "P1_PIT01", "error": 3.0},
                                  {"sensor": "P1_FCV03Z", "error": 1.0}]
        processor.ingest(msg)
    processor.flush()

    top = processor.incidents("all")[0]["top_sensors"]
    assert [s["sensor"] for s in top] == ["P1_PIT01", "P1_FCV03Z"]
    assert top[0]["share"] == 0.75 and top[1]["share"] == 0.25


def test_incident_without_sensors_has_empty_top_sensors():
    processor = fresh_processor(threshold=0.5)
    for t in range(5):
        processor.ingest(message(t, 0.9))
    processor.flush()
    assert processor.incidents("all")[0]["top_sensors"] == []


def test_parse_sensors_is_tolerant():
    assert api.parse_sensors(None) is None
    assert api.parse_sensors([]) is None
    assert api.parse_sensors({"A": 1, "B": "x", "C": float("nan"), "D": -1}) == {"A": 1.0}
    assert api.parse_sensors([{"sensor": "A", "error": 2}, {"bad": 1}, "oops"]) == {"A": 2.0}


def test_sse_cursor_in_the_future_is_reset_after_replay():
    processor = api.processor
    processor.reset()  # relecture Kafka : seq repart a 0
    processor.policy = api.AlertPolicy(0.5, 1, 1)
    for t in range(20):
        processor.ingest(message(t, 0.1))
    processor.flush()

    payload, cursor = api.build_tick(cursor=5000)  # ancien curseur du navigateur
    assert payload["reset"] is True
    assert len(payload["points"]) == 20
    assert cursor == 20

    payload, _ = api.build_tick(cursor=cursor)
    assert payload["reset"] is False and payload["points"] == []


def test_health_and_tick_expose_mode(client):
    assert client.get("/api/health").json()["mode"] in ("live", "replay")
    payload, _ = api.build_tick(0)
    assert payload["mode"] in ("live", "replay")


def test_malformed_messages_are_ignored():
    processor = fresh_processor()
    for bad in (b"pas du json", b"[1, 2]", b'{"score": 0.5}', b'{"window_start": "x", "score": 1}',
                b'\xff\xfe'):
        processor.ingest_bytes(bad)
    assert processor.total == 0 and len(processor.series) == 0
