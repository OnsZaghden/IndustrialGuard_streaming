from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
os.environ["IG_DISABLE_KAFKA"] = "1"
os.environ["IG_ALERT_WEBHOOK"] = ""

from fastapi.testclient import TestClient  # noqa: E402

import api_backend  # noqa: E402
import monitoring_api as monitoring  # noqa: E402
import stream_monitor as sm  # noqa: E402


class CaptureSink:
    def __init__(self):
        self.records = []

    def emit(self, record):
        self.records.append(record)


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setenv("IG_MONITOR_DIR", str(tmp_path))
    with TestClient(api_backend.app) as c:
        yield c


def test_no_metrics_means_unknown(client):
    body = client.get("/api/pipeline/lag").json()
    assert body["status"] == "unknown" and body["stale"] is True


def test_fresh_and_stale_metrics(client, tmp_path):
    monitor = sm.LagMonitor(sm.MonitorConfig(), None, tmp_path, sm.CompositeSink())
    monitor.heartbeat()
    body = client.get("/api/pipeline/lag").json()
    assert body["status"] == "ok" and body["stale"] is False

    old = time.time() - 600
    os.utime(tmp_path / sm.METRICS_FILE, (old, old))  # le pipeline est mort : plus de mise a jour
    body = client.get("/api/pipeline/lag").json()
    assert body["status"] == "unknown" and body["stale"] is True and "perimees" in body["reason"]


def test_clean_stop_of_live_pipeline_is_not_reported_healthy(client, tmp_path):
    monitor = sm.LagMonitor(sm.MonitorConfig(), None, tmp_path, sm.CompositeSink())
    monitor.heartbeat()
    monitor.stop()

    body = client.get("/api/pipeline/lag").json()
    assert body["status"] == "unknown" and body["stale"] is True
    assert "arrete proprement" in body["reason"]


def test_clean_stop_of_catchup_pipeline_is_expected(client, tmp_path):
    monitor = sm.LagMonitor(sm.MonitorConfig(catchup=True), None, tmp_path, sm.CompositeSink())
    monitor.heartbeat()
    monitor.stop()

    body = client.get("/api/pipeline/lag").json()
    assert body["stale"] is False


def test_watchdog_alerts_on_stale_metrics_and_resolves_on_recovery(monkeypatch):
    now = [1000.0]
    state = {"status": "unknown", "stale": True, "reason": "metriques perimees"}
    sink = CaptureSink()
    monkeypatch.setattr(monitoring, "pipeline_lag", lambda: state)
    watchdog = monitoring.PipelineWatchdog(startup_grace_s=0, sink=sink, clock=lambda: now[0])

    watchdog.check()
    assert [(r["alert"], r["state"]) for r in sink.records] == [("PIPELINE_STALE", "firing")]

    state.update(status="ok", stale=False, reason=None)
    now[0] += 5
    watchdog.check()
    assert [(r["alert"], r["state"]) for r in sink.records] == [
        ("PIPELINE_STALE", "firing"), ("PIPELINE_STALE", "resolved")]


def test_watchdog_gives_pipeline_time_to_write_first_metrics(monkeypatch):
    now = [1000.0]
    state = {"status": "unknown", "stale": True, "reason": "aucune mesure"}
    sink = CaptureSink()
    monkeypatch.setattr(monitoring, "pipeline_lag", lambda: state)
    watchdog = monitoring.PipelineWatchdog(startup_grace_s=10, sink=sink, clock=lambda: now[0])

    watchdog.check()
    now[0] += 9
    watchdog.check()
    assert not sink.records

    now[0] += 2
    watchdog.check()
    assert sink.records[0]["state"] == "firing"


def test_alert_history_is_most_recent_first(client, tmp_path):
    sink = sm.JsonlSink(tmp_path / sm.ALERTS_FILE)
    for i in range(3):
        sink.emit({"alert": f"A{i}", "state": "firing"})
    assert [a["alert"] for a in client.get("/api/pipeline/alerts?limit=2").json()] == ["A2", "A1"]


def test_duplicate_prediction_ids_are_counted_once():
    proc = api_backend.PredictionProcessor()
    msg = {"window_start": "2026-12-05T10:00:00+00:00", "window_end": "2026-12-05T10:00:01+00:00",
           "score": 0.1, "is_alert": True, "message_id": "0:2026-12-05T10:00:00+00:00"}
    for _ in range(3):  # lot republie apres un crash
        proc.ingest(dict(msg))
    other = dict(msg, window_start="2026-12-05T10:00:01+00:00", message_id="0:2026-12-05T10:00:01+00:00")
    proc.ingest(other)
    m = proc.metrics()
    assert m["total_predictions"] == 2 and m["total_alerts"] == 2 and m["duplicates_dropped"] == 2


def test_same_second_in_a_new_run_is_not_a_duplicate():
    proc = api_backend.PredictionProcessor()
    base = {"window_start": "2026-12-05T10:00:00+00:00", "window_end": "2026-12-05T10:00:01+00:00", "score": 0.1}
    proc.ingest(dict(base, message_id="0:x"))
    proc.ingest(dict(base, message_id="1:x"))  # rejeu du fichier : autre `run`
    assert proc.metrics()["duplicates_dropped"] == 0
