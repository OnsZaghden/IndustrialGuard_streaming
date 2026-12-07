from __future__ import annotations

import http.server
import json
import sys
import threading
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import stream_monitor as sm  # noqa: E402


class Clock:
    def __init__(self):
        self.now = 1_000_000.0

    def __call__(self):
        return self.now


class Capture:
    def __init__(self):
        self.records = []

    def emit(self, record):
        self.records.append(record)

    def states(self, name):
        return [r["state"] for r in self.records if r["alert"] == name]


def make(tmp_path, marks, **cfg):
    clock, sink = Clock(), Capture()
    box = {"marks": marks, "fail": False}

    def end_offsets():
        if box["fail"]:
            raise RuntimeError("broker down")
        return box["marks"]

    monitor = sm.LagMonitor(sm.MonitorConfig(max_offsets=1000, trigger_seconds=3, clear_after=2, **cfg),
                            end_offsets, tmp_path, sink, clock)
    return monitor, clock, sink, box


def batch(monitor, clock, i, next_offset, age=3.0, seconds=1.0):
    monitor.on_batch(batch_id=i, rows=100, next_offsets={0: next_offset}, seconds=seconds,
                     oldest_event_epoch=clock() - age)


def test_caught_up_pipeline_raises_nothing(tmp_path):
    monitor, clock, sink, _ = make(tmp_path, {0: (0, 500)})
    batch(monitor, clock, 0, 500)
    snap = monitor.snapshot()
    assert snap["status"] == "ok" and snap["lag"]["offsets"] == 0 and not sink.records


def test_offset_lag_warns_then_escalates_then_resolves_with_hysteresis(tmp_path):
    monitor, clock, sink, box = make(tmp_path, {0: (0, 2_500)})
    batch(monitor, clock, 0, 0)  # 2 500 > 2 x 1 000
    assert sink.states("LAG_OFFSETS") == ["firing"] and monitor.snapshot()["status"] == "warn"
    box["marks"] = {0: (0, 12_000)}
    monitor.heartbeat()
    assert sink.states("LAG_OFFSETS") == ["firing", "escalated"] and monitor.snapshot()["status"] == "crit"
    box["marks"] = {0: (0, 100)}
    monitor.heartbeat()
    assert sink.states("LAG_OFFSETS")[-1] != "resolved"  # une seule mesure saine ne suffit pas
    monitor.heartbeat()
    monitor.heartbeat()
    assert sink.states("LAG_OFFSETS")[-1] == "resolved" and monitor.snapshot()["status"] == "ok"


def test_a_hung_batch_is_detected_by_the_heartbeat_alone(tmp_path):
    monitor, clock, sink, box = make(tmp_path, {0: (0, 100)})
    batch(monitor, clock, 0, 100)
    box["marks"] = {0: (0, 400)}  # le producteur continue, le pipeline ne repond plus
    clock.now += 30
    monitor.heartbeat()
    assert "STALLED" not in monitor.alerts.active
    clock.now += 40  # 70 s de silence > 60 s
    monitor.heartbeat()
    assert monitor.alerts.active["STALLED"]["severity"] == "crit"


def test_idle_topic_is_not_a_stall(tmp_path):
    monitor, clock, sink, _ = make(tmp_path, {0: (0, 100)})
    batch(monitor, clock, 0, 100)
    clock.now += 3600  # le producteur est arrete depuis une heure : rien a traiter, rien d'anormal
    assert monitor.snapshot()["status"] == "ok" and not sink.records


def test_event_age_thresholds(tmp_path):
    monitor, clock, sink, _ = make(tmp_path, {0: (0, 100)})
    batch(monitor, clock, 0, 100, age=45)
    assert monitor.alerts.active["EVENT_AGE"]["severity"] == "warn"
    batch(monitor, clock, 1, 100, age=200)
    assert monitor.alerts.active["EVENT_AGE"]["severity"] == "crit"


def test_slow_batches_need_three_in_a_row(tmp_path):
    monitor, clock, sink, _ = make(tmp_path, {0: (0, 100)})
    for i in range(2):
        batch(monitor, clock, i, 100, seconds=3.5)
    assert "BATCH_SLOW" not in monitor.alerts.active
    batch(monitor, clock, 2, 100, seconds=3.5)
    assert monitor.alerts.active["BATCH_SLOW"]["severity"] == "warn"
    batch(monitor, clock, 3, 100, seconds=1.0)  # un lot rapide remet le compteur a zero
    assert monitor.slow_streak == 0


def test_broker_outage_is_reported_not_hidden(tmp_path):
    monitor, clock, sink, box = make(tmp_path, {0: (0, 100)})
    box["fail"] = True
    for _ in range(3):
        monitor.heartbeat()
    assert monitor.alerts.active["BROKER_UNREACHABLE"]["severity"] == "warn"
    for _ in range(3):
        monitor.heartbeat()
    assert monitor.alerts.active["BROKER_UNREACHABLE"]["severity"] == "crit"


def test_catchup_mode_does_not_alarm_on_the_initial_backlog(tmp_path):
    monitor, clock, sink, _ = make(tmp_path, {0: (0, 54_000)}, catchup=True)
    batch(monitor, clock, 0, 5_000)
    assert "LAG_OFFSETS" not in monitor.alerts.active and monitor.snapshot()["lag"]["offsets"] == 49_000


def test_still_firing_is_renotified_only_after_the_delay(tmp_path):
    monitor, clock, sink, _ = make(tmp_path, {0: (0, 5_000)})
    batch(monitor, clock, 0, 0)
    for _ in range(5):
        clock.now += 60
        monitor.heartbeat()
    assert sink.states("LAG_OFFSETS").count("still_firing") == 0
    clock.now += 600
    monitor.heartbeat()
    assert sink.states("LAG_OFFSETS").count("still_firing") == 1


def test_outputs_json_prometheus_and_restart_offsets(tmp_path):
    monitor, clock, sink, _ = make(tmp_path, {0: (0, 2_500)})
    monitor.restore_offsets({0: 100})
    monitor.heartbeat()
    data = json.loads((tmp_path / sm.METRICS_FILE).read_text())
    assert data["lag"]["offsets"] == 2_400 and data["status"] == "warn" and data["alerts"][0]["name"] == "LAG_OFFSETS"
    prom = (tmp_path / sm.PROM_FILE).read_text()
    assert "ig_stream_offset_lag 2400" in prom and 'ig_stream_alert_active{name="LAG_OFFSETS",severity="warn"} 1' in prom
    monitor.stop()
    assert json.loads((tmp_path / sm.METRICS_FILE).read_text())["stopped"] is True


def test_jsonl_sink_and_webhook_receive_alerts(tmp_path):
    received = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            received.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
            self.send_response(200)
            self.end_headers()

        def log_message(self, *args):
            pass

    server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    sink = sm.CompositeSink(sm.JsonlSink(tmp_path / "alerts.jsonl"),
                            sm.WebhookSink(f"http://127.0.0.1:{server.server_port}/hook"))
    manager = sm.AlertManager(sink, clock=Clock())
    manager.update("LAG_OFFSETS", "crit", 99_999, 10_000, "retard enorme")
    for _ in range(50):
        if received:
            break
        threading.Event().wait(0.1)
    server.shutdown()
    assert received and received[0]["alert"] == "LAG_OFFSETS" and "CRIT" in received[0]["text"]
    assert json.loads((tmp_path / "alerts.jsonl").read_text().splitlines()[0])["state"] == "firing"


def test_a_dead_webhook_never_breaks_the_monitor(tmp_path):
    sink = sm.CompositeSink(sm.WebhookSink("http://127.0.0.1:9/none", timeout=0.2), sm.JsonlSink(tmp_path / "a.jsonl"))
    sm.AlertManager(sink, clock=Clock()).update("X", "warn", 1, 0, "m")
    assert (tmp_path / "a.jsonl").exists()
