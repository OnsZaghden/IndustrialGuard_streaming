"""IndustrialGuard - routes de supervision du retard (lues dans les fichiers ecrits par le pipeline).

  GET /api/pipeline/lag      retard (offsets, age, silence), alertes actives, seuils
  GET /api/pipeline/alerts   historique des alertes (alerts.jsonl), les plus recentes d'abord

L'API est un process distinct de Spark : elle lit data/monitoring/stream_lag.json. Si ce fichier n'est
plus mis a jour (pipeline tue, machine arretee), elle repond `status: "unknown"` + `stale: true` :
c'est le « dead-man's switch » qu'un process mort ne peut pas declencher lui-meme.
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
from pathlib import Path

from fastapi import APIRouter, Query

from stream_monitor import (
    ALERTS_FILE, DEFAULT_MONITOR_DIR, METRICS_FILE,
    CompositeSink, JsonlSink, LogSink, WebhookSink, iso_utc,
)

router = APIRouter(prefix="/api/pipeline", tags=["supervision"])


def monitor_dir() -> Path:
    return Path(os.environ.get("IG_MONITOR_DIR", DEFAULT_MONITOR_DIR))


@router.get("/lag")
def pipeline_lag():
    path = monitor_dir() / METRICS_FILE
    if not path.exists():
        return {"status": "unknown", "stale": True, "reason": "aucune mesure : le pipeline n'a jamais ecrit de metriques"}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        return {"status": "unknown", "stale": True, "reason": f"metriques illisibles : {exc}"}
    age = max(time.time() - path.stat().st_mtime, 0.0)
    limit = max(30.0, 4 * float(data.get("heartbeat_interval_s", 5)))
    stopped_live = bool(data.get("stopped")) and data.get("mode") == "live"
    stale = stopped_live or (age > limit and not data.get("stopped"))
    if stopped_live:
        data["status"] = "unknown"
        data["reason"] = "pipeline live arrete proprement"
    if stale:
        data["status"] = "unknown"
        if not stopped_live:
            data["reason"] = f"metriques perimees ({age:.0f} s) : pipeline arrete ou bloque"
    return {**data, "age_seconds": round(age, 1), "stale": stale}


@router.get("/alerts")
def pipeline_alerts(limit: int = Query(50, ge=1, le=500)):
    path = monitor_dir() / ALERTS_FILE
    if not path.exists():
        return []
    lines = path.read_text(encoding="utf-8").splitlines()[-limit:]
    out = []
    for line in reversed(lines):
        try:
            out.append(json.loads(line))
        except ValueError:
            continue
    return out


class PipelineWatchdog:
    """Alerte si le pipeline live cesse de rafraichir ses metriques."""

    def __init__(self, interval_s: float = 5.0, startup_grace_s: float = 300.0, sink=None, clock=time.time):
        self.interval_s = interval_s
        self.startup_grace_s = startup_grace_s
        self.sink = sink or self._default_sink()
        self.clock = clock
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._started_at = clock()
        self._stale = False
        self._seen_live = False

    @staticmethod
    def _default_sink():
        sinks = [LogSink(), JsonlSink(monitor_dir() / ALERTS_FILE)]
        webhook = os.environ.get("IG_ALERT_WEBHOOK")
        if webhook:
            sinks.append(WebhookSink(webhook))
        return CompositeSink(*sinks)

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._started_at = self.clock()
        self._stale = False
        self._seen_live = False
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, daemon=True, name="ig-pipeline-watchdog")
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=max(self.interval_s + 1.0, 2.0))
            self._thread = None

    def check(self) -> dict:
        state = pipeline_lag()
        now = self.clock()
        reason = str(state.get("reason") or "")
        missing_initial_metrics = "aucune mesure" in reason.lower()
        if not state.get("stale") and state.get("status") != "unknown" and not state.get("stopped"):
            self._seen_live = True
        within_startup_grace = not self._seen_live and now - self._started_at < self.startup_grace_s
        is_stale = bool(state.get("stale")) and not (missing_initial_metrics and within_startup_grace)

        if is_stale and not self._stale:
            threshold = self.startup_grace_s if missing_initial_metrics else max(
                30.0, 4.0 * float(state.get("heartbeat_interval_s", 5.0)))
            self._emit("firing", "crit", state.get("age_seconds"), threshold,
                       reason or "Le pipeline ne met plus a jour ses metriques.")
        elif not is_stale and self._stale:
            self._emit("resolved", "ok", state.get("age_seconds"), None,
                       "Les metriques du pipeline sont de nouveau a jour.")
        self._stale = is_stale
        return state

    def _emit(self, state: str, severity: str, value, threshold, message: str) -> None:
        self.sink.emit({
            "ts": iso_utc(self.clock()),
            "alert": "PIPELINE_STALE",
            "state": state,
            "severity": severity,
            "value": value,
            "threshold": threshold,
            "message": message,
        })

    def _run(self) -> None:
        while not self._stop.wait(self.interval_s):
            try:
                self.check()
            except (OSError, ValueError, TypeError) as exc:
                print(f"[monitor] watchdog : lecture des metriques impossible : {exc}",
                      file=sys.stderr, flush=True)


watchdog = PipelineWatchdog(
    interval_s=float(os.environ.get("IG_MONITOR_WATCHDOG_INTERVAL_SECONDS", "5")),
    startup_grace_s=float(os.environ.get("IG_MONITOR_STARTUP_GRACE_SECONDS", "300")),
)
