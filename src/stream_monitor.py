"""IndustrialGuard - supervision du RETARD du pipeline streaming + alertes.

Ce que l'on mesure (toutes les `interval_s` secondes ET a chaque lot)
-------------------------------------------------------------------
  offsets en retard   fin du topic `events` - prochain offset a lire (par partition). C'est LA mesure
                      du retard : 0 = le pipeline a tout traite.
  age des evenements  heure de fin du lot - heure Kafka du plus ancien message du lot. Monte quand les
                      lots traitent des messages de plus en plus anciens (le pipeline n'arrive plus a suivre).
  silence             secondes depuis le dernier lot termine. Le battement de coeur tourne dans son propre
                      thread : un lot BLOQUE est detecte, ce qu'un calcul fait en fin de lot ne verrait jamais.
  utilisation         duree du lot / intervalle du trigger (>= 1 : le lot dure plus que l'intervalle).
  courtier            le broker repond-il aux requetes d'offsets ?

Alertes (avec hysteresis : une alerte n'est levee qu'apres `clear_after` mesures saines)
---------------------------------------------------------------------------------------
  LAG_OFFSETS        warn > 2 x max_offsets, crit > 10 x max_offsets   (desactivee en rattrapage --available-now)
  EVENT_AGE          warn > 30 s, crit > 120 s
  STALLED            crit : du retard existe et aucun lot termine depuis `stall_s` (60 s)
  BATCH_SLOW         warn : utilisation >= 0.9 sur 3 lots de suite
  BROKER_UNREACHABLE warn apres 3 echecs, crit apres 6
  evenements ponctuels : LEDGER_MISMATCH, PIPELINE_FAILED...

Sorties
-------
  <dir>/stream_lag.json    etat courant (lu par l'API : GET /api/pipeline/lag)
  <dir>/stream_lag.prom    memes mesures au format Prometheus (textfile collector)
  <dir>/alerts.jsonl       historique des alertes (GET /api/pipeline/alerts)
  console + webhook HTTP optionnel (IG_ALERT_WEBHOOK, compatible Slack/Teams « text »)

Un pipeline tue brutalement ne peut plus rien ecrire : surveillez AUSSI l'age du fichier
(l'API le fait : `stale`) ou `time() - ig_stream_updated_timestamp_seconds` dans Prometheus.
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
import urllib.request
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

from checkpoint_store import atomic_write_bytes, atomic_write_json

SRC_DIR = Path(__file__).resolve().parent
BASE_DIR = SRC_DIR.parent
DEFAULT_MONITOR_DIR = Path(os.environ.get("IG_MONITOR_DIR", BASE_DIR / "data" / "monitoring"))
METRICS_FILE = "stream_lag.json"
PROM_FILE = "stream_lag.prom"
ALERTS_FILE = "alerts.jsonl"
RANK = {"ok": 0, "warn": 1, "crit": 2}


def iso_utc(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass(frozen=True)
class MonitorConfig:
    trigger_seconds: float = 3.0
    max_offsets: int = 5000
    offsets_warn: int | None = None      # defaut : 2 x max_offsets
    offsets_crit: int | None = None      # defaut : 10 x max_offsets
    age_warn_s: float = 30.0
    age_crit_s: float = 120.0
    stall_s: float = 60.0
    slow_ratio: float = 0.9
    slow_batches: int = 3
    broker_warn_failures: int = 3
    broker_crit_failures: int = 6
    interval_s: float = 5.0
    clear_after: int = 3
    renotify_s: float = 600.0
    catchup: bool = False                # --available-now : un gros retard au depart est NORMAL

    @property
    def warn_offsets(self) -> int:
        return self.offsets_warn if self.offsets_warn is not None else 2 * self.max_offsets

    @property
    def crit_offsets(self) -> int:
        return self.offsets_crit if self.offsets_crit is not None else 10 * self.max_offsets


# ---------------------------------------------------------------
# Destinations des alertes (aucune ne doit jamais faire tomber le pipeline)
# ---------------------------------------------------------------
class LogSink:
    def emit(self, record: dict) -> None:
        print(f"[monitor] {record['severity'].upper():4s} {record['alert']} {record['state']} : {record['message']}",
              file=sys.stdout, flush=True)


class JsonlSink:
    def __init__(self, path: Path):
        self.path = Path(path)

    def emit(self, record: dict) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.path, "a", encoding="utf-8") as handle:
            handle.write(json.dumps(record, ensure_ascii=False) + "\n")
            handle.flush()
            os.fsync(handle.fileno())


class WebhookSink:
    """POST JSON (champ `text` pour Slack/Teams + champs structures). Envoi en arriere-plan, timeout court."""

    def __init__(self, url: str, timeout: float = 3.0):
        self.url, self.timeout = url, timeout

    def emit(self, record: dict) -> None:
        threading.Thread(target=self._post, args=(record,), daemon=True, name="ig-webhook").start()

    def _post(self, record: dict) -> None:
        body = json.dumps({"text": f"[{record['severity'].upper()}] {record['alert']} {record['state']} : "
                                   f"{record['message']}", **record}).encode("utf-8")
        request = urllib.request.Request(self.url, data=body, headers={"Content-Type": "application/json"})
        try:
            urllib.request.urlopen(request, timeout=self.timeout).close()
        except Exception as exc:  # noqa: BLE001
            print(f"[monitor] webhook injoignable : {exc}", file=sys.stderr, flush=True)


class CompositeSink:
    def __init__(self, *sinks):
        self.sinks = [s for s in sinks if s is not None]

    def emit(self, record: dict) -> None:
        for sink in self.sinks:
            try:
                sink.emit(record)
            except Exception as exc:  # noqa: BLE001
                print(f"[monitor] sink {type(sink).__name__} en echec : {exc}", file=sys.stderr, flush=True)


class AlertManager:
    """Etat des alertes : notifie aux changements d'etat, pas a chaque mesure."""

    def __init__(self, sink, clear_after: int = 3, renotify_s: float = 600.0, clock=time.time):
        self.sink, self.clear_after, self.renotify_s, self.clock = sink, clear_after, renotify_s, clock
        self.active: dict[str, dict] = {}

    def _notify(self, name: str, state: str, severity: str, value, threshold, message: str) -> None:
        self.sink.emit({"ts": iso_utc(self.clock()), "alert": name, "state": state, "severity": severity,
                        "value": value, "threshold": threshold, "message": message})

    def update(self, name: str, severity: str, value, threshold, message: str) -> None:
        now, current = self.clock(), self.active.get(name)
        if severity != "ok":
            if current is None:
                self.active[name] = dict(severity=severity, since=now, last=now, ok_streak=0)
                self._notify(name, "firing", severity, value, threshold, message)
            else:
                previous, current["ok_streak"] = current["severity"], 0
                current["severity"] = severity
                if severity != previous:
                    current["last"] = now
                    self._notify(name, "escalated" if RANK[severity] > RANK[previous] else "downgraded",
                                 severity, value, threshold, message)
                elif now - current["last"] >= self.renotify_s:
                    current["last"] = now
                    self._notify(name, "still_firing", severity, value, threshold, message)
            self.active[name].update(value=value, threshold=threshold, message=message)
        elif current is not None:
            current["ok_streak"] += 1
            if current["ok_streak"] >= self.clear_after:
                del self.active[name]
                self._notify(name, "resolved", "ok", value, threshold, message)

    def event(self, name: str, severity: str, message: str, value=None) -> None:
        self._notify(name, "event", severity, value, None, message)

    def snapshot(self) -> list[dict]:
        return [{"name": n, **{k: v for k, v in a.items() if k in ("severity", "value", "threshold", "message")},
                 "since": iso_utc(a["since"])} for n, a in sorted(self.active.items())]

    def worst(self) -> str:
        return max((a["severity"] for a in self.active.values()), key=RANK.get, default="ok")


# ---------------------------------------------------------------
# Fin des topics Kafka
# ---------------------------------------------------------------
class KafkaEndOffsets:
    """Appelable -> {partition: (debut, fin)} ; reconnexion automatique, jamais d'import Kafka a l'import."""

    def __init__(self, bootstrap: str, topic: str):
        self.bootstrap, self.topic, self._consumer = bootstrap, topic, None

    def __call__(self) -> dict[int, tuple[int, int]]:
        try:
            if self._consumer is None:
                from kafka import KafkaConsumer

                self._consumer = KafkaConsumer(bootstrap_servers=[self.bootstrap], enable_auto_commit=False,
                                               request_timeout_ms=5000)
            from kafka import TopicPartition

            partitions = self._consumer.partitions_for_topic(self.topic)
            if not partitions:
                raise RuntimeError(f"topic introuvable : {self.topic}")
            tps = [TopicPartition(self.topic, p) for p in sorted(partitions)]
            begin, end = self._consumer.beginning_offsets(tps), self._consumer.end_offsets(tps)
            return {tp.partition: (int(begin[tp]), int(end[tp])) for tp in tps}
        except Exception:
            self.close()
            raise

    def close(self) -> None:
        consumer, self._consumer = self._consumer, None
        if consumer is not None:
            try:
                consumer.close()
            except Exception:  # noqa: BLE001
                pass


# ---------------------------------------------------------------
# Le moniteur
# ---------------------------------------------------------------
class LagMonitor:
    def __init__(self, config: MonitorConfig | None = None, end_offsets=None, directory: Path | None = None,
                 sink=None, clock=time.time):
        self.cfg = config or MonitorConfig()
        self.end_offsets = end_offsets
        self.dir = Path(directory) if directory else DEFAULT_MONITOR_DIR
        self.clock = clock
        self._lock = threading.RLock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.alerts = AlertManager(sink or CompositeSink(LogSink(), JsonlSink(self.dir / ALERTS_FILE)),
                                   self.cfg.clear_after, self.cfg.renotify_s, clock)

        self.started_at = clock()
        self.next_offsets: dict[int, int] = {}
        self.watermarks: dict[int, tuple[int, int]] = {}
        self.broker_failures = 0
        self.broker_ok: bool | None = None
        self.last_batch: dict | None = None
        self.last_batch_at: float | None = None
        self.slow_streak = 0
        self.counters = dict(batches=0, rows=0, republish_skipped=0, ledger_mismatch=0)
        self.stopped = False

    # ---- alimentation par le pipeline ----------------------------------------
    def restore_offsets(self, offsets: dict[int, int]) -> None:
        with self._lock:
            self.next_offsets = {int(p): int(o) for p, o in offsets.items()}

    def on_batch(self, *, batch_id: int, rows: int, next_offsets: dict[int, int], seconds: float,
                 oldest_event_epoch: float | None = None, republish_skipped: int = 0,
                 ledger_mismatch: bool = False) -> None:
        with self._lock:
            now = self.clock()
            self.next_offsets = {int(p): int(o) for p, o in next_offsets.items()}
            age = None if oldest_event_epoch is None else max(now - oldest_event_epoch, 0.0)
            utilization = seconds / self.cfg.trigger_seconds if self.cfg.trigger_seconds > 0 else 0.0
            self.slow_streak = self.slow_streak + 1 if utilization >= self.cfg.slow_ratio else 0
            self.last_batch_at = now
            self.last_batch = dict(id=batch_id, rows=rows, seconds=round(seconds, 3), event_age_seconds=age,
                                   utilization=round(utilization, 3), completed_at=iso_utc(now))
            self.counters["batches"] += 1
            self.counters["rows"] += rows
            self.counters["republish_skipped"] += republish_skipped
            if ledger_mismatch:
                self.counters["ledger_mismatch"] += 1
                self.alerts.event("LEDGER_MISMATCH", "warn",
                                  f"le lot {batch_id} rejoue ne produit pas ce qui avait ete publie "
                                  "(modele ou donnees changes depuis le crash ?)", batch_id)
        self.heartbeat()

    def report_event(self, name: str, severity: str, message: str) -> None:
        with self._lock:
            self.alerts.event(name, severity, message)

    # ---- une evaluation ------------------------------------------------------
    def _refresh_broker(self) -> None:
        if self.end_offsets is None:
            return
        try:
            marks = self.end_offsets()
            with self._lock:
                self.watermarks, self.broker_failures, self.broker_ok = dict(marks), 0, True
        except Exception:  # noqa: BLE001
            with self._lock:
                self.broker_failures += 1
                self.broker_ok = False

    def _offset_lag(self) -> tuple[int | None, dict]:
        if not self.watermarks:
            return None, {}
        detail, total = {}, 0
        for partition, (begin, end) in sorted(self.watermarks.items()):
            following = max(self.next_offsets.get(partition, begin), begin)
            lag = max(end - following, 0)
            detail[str(partition)] = dict(next_offset=following, end_offset=end, lag=lag)
            total += lag
        return total, detail

    def heartbeat(self) -> dict:
        self._refresh_broker()
        with self._lock:
            return self._evaluate()

    def _evaluate(self) -> dict:
        cfg, now = self.cfg, self.clock()
        lag, detail = self._offset_lag()
        reference = self.last_batch_at if self.last_batch_at is not None else self.started_at
        silence = now - reference
        age = (self.last_batch or {}).get("event_age_seconds")
        fresh = (lag or 0) > 0 or silence <= max(2 * cfg.trigger_seconds, 10.0)

        if lag is not None:
            sev = "ok" if cfg.catchup else ("crit" if lag > cfg.crit_offsets else "warn" if lag > cfg.warn_offsets else "ok")
            self.alerts.update("LAG_OFFSETS", sev, lag, cfg.warn_offsets if sev != "crit" else cfg.crit_offsets,
                               f"{lag} messages de retard sur le topic events (seuils {cfg.warn_offsets}/{cfg.crit_offsets})")
            stalled = lag > 0 and silence > cfg.stall_s
            self.alerts.update("STALLED", "crit" if stalled else "ok", round(silence, 1), cfg.stall_s,
                               f"aucun lot termine depuis {silence:.0f} s alors que {lag} messages attendent")
        if age is not None:
            shown = age if fresh else 0.0
            sev = "crit" if shown > cfg.age_crit_s else "warn" if shown > cfg.age_warn_s else "ok"
            self.alerts.update("EVENT_AGE", sev, round(shown, 1), cfg.age_warn_s if sev != "crit" else cfg.age_crit_s,
                               f"les messages traites ont {shown:.0f} s d'age (seuils {cfg.age_warn_s:g}/{cfg.age_crit_s:g} s)")
        self.alerts.update("BATCH_SLOW", "warn" if self.slow_streak >= cfg.slow_batches else "ok",
                           (self.last_batch or {}).get("utilization"), cfg.slow_ratio,
                           f"{self.slow_streak} lots de suite durent presque autant que le trigger ({cfg.trigger_seconds:g} s)")
        if self.end_offsets is not None:
            f = self.broker_failures
            self.alerts.update("BROKER_UNREACHABLE", "crit" if f >= cfg.broker_crit_failures
                               else "warn" if f >= cfg.broker_warn_failures else "ok", f, cfg.broker_warn_failures,
                               f"{f} interrogations du broker en echec : le retard ne peut plus etre mesure")

        snapshot = dict(
            updated_at=iso_utc(now), updated_epoch=now, status=self.alerts.worst(), stopped=self.stopped,
            mode="catchup" if cfg.catchup else "live", pid=os.getpid(), heartbeat_interval_s=cfg.interval_s,
            lag=dict(offsets=lag, per_partition=detail, silence_seconds=round(silence, 1)),
            last_batch=self.last_batch,
            capacity_rows_per_s=round(cfg.max_offsets / cfg.trigger_seconds, 1) if cfg.trigger_seconds else None,
            broker=dict(reachable=self.broker_ok, consecutive_failures=self.broker_failures),
            counters=dict(self.counters), thresholds=asdict(cfg) | dict(offsets_warn=cfg.warn_offsets,
                                                                        offsets_crit=cfg.crit_offsets),
            alerts=self.alerts.snapshot())
        self._write(snapshot)
        return snapshot

    # ---- sorties -------------------------------------------------------------
    def _write(self, s: dict) -> None:
        try:
            atomic_write_json(self.dir / METRICS_FILE, s)
            atomic_write_bytes(self.dir / PROM_FILE, self._prometheus(s).encode("utf-8"))
        except OSError as exc:
            print(f"[monitor] ecriture des metriques impossible : {exc}", file=sys.stderr, flush=True)

    @staticmethod
    def _prometheus(s: dict) -> str:
        batch = s["last_batch"] or {}
        rows = [
            ("ig_stream_updated_timestamp_seconds", s["updated_epoch"], "derniere mise a jour des metriques"),
            ("ig_stream_offset_lag", s["lag"]["offsets"], "messages du topic events pas encore traites"),
            ("ig_stream_silence_seconds", s["lag"]["silence_seconds"], "secondes depuis le dernier lot termine"),
            ("ig_stream_event_age_seconds", batch.get("event_age_seconds"), "age du plus ancien message du dernier lot"),
            ("ig_stream_batch_seconds", batch.get("seconds"), "duree du dernier lot"),
            ("ig_stream_batch_utilization", batch.get("utilization"), "duree du lot / intervalle du trigger"),
            ("ig_stream_last_batch_id", batch.get("id"), "identifiant du dernier lot termine"),
            ("ig_stream_broker_failures", s["broker"]["consecutive_failures"], "echecs consecutifs d'interrogation du broker"),
            ("ig_stream_status", {"ok": 0, "warn": 1, "crit": 2}[s["status"]], "0 ok, 1 warn, 2 crit"),
        ] + [(f"ig_stream_{k}_total", v, f"compteur {k}") for k, v in s["counters"].items()]
        out = []
        for name, value, help_text in rows:
            if value is None:
                continue
            out += [f"# HELP {name} {help_text}", f"# TYPE {name} gauge", f"{name} {value}"]
        out += ["# HELP ig_stream_alert_active alerte active (1)", "# TYPE ig_stream_alert_active gauge"]
        out += [f'ig_stream_alert_active{{name="{a["name"]}",severity="{a["severity"]}"}} 1' for a in s["alerts"]]
        return "\n".join(out) + "\n"

    def snapshot(self) -> dict:
        with self._lock:
            return self._evaluate()

    # ---- battement de coeur --------------------------------------------------
    def start(self) -> None:
        if self._thread is not None:
            return
        self.heartbeat()
        self._thread = threading.Thread(target=self._run, daemon=True, name="ig-lag-monitor")
        self._thread.start()

    def _run(self) -> None:
        while not self._stop.wait(self.cfg.interval_s):
            try:
                self.heartbeat()
            except Exception as exc:  # noqa: BLE001
                print(f"[monitor] erreur : {exc}", file=sys.stderr, flush=True)

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5)
        with self._lock:
            self.stopped = True
            try:
                self._evaluate()
            except Exception:  # noqa: BLE001
                pass
        close = getattr(self.end_offsets, "close", None)
        if close:
            close()
