from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import re
import sys
import time
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

SRC_DIR = Path(__file__).resolve().parent
BASE_DIR = SRC_DIR.parent
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

import live_scorer as ls  # noqa: E402  (FeatureEngine, Scorer, format des predictions)
import stream_monitor as sm  # noqa: E402
from checkpoint_store import (  # noqa: E402
    ENV_STATE_DIR, LEGACY_ROOT, CheckpointRoot, CheckpointStorageError, assess_durability, atomic_write_bytes,
    check_resume_consistency, checkpoint_status, local_listing, probe_directory, remove_leftovers,
    replace_durably, require_durable_requested, resolve_root)
from hai_schema import ALL_COLUMNS, SENSOR_COLUMNS, TIMESTAMP_FORMAT, kafka_json_schema  # noqa: E402
from sink_ledger import BatchLedger, fingerprint  # noqa: E402

KAFKA_COLUMNS = ["ingestion_timestamp", "kafka_offset", "kafka_partition"]
STATE_NAME = "pipeline_state.npz"
PREV_NAME = "pipeline_state.prev.npz"
STATE_VERSION = 2  
CHECKPOINT_NAME = "industrialguard_live_pipeline"
STATE_DIR_NAME = "industrialguard_live_pipeline_state"


class StateCorruptError(RuntimeError):
    """Le fichier d'etat est illisible ou sa somme de controle ne correspond pas."""


class StateGapError(RuntimeError):
    """Spark demande un lot plus loin que celui que l'etat connait : des lots manquent."""


@dataclass(frozen=True)
class Layout:
    """Dossiers de sortie (les memes que la chaine batch, pour que l'API et reset_live les retrouvent)."""

    bronze: Path = BASE_DIR / "data" / "bronze" / "industrialguard_live"
    silver: Path = BASE_DIR / "data" / "silver" / "industrialguard_live"
    features: Path = BASE_DIR / "data" / "features" / "industrialguard_live"
    alerts: Path = BASE_DIR / "data" / "alerts" / "industrialguard_live"
    checkpoint: Path | str = LEGACY_ROOT / CHECKPOINT_NAME
    state: Path = LEGACY_ROOT / STATE_DIR_NAME
    monitoring: Path = sm.DEFAULT_MONITOR_DIR

    @classmethod
    def from_root(cls, root: CheckpointRoot, state_dir: Path | None = None, monitoring: Path | None = None) -> "Layout":
        """Checkpoint Spark + etat + ledger sous une racine durable (voir checkpoint_store.py)."""
        if state_dir is None:
            if root.remote:
                raise CheckpointStorageError(
                    f"Checkpoint distant ({root.location}) : precisez --state-dir (ou {ENV_STATE_DIR}), un dossier "
                    "LOCAL durable pour l'etat du pipeline et le ledger.")
            state_dir = root.local / STATE_DIR_NAME
        return cls(checkpoint=root.child(CHECKPOINT_NAME), state=Path(state_dir),
                   monitoring=monitoring or sm.DEFAULT_MONITOR_DIR)


# ---------------------------------------------------------------
# Schemas Parquet (memes types que la chaine batch Spark)
# ---------------------------------------------------------------
_ARROW = {"double": pa.float64(), "float": pa.float32(), "integer": pa.int32(), "long": pa.int64()}
_KIND = dict(SENSOR_COLUMNS)
_TS = pa.timestamp("us")

BRONZE_COLUMNS = list(ALL_COLUMNS) + KAFKA_COLUMNS
BRONZE_SCHEMA = pa.schema(
    [(c, _TS if c == "timestamp" else _ARROW[_KIND[c]]) for c in ALL_COLUMNS]
    + [("ingestion_timestamp", _TS), ("kafka_offset", pa.int64()), ("kafka_partition", pa.int32())]
)

_STAT = re.compile(r"^(?P<sensor>.+)_(?P<stat>mean|std|min|max)_60$")
_DIFF = re.compile(r"^(?P<sensor>.+)_diff$")


def feature_arrow_type(name: str) -> pa.DataType:
    stat = _STAT.match(name)
    if stat and stat["stat"] in ("mean", "std"):
        return pa.float64()
    diff = _DIFF.match(name)
    sensor = stat["sensor"] if stat else diff["sensor"] if diff else name
    return _ARROW[_KIND[sensor]]


def feature_columns(sensors: list[str]) -> list[str]:
    """Ordre du modele : 6 blocs x capteurs (valeur, diff, mean, std, min, max)."""
    return list(sensors) + [f"{s}_{block}" for block in ls.BLOCKS[1:] for s in sensors]


def _array(values, kind: pa.DataType) -> pa.Array:
    return pa.array(np.asarray(values, dtype=np.float64), type=pa.float64()).cast(kind, safe=False)


def write_part(table: pa.Table, directory: Path, batch_id: int) -> None:
    """part-<batch>.parquet, ecrit a cote puis renomme : l'API ne voit jamais un fichier incomplet."""
    directory.mkdir(parents=True, exist_ok=True)
    final = directory / f"part-{batch_id:06d}.parquet"
    temp = directory / f".part-{batch_id:06d}.tmp"
    pq.write_table(table, temp, compression="snappy", coerce_timestamps="us",
                   allow_truncated_timestamps=True)
    replace_durably(temp, final)  # fsync + renommage atomique + fsync du dossier


# ---------------------------------------------------------------
# Le pipeline (sans Spark : testable avec de simples DataFrames)
# ---------------------------------------------------------------
class MicroBatchPipeline:
    def __init__(self, scorer: ls.Scorer, layout: Layout | None = None, top_k: int = 5,
                 rewind_seconds: int = ls.REWIND_SECONDS, monitor: sm.LagMonitor | None = None):
        self.scorer = scorer
        self.layout = layout or Layout()
        self.monitor = monitor
        self.ledger = BatchLedger(self.layout.state / "ledger")
        self.fault_hook = None  # tests de crash : fonction(point) qui leve une exception
        self.next_offsets: dict[int, int] = {}
        self.top_k = top_k
        self.rewind = rewind_seconds
        self.sensors = list(scorer.sensors)
        self.columns = feature_columns(self.sensors)
        self.feature_schema = pa.schema(
            [("timestamp", _TS), ("n_points", pa.int64())]
            + [(c, feature_arrow_type(c)) for c in self.columns]
            + [("label", _ARROW[_KIND["label"]])]
        )
        missing = [s for s in self.sensors if s not in ALL_COLUMNS]
        if missing:
            raise ValueError(f"Capteurs du modele absents du schema HAI : {missing[:5]}")

        self.engine = ls.FeatureEngine(scorer.n)
        self.last_epoch: int | None = None
        self.last_batch_id = -1
        self.runs = 0
        self.totals = dict(batches=0, bronze=0, silver=0, features=0, predictions=0, alerts=0,
                           invalid=0, duplicates=0, missing_seconds=0, republish_skipped=0, ledger_mismatch=0)

    # ---- etat persistant ----------------------------------------------------
    @property
    def state_file(self) -> Path:
        return self.layout.state / STATE_NAME

    @property
    def prev_file(self) -> Path:
        return self.layout.state / PREV_NAME

    @property
    def has_state(self) -> bool:
        return self.state_file.exists() or self.prev_file.exists()

    @staticmethod
    def _checksum(rows: np.ndarray, prev: np.ndarray, batch_id: int, epoch: int, runs: int, offsets: str) -> str:
        digest = hashlib.sha256()
        digest.update(np.ascontiguousarray(rows).tobytes())
        digest.update(np.ascontiguousarray(prev).tobytes())
        digest.update(f"{batch_id}|{epoch}|{runs}|{offsets}".encode("utf-8"))
        return digest.hexdigest()

    def _load_state(self, path: Path) -> None:
        try:
            with np.load(path) as state:
                rows, prev = state["rows"], state["prev"]
                batch_id, epoch, runs = int(state["last_batch_id"]), int(state["last_epoch"]), int(state["runs"])
                version = int(state["state_version"]) if "state_version" in state.files else 1
                offsets = str(state["offsets"]) if "offsets" in state.files else "{}"
                stored = str(state["checksum"]) if "checksum" in state.files else None
        except Exception as exc:  # noqa: BLE001 - zip tronque, cle absente...
            raise StateCorruptError(f"{path} illisible : {exc}") from exc
        if version > STATE_VERSION:
            raise StateCorruptError(f"{path} est au format {version}, plus recent que ce code ({STATE_VERSION}) : "
                                    "mettez le code a jour avant de reprendre.")
        if stored is not None and stored != self._checksum(rows, prev, batch_id, epoch, runs, offsets):
            raise StateCorruptError(f"{path} : somme de controle invalide (fichier altere).")
        self.last_batch_id = batch_id
        self.last_epoch = None if epoch < 0 else epoch
        self.runs = runs
        self.next_offsets = {int(k): int(v) for k, v in json.loads(offsets).items()}
        self.engine.reset()
        self.engine.rows.extend(list(rows))
        self.engine.prev = prev if prev.size else None

    def restore(self) -> bool:
        """Recharge le dernier etat valide (fichier principal, sinon copie .prev). False = premier demarrage."""
        for directory in (self.layout.bronze, self.layout.silver, self.layout.features, self.layout.alerts,
                          self.layout.state):
            remove_leftovers(directory)  # fichiers .tmp laisses par un crash
        errors = []
        for candidate in (self.state_file, self.prev_file):
            if not candidate.exists():
                continue
            try:
                self._load_state(candidate)
            except StateCorruptError as exc:
                errors.append(str(exc))
                continue
            if candidate is self.prev_file:
                print(f"[pipeline] ATTENTION : etat principal inutilisable, reprise sur la copie precedente "
                      f"(lot {self.last_batch_id}). {'; '.join(errors)}", flush=True)
            self._sync_monitor()
            return True
        if errors:
            raise StateCorruptError("Aucun etat valide : " + " | ".join(errors) +
                                    " -> restaurez une sauvegarde ou lancez .\\reset_live.ps1.")
        return False

    def _save_state(self, batch_id: int) -> None:
        """Ecriture atomique et durable ; l'ancien etat devient `.prev` (reprise si le principal est altere)."""
        rows = np.asarray(self.engine.rows) if self.engine.rows else np.empty((0, self.scorer.n))
        prev = self.engine.prev if self.engine.prev is not None else np.empty(0)
        epoch = -1 if self.last_epoch is None else self.last_epoch
        offsets = json.dumps({str(k): v for k, v in sorted(self.next_offsets.items())})
        buffer = io.BytesIO()
        np.savez(buffer, rows=rows, prev=prev, last_batch_id=batch_id, last_epoch=epoch, runs=self.runs,
                 state_version=STATE_VERSION, offsets=np.asarray(offsets),
                 checksum=np.asarray(self._checksum(rows, prev, batch_id, epoch, self.runs, offsets)))
        self.layout.state.mkdir(parents=True, exist_ok=True)
        if self.state_file.exists():
            atomic_write_bytes(self.prev_file, self.state_file.read_bytes())
        atomic_write_bytes(self.state_file, buffer.getvalue())
        self.last_batch_id = batch_id

    def _rollback(self) -> None:
        """Un lot a echoue : on oublie ce qu'il a deja fait en memoire (l'etat disque reste celui du dernier lot valide)."""
        if not self.has_state or not self._try_restore():
            self.engine.reset()
            self.last_epoch, self.last_batch_id, self.runs, self.next_offsets = None, -1, 0, {}

    def _try_restore(self) -> bool:
        try:
            return self.restore()
        except StateCorruptError:
            return False

    def _sync_monitor(self) -> None:
        if self.monitor is not None:
            self.monitor.restore_offsets(self.next_offsets)

    def _hook(self, point: str) -> None:
        if self.fault_hook is not None:
            self.fault_hook(point)

    def _new_run(self) -> None:
        """Le fichier source est rejoue depuis le debut : on repart d'une fenetre vide."""
        self.engine.reset()
        self.last_epoch = None
        self.runs += 1

    # ---- un micro-lot ---------------------------------------------------------
    def process(self, bronze: pd.DataFrame, batch_id: int, publish) -> dict:
        started = time.perf_counter()
        stats = dict(batch_id=batch_id, skipped=False, bronze=len(bronze), silver=0, features=0,
                     alerts=0, invalid=0, duplicates=0, missing_seconds=0, rewinds=0,
                     republish_skipped=0, ledger_mismatch=False)
        if batch_id <= self.last_batch_id:  # lot deja termine (rejeu apres redemarrage)
            stats.update(skipped=True, bronze=0)
            return stats
        if batch_id > self.last_batch_id + 1:
            raise StateGapError(
                f"Spark demande le lot {batch_id} alors que le dernier lot connu de l'etat est {self.last_batch_id} : "
                f"les lots {self.last_batch_id + 1} a {batch_id - 1} manquent (etat ancien restaure, ou checkpoint "
                "plus avance que l'etat). Restaurez l'etat correspondant au checkpoint ou lancez reset_live.ps1.")

        oldest = None
        try:
            if len(bronze):
                bronze = self._normalize(bronze)
                oldest = bronze["ingestion_timestamp"].min().to_pydatetime().timestamp()
                # 1. BRONZE : tout ce qui arrive, tel quel
                write_part(pa.Table.from_pandas(bronze[BRONZE_COLUMNS], schema=BRONZE_SCHEMA,
                                                preserve_index=False, safe=False),
                           self.layout.bronze, batch_id)
                self._hook("after_bronze")
                # 2-4. SILVER -> FEATURES -> SCORING -> publication
                self._silver_to_scoring(bronze, batch_id, publish, stats)
                for partition, offset in bronze.groupby("kafka_partition")["kafka_offset"].max().items():
                    self.next_offsets[int(partition)] = max(self.next_offsets.get(int(partition), 0), int(offset) + 1)

            self._save_state(batch_id)  # POINT DE VALIDATION du lot
            self._hook("after_state")
        except BaseException:
            self._rollback()
            raise

        self.ledger.prune(batch_id)
        self.totals["batches"] += 1
        for key in ("bronze", "silver", "features", "alerts", "invalid", "duplicates", "missing_seconds",
                    "republish_skipped"):
            self.totals[key] += stats[key]
        self.totals["ledger_mismatch"] += int(stats["ledger_mismatch"])
        self.totals["predictions"] += stats["features"]
        stats["seconds"] = round(time.perf_counter() - started, 2)
        self._report(stats, oldest)
        return stats

    def _report(self, stats: dict, oldest_event_epoch: float | None) -> None:
        if self.monitor is None:
            return
        try:  # la supervision ne doit JAMAIS faire echouer un lot
            self.monitor.on_batch(batch_id=stats["batch_id"], rows=stats["bronze"], next_offsets=self.next_offsets,
                                  seconds=stats["seconds"], oldest_event_epoch=oldest_event_epoch,
                                  republish_skipped=stats["republish_skipped"],
                                  ledger_mismatch=stats["ledger_mismatch"])
        except Exception as exc:  # noqa: BLE001
            print(f"[pipeline] supervision en erreur (ignoree) : {exc}", flush=True)

    def _normalize(self, frame: pd.DataFrame) -> pd.DataFrame:
        frame = frame.copy()
        for name in ("timestamp", "ingestion_timestamp"):
            values = pd.to_datetime(frame[name])
            frame[name] = values.dt.tz_localize(None) if values.dt.tz is not None else values
        return frame

    def _valid_mask(self, frame: pd.DataFrame) -> np.ndarray:
        values = frame[self.sensors].apply(pd.to_numeric, errors="coerce").to_numpy(np.float64)
        return (
            frame["timestamp"].notna().to_numpy()
            & frame[KAFKA_COLUMNS].notna().all(axis=1).to_numpy()
            & frame["label"].isin([0, 1]).to_numpy()
            & np.isfinite(values).all(axis=1)
        )

    def _silver_to_scoring(self, bronze: pd.DataFrame, batch_id: int, publish, stats: dict) -> None:
        mask = self._valid_mask(bronze)
        stats["invalid"] = int((~mask).sum())
        valid = bronze[mask].sort_values("kafka_offset", kind="stable").reset_index(drop=True)
        if valid.empty:
            return

        epochs = valid["timestamp"].to_numpy("datetime64[s]").astype(np.int64)
        starts = np.flatnonzero(np.diff(epochs) < -self.rewind) + 1  # retours en arriere DANS le lot
        silver_parts, moments, labels, points, matrix = [], [], [], [], []

        for index, rows in enumerate(np.split(np.arange(len(valid)), starts)):
            segment = valid.iloc[rows]
            if index > 0 or (self.last_epoch is not None and epochs[rows[0]] < self.last_epoch - self.rewind):
                self._new_run()
                stats["rewinds"] += 1

            # SILVER : une ligne par seconde (la plus recente gagne), rien d'ancien
            before = len(segment)
            segment = (segment.sort_values(["timestamp", "ingestion_timestamp", "kafka_offset",
                                            "kafka_partition"], kind="stable")
                       .drop_duplicates("timestamp", keep="last"))
            seconds = segment["timestamp"].to_numpy("datetime64[s]").astype(np.int64)
            if self.last_epoch is not None:
                segment, seconds = segment[seconds > self.last_epoch], seconds[seconds > self.last_epoch]
            stats["duplicates"] += before - len(segment)
            if segment.empty:
                continue

            anchor = seconds if self.last_epoch is None else np.concatenate(([self.last_epoch], seconds))
            gaps = np.diff(anchor)
            stats["missing_seconds"] += int((gaps[gaps > 1] - 1).sum())
            self.last_epoch = int(seconds[-1])
            silver_parts.append(segment)

            # FEATURES : la fenetre de 60 lignes continue d'un lot a l'autre
            for position, vector in enumerate(segment[self.sensors].to_numpy(np.float64)):
                out = self.engine.push(vector)
                if out is None:
                    continue
                matrix.append(out[0])
                points.append(out[1])
                moments.append(segment["timestamp"].iloc[position])
                labels.append(int(segment["label"].iloc[position]))

        if not silver_parts:
            return
        silver = pd.concat(silver_parts, ignore_index=True)
        stats["silver"] = len(silver)
        for day, part in silver.groupby(silver["timestamp"].dt.date, sort=True):
            write_part(pa.Table.from_pandas(part[BRONZE_COLUMNS], schema=BRONZE_SCHEMA,
                                            preserve_index=False, safe=False),
                       self.layout.silver / f"event_date={day}", batch_id)
        self._hook("after_silver")
        if not matrix:
            return

        features = np.vstack(matrix)
        stamps = pd.Series(moments)
        write_part(self._features_table(stamps, points, features, labels), self.layout.features, batch_id)
        self._hook("after_features")

        # SCORING : score + contribution de chaque capteur
        scores, contributions = self.scorer.score(features)
        alerts = scores >= self.scorer.threshold
        stats["features"], stats["alerts"] = len(scores), int(alerts.sum())
        write_part(pa.table({
            "window_start": pa.array(stamps.to_numpy("datetime64[us]"), type=_TS),
            "window_end": pa.array((stamps + pd.Timedelta(seconds=1)).to_numpy("datetime64[us]"), type=_TS),
            "n_points": pa.array(points, type=pa.int64()),
            "has_attack": pa.array(np.asarray(labels) == 1),
            "score": pa.array(scores, type=pa.float64()),
            "is_alert": pa.array(alerts),
        }), self.layout.alerts, batch_id)
        self._hook("after_alerts")

        messages = []
        for moment, n, score, contribution in zip(stamps, points, scores, contributions):
            message = ls.prediction_message(self.scorer, moment.to_pydatetime(), n, score, contribution, self.top_k)
            # identifiant unique et STABLE (meme valeur au rejeu) : sert de cle Kafka et de cle de deduplication
            message.update(message_id=f"{self.runs}:{message['window_start']}", run=self.runs, batch_id=batch_id)
            messages.append(message)
        self._publish_once(batch_id, messages, publish, stats)

    def _publish_once(self, batch_id: int, messages: list[dict], publish, stats: dict) -> None:
        """Publie le lot dans Kafka UNE seule fois, meme s'il est rejoue apres un crash (voir sink_ledger.py)."""
        known = self.ledger.get(batch_id)
        if known is not None:  # deja publie et confirme par Kafka : on ne republie rien
            stats["republish_skipped"] = len(messages)
            if known["count"] != len(messages) or known["fingerprint"] != fingerprint(messages):
                stats["ledger_mismatch"] = True
                print(f"[pipeline] ATTENTION : le lot {batch_id} rejoue differe de ce qui avait ete publie "
                      f"({known['count']} -> {len(messages)} messages ou scores differents).", flush=True)
            return
        batch_publisher = getattr(publish, "publish_batch", None)
        if batch_publisher is not None:
            if not batch_publisher(batch_id, messages):
                stats["republish_skipped"] = len(messages)
        else:
            publish(messages)  # leve une exception si Kafka n'a pas tout confirme : le lot n'est alors PAS valide
        self._hook("after_publish")
        self.ledger.mark_published(batch_id, messages, self.runs)
        self._hook("after_ledger")

    def _features_table(self, stamps, points, features: np.ndarray, labels) -> pa.Table:
        arrays = [pa.array(stamps.to_numpy("datetime64[us]"), type=_TS), pa.array(points, type=pa.int64())]
        arrays += [_array(features[:, i], self.feature_schema.field(2 + i).type)
                   for i in range(features.shape[1])]
        arrays.append(pa.array(labels, type=self.feature_schema.field("label").type))
        return pa.Table.from_arrays(arrays, schema=self.feature_schema)


# ---------------------------------------------------------------
# Publication Kafka (predictions)
# ---------------------------------------------------------------
class KafkaPublisher:
    """Publie chaque lot dans une transaction Kafka atomique, avec des identifiants stables."""

    def __init__(self, bootstrap: str, topic: str):
        import kafka

        self.topic = topic
        self.ledger_topic = os.environ.get("IG_KAFKA_BATCH_LEDGER_TOPIC", f"{topic}.batch-ledger")
        replication_factor = int(os.environ.get("IG_KAFKA_LEDGER_REPLICATION_FACTOR", "1"))
        if replication_factor < 1:
            raise ValueError("IG_KAFKA_LEDGER_REPLICATION_FACTOR doit etre superieur ou egal a 1.")
        self._ensure_batch_ledger_topic(bootstrap, replication_factor)

        options = dict(bootstrap_servers=[bootstrap], acks="all", retries=10, linger_ms=5,
                       max_in_flight_requests_per_connection=1, enable_idempotence=True,
                       transactional_id=os.environ.get("IG_KAFKA_TRANSACTIONAL_ID",
                                                       "industrialguard-live-predictions"))
        self.producer = kafka.KafkaProducer(**options)
        try:
            self.producer.init_transactions()
            self._published_batches = self._load_published_batches(bootstrap)
        except Exception:
            self.producer.close()
            raise

    def __call__(self, messages: list[dict]) -> None:
        if messages:
            self.publish_batch(int(messages[0]["batch_id"]), messages)

    def publish_batch(self, batch_id: int, messages: list[dict]) -> bool:
        """Commit predictions and a compacted batch marker atomically; False means already committed."""
        expected = (len(messages), fingerprint(messages))
        known = self._published_batches.get(batch_id)
        if known is not None:
            if known != expected:
                raise RuntimeError(f"Le lot Kafka {batch_id} a deja ete valide avec un contenu different.")
            return False

        self.producer.begin_transaction()
        try:
            futures = [
                self.producer.send(
                    self.topic,
                    key=body["message_id"].encode("utf-8"),
                    value=json.dumps(body, separators=(",", ":")).encode("utf-8"),
                    headers=[("batch_id", str(body["batch_id"]).encode()), ("run", str(body["run"]).encode())],
                )
                for body in messages
            ]
            futures.append(self.producer.send(
                self.ledger_topic,
                key=f"{batch_id:020d}".encode("ascii"),
                value=json.dumps({"batch_id": batch_id, "count": expected[0],
                                  "fingerprint": expected[1]}, separators=(",", ":")).encode("utf-8"),
            ))
            self.producer.flush()
            failed = [f.exception for f in futures if f.failed()]
            if failed:
                raise RuntimeError(f"{len(failed)} enregistrement(s) Kafka non confirme(s) : {failed[0]}")
            self.producer.commit_transaction()
        except Exception as exc:
            try:
                self.producer.abort_transaction()
            except Exception as abort_exc:
                raise RuntimeError(f"Echec de publication Kafka et impossible d'annuler la transaction : "
                                   f"{abort_exc}") from exc
            raise
        self._published_batches[batch_id] = expected
        return True

    def _ensure_batch_ledger_topic(self, bootstrap: str, replication_factor: int) -> None:
        from kafka.admin import KafkaAdminClient, NewTopic

        admin = KafkaAdminClient(bootstrap_servers=[bootstrap], client_id="industrialguard-ledger-admin")
        try:
            if self.ledger_topic not in admin.list_topics():
                admin.create_topics([NewTopic(
                    self.ledger_topic, num_partitions=1, replication_factor=replication_factor,
                    topic_configs={"cleanup.policy": "compact"},
                )], wait_for_metadata=True)
        finally:
            admin.close()

    def _load_published_batches(self, bootstrap: str) -> dict[int, tuple[int, str]]:
        from kafka import KafkaConsumer, TopicPartition

        consumer = KafkaConsumer(bootstrap_servers=[bootstrap], enable_auto_commit=False,
                                 auto_offset_reset="earliest", consumer_timeout_ms=1000,
                                 isolation_level="read_committed")
        loaded: dict[int, tuple[int, str]] = {}
        try:
            partitions = consumer.partitions_for_topic(self.ledger_topic)
            if not partitions:
                raise RuntimeError(f"Topic ledger sans partition : {self.ledger_topic}")
            assigned = [TopicPartition(self.ledger_topic, partition) for partition in sorted(partitions)]
            consumer.assign(assigned)
            consumer.seek_to_beginning(*assigned)
            for record in consumer:
                try:
                    marker = json.loads(record.value.decode("utf-8"))
                    batch_id = int(marker["batch_id"])
                    value = (int(marker["count"]), str(marker["fingerprint"]))
                except (UnicodeDecodeError, ValueError, KeyError, TypeError) as exc:
                    raise RuntimeError(f"Marqueur invalide dans {self.ledger_topic} a l'offset "
                                       f"{record.offset}.") from exc
                previous = loaded.get(batch_id)
                if previous is not None and previous != value:
                    raise RuntimeError(f"Contenu divergent pour le lot {batch_id} dans {self.ledger_topic}.")
                loaded[batch_id] = value
        finally:
            consumer.close()
        return loaded

    def close(self) -> None:
        self.producer.close()


# ---------------------------------------------------------------
# Spark : lecture Kafka par micro-lots
# ---------------------------------------------------------------
def kafka_package() -> str:
    import pyspark

    version = pyspark.__version__
    scala = "2.13" if int(version.split(".")[0]) >= 4 else "2.12"
    return f"org.apache.spark:spark-sql-kafka-0-10_{scala}:{version}"


def decode(raw):
    """Lignes Kafka brutes -> colonnes Bronze (JSON decode + metadonnees).

    `ingestion_timestamp` = horodatage du message dans Kafka (et non l'heure du traitement) : un lot
    rejoue apres un crash redonne EXACTEMENT les memes fichiers, et il sert a mesurer l'age des messages.
    """
    from pyspark.sql import functions as F

    return (
        raw.select(
            F.from_json(F.col("value").cast("string"), kafka_json_schema()).alias("data"),
            F.col("timestamp").cast("timestamp").alias("ingestion_timestamp"),
            F.col("offset").cast("long").alias("kafka_offset"),
            F.col("partition").cast("int").alias("kafka_partition"),
        )
        .select("data.*", *KAFKA_COLUMNS)
        .withColumn("timestamp", F.to_timestamp(F.col("timestamp"), TIMESTAMP_FORMAT))
        .select(*ALL_COLUMNS, *KAFKA_COLUMNS)
    )


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="IndustrialGuard - pipeline micro-batch")
    p.add_argument("--bootstrap", default="localhost:9094")
    p.add_argument("--events-topic", default="industrialguard.live.events")
    p.add_argument("--predictions-topic", default="industrialguard.live.predictions")
    p.add_argument("--model", type=Path, default=ls.MODEL_PATH)
    p.add_argument("--trigger-seconds", type=float, default=5.0, help="duree entre deux micro-lots")
    p.add_argument("--max-offsets", type=int, default=5000, help="messages maximum par micro-lot")
    p.add_argument("--top-sensors", type=int, default=5)
    p.add_argument("--available-now", action="store_true",
                   help="rattrape l'existant par micro-lots puis s'arrete")
    dur = p.add_argument_group("checkpoint durable")
    dur.add_argument("--checkpoint-root", help="racine des checkpoints (defaut : IG_CHECKPOINT_ROOT, sinon "
                                               "data/stream_checkpoint) ; local, monte ou hdfs:// s3a:// abfss://")
    dur.add_argument("--state-dir", help="dossier LOCAL de l'etat et du ledger (obligatoire si la racine est distante)")
    dur.add_argument("--require-durable-checkpoint", action="store_true",
                     help="refuse de demarrer si un emplacement est volatil (/tmp...) ; aussi IG_REQUIRE_DURABLE_CHECKPOINT=1")
    mon = p.add_argument_group("supervision du retard")
    mon.add_argument("--monitor-dir", type=Path, help="sortie des metriques et alertes (defaut : data/monitoring)")
    mon.add_argument("--no-monitor", action="store_true")
    mon.add_argument("--monitor-interval", type=float, default=5.0, help="secondes entre deux mesures")
    mon.add_argument("--lag-warn-offsets", type=int, help="defaut : 2 x --max-offsets")
    mon.add_argument("--lag-crit-offsets", type=int, help="defaut : 10 x --max-offsets")
    mon.add_argument("--age-warn-seconds", type=float, default=30.0)
    mon.add_argument("--age-crit-seconds", type=float, default=120.0)
    mon.add_argument("--stall-seconds", type=float, default=60.0, help="retard + aucun lot depuis ce delai = alerte")
    mon.add_argument("--alert-webhook", default=os.environ.get("IG_ALERT_WEBHOOK"),
                     help="URL recevant les alertes en JSON (defaut : IG_ALERT_WEBHOOK)")
    return p.parse_args(argv)


def has_files(path: Path) -> bool:
    return path.exists() and any(path.iterdir())


def hadoop_listing(spark):
    """Liste un dossier du systeme de fichiers Hadoop (hdfs://, s3a://, abfss://...) pour les controles de reprise."""
    def listing(location: str) -> list[str]:
        path = spark._jvm.org.apache.hadoop.fs.Path(location)
        fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
        if not fs.exists(path):
            return []
        statuses = fs.listStatus(path)
        return [statuses[i].getPath().getName() for i in range(len(statuses))]

    return listing


def build_monitor(args, layout: Layout):
    if args.no_monitor:
        return None
    config = sm.MonitorConfig(
        trigger_seconds=args.trigger_seconds, max_offsets=args.max_offsets, offsets_warn=args.lag_warn_offsets,
        offsets_crit=args.lag_crit_offsets, age_warn_s=args.age_warn_seconds, age_crit_s=args.age_crit_seconds,
        stall_s=args.stall_seconds, interval_s=args.monitor_interval, catchup=args.available_now)
    sink = sm.CompositeSink(sm.LogSink(), sm.JsonlSink(layout.monitoring / sm.ALERTS_FILE),
                            sm.WebhookSink(args.alert_webhook) if args.alert_webhook else None)
    return sm.LagMonitor(config, sm.KafkaEndOffsets(args.bootstrap, args.events_topic), layout.monitoring, sink)


def main(argv=None) -> int:
    args = parse_args(argv)
    if args.max_offsets <= 0 or args.trigger_seconds <= 0:
        raise ValueError("--max-offsets et --trigger-seconds doivent etre strictement positifs.")

    # ---- emplacement durable du checkpoint
    root = resolve_root(args.checkpoint_root)
    state_dir = args.state_dir or os.environ.get(ENV_STATE_DIR)
    layout = Layout.from_root(root, Path(state_dir) if state_dir else None, args.monitor_dir)
    report = assess_durability(root, layout.state)
    strict = require_durable_requested(args.require_durable_checkpoint)
    if report.problems and strict:
        raise CheckpointStorageError("Checkpoint non durable refuse (--require-durable-checkpoint) :\n  - "
                                     + "\n  - ".join(report.problems))
    for directory in ([] if root.remote else [root.local]) + [layout.state]:
        report.warnings += probe_directory(directory)

    scorer = ls.load_model(args.model)
    monitor = build_monitor(args, layout)
    pipeline = MicroBatchPipeline(scorer, layout, top_k=args.top_sensors, monitor=monitor)

    local_check = not root.remote
    if local_check:  # stockage distant : le controle se fait apres le demarrage de Spark (Hadoop FS)
        exists, committed = checkpoint_status(local_listing, str(layout.checkpoint))
        note = check_resume_consistency(exists, committed, pipeline.has_state, str(layout.checkpoint),
                                        str(pipeline.state_file))
    resumed = pipeline.restore()

    print("=" * 60, flush=True)
    print("INDUSTRIALGUARD - PIPELINE MICRO-BATCH", flush=True)
    print("=" * 60, flush=True)
    print(f"Broker   : {args.bootstrap} | events : {args.events_topic} | predictions : {args.predictions_topic}")
    print(f"Modele   : {scorer.n} capteurs, {scorer.n_features} features, seuil brut {scorer.threshold:.4f}")
    print(f"Micro-lot: toutes les {args.trigger_seconds:g} s, {args.max_offsets} messages max"
          + (" (available-now)" if args.available_now else ""))
    print(f"Checkpoint: {layout.checkpoint} (niveau {report.level}, source {root.source})")
    print(f"Etat      : {layout.state}")
    for text in report.problems:
        print(f"  PROBLEME     : {text}")
    for text in report.warnings:
        print(f"  avertissement: {text}")
    if monitor:
        c = monitor.cfg
        print(f"Supervision: {layout.monitoring} | retard warn {c.warn_offsets} / crit {c.crit_offsets} messages, "
              f"age {c.age_warn_s:g}/{c.age_crit_s:g} s, silence {c.stall_s:g} s")
    print(f"Reprise  : {'oui, apres le lot ' + str(pipeline.last_batch_id) if resumed else 'non'}", flush=True)

    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName("IndustrialGuard_Live_MicroBatch")
        .master("local[2]")
        .config("spark.jars.packages", kafka_package())
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    if not local_check:
        exists, committed = checkpoint_status(hadoop_listing(spark), str(layout.checkpoint))
        note = check_resume_consistency(exists, committed, pipeline.has_state, str(layout.checkpoint),
                                        str(pipeline.state_file))
    if note:
        print(f"[pipeline] {note}", flush=True)
    publisher = KafkaPublisher(args.bootstrap, args.predictions_topic)

    def handle(batch_df, batch_id: int) -> None:
        stats = pipeline.process(batch_df.toPandas(), int(batch_id), publisher)
        if stats["skipped"]:
            print(f"[pipeline] lot {batch_id} deja traite : ignore", flush=True)
            return
        notes = "".join(f" | {label} {stats[key]}" for key, label in
                        (("invalid", "invalides"), ("duplicates", "doublons"),
                         ("missing_seconds", "secondes manquantes"), ("rewinds", "rejeux"),
                         ("republish_skipped", "predictions deja publiees (non renvoyees)"))
                        if stats[key])
        print(f"[pipeline] lot {batch_id} : {stats['bronze']} msg -> bronze {stats['bronze']} | "
              f"silver {stats['silver']} | features {stats['features']} | "
              f"alertes {stats['alerts']} | {stats['seconds']} s{notes}", flush=True)

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", args.events_topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")  # offsets du checkpoint disparus du topic : on s'arrete, on ne comble pas
        .option("maxOffsetsPerTrigger", args.max_offsets)
        .load()
    )
    writer = (
        decode(raw).writeStream.foreachBatch(handle)
        .option("checkpointLocation", str(layout.checkpoint))
    )
    writer = writer.trigger(availableNow=True) if args.available_now else \
        writer.trigger(processingTime=f"{args.trigger_seconds:g} seconds")

    if monitor:
        monitor.start()
    query = writer.start()
    print("[pipeline] pret", flush=True)
    code = 0
    try:
        while query.isActive:
            time.sleep(1)
        if query.exception() is not None:
            print(f"[pipeline] ERREUR : {query.exception()}", flush=True)
            if monitor:
                monitor.report_event("PIPELINE_FAILED", "crit", str(query.exception())[:500])
            code = 1
    except KeyboardInterrupt:
        print("[pipeline] arret demande", flush=True)
    finally:
        if query.isActive:
            query.stop()
        publisher.close()
        if monitor:
            monitor.stop()
        spark.stop()

    t = pipeline.totals
    print(f"[pipeline] bilan : {t['batches']} lots, bronze {t['bronze']}, silver {t['silver']}, "
          f"predictions {t['predictions']}, alertes {t['alerts']}", flush=True)
    return code


if __name__ == "__main__":
    sys.exit(main())
