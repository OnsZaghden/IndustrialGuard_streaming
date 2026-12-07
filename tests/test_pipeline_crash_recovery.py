"""Crash et reprise du pipeline avec sink transactionnel et etat protege."""
from __future__ import annotations

import random
import shutil
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

SRC = Path(__file__).resolve().parents[1] / "src"
sys.path.insert(0, str(SRC))

import live_scorer as ls  # noqa: E402
import streaming_pipeline_live as sp  # noqa: E402

pytestmark = pytest.mark.skipif(
    not (ls.MODEL_PATH.exists() and ls.SOURCE_DIR.exists()), reason="modele ou donnees HAI absents")

N = 900
SIZES = [200, 250, 250, 200]
POINTS = ["after_bronze", "after_silver", "after_features", "after_alerts", "after_publish", "after_ledger",
          "after_state"]


class Crash(Exception):
    pass


class TransactionalPublisher:
    def __init__(self):
        self.messages = []
        self.committed = {}

    def publish_batch(self, batch_id, messages):
        marker = (len(messages), sp.fingerprint(messages))
        existing = self.committed.get(batch_id)
        if existing is not None:
            if existing != marker:
                raise RuntimeError(f"batch {batch_id} changed after commit")
            return False
        self.messages.extend(messages)
        self.committed[batch_id] = marker
        return True


@pytest.fixture(scope="module")
def scorer():
    return ls.load_model()


@pytest.fixture(scope="module")
def source():
    return pd.read_parquet(ls.SOURCE_DIR).sort_values("timestamp").reset_index(drop=True).iloc[:N]


def batch(source, start, stop):
    part = source.iloc[start:stop][list(sp.ALL_COLUMNS)].copy()
    part["ingestion_timestamp"] = pd.Timestamp("2026-12-05 10:00:00")
    part["kafka_offset"] = np.arange(start, stop, dtype="int64")
    part["kafka_partition"] = np.int32(0)
    return part


def layout(root: Path) -> sp.Layout:
    return sp.Layout(bronze=root / "bronze", silver=root / "silver", features=root / "features",
                     alerts=root / "alerts", checkpoint=root / "ckpt", state=root / "state",
                     monitoring=root / "monitoring")


def bounds():
    out, pos = [], 0
    for size in SIZES:
        out.append((pos, pos + size))
        pos += size
    return out


def run_with_crashes(scorer, source, root, crashes: dict[int, str]):
    """Execute tous les lots ; `crashes` = {lot: point}. Apres chaque crash : NOUVEAU process (restore) + rejeu du lot."""
    publisher = TransactionalPublisher()
    pipeline = sp.MicroBatchPipeline(scorer, layout(root))
    pipeline.restore()
    for batch_id, (start, stop) in enumerate(bounds()):
        frame = batch(source, start, stop)
        point = crashes.get(batch_id)
        if point:
            def hook(name, point=point):
                if name == point:
                    raise Crash(name)
            pipeline.fault_hook = hook
            with pytest.raises(Crash):
                pipeline.process(frame, batch_id, publisher)
            pipeline = sp.MicroBatchPipeline(scorer, layout(root))  # le process est mort : on repart du disque
            assert pipeline.restore() or batch_id == 0
        pipeline.process(frame, batch_id, publisher)  # Spark rejoue le lot
    return publisher.messages


def frames(root: Path):
    lay = layout(root)
    read = lambda d: pd.read_parquet(d).sort_values(  # noqa: E731
        "timestamp" if "features" in str(d) or "bronze" in str(d) or "silver" in str(d) else "window_start"
    ).reset_index(drop=True)
    return {name: read(getattr(lay, name)) for name in ("bronze", "silver", "features", "alerts")}


@pytest.fixture(scope="module")
def reference(scorer, source, tmp_path_factory):
    root = tmp_path_factory.mktemp("ref")
    return run_with_crashes(scorer, source, root, {}), frames(root)


def same(root, ref_frames):
    got = frames(root)
    for name, expected in ref_frames.items():
        pd.testing.assert_frame_equal(got[name], expected, check_exact=False, rtol=1e-9)


@pytest.mark.parametrize("point", POINTS)
def test_crash_at_every_step_gives_the_same_result(scorer, source, tmp_path, reference, point):
    ref_messages, ref_frames = reference
    kafka = run_with_crashes(scorer, source, tmp_path, {1: point})

    ids = [m["message_id"] for m in kafka]
    assert len(ids) == len(set(ids)), f"doublon Kafka apres un crash a l'etape {point}"
    assert list(dict.fromkeys(ids)) == [m["message_id"] for m in ref_messages]  # meme contenu, meme ordre
    assert np.allclose([m["score"] for m in {m["message_id"]: m for m in kafka}.values()],
                       [m["score"] for m in ref_messages], rtol=1e-9)
    same(tmp_path, ref_frames)  # Parquet identique a l'execution sans crash
    assert not list(tmp_path.rglob(".*.tmp"))


def test_random_crashes_in_every_batch(scorer, source, tmp_path, reference):
    ref_messages, ref_frames = reference
    rng = random.Random(2026)
    crashes = {i: rng.choice(POINTS) for i in range(len(SIZES)) if rng.random() < 0.8}
    kafka = run_with_crashes(scorer, source, tmp_path, crashes)
    unique = list({m["message_id"]: m for m in kafka}.values())
    assert [m["message_id"] for m in unique] == [m["message_id"] for m in ref_messages]
    same(tmp_path, ref_frames)


def test_replayed_batch_with_ledger_is_not_republished(scorer, source, tmp_path):
    kafka: list[dict] = []
    first = sp.MicroBatchPipeline(scorer, layout(tmp_path))
    first.process(batch(source, 0, 300), 0, kafka.extend)
    sent = len(kafka)
    # on simule : etat du lot 0 perdu AVANT sa validation, ledger present
    (layout(tmp_path).state / sp.STATE_NAME).unlink()
    (layout(tmp_path).state / sp.PREV_NAME).unlink(missing_ok=True)
    again = sp.MicroBatchPipeline(scorer, layout(tmp_path))
    stats = again.process(batch(source, 0, 300), 0, kafka.extend)
    assert len(kafka) == sent and stats["republish_skipped"] == sent and not stats["ledger_mismatch"]


def test_ledger_detects_a_replay_that_differs(scorer, source, tmp_path):
    kafka: list[dict] = []
    first = sp.MicroBatchPipeline(scorer, layout(tmp_path))
    first.process(batch(source, 0, 300), 0, kafka.extend)
    (layout(tmp_path).state / sp.STATE_NAME).unlink()
    (layout(tmp_path).state / sp.PREV_NAME).unlink(missing_ok=True)
    again = sp.MicroBatchPipeline(scorer, layout(tmp_path))
    changed = batch(source, 0, 300)
    changed[scorer.sensors[0]] = changed[scorer.sensors[0]] + 10.0  # autres donnees -> autres scores
    assert again.process(changed, 0, kafka.extend)["ledger_mismatch"] is True


def test_state_is_versioned_and_carries_offsets(scorer, source, tmp_path):
    p = sp.MicroBatchPipeline(scorer, layout(tmp_path))
    p.process(batch(source, 0, 100), 0, [].extend)
    fresh = sp.MicroBatchPipeline(scorer, layout(tmp_path))
    assert fresh.restore() and fresh.next_offsets == {0: 100} and fresh.last_batch_id == 0
    with np.load(fresh.state_file) as f:
        assert int(f["state_version"]) == sp.STATE_VERSION and "checksum" in f.files


def test_corrupted_state_falls_back_to_previous_copy(scorer, source, tmp_path):
    p = sp.MicroBatchPipeline(scorer, layout(tmp_path))
    p.process(batch(source, 0, 100), 0, [].extend)
    p.process(batch(source, 100, 200), 1, [].extend)
    data = bytearray(p.state_file.read_bytes())
    data[len(data) // 2] ^= 0xFF
    p.state_file.write_bytes(bytes(data))  # disque altere

    fresh = sp.MicroBatchPipeline(scorer, layout(tmp_path))
    assert fresh.restore() and fresh.last_batch_id == 0  # copie .prev = etat apres le lot 0
    # le checkpoint Spark dit pourtant « lot 1 fait » : le lot 2 serait un trou -> refus net
    with pytest.raises(sp.StateGapError):
        fresh.process(batch(source, 200, 300), 2, [].extend)
    fresh.process(batch(source, 100, 200), 1, [].extend)  # rejouer le lot 1 reste possible


def test_all_states_corrupted_is_an_error_not_a_silent_restart(scorer, source, tmp_path):
    p = sp.MicroBatchPipeline(scorer, layout(tmp_path))
    p.process(batch(source, 0, 100), 0, [].extend)
    p.state_file.write_bytes(b"not an npz")
    p.prev_file.unlink(missing_ok=True)
    with pytest.raises(sp.StateCorruptError):
        sp.MicroBatchPipeline(scorer, layout(tmp_path)).restore()


def test_old_state_format_without_version_is_still_readable(scorer, source, tmp_path):
    p = sp.MicroBatchPipeline(scorer, layout(tmp_path))
    p.process(batch(source, 0, 100), 0, [].extend)
    with np.load(p.state_file) as f:
        old = {k: f[k] for k in ("rows", "prev", "last_batch_id", "last_epoch", "runs")}
    np.savez(p.state_file, **old)  # format d'avant cette version
    fresh = sp.MicroBatchPipeline(scorer, layout(tmp_path))
    assert fresh.restore() and fresh.last_batch_id == 0 and fresh.next_offsets == {}


def test_failed_publish_leaves_the_batch_unvalidated(scorer, source, tmp_path):
    p = sp.MicroBatchPipeline(scorer, layout(tmp_path))

    def broken(_):
        raise RuntimeError("kafka indisponible")

    with pytest.raises(RuntimeError):
        p.process(batch(source, 0, 200), 0, broken)
    assert p.last_batch_id == -1 and not p.state_file.exists() and not p.ledger.is_published(0)
    kafka: list[dict] = []
    p.process(batch(source, 0, 200), 0, kafka.extend)  # meme objet : l'etat memoire a bien ete annule
    assert len(kafka) == 199


def test_monitor_receives_offsets_and_batch_stats(scorer, source, tmp_path):
    import stream_monitor as sm

    now = [1_000_000.0]
    monitor = sm.LagMonitor(sm.MonitorConfig(max_offsets=100), lambda: {0: (0, 450)}, tmp_path / "mon",
                            sink=sm.CompositeSink(), clock=lambda: now[0])
    p = sp.MicroBatchPipeline(scorer, layout(tmp_path), monitor=monitor)
    p.process(batch(source, 0, 300), 0, [].extend)
    snap = monitor.snapshot()
    assert snap["lag"]["offsets"] == 150 and snap["last_batch"]["id"] == 0
    assert snap["alerts"] == []  # 150 < 2 x 100


def test_consistency_rules():
    from checkpoint_store import check_resume_consistency as check

    assert check(False, False, False, "c", "s") is None
    assert check(True, True, True, "c", "s") is None
    assert "premier lot" in check(True, False, False, "c", "s")  # crash pendant le tout premier lot
    for args in [(False, False, True), (True, True, False)]:
        with pytest.raises(RuntimeError):
            check(*args, "c", "s")


def test_decode_uses_the_kafka_timestamp_for_ingestion(source, monkeypatch):
    python = sys.executable
    monkeypatch.setenv("PYSPARK_PYTHON", python)
    monkeypatch.setenv("PYSPARK_DRIVER_PYTHON", python)
    monkeypatch.setenv("SPARK_LOCAL_IP", "127.0.0.1")
    pyspark = pytest.importorskip("pyspark")
    import shutil as _sh
    if _sh.which("java") is None:
        pytest.skip("Java absent")
    from pyspark.sql import SparkSession

    spark = (SparkSession.builder.master("local[1]").appName("decode-test").config("spark.ui.enabled", "false")
             .getOrCreate())
    try:
        row = source.iloc[0]
        record = {c: (row[c].strftime("%Y-%m-%d %H:%M:%S") if c == "timestamp" else
                      (None if pd.isna(row[c]) else row[c].item())) for c in sp.ALL_COLUMNS}
        import json
        from datetime import datetime
        stamp = datetime(2026, 12, 5, 9, 30, 15)
        df = spark.createDataFrame(
            [(None, json.dumps(record).encode(), "t", 0, 42, stamp, 0)],
            "key binary, value binary, topic string, partition int, offset long, timestamp timestamp, "
            "timestampType int")
        out = sp.decode(df).toPandas()
        assert out["kafka_offset"].iloc[0] == 42 and out["kafka_partition"].iloc[0] == 0
        assert out["ingestion_timestamp"].iloc[0] == pd.Timestamp(stamp)
        assert list(out.columns) == list(sp.BRONZE_COLUMNS)
    finally:
        spark.stop()
