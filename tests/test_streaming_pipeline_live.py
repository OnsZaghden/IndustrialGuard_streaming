from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import pytest

SRC = Path(__file__).resolve().parents[1] / "src"
sys.path.insert(0, str(SRC))

import live_scorer as ls  # noqa: E402
import streaming_pipeline_live as sp  # noqa: E402

pytestmark = pytest.mark.skipif(
    not (ls.MODEL_PATH.exists() and ls.SOURCE_DIR.exists()), reason="modele ou donnees HAI absents"
)

N = 1500


@pytest.fixture(scope="module")
def scorer():
    return ls.load_model()


@pytest.fixture(scope="module")
def source():
    frame = pd.read_parquet(ls.SOURCE_DIR).sort_values("timestamp").reset_index(drop=True)
    return frame.iloc[:N].reset_index(drop=True)


def bronze(source: pd.DataFrame, start: int, stop: int, offset: int = 0) -> pd.DataFrame:
    part = source.iloc[start:stop][list(sp.ALL_COLUMNS)].copy()
    part["ingestion_timestamp"] = pd.Timestamp("2026-12-05 10:00:00")
    part["kafka_offset"] = np.arange(offset + start, offset + stop, dtype="int64")
    part["kafka_partition"] = np.int32(0)
    return part


def layout(tmp_path: Path) -> sp.Layout:
    return sp.Layout(
        bronze=tmp_path / "bronze", silver=tmp_path / "silver", features=tmp_path / "features",
        alerts=tmp_path / "alerts", checkpoint=tmp_path / "ckpt", state=tmp_path / "state",
    )


def run(scorer, source, tmp_path, sizes, pipeline=None, first_batch=0, start=0):
    pipeline = pipeline or sp.MicroBatchPipeline(scorer, layout(tmp_path))
    messages: list[dict] = []
    position, batch_id = start, first_batch
    for size in sizes:
        stats = pipeline.process(bronze(source, position, min(position + size, len(source))),
                                 batch_id, messages.extend)
        position += size
        batch_id += 1
    return pipeline, messages, stats


def read_scores(directory: Path) -> pd.DataFrame:
    return pd.read_parquet(directory).sort_values("window_start").reset_index(drop=True)


def test_micro_batches_reproduce_the_batch_features_and_scores(scorer, source, tmp_path):
    from train_pca_residual_detector import temporal_features

    sizes = [1, 7, 60, 59, 120, 333, 1, 500, 419]  # des lots de toutes tailles, dont 1 ligne
    assert sum(sizes) == N
    _, messages, _ = run(scorer, source, tmp_path, sizes)

    values = source[scorer.sensors].astype(np.float64)
    reference = temporal_features(values)[1:]
    expected, _ = scorer.score(reference)

    stored = pd.read_parquet(layout(tmp_path).features).sort_values("timestamp")
    assert len(stored) == N - 1
    assert list(stored.columns) == ["timestamp", "n_points", *sp.feature_columns(scorer.sensors), "label"]
    # Tolerance 1e-3 : sur un capteur constant, l'ecart-type exact vaut 0 alors que le calcul
    # glissant de pandas laisse un bruit d'environ 1e-4. Les SCORES, eux, restent verifies strictement.
    assert np.allclose(stored[sp.feature_columns(scorer.sensors)].to_numpy(np.float64), reference,
                       rtol=1e-4, atol=1e-3)
    assert stored["n_points"].min() == 2 and stored["n_points"].max() == ls.WINDOW

    scores = np.array([m["score"] for m in messages])
    assert len(messages) == N - 1
    assert np.allclose(scores, expected, rtol=1e-6, atol=1e-8)
    assert all(len(m["top_sensors"]) == 5 for m in messages)
    assert [m["window_start"] for m in messages] == sorted(m["window_start"] for m in messages)

    alerts = read_scores(layout(tmp_path).alerts)
    assert np.allclose(alerts["score"], expected, rtol=1e-6, atol=1e-8)
    assert (alerts["is_alert"].to_numpy() == (expected >= scorer.threshold)).all()
    assert (alerts["window_end"] - alerts["window_start"] == pd.Timedelta(seconds=1)).all()


def test_batch_size_does_not_change_the_result(scorer, source, tmp_path):
    _, small, _ = run(scorer, source, tmp_path / "a", [25] * (N // 25))
    _, big, _ = run(scorer, source, tmp_path / "b", [N])
    assert [m["window_start"] for m in small] == [m["window_start"] for m in big]
    assert np.allclose([m["score"] for m in small], [m["score"] for m in big], rtol=1e-9, atol=1e-12)


def test_each_layer_is_written_batch_by_batch(scorer, source, tmp_path):
    run(scorer, source, tmp_path, [400, 400, 400, 300])
    lay = layout(tmp_path)
    for directory in (lay.bronze, lay.features, lay.alerts):
        assert sorted(p.name for p in directory.glob("part-*.parquet")) == [
            f"part-00000{i}.parquet" for i in range(4)]
    assert sum(pq.ParquetFile(f).metadata.num_rows for f in lay.bronze.glob("part-*.parquet")) == N
    assert sum(pq.ParquetFile(f).metadata.num_rows for f in lay.silver.rglob("part-*.parquet")) == N
    assert not list(tmp_path.rglob(".part-*.tmp"))  # aucun fichier temporaire oublie
    assert all(p.parent.name.startswith("event_date=") for p in lay.silver.rglob("part-*.parquet"))


def test_restart_resumes_without_gap_or_duplicate(scorer, source, tmp_path):
    first, before, _ = run(scorer, source, tmp_path, [300, 300])
    assert first.state_file.exists()

    restarted = sp.MicroBatchPipeline(scorer, layout(tmp_path))
    assert restarted.restore() and restarted.last_batch_id == 1
    _, after, _ = run(scorer, source, tmp_path, [450, 450], pipeline=restarted, first_batch=2, start=600)

    _, uninterrupted, _ = run(scorer, source, tmp_path / "ref", [N])
    resumed = before + after
    assert [m["window_start"] for m in resumed] == [m["window_start"] for m in uninterrupted]
    assert np.allclose([m["score"] for m in resumed], [m["score"] for m in uninterrupted],
                       rtol=1e-9, atol=1e-12)


def test_a_batch_already_finished_is_ignored_after_restart(scorer, source, tmp_path):
    pipeline, messages, _ = run(scorer, source, tmp_path, [200, 200])
    restarted = sp.MicroBatchPipeline(scorer, layout(tmp_path))
    restarted.restore()
    again: list[dict] = []
    stats = restarted.process(bronze(source, 200, 400), 1, again.extend)  # Spark rejoue le lot 1
    assert stats["skipped"] and not again
    assert len(messages) == 399


def test_duplicates_and_invalid_rows_do_not_reach_silver(scorer, source, tmp_path):
    pipeline = sp.MicroBatchPipeline(scorer, layout(tmp_path))
    messages: list[dict] = []
    first = bronze(source, 0, 100)
    pipeline.process(first, 0, messages.extend)

    second = bronze(source, 90, 200)  # 10 secondes deja vues
    second.loc[second.index[20], scorer.sensors[0]] = np.nan  # une mesure absente
    second.loc[second.index[30], "label"] = 7  # un label invalide
    stats = pipeline.process(second, 1, messages.extend)

    assert stats["bronze"] == 110  # Bronze garde tout
    assert stats["invalid"] == 2
    assert stats["duplicates"] == 10
    assert stats["silver"] == 110 - 10 - 2
    assert stats["missing_seconds"] == 2  # les 2 lignes ecartees laissent 2 secondes manquantes
    assert len(set(m["window_start"] for m in messages)) == len(messages)


def test_a_new_replay_of_the_file_starts_a_new_run(scorer, source, tmp_path):
    pipeline = sp.MicroBatchPipeline(scorer, layout(tmp_path))
    messages: list[dict] = []
    pipeline.process(bronze(source, 0, 1200), 0, messages.extend)
    # le producer rejoue le fichier : horodatages en arriere, offsets qui continuent
    stats = pipeline.process(bronze(source, 0, 200, offset=5000), 1, messages.extend)

    assert stats["rewinds"] == 1 and pipeline.runs == 1
    assert stats["silver"] == 200 and stats["features"] == 199  # fenetre repartie de zero
    newest = pd.read_parquet(layout(tmp_path).features / "part-000001.parquet")
    assert newest["n_points"].min() == 2


def test_rewind_inside_a_single_batch(scorer, source, tmp_path):
    pipeline = sp.MicroBatchPipeline(scorer, layout(tmp_path))
    messages: list[dict] = []
    mixed = pd.concat([bronze(source, 0, 1000), bronze(source, 0, 300, offset=9000)], ignore_index=True)
    stats = pipeline.process(mixed, 0, messages.extend)
    assert stats["rewinds"] == 1
    assert stats["silver"] == 1300 and stats["features"] == 999 + 299


def test_empty_batch_only_advances_the_state(scorer, source, tmp_path):
    pipeline = sp.MicroBatchPipeline(scorer, layout(tmp_path))
    messages: list[dict] = []
    stats = pipeline.process(bronze(source, 0, 0), 0, messages.extend)
    assert stats["silver"] == 0 and not messages and pipeline.last_batch_id == 0


def test_feature_parquet_types_match_the_batch_schema(scorer):
    for name in ("P1_PP01AD_diff", "P1_PP01AD_mean_60", "P1_FCV01D_max_60", "P1_FCV01D"):
        assert sp.feature_arrow_type(name) is not None
    assert str(sp.feature_arrow_type("P1_PP01AD_mean_60")) == "double"
    assert str(sp.feature_arrow_type("P1_PP01AD_diff")) == "int32"
