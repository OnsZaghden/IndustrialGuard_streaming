from __future__ import annotations

import os
import sys
from pathlib import Path

os.environ["IG_DISABLE_KAFKA"] = "1"
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import api_backend as api  # noqa: E402

T0 = 1_660_320_000


def message(t: int, score: float = 0.1) -> dict:
    return {"window_start": api.iso(T0 + t), "window_end": api.iso(T0 + t + 1),
            "n_points": 60, "score": score, "is_alert": False}


def fresh() -> api.PredictionProcessor:
    processor = api.PredictionProcessor()
    processor.policy = api.AlertPolicy(0.5, 1, 1)
    return processor


def test_replay_from_the_start_resets_instead_of_dropping_everything():
    processor = fresh()
    for t in range(2000, 2100):
        processor.ingest(message(t))
    processor.flush()
    assert len(processor.series) == 100

    for t in range(0, 50):                      # le fichier est rejoue : horodatages 2000 s plus tot
        processor.ingest(message(t))
    processor.flush()

    assert processor.runs == 1
    assert processor.late == 0
    assert [p["t"] - T0 for p in processor.series] == list(range(50))
    assert processor.total == 50


def test_small_delay_is_still_late_not_a_replay():
    processor = fresh()
    for t in range(100):
        processor.ingest(message(t))
    processor.flush()
    processor.ingest(message(5))                # 95 s de retard : simple message tardif

    assert processor.runs == 0 and processor.late == 1 and len(processor.series) == 100


def test_acknowledgements_survive_a_replay():
    processor = fresh()
    processor.acks["inc-1"] = "2026-12-05T10:00:00Z"
    processor.ingest(message(5000))
    processor.ingest(message(0))
    assert processor.acks == {"inc-1": "2026-12-05T10:00:00Z"}
