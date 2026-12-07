from __future__ import annotations

import collections
import json
import sys
import types
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
import pytest

from src import live_scorer as ls

needs_model = pytest.mark.skipif(not ls.MODEL_PATH.exists(), reason="model.joblib absent")

EVENTS = "industrialguard.live.events"
PREDICTIONS = "industrialguard.live.predictions"


# ---------------------------------------------------------------
# Features : le scorer live doit reproduire le calcul du batch
# ---------------------------------------------------------------
def test_features_match_training_function():
    from src.train_pca_residual_detector import temporal_features

    rng = np.random.default_rng(0)
    values = pd.DataFrame(rng.normal(size=(200, 6)).cumsum(axis=0), columns=list("abcdef"))
    values["c"] = 3.5  # capteur constant : ecart-type nul

    reference = temporal_features(values)[1:]
    engine = ls.FeatureEngine(values.shape[1])
    outputs = [engine.push(row) for row in values.to_numpy()]

    assert outputs[0] is None                     # 1re ligne ignoree, comme le batch
    live = np.array([o[0] for o in outputs[1:]])
    np.testing.assert_allclose(live, reference, rtol=1e-5, atol=1e-5)
    assert [o[1] for o in outputs[1:4]] == [2, 3, 4]
    assert outputs[-1][1] == ls.WINDOW            # fenetre bornee a 60 lignes


def test_missing_value_is_forward_filled():
    engine = ls.FeatureEngine(2)
    engine.push(np.array([1.0, 2.0]))
    engine.push(np.array([2.0, 3.0]))
    features, n_points = engine.push(np.array([np.nan, 4.0]))
    assert engine.imputed == 1
    assert features[0] == 2.0                      # derniere valeur connue
    assert np.isfinite(features).all() and n_points == 3


# ---------------------------------------------------------------
# Score et contributions par capteur
# ---------------------------------------------------------------
@needs_model
def test_score_matches_detector_and_contributions_add_up():
    scorer = ls.load_model()
    assert scorer.n == 86 and scorer.n_features == 516

    rng = np.random.default_rng(1)
    base = scorer.detector.scaler_.mean_
    features = base + rng.normal(scale=0.3, size=(40, 516)) * scorer.detector.scaler_.scale_
    scores, contributions = scorer.score(features)

    np.testing.assert_allclose(scores, scorer.detector.score_samples(features), rtol=1e-9, atol=1e-12)
    np.testing.assert_allclose(contributions.sum(axis=1), scores, rtol=1e-9, atol=1e-12)


@needs_model
def test_top_sensor_is_the_perturbed_one():
    scorer = ls.load_model()
    det = scorer.detector
    features = det.scaler_.mean_.copy()[None, :]
    target = 20                                    # un capteur precis
    features[0, target] += 40 * det.scaler_.scale_[target]
    _, contributions = scorer.score(features)
    assert scorer.top_sensors(contributions[0], 3)[0]["sensor"] == scorer.sensors[target]


# ---------------------------------------------------------------
# Boucle complete avec un faux Kafka en memoire
# ---------------------------------------------------------------
def make_fake_kafka(topics: dict):
    TopicPartition = collections.namedtuple("TopicPartition", "topic partition")

    class Future:
        def add_errback(self, _):
            return self

    class Message:
        def __init__(self, value):
            self.value = value

    class Consumer:
        def __init__(self, bootstrap_servers=None, enable_auto_commit=False):
            self.pos, self.assigned = {}, []

        def partitions_for_topic(self, topic):
            return {0} if topic in topics else None

        def assign(self, tps):
            self.assigned = list(tps)

        def seek_to_beginning(self, *tps):
            for tp in tps:
                self.pos[tp] = 0

        def seek(self, tp, offset):
            self.pos[tp] = offset

        def position(self, tp):
            return self.pos[tp]

        def end_offsets(self, tps):
            return {tp: len(topics[tp.topic]) for tp in tps}

        def beginning_offsets(self, tps):
            return {tp: 0 for tp in tps}

        def poll(self, timeout_ms=0, max_records=None):
            out = {}
            for tp in self.assigned:
                start = self.pos[tp]
                chunk = topics[tp.topic][start:start + (max_records or 500)]
                self.pos[tp] = start + len(chunk)
                if chunk:
                    out[tp] = [Message(v) for _, v in chunk]
            return out

        def close(self):
            pass

    class Producer:
        def __init__(self, **_):
            pass

        def send(self, topic, key=None, value=None):
            topics.setdefault(topic, []).append((key, value))
            return Future()

        def flush(self):
            pass

        def close(self):
            pass

    return types.SimpleNamespace(
        KafkaConsumer=Consumer, KafkaProducer=Producer, TopicPartition=TopicPartition)


def build_events(scorer, start: datetime, seconds: int, anomaly_sensor: int | None = None, anomaly_from: int = 10**9):
    mean = scorer.detector.scaler_.mean_[: scorer.n]
    scale = scorer.detector.scaler_.scale_[: scorer.n]
    rng = np.random.default_rng(2)
    events = []
    for i in range(seconds):
        values = mean + rng.normal(scale=0.05, size=scorer.n) * scale
        if anomaly_sensor is not None and i >= anomaly_from:
            values[anomaly_sensor] += 30 * scale[anomaly_sensor]
        record = {"timestamp": (start + timedelta(seconds=i)).strftime(ls.TS_FORMAT)}
        record.update({s: float(v) for s, v in zip(scorer.sensors, values)})
        events.append((b"k", json.dumps(record).encode()))
    return events


def run_scorer(monkeypatch, topics):
    monkeypatch.setitem(sys.modules, "kafka", make_fake_kafka(topics))
    args = ls.parse_args(["--exit-after-idle", "0.3", "--report", "1000", "--wait", "1"])
    return ls.run(args)


@needs_model
def test_run_publishes_one_prediction_per_second_with_top_sensors(monkeypatch):
    scorer = ls.load_model()
    start = datetime(2022, 8, 12, 16, 0, 1)
    topics = {EVENTS: build_events(scorer, start, 130, anomaly_sensor=7, anomaly_from=100), PREDICTIONS: []}

    assert run_scorer(monkeypatch, topics) == 0

    messages = [json.loads(v) for _, v in topics[PREDICTIONS]]
    assert len(messages) == 129                                  # 130 lignes - la 1re
    assert messages[0]["n_points"] == 2 and messages[-1]["n_points"] == 60
    assert set(messages[0]) == {"window_start", "window_end", "n_points", "score", "is_alert", "top_sensors"}
    assert "has_attack" not in messages[0] and "label" not in messages[0]
    assert datetime.fromisoformat(messages[0]["window_start"]).replace(tzinfo=None) == start + timedelta(seconds=1)

    # Le bruit synthetique n'a pas la dynamique reelle des capteurs : on ne teste pas un seuil absolu,
    # mais que la derive injectee sur le capteur 7 domine nettement le niveau de base.
    baseline = max(m["score"] for m in messages[:90])
    assert messages[-1]["score"] > 5 * baseline
    assert messages[-1]["is_alert"]
    assert messages[-1]["top_sensors"][0]["sensor"] == scorer.sensors[7]


@needs_model
def test_restart_does_not_publish_duplicates(monkeypatch):
    scorer = ls.load_model()
    start = datetime(2022, 8, 12, 16, 0, 1)
    topics = {EVENTS: build_events(scorer, start, 100), PREDICTIONS: []}
    run_scorer(monkeypatch, topics)
    first = len(topics[PREDICTIONS])

    run_scorer(monkeypatch, topics)                              # redemarrage : rien de neuf
    assert len(topics[PREDICTIONS]) == first

    topics[EVENTS] += build_events(scorer, start + timedelta(seconds=100), 20)
    run_scorer(monkeypatch, topics)                              # 20 nouvelles lignes
    assert len(topics[PREDICTIONS]) == first + 20


@needs_model
def test_replayed_file_resets_state(monkeypatch):
    scorer = ls.load_model()
    start = datetime(2022, 8, 12, 16, 0, 1)
    events = build_events(scorer, start, 80)
    topics = {EVENTS: events + events, PREDICTIONS: []}          # le fichier est rejoue en entier
    run_scorer(monkeypatch, topics)

    # 1er passage : 79 predictions ; 2e passage (retour de 79 s < 600 s => doublons ignores)
    assert len(topics[PREDICTIONS]) == 79

    far = build_events(scorer, start + timedelta(hours=2), 80)
    topics = {EVENTS: far + events, PREDICTIONS: []}             # retour de 2 h : vrai rejeu
    run_scorer(monkeypatch, topics)
    assert len(topics[PREDICTIONS]) == 79 + 79
