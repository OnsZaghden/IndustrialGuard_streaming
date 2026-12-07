import unittest
import tempfile
from pathlib import Path

import numpy as np
import pandas as pd
import joblib

from src.cv_events_evaluation import select_operating_threshold, smooth_scores
from src.pca_residual_model import PCAResidualDetector
from src.train_pca_residual_detector import (
    calibrate_normal_threshold,
    temporal_features,
)


class EventThresholdTests(unittest.TestCase):
    def test_selects_event_threshold_within_false_alarm_budget(self):
        timestamps = np.arange(3600, dtype=np.int64)
        labels = np.zeros(len(timestamps), dtype=np.int8)
        labels[100:110] = 1
        scores = np.full(len(timestamps), 0.1)
        scores[100:110] = 0.9
        scores[1000] = 0.8

        result = select_operating_threshold(
            timestamps,
            labels,
            scores,
            [(100, 109)],
            margin=60,
            max_rate=1.0,
        )

        self.assertEqual(result["events_detected"], 1)
        self.assertLessEqual(result["false_alarms_per_hour"], 1.0)
        self.assertEqual(result["false_alarm_points"], 0)

    def test_smoothing_does_not_cross_timestamp_gaps(self):
        scores = np.array([1.0, 0.0, 0.0, 1.0])
        timestamps = np.array([10, 11, 12, 100])

        smoothed = smooth_scores(scores, window=3, ts=timestamps)

        np.testing.assert_allclose(smoothed, [1.0, 0.5, 1 / 3, 1.0])


class PCAResidualDetectorTests(unittest.TestCase):
    def test_scores_off_manifold_values_higher(self):
        normal = np.column_stack(
            (np.linspace(-2, 2, 200), np.linspace(-2, 2, 200))
        )
        detector = PCAResidualDetector().fit(normal)

        scores = detector.score_samples(np.array([[0.0, 0.0], [0.0, 10.0]]))

        self.assertGreater(scores[1], scores[0])


class NormalCalibrationTests(unittest.TestCase):
    def test_temporal_features_match_batch_column_order(self):
        features = temporal_features(pd.DataFrame({"sensor": [1.0, 2.0, 4.0]}))

        np.testing.assert_allclose(
            features[2],
            [4.0, 2.0, 7.0 / 3.0, np.sqrt(7.0 / 3.0), 1.0, 4.0],
        )

    def test_calibration_rejects_long_false_alert_episode(self):
        timestamps = np.arange(7200, dtype=np.int64)
        scores = np.zeros(len(timestamps))
        scores[1000:1240] = 1.0

        result = calibrate_normal_threshold(
            timestamps,
            scores,
            max_episodes_per_hour=1.0,
            max_alert_seconds_per_hour=60.0,
        )

        self.assertGreater(result["threshold"], 1.0)
        self.assertEqual(result["alert_windows"], 0)


    def test_pca_model_round_trips_without_changing_scores(self):
        with tempfile.TemporaryDirectory() as directory:
            model_path = Path(directory) / "model.joblib"
            detector = PCAResidualDetector().fit(
                np.column_stack((np.linspace(-2, 2, 200), np.linspace(-2, 2, 200)))
            )
            samples = np.array([[0.0, 0.0], [0.0, 10.0]])
            expected = detector.score_samples(samples)
            joblib.dump(detector, model_path)

            restored = joblib.load(model_path)

            np.testing.assert_allclose(restored.score_samples(samples), expected)


if __name__ == "__main__":
    unittest.main()
