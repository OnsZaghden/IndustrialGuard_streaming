import unittest

import numpy as np

from src.alert_policy import (
    apply_persistence,
    block_rates,
    calibrate_by_blocks,
    evaluate_policy,
    run_lengths,
)


class AlertPolicyTests(unittest.TestCase):
    def test_run_lengths_counts_consecutive_true(self):
        ts = np.arange(8)
        mask = np.array([1, 1, 0, 1, 1, 1, 0, 1], dtype=bool)
        self.assertEqual(run_lengths(mask, ts).tolist(), [1, 2, 0, 1, 2, 3, 0, 1])

    def test_run_lengths_resets_on_time_gap(self):
        ts = np.array([0, 1, 2, 10, 11])
        mask = np.ones(5, dtype=bool)
        self.assertEqual(run_lengths(mask, ts).tolist(), [1, 2, 3, 1, 2])

    def test_persistence_removes_short_spikes(self):
        ts = np.arange(30)
        raw = np.zeros(30, dtype=bool)
        raw[3] = True            # pic isole
        raw[10:20] = True        # alerte soutenue
        out = apply_persistence(raw, ts, 5)
        self.assertFalse(out[3])
        self.assertEqual(out.nonzero()[0].tolist(), list(range(14, 20)))

    def test_evaluate_policy_counts_event_and_false_alarms(self):
        ts = np.arange(7200)
        y = np.zeros(7200, dtype=np.int8)
        y[1000:1100] = 1
        alert = np.zeros(7200, dtype=bool)
        alert[1010:1020] = True          # detection, delai 10
        alert[5000:5005] = True          # fausse alerte
        result = evaluate_policy(ts, y, alert, [(1000, 1099)], margin=120)
        self.assertEqual(result["events_detected"], 1)
        self.assertEqual(result["median_delay_s"], 10.0)
        self.assertEqual(result["false_alarm_episodes"], 1)
        self.assertGreater(result["false_alert_seconds_per_hour"], 0)

    def test_block_calibration_is_stricter_than_mean(self):
        rng = np.random.default_rng(0)
        ts = np.arange(12 * 3600)
        scores = rng.normal(0.1, 0.01, len(ts))
        scores[8 * 3600 : 8 * 3600 + 7200 : 120] += 0.5  # un bloc bruyant
        result = calibrate_by_blocks(ts, scores, 1, 0.5, 60.0, block_hours=6, stat="max")
        alert = scores >= result["threshold"]
        for rate in block_rates(ts, alert, 6):
            self.assertLessEqual(rate["false_alarms_per_hour"], 0.5)


if __name__ == "__main__":
    unittest.main()
