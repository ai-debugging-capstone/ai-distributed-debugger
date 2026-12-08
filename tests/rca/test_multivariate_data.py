from __future__ import annotations

import unittest

import numpy as np
import pandas as pd

from rca.multivariate_data import case_records, metric_category, service_features


class MultivariateDataTests(unittest.TestCase):
    def fixture(self):
        rng = np.random.default_rng(42)
        frame = pd.DataFrame(
            {
                "time": np.arange(100),
                "alpha_cpu": rng.normal(20, 1, 100),
                "beta_cpu": rng.normal(20, 1, 100),
                "alpha_latency-90": rng.normal(5, 0.2, 100),
                "beta_latency-90": rng.normal(5, 0.2, 100),
            }
        )
        frame.loc[60:, "beta_cpu"] += 25
        return frame

    def test_labels_and_paths_do_not_change_predictors(self):
        frame = self.fixture()
        metadata = {
            "case": "service-fault-visible-path",
            "inject_time": 60,
            "dataset": "fixture",
            "system": "example",
            "fault": "cpu",
            "root_cause_service": "beta",
        }
        rows, details = case_records(frame, metadata)
        alternate, _ = case_records(
            frame, {**metadata, "root_cause_service": "alpha", "fault": "unknown"}
        )
        self.assertEqual(
            [row["features"] for row in rows], [row["features"] for row in alternate]
        )
        self.assertEqual(sum(row["label"] for row in rows), 1)
        self.assertTrue(details["root_present"])
        self.assertTrue(all(row["case_id"].startswith("rca-") for row in rows))

    def test_future_observations_cannot_change_bounded_window_features(self):
        frame = self.fixture()
        metadata = {
            "case": "a",
            "inject_time": 60,
            "dataset": "x",
            "system": "x",
            "fault": "cpu",
            "root_cause_service": "beta",
        }
        original, _ = case_records(frame, metadata, fault_seconds=10)
        frame.loc[70:, "alpha_cpu"] = 10000
        changed, _ = case_records(frame, metadata, fault_seconds=10)
        self.assertEqual(original, changed)

    def test_missing_root_is_retained_for_recall_evaluation(self):
        metadata = {
            "case": "a",
            "inject_time": 60,
            "dataset": "x",
            "system": "x",
            "fault": "cpu",
            "root_cause_service": "not-observed",
        }
        rows, details = case_records(self.fixture(), metadata)
        self.assertFalse(details["root_present"])
        self.assertEqual(sum(row["label"] for row in rows), 0)

    def test_signal_categories_and_missing_values(self):
        self.assertEqual(metric_category("latency-90"), "latency")
        self.assertEqual(metric_category("mem"), "memory")
        self.assertEqual(metric_category("workload"), "traffic")
        frame = self.fixture()
        frame.loc[61:65, "beta_cpu"] = np.nan
        values = service_features(frame.iloc[:60], frame.iloc[60:])
        self.assertGreater(
            values["beta"]["cpu_severity_max"], values["alpha"]["cpu_severity_max"]
        )
        self.assertTrue(
            all(np.isfinite(value) for row in values.values() for value in row.values())
        )


if __name__ == "__main__":
    unittest.main()
