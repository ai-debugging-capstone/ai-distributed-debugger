from __future__ import annotations

import math
import tempfile
import unittest
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

from rca.domain import AnomalyResult, FeatureBucket, Incident
from rca.entities import EntityRoles
from rca.graph import DirectedDependencyGraph
from rca.multivariate_data import service_features
from rca.multivariate_models import MultivariateDiagnosisModel
from rca.multivariate_online import MultivariateRootCauseRanker


class MultivariateOnlineTests(unittest.TestCase):
    def setUp(self):
        self.start = datetime(2026, 1, 1, tzinfo=UTC)
        self.incident = Incident(
            self.start + timedelta(seconds=120), self.start + timedelta(seconds=130),
            "payment_db", ["frontend", "payment_db"], 8, "warning", run_id="run-a",
        )
        self.healthy = [
            self.result(node, offset, 15 + offset % 3, 0)
            for offset in range(12) for node in ("frontend", "payment_db")
        ]
        self.current = [
            self.result(node, offset, 120 if node == "payment_db" else 40, 8)
            for offset in (12, 13) for node in ("frontend", "payment_db")
        ]

    def result(self, node, offset, latency, score, run="run-a"):
        when = self.start + timedelta(seconds=10*offset)
        return AnomalyResult(
            FeatureBucket(
                when, when+timedelta(seconds=10), "service", node, run,
                {"latency_ms_p95": latency, "cpu_percent": 20+offset % 3,
                 "request_count": 20, "error_rate": 0.0},
                missingness={"span": 0, "metric": 0, "log": 1},
            ), score, score, {"latency_ms_p95": score}, {}, {}, True,
        )

    def fitted(self, directory):
        # Real sklearn fit on the same feature representation and two numeric
        # signatures. No service identity enters the predictor matrix.
        preparer = MultivariateRootCauseRanker(None)
        preparer.observe(self.healthy+self.current)
        windows = preparer._prepare_windows(self.incident, self.current)
        features = service_features(windows.normal, windows.incident)
        rows = []
        for repeat in range(10):
            for alias, vector in features.items():
                service = windows.services[alias]
                rows.append({
                    "case_id": f"case-{repeat}", "candidate_id": service,
                    "dataset": "fixture", "system": "shop", "fault_type": "delay",
                    "root_cause": "payment_db", "label": int(service == "payment_db"),
                    "features": vector,
                })
        model = MultivariateDiagnosisModel("logistic").fit(rows)
        target = Path(directory)/"model.pkl"
        model.save(target)
        return target

    def test_actual_saved_model_ranks_and_preserves_shared_features(self):
        with tempfile.TemporaryDirectory() as folder:
            engine = MultivariateRootCauseRanker(self.fitted(folder))
            engine.observe(self.healthy+self.current)
            windows = engine._prepare_windows(self.incident, self.current)
            expected = service_features(windows.normal, windows.incident)
            decision = engine.rank(self.incident, self.current, DirectedDependencyGraph())
        self.assertEqual(decision.rankings[0].entity_id, "payment_db")
        self.assertEqual(self.incident.metadata["analysis"]["status"], "analyzed")
        self.assertTrue(decision.rankings[0].model_version.startswith("multivariate-logistic_regression-sha256:"))
        self.assertTrue(all(item.probability is None for item in decision.rankings))
        for candidate in decision.rankings:
            alias = next(key for key, service in windows.services.items() if service == candidate.entity_id)
            self.assertEqual(candidate.evidence[0].details["features"], expected[alias])
            self.assertTrue(candidate.evidence[0].details["strongest_signals"])
        self.assertLess(windows.baseline_times[-1], self.incident.started_at)

    def test_missing_and_corrupt_artifacts_use_actual_fallback_metadata(self):
        with tempfile.TemporaryDirectory() as folder:
            corrupt = Path(folder)/"bad.pkl"
            corrupt.write_bytes(b"not a pickle")
            for target in (Path(folder)/"missing.pkl", corrupt):
                with self.subTest(path=target.name):
                    engine = MultivariateRootCauseRanker(target)
                    engine.observe(self.healthy+self.current)
                    decision = engine.rank(self.incident, self.current, DirectedDependencyGraph())
                    self.assertEqual(self.incident.metadata["analysis"]["requested_provider"], "multivariate")
                    self.assertEqual(self.incident.metadata["analysis"]["multivariate_status"], "fallback")
                    self.assertNotEqual(decision.rankings[0].model_version[:13], "multivariate-")

    def test_resource_symptom_is_not_replaced_with_generic_service_error(self):
        self.current = [
            replace(row, feature_scores={"cpu_percent": 9.0}) for row in self.current
        ]
        with tempfile.TemporaryDirectory() as folder:
            engine = MultivariateRootCauseRanker(self.fitted(folder))
            engine.observe(self.healthy+self.current)
            decision = engine.rank(self.incident, self.current, DirectedDependencyGraph())
        frontend = next(row for row in decision.rankings if row.entity_id == "frontend")
        self.assertEqual(frontend.fault_class, "resource_saturation")
        self.assertIn("not a trained", self.incident.metadata["analysis"]["fault_class_basis"])

    def test_future_and_foreign_run_measurements_do_not_enter_windows(self):
        engine = MultivariateRootCauseRanker(None)
        engine.observe(self.healthy+self.current+[
            self.result("foreign", 1, 9999, 0, run="run-b"),
            self.result("payment_db", 20, 9999, 0),
        ])
        windows = engine._prepare_windows(self.incident, self.current)
        self.assertEqual(set(windows.services.values()), {"frontend", "payment_db"})
        self.assertEqual(len(windows.baseline_times), 12)
        self.assertEqual(len(windows.incident_times), 2)
        self.assertLess(float(windows.incident.max().max()), 9999)

    def test_infrastructure_is_excluded_and_late_observations_are_replaced(self):
        roles = EntityRoles(infrastructure=frozenset({"metrics-sidecar"}))
        engine = MultivariateRootCauseRanker(None, roles=roles)
        sidecar = [self.result("metrics-sidecar", offset, 1000, 9) for offset in (12, 13)]
        engine.observe([*self.healthy, *self.current, *sidecar])
        corrected = self.result("payment_db", 12, 80, 8)
        self.assertTrue(engine.replace_historical_observation(corrected))
        self.assertFalse(engine.replace_historical_observation(self.result("payment_db", -1, 4, 0)))
        windows = engine._prepare_windows(self.incident, [*self.current[2:], *sidecar])
        self.assertNotIn("metrics-sidecar", windows.services.values())
        alias = next(alias for alias, entity in windows.services.items() if entity == "payment_db")
        self.assertEqual(windows.incident[f"{alias}_latency_ms_p95"].iloc[0], 80)

    def test_gap_discards_pre_restart_baseline(self):
        engine = MultivariateRootCauseRanker(None, reset_gap_seconds=60)
        engine.observe(self.healthy)
        new_incident = replace(self.incident, started_at=self.start + timedelta(seconds=180))
        new_results = [self.result(node, offset, 120, 8)
                       for offset in (18, 19) for node in ("frontend", "payment_db")]
        engine.observe(new_results)
        with self.assertRaisesRegex(ValueError, "baseline=0/10"):
            engine._prepare_windows(new_incident, new_results)

    def test_cold_start_falls_back_before_classifier_prediction(self):
        with tempfile.TemporaryDirectory() as folder:
            engine = MultivariateRootCauseRanker(self.fitted(folder))
            engine.observe(self.healthy[:4]+self.current)
            with patch.object(engine._model, "predict_scores") as scorer:
                engine.rank(self.incident, self.current, DirectedDependencyGraph())
            scorer.assert_not_called()
        self.assertIn("insufficient shared", self.incident.metadata["analysis"]["multivariate_fallback_reason"])

    def test_time_windows_exclude_old_baselines_and_late_incident_data(self):
        engine = MultivariateRootCauseRanker(None)
        self.incident.ended_at = None
        extra = [
            self.result(node, offset, 9999, 0)
            for offset in (-60, 50) for node in ("frontend", "payment_db")
        ]
        engine.observe(self.healthy+self.current+extra)
        late = [row for row in extra if row.bucket.bucket_start > self.incident.started_at]
        windows = engine._prepare_windows(self.incident, self.current+late)
        self.assertEqual(len(windows.baseline_times), 12)
        self.assertEqual(len(windows.incident_times), 2)
        self.assertLess(float(windows.normal.max().max()), 9999)
        self.assertLess(float(windows.incident.max().max()), 9999)

    def test_nonfinite_classifier_output_does_not_get_persisted(self):
        with tempfile.TemporaryDirectory() as folder:
            engine = MultivariateRootCauseRanker(self.fitted(folder))
            engine.observe(self.healthy+self.current)
            with patch.object(engine._model, "predict_scores", return_value=[math.nan, 0.1]):
                decision = engine.rank(self.incident, self.current, DirectedDependencyGraph())
        self.assertNotEqual(self.incident.metadata["analysis"].get("active_provider"), "multivariate")
        self.assertTrue(all(item.model_version != engine.model_version for item in decision.rankings))

    def test_weak_diagnoses_keep_suspects_and_add_an_inconclusive_marker(self):
        with tempfile.TemporaryDirectory() as folder:
            artifact = self.fitted(folder)
            for scores, missingness, expected in (
                ([0.70, 0.70], None, "leading relevance scores"),
                ([0.70, 0.72], None, "leading relevance scores"),
                ([0.10, 0.90], {"span": 0, "metric": 1, "log": 1}, "Telemetry completeness"),
            ):
                with self.subTest(scores=scores, missingness=missingness):
                    current = self.current if missingness is None else [
                        replace(row, bucket=replace(row.bucket, missingness=missingness))
                        if row.bucket.entity_id == "payment_db" else row for row in self.current
                    ]
                    engine = MultivariateRootCauseRanker(artifact)
                    engine.observe([*self.healthy, *current])
                    with patch.object(engine._model, "predict_scores", return_value=scores):
                        decision = engine.rank(self.incident, current, DirectedDependencyGraph())
                    self.assertTrue(decision.abstained)
                    self.assertIn(expected, decision.abstention_reason)
                    self.assertEqual(self.incident.metadata["analysis"]["status"], "abstained")
                    self.assertEqual(len(decision.actionable_rankings), 2)
                    marker = decision.rankings[-1]
                    self.assertEqual((marker.entity_type, marker.entity_id), ("system", "inconclusive"))
                    self.assertTrue(all(item.probability is None for item in decision.rankings))

    def test_single_observed_service_cannot_establish_a_lead(self):
        with tempfile.TemporaryDirectory() as folder:
            engine = MultivariateRootCauseRanker(self.fitted(folder))
            current = [row for row in self.current if row.bucket.entity_id == "payment_db"]
            engine.observe([*self.healthy, *current])
            with patch.object(engine._model, "predict_scores", return_value=[0.94]):
                decision = engine.rank(self.incident, current, DirectedDependencyGraph())
        self.assertTrue(decision.abstained)
        self.assertIn("Only one service", decision.abstention_reason)
        self.assertIsNone(self.incident.metadata["analysis"]["relevance_margin"])


if __name__ == "__main__":
    unittest.main()
