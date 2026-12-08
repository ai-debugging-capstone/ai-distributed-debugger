from __future__ import annotations

import importlib.util
import json
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from rca.latency_benchmark import (
    COMPONENTS,
    IsolationForestLatencyLocalizer,
    _load_public_models,
    _public_candidate_records,
    _summarize,
    evaluate_latency_matrix,
    generate_latency_case,
)


class LatencyBenchmarkTests(unittest.TestCase):
    def test_fault_label_and_severity_never_change_healthy_baseline(self) -> None:
        payment = generate_latency_case("payment", 100, 42)
        database = generate_latency_case("postgres", 500, 42)
        healthy = generate_latency_case(None, 0, 42)
        self.assertEqual(payment.baseline, database.baseline)
        self.assertEqual(payment.baseline, healthy.baseline)
        self.assertEqual(set(payment.baseline[0]), set(COMPONENTS))
        self.assertEqual(len(payment.baseline), 80)

    def test_latency_is_intrinsic_then_propagates_only_to_callers(self) -> None:
        healthy = generate_latency_case(None, 0, 21)
        payment = generate_latency_case("payment", 50, 21)
        for index, observed in enumerate(payment.observations):
            for node in ("payment", "checkout", "frontend"):
                self.assertAlmostEqual(
                    observed[node]["latency_ms_p95"] - healthy.observations[index][node]["latency_ms_p95"], 50,
                )
            for node in ("catalog", "postgres"):
                self.assertEqual(observed[node], healthy.observations[index][node])

    def test_invalid_fixture_parameters_fail(self) -> None:
        for component, delay in (("unknown", 20), ("payment", -1), (None, 10), ("payment", float("nan"))):
            with self.subTest(component=component, delay=delay), self.assertRaises(ValueError):
                generate_latency_case(component, delay, 42)

    def test_missing_diagnoses_and_fallback_are_counted_as_misses(self) -> None:
        rows = [{"models": {"dowhy": {
            "status": "fallback", "true_cause_rank": None, "elapsed_ms": 10,
        }}}, {"models": {"dowhy": {
            "status": "analyzed", "true_cause_rank": 1, "elapsed_ms": 20,
        }}}, {"models": {"dowhy": {
            "status": "not_detected", "true_cause_rank": None, "elapsed_ms": None,
        }}}]
        result = _summarize(rows, "dowhy")
        self.assertAlmostEqual(result["hit_at_1"], 1 / 3)
        self.assertAlmostEqual(result["diagnosis_coverage"], 1 / 3)
        self.assertEqual(result["fallback_cases"], 1)
        self.assertEqual(result["missed_detection_cases"], 1)

    def test_empty_matrix_and_duplicate_dimensions_fail(self) -> None:
        for dimensions in ({"components": []}, {"seeds": [1, 1]}, {"delays_ms": [0]}, {"delays_ms": [20, 20]}):
            with self.subTest(dimensions=dimensions), self.assertRaises(ValueError):
                evaluate_latency_matrix(**dimensions)

    @unittest.skipUnless(importlib.util.find_spec("pandas"), "install rca/requirements.txt")
    def test_public_features_ignore_truth_and_future_observations(self) -> None:
        case = generate_latency_case("payment", 100, 42)
        records, details = _public_candidate_records(case, 1)
        changed_truth = replace(case, root_cause="frontend")
        changed_records, _ = _public_candidate_records(changed_truth, 1)
        self.assertEqual(
            {row["candidate_id"]: row["features"] for row in records},
            {row["candidate_id"]: row["features"] for row in changed_records},
        )
        self.assertNotEqual([row["label"] for row in records], [row["label"] for row in changed_records])
        self.assertEqual(details["normal_samples"], 60)
        self.assertEqual(details["incident_samples"], 2)
        hostile_future = {
            component: {**values, "latency_ms_p95": 1e9}
            for component, values in case.observations[2].items()
        }
        changed_future = replace(case, observations=(*case.observations[:2], hostile_future))
        future_records, _ = _public_candidate_records(changed_future, 1)
        self.assertEqual(records, future_records)

    def test_public_artifact_checksum_is_checked_before_unpickling(self) -> None:
        if importlib.util.find_spec("sklearn") is None:
            self.skipTest("install rca/requirements.txt")
        from rca.multivariate_models import MODEL_NAMES

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            manifest = {
                "feature_version": "service-window-v1",
                "models": {
                    name: {"file": f"{name}.pkl", "sha256": "0" * 64}
                    for name in MODEL_NAMES
                },
            }
            (root / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
            (root / f"{MODEL_NAMES[0]}.pkl").write_bytes(b"not a valid trusted artifact")
            with patch("rca.multivariate_models.MultivariateDiagnosisModel.load") as load:
                with self.assertRaisesRegex(ValueError, "checksum mismatch"):
                    _load_public_models(root)
                load.assert_not_called()

    @unittest.skipUnless(importlib.util.find_spec("sklearn"), "install rca/requirements.txt")
    def test_optional_public_models_are_evaluated_without_refitting(self) -> None:
        class SavedModel:
            training_cases = ()
            calls = 0

            def fit(self, _records):
                raise AssertionError("public artifacts must not refit on stress cases")

            def rank(self, records):
                self.calls += 1
                return {records[0]["case_id"]: [
                    {"candidate_id": row["candidate_id"], "score": 0.5}
                    for row in records
                ]}

        model = SavedModel()
        transfer = {"domain_shift": True, "retrained_on_synthetic": False}
        with patch(
            "rca.latency_benchmark._load_public_models",
            return_value=({"public_logistic_regression": model}, transfer),
        ), patch(
            "rca.latency_benchmark.DoWhyRootCauseRanker._attribute", side_effect=ImportError("missing"),
        ):
            report = evaluate_latency_matrix(
                components=["payment"], delays_ms=[100], seeds=[1101], num_samples=50,
                multivariate_model_dir="trusted-test-models",
            )
        self.assertEqual(model.calls, 1)
        self.assertTrue(report["supervised_transfer"]["domain_shift"])
        self.assertFalse(report["supervised_transfer"]["retrained_on_synthetic"])
        self.assertTrue(report["evaluation_policy"]["public_supervised_training_uses_labels"])
        self.assertFalse(report["evaluation_policy"]["stress_case_labels_used_for_fitting"])
        outcome = report["cases"][0]["models"]["public_logistic_regression"]
        self.assertEqual(outcome["status"], "analyzed")
        self.assertTrue(all(row["probability"] is None for row in outcome["ranked_candidates"]))
        self.assertIn("public_logistic_regression", report["by_component"]["payment"])

    @unittest.skipUnless(importlib.util.find_spec("sklearn"), "install rca/requirements.txt")
    def test_real_isolation_forest_fits_healthy_data_and_localizes_dependency(self) -> None:
        case = generate_latency_case("payment", 100, 42)
        localizer = IsolationForestLatencyLocalizer(seed=42).fit(case.baseline)
        predictions = localizer.rank(case.observations[1])
        self.assertEqual(predictions[0]["candidate_id"], "payment")
        self.assertTrue(predictions[0]["anomalous"])
        self.assertTrue(all(row["probability"] is None for row in predictions))

    @unittest.skipUnless(importlib.util.find_spec("dowhy"), "install rca/requirements.txt")
    def test_actual_small_matrix_runs_both_models_and_separate_healthy_controls(self) -> None:
        report = evaluate_latency_matrix(
            components=["payment"], delays_ms=[100], seeds=[1101], num_samples=50,
        )
        self.assertEqual(report["data_source"], "controlled_synthetic")
        self.assertEqual(report["overall"]["dowhy"]["cases"], 1)
        self.assertEqual(report["cases"][0]["models"]["dowhy"]["status"], "analyzed")
        self.assertEqual(report["overall"]["dowhy"]["hit_at_1"], 1)
        self.assertEqual(report["overall"]["isolation_forest"]["diagnosis_coverage"], 1)
        self.assertEqual(
            {row["candidate_id"] for row in report["cases"][0]["models"]["isolation_forest"]["ranked_candidates"]},
            set(COMPONENTS),
        )
        self.assertEqual(report["healthy_controls"]["cases"], 1)
        self.assertFalse(report["evaluation_policy"]["labels_used_for_fitting"])

    def test_provider_fallback_does_not_get_credited_as_dowhy_success(self) -> None:
        with patch("rca.latency_benchmark.DoWhyRootCauseRanker._attribute", side_effect=ImportError("missing")):
            if importlib.util.find_spec("sklearn") is None:
                self.skipTest("install rca/requirements.txt")
            report = evaluate_latency_matrix(
                components=["payment"], delays_ms=[100], seeds=[1101], num_samples=50,
            )
        self.assertEqual(report["overall"]["dowhy"]["hit_at_1"], 0)
        self.assertEqual(report["overall"]["dowhy"]["diagnosis_coverage"], 0)
        self.assertEqual(report["overall"]["dowhy"]["fallback_cases"], 1)
        self.assertTrue(report["cases"][0]["models"]["dowhy"]["fallback_candidates"])


if __name__ == "__main__":
    unittest.main()
