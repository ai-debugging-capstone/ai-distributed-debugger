from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from rca.multivariate_models import (
    MODEL_NAMES,
    MultivariateDiagnosisModel,
    compare_models,
    evaluate_predictions,
    evaluate_ranker,
    split_cases,
)


class MultivariateDiagnosisTests(unittest.TestCase):
    @staticmethod
    def records():
        # Root identity deliberately changes. Only telemetry interactions reveal
        # the cause: high latency AND errors, rather than identity or max shift.
        rows = []
        for fault in ("delay", "loss"):
            for root in ("payment", "catalog"):
                for repetition in range(5):
                    case = f"{fault}-{root}-{repetition}"
                    for candidate in ("payment", "catalog", "frontend"):
                        positive = candidate == root
                        rows.append({
                            "case_id": case, "dataset": "fixture", "system": "shop",
                            "fault_type": fault, "root_cause": root, "candidate_id": candidate,
                            "label": int(positive),
                            "features": {
                                "latency_shift": 8.0 if positive else 2.0,
                                "error_shift": 7.0 if positive else 0.2,
                                "severity_max": 10.0 if candidate == "frontend" else 5.0,
                            },
                        })
        return rows

    def test_five_repetitions_split_three_one_one_and_are_order_independent(self):
        rows = self.records()
        split = split_cases(rows, seed=13)
        self.assertEqual({key: len(value) for key, value in split.membership.items()}, {
            "train": 12, "validation": 4, "test": 4,
        })
        self.assertEqual(split.membership, split_cases(list(reversed(rows)), seed=13).membership)
        train, validation, test = map(set, split.membership.values())
        self.assertFalse(train & validation or train & test or validation & test)
        self.assertEqual(len(train | validation | test), 20)

    def test_declared_test_case_never_enters_fit_and_split_conflicts_fail(self):
        rows = self.records()
        case = rows[0]["case_id"]
        for row in rows:
            if row["case_id"] == case:
                row["split"] = "test"
        split = split_cases(rows)
        self.assertIn(case, split.membership["test"])
        self.assertNotIn(case, split.membership["train"])
        rows[0]["split"] = "train"
        with self.assertRaisesRegex(ValueError, "conflicting split"):
            split_cases(rows)

    def test_all_existing_estimators_learn_and_round_trip(self):
        split = split_cases(self.records(), seed=13)
        for name in MODEL_NAMES:
            with self.subTest(model=name):
                model = MultivariateDiagnosisModel(name, seed=13).fit(split.train)
                predictions = model.rank(split.test)
                self.assertEqual(evaluate_predictions(split.test, predictions)["hit_at_1"], 1)
                self.assertEqual(model.training_cases, split.membership["train"])
                with tempfile.TemporaryDirectory() as folder:
                    target = Path(folder) / "model.pkl"
                    model.save(target)
                    loaded = MultivariateDiagnosisModel.load(target)
                    self.assertEqual(loaded.rank(split.test), predictions)

    def test_inference_does_not_refit_preprocessing_or_consume_labels(self):
        split = split_cases(self.records())
        model = MultivariateDiagnosisModel("logistic").fit(split.train)
        means = model.model.named_steps["scaler"].mean_.copy()
        before = model.predict_scores(split.test)
        altered = [{**row, "root_cause": "unrelated", "label": 1-row["label"]} for row in split.test]
        self.assertEqual(before, model.predict_scores(altered))
        self.assertTrue((means == model.model.named_steps["scaler"].mean_).all())
        self.assertNotIn("candidate_id", model.schema)

    def test_label_feature_and_duplicate_candidates_are_rejected(self):
        rows = self.records()
        rows[0]["features"]["root_cause"] = 1.0
        with self.assertRaisesRegex(ValueError, "cannot be a predictor"):
            MultivariateDiagnosisModel("logistic").fit(rows)
        with self.assertRaisesRegex(ValueError, "duplicate candidate"):
            split_cases(self.records() + self.records()[:1])

    def test_missing_predictions_and_unobserved_causes_remain_misses(self):
        rows = self.records()[:6]
        first_case = rows[0]["case_id"]
        predictions = {first_case: [{"candidate_id": rows[0]["root_cause"], "score": 1.0}]}
        metrics = evaluate_predictions(rows, predictions)
        self.assertEqual(metrics["cases"], 2)
        self.assertEqual(metrics["hit_at_1"], 0.5)
        self.assertEqual(metrics["missing_predictions"], 1)
        missing_root = [{**row, "root_cause": "absent", "label": 0} for row in rows[:3]]
        metrics = evaluate_predictions(missing_root, {
            first_case: [{"candidate_id": "payment", "score": 0.9}],
        })
        self.assertEqual(metrics["unobserved_root_causes"], 1)
        self.assertEqual(metrics["hit_at_3"], 0)

    def test_comparison_selects_validation_challenger_without_promoting(self):
        models, report = compare_models(self.records(), seed=13, model_names=("logistic",))
        self.assertEqual(set(models), {"logistic_regression"})
        self.assertEqual(report["selection"]["validation_winner"], "logistic_regression")
        self.assertTrue(report["selection"]["improves_validation_hit_at_1_over_shift_baseline"])
        self.assertFalse(report["selection"]["replacement_approved"])
        self.assertEqual(report["models"]["logistic_regression"]["test"]["cases"], 4)
        self.assertGreater(report["models"]["logistic_regression"]["test"]["ranking_latency"]["p95_ms"], 0)

    def test_external_evaluation_refuses_training_overlap(self):
        split = split_cases(self.records())
        model = MultivariateDiagnosisModel("random_forest").fit(split.train)
        with self.assertRaisesRegex(ValueError, "used in training"):
            evaluate_ranker(model, split.train)
        report = evaluate_ranker(model, split.test)
        self.assertEqual(report["cases"], 4)
        self.assertEqual(len(report["predictions"]), 4)
        self.assertEqual(report["feature_version"], "service-window-v1")


if __name__ == "__main__":
    unittest.main()
