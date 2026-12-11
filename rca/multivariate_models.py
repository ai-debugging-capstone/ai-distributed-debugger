"""Train existing scikit-learn diagnosis models with complete-case evaluation.

Rows describe candidate services, not arbitrary telemetry windows. Identifiers,
fault labels and split metadata never enter the predictor matrix. All model
selection is performed on validation cases; final test cases are untouched.
"""

from __future__ import annotations

import math
import pickle
import random
import time
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .evaluation import RankingExample, evaluate_rankings

MODEL_NAMES = ("logistic_regression", "random_forest", "hist_gradient_boosting", "extra_trees")
_ALIASES = {"logistic": "logistic_regression", "hist_gradient": "hist_gradient_boosting"}
_FORBIDDEN = frozenset({
    "id", "case_id", "run_id", "incident_id", "dataset", "system", "fault", "fault_type",
    "root_cause", "candidate_id", "service", "service_name", "label", "label_relevance",
    "relevance", "seed", "split", "injected_at", "inject_time", "injection_timestamp",
})
_FORBIDDEN_PREFIXES = (
    "ground_truth", "root_cause", "label_", "fault_name", "injected_", "service_identity",
    "candidate_identity", "experiment_", "flag_",
)


def _validate_feature_name(name: str) -> None:
    normalized = name.strip().lower().replace("-", "_").replace(".", "_")
    if normalized in _FORBIDDEN or normalized.startswith(_FORBIDDEN_PREFIXES):
        raise ValueError(f"offline identifier or label cannot be a predictor: {name}")


def _cases(records: Sequence[Mapping[str, Any]]) -> dict[str, list[Mapping[str, Any]]]:
    grouped: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for row in records:
        case_id = str(row.get("case_id") or "")
        candidate = str(row.get("candidate_id") or "")
        if not case_id or not candidate:
            raise ValueError("every diagnosis row needs case_id and candidate_id")
        if row.get("label") not in (0, 1, False, True):
            raise ValueError("diagnosis labels must be binary")
        features = row.get("features")
        if not isinstance(features, Mapping):
            raise TypeError("features must be an explicit mapping")
        for key in features:
            _validate_feature_name(str(key))
        grouped[case_id].append(row)
    for case_id, rows in grouped.items():
        if len({str(row["candidate_id"]) for row in rows}) != len(rows):
            raise ValueError(f"duplicate candidate in case {case_id}")
        for key in ("dataset", "system", "root_cause", "fault_type", "split"):
            if len({str(row.get(key) or "") for row in rows}) > 1:
                raise ValueError(f"conflicting {key} metadata within case {case_id}")
        positives = [row for row in rows if row["label"]]
        if len(positives) > 1:
            raise ValueError(f"single-root benchmark case {case_id} has multiple positives")
        root = str(rows[0].get("root_cause") or "")
        if not root:
            raise ValueError(f"case {case_id} needs explicit ground-truth root_cause")
        for row in rows:
            if bool(row["label"]) != (str(row["candidate_id"]) == root):
                raise ValueError(f"label does not match root_cause in case {case_id}")
    return dict(grouped)


@dataclass(frozen=True)
class CaseSplit:
    train: tuple[Mapping[str, Any], ...]
    validation: tuple[Mapping[str, Any], ...]
    test: tuple[Mapping[str, Any], ...]
    membership: Mapping[str, tuple[str, ...]]


def _allocation(size: int) -> tuple[int, int, int]:
    if size < 3:
        return (size, 0, 0) if size < 2 else (1, 0, 1)
    raw = (size * 0.6, size * 0.2, size * 0.2)
    counts = [int(value) for value in raw]
    for index in sorted(range(3), key=lambda i: (-(raw[i] - counts[i]), i))[:size - sum(counts)]:
        counts[index] += 1
    for index in range(3):
        if counts[index] == 0:
            donor = max(range(3), key=lambda i: counts[i])
            counts[donor] -= 1
            counts[index] += 1
    return tuple(counts)


def split_cases(records: Sequence[Mapping[str, Any]], *, seed: int = 42) -> CaseSplit:
    """Stratify complete cases; five repeats allocate three/one/one.

    Explicit train/validation/test split values are honored. Small strata retain
    their actual coverage; no case or synthetic duplicate is invented to fill it.
    """

    grouped = _cases(records)
    partitions: dict[str, set[str]] = {name: set() for name in ("train", "validation", "test")}
    strata: dict[tuple[str, ...], list[str]] = defaultdict(list)
    for case_id, rows in sorted(grouped.items()):
        row = rows[0]
        declared = str(row.get("split") or "").strip().lower()
        if declared:
            if declared not in partitions:
                raise ValueError(f"unsupported declared split: {declared}")
            partitions[declared].add(case_id)
        else:
            key = tuple(str(row.get(field) or "unknown") for field in (
                "dataset", "system", "root_cause", "fault_type",
            ))
            strata[key].append(case_id)
    rng = random.Random(seed)
    for key in sorted(strata):
        cases = sorted(strata[key])
        rng.shuffle(cases)
        train_count, validation_count, _ = _allocation(len(cases))
        partitions["train"].update(cases[:train_count])
        partitions["validation"].update(cases[train_count:train_count + validation_count])
        partitions["test"].update(cases[train_count + validation_count:])
    membership = {name: tuple(sorted(values)) for name, values in partitions.items()}
    all_ids = [case_id for values in membership.values() for case_id in values]
    if len(set(all_ids)) != len(all_ids) or set(all_ids) != set(grouped):
        raise AssertionError("complete cases must occur in exactly one partition")

    def rows_for(name: str) -> tuple[Mapping[str, Any], ...]:
        return tuple(row for case_id in membership[name] for row in grouped[case_id])

    return CaseSplit(rows_for("train"), rows_for("validation"), rows_for("test"), membership)


class MultivariateDiagnosisModel:
    """Supervised candidate relevance with existing scikit-learn estimators.

    Scores are classifier relevance scores, not established causal probabilities.
    Preprocessing is fitted on training rows only. Pickle loading is for trusted
    artifacts produced by this project, never arbitrary downloaded models.
    """

    def __init__(self, name: str, *, seed: int = 42) -> None:
        self.name = _ALIASES.get(name, name)
        if self.name not in MODEL_NAMES:
            raise ValueError(f"unknown model {name}; expected {MODEL_NAMES}")
        self.seed = seed
        self.schema: tuple[str, ...] = ()
        self.model: Any = None
        self.feature_version = "service-window-v1"
        self.fit_seconds = 0.0
        self.training_cases: tuple[str, ...] = ()

    def _matrix(self, records: Sequence[Mapping[str, Any]]) -> list[list[float]]:
        matrix = []
        for row in records:
            features = row.get("features")
            if not isinstance(features, Mapping):
                raise TypeError("features must be an explicit mapping")
            for key in features:
                _validate_feature_name(str(key))
            values = []
            for name in self.schema:
                value = features.get(name)
                try:
                    number = float(value) if value is not None else math.nan
                except (TypeError, ValueError) as error:
                    raise ValueError(f"non-numeric predictor {name}") from error
                values.append(number if math.isfinite(number) else math.nan)
            matrix.append(values)
        return matrix

    def fit(self, records: Sequence[Mapping[str, Any]]) -> MultivariateDiagnosisModel:
        from sklearn.ensemble import (
            ExtraTreesClassifier,
            HistGradientBoostingClassifier,
            RandomForestClassifier,
        )
        from sklearn.impute import SimpleImputer
        from sklearn.linear_model import LogisticRegression
        from sklearn.pipeline import Pipeline
        from sklearn.preprocessing import StandardScaler

        grouped = _cases(records)
        if not grouped:
            raise ValueError("cannot fit an empty diagnosis dataset")
        labels = [int(row["label"]) for row in records]
        if set(labels) != {0, 1}:
            raise ValueError("training needs positive and negative candidates")
        self.schema = tuple(sorted({str(key) for row in records for key in row["features"]}))
        if not self.schema:
            raise ValueError("training has no numeric predictors")
        estimators = {
            "logistic_regression": LogisticRegression(
                class_weight="balanced", C=1.0, max_iter=1000, random_state=self.seed,
            ),
            "random_forest": RandomForestClassifier(
                n_estimators=160, max_depth=10, min_samples_leaf=2,
                class_weight="balanced_subsample", random_state=self.seed, n_jobs=1,
            ),
            "hist_gradient_boosting": HistGradientBoostingClassifier(
                max_iter=120, learning_rate=0.06, max_leaf_nodes=15, min_samples_leaf=5,
                l2_regularization=1.0, class_weight="balanced", random_state=self.seed,
            ),
            "extra_trees": ExtraTreesClassifier(
                n_estimators=160, max_depth=12, min_samples_leaf=2,
                class_weight="balanced", random_state=self.seed, n_jobs=1,
            ),
        }
        steps: list[tuple[str, Any]] = [
            ("imputer", SimpleImputer(strategy="median", add_indicator=True, keep_empty_features=True)),
        ]
        if self.name == "logistic_regression":
            steps.append(("scaler", StandardScaler()))
        steps.append(("classifier", estimators[self.name]))
        self.model = Pipeline(steps)
        # Each independent incident contributes equal total sample weight even
        # when systems have different numbers of candidate services.
        sample_weights = [1.0 / len(grouped[str(row["case_id"])]) for row in records]
        began = time.perf_counter()
        from threadpoolctl import threadpool_limits

        with threadpool_limits(limits=1):
            self.model.fit(self._matrix(records), labels, classifier__sample_weight=sample_weights)
        self.fit_seconds = time.perf_counter() - began
        self.training_cases = tuple(sorted(grouped))
        return self

    def predict_scores(self, records: Sequence[Mapping[str, Any]]) -> list[float]:
        if self.model is None:
            raise RuntimeError("diagnosis model has not been fitted")
        if not records:
            return []
        from threadpoolctl import threadpool_limits

        with threadpool_limits(limits=1):
            values = self.model.predict_proba(self._matrix(records))
        classes = list(self.model.named_steps["classifier"].classes_)
        positive_column = classes.index(1)
        scores = [float(row[positive_column]) for row in values]
        if any(not math.isfinite(score) or not 0 <= score <= 1 for score in scores):
            raise RuntimeError("model produced invalid relevance scores")
        return scores

    def rank(self, records: Sequence[Mapping[str, Any]]) -> dict[str, list[dict[str, Any]]]:
        return rank_scores(records, self.predict_scores(records))

    def save(self, path: str | Path) -> None:
        if self.model is None:
            raise RuntimeError("cannot save an unfitted model")
        import sklearn

        payload = {
            "kind": "multivariate-diagnosis-sklearn-v1", "name": self.name,
            "seed": self.seed, "schema": self.schema, "model": self.model,
            "training_cases": self.training_cases, "fit_seconds": self.fit_seconds,
            "sklearn_version": sklearn.__version__, "score_kind": "uncalibrated_relevance",
            "feature_version": self.feature_version,
        }
        Path(path).write_bytes(pickle.dumps(payload, protocol=pickle.HIGHEST_PROTOCOL))

    @classmethod
    def load(cls, path: str | Path) -> MultivariateDiagnosisModel:
        payload = pickle.loads(Path(path).read_bytes())
        if payload.get("kind") != "multivariate-diagnosis-sklearn-v1":
            raise ValueError("unsupported diagnosis artifact")
        model = cls(payload["name"], seed=payload["seed"])
        model.schema = tuple(payload["schema"])
        for name in model.schema:
            _validate_feature_name(name)
        model.model = payload["model"]
        model.training_cases = tuple(payload["training_cases"])
        model.fit_seconds = float(payload["fit_seconds"])
        model.feature_version = str(payload.get("feature_version") or "unknown")
        return model


def rank_scores(
    records: Sequence[Mapping[str, Any]], scores: Sequence[float],
) -> dict[str, list[dict[str, Any]]]:
    if len(records) != len(scores):
        raise ValueError("one relevance score is required for every candidate")
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row, score in zip(records, scores):
        if not math.isfinite(float(score)):
            raise ValueError("ranking scores must be finite")
        grouped[str(row["case_id"])].append({
            "candidate_id": str(row["candidate_id"]), "score": float(score),
        })
    for candidates in grouped.values():
        candidates.sort(key=lambda item: (-item["score"], item["candidate_id"]))
    return dict(grouped)


def _basic_metrics(
    cases: Mapping[str, Sequence[Mapping[str, Any]]],
    predictions: Mapping[str, Sequence[Mapping[str, Any]]],
) -> dict[str, Any]:
    examples = []
    for case_id, rows in cases.items():
        truth = str(rows[0]["root_cause"])
        ranked = tuple(str(item["candidate_id"]) for item in predictions.get(case_id, ()))
        examples.append(RankingExample(frozenset({truth}), ranked))
    return {
        **evaluate_rankings(examples), "cases": len(cases),
        "prediction_coverage": sum(bool(predictions.get(key)) for key in cases) / len(cases) if cases else 0.0,
        "missing_predictions": sum(not predictions.get(key) for key in cases),
        "unobserved_root_causes": sum(
            str(rows[0]["root_cause"]) not in {str(row["candidate_id"]) for row in rows}
            for rows in cases.values()
        ),
    }


def evaluate_predictions(
    records: Sequence[Mapping[str, Any]],
    predictions: Mapping[str, Sequence[Mapping[str, Any]]],
    *, seed: int = 42,
) -> dict[str, Any]:
    """Score every case, including missed/unsupported/no-cause diagnoses."""

    cases = _cases(records)
    unknown = set(predictions) - set(cases)
    if unknown:
        raise ValueError("predictions refer to unknown cases")
    for case_id, ranked in predictions.items():
        candidate_ids = [str(item["candidate_id"]) for item in ranked]
        valid_ids = {str(row["candidate_id"]) for row in cases[case_id]}
        if len(set(candidate_ids)) != len(candidate_ids) or not set(candidate_ids) <= valid_ids:
            raise ValueError(f"duplicate or unknown predicted candidate in case {case_id}")
    report = _basic_metrics(cases, predictions)
    report["by"] = {}
    for field in ("dataset", "system", "fault_type", "root_cause"):
        groups: dict[str, dict[str, Sequence[Mapping[str, Any]]]] = defaultdict(dict)
        for case_id, rows in cases.items():
            groups[str(rows[0].get(field) or "unknown")][case_id] = rows
        breakdown = {key: _basic_metrics(values, predictions) for key, values in sorted(groups.items())}
        report["by"][field] = breakdown
        report[f"macro_{field}_hit_at_1"] = (
            sum(item["hit_at_1"] for item in breakdown.values()) / len(breakdown) if breakdown else 0.0
        )
    if cases:
        outcomes = [
            float(bool(predictions.get(case_id)) and
                  predictions[case_id][0]["candidate_id"] == rows[0]["root_cause"])
            for case_id, rows in sorted(cases.items())
        ]
        rng = random.Random(seed)
        bootstrap = sorted(
            sum(rng.choice(outcomes) for _ in outcomes) / len(outcomes) for _ in range(500)
        )
        report["hit_at_1_bootstrap_95"] = [bootstrap[12], bootstrap[487]]
    else:
        report["hit_at_1_bootstrap_95"] = None
    return report


def _timed_predictions(
    model: MultivariateDiagnosisModel,
    records: Sequence[Mapping[str, Any]],
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, Any]]:
    import numpy as np

    predictions = {}
    milliseconds = []
    for case_id, rows in sorted(_cases(records).items()):
        began = time.perf_counter()
        predictions[case_id] = model.rank(rows)[case_id]
        milliseconds.append((time.perf_counter() - began) * 1000)
    return predictions, {
        "cases": len(milliseconds),
        "p50_ms": float(np.percentile(milliseconds, 50)) if milliseconds else None,
        "p95_ms": float(np.percentile(milliseconds, 95)) if milliseconds else None,
        "scope": "per-case ranking of already extracted features; excludes telemetry preprocessing",
    }


def evaluate_ranker(
    model: MultivariateDiagnosisModel,
    records: Sequence[Mapping[str, Any]],
    *, seed: int = 42,
) -> dict[str, Any]:
    """Evaluate an already-fitted model on untouched cases without refitting.

    This is the public transfer-evaluation entry point. The caller should pass
    external suites here rather than adding them to ``compare_models`` fitting
    or validation rows. Every case remains in the denominator.
    """

    overlap = set(_cases(records)) & set(model.training_cases)
    if overlap:
        raise ValueError("external evaluation contains cases used in training")
    predictions, latency = _timed_predictions(model, records)
    return {
        **evaluate_predictions(records, predictions, seed=seed),
        "ranking_latency": latency, "predictions": predictions,
        "model": model.name, "feature_version": model.feature_version,
        "evaluation_kind": "untouched_case_evaluation",
    }


def compare_models(
    records: Sequence[Mapping[str, Any]], *, seed: int = 42,
    model_names: Sequence[str] = MODEL_NAMES, baseline_feature: str = "severity_max",
    max_p95_ms: float = 1000.0,
) -> tuple[dict[str, MultivariateDiagnosisModel], dict[str, Any]]:
    """Fit four existing models and choose a challenger on validation only.

    The recommendation gate compares validation Hit@1 and a configured ranking
    latency budget. It does not replace DoWhy: its causal attribution coverage
    and latency must be compared separately on compatible experiments.
    """

    split = split_cases(records, seed=seed)
    models: dict[str, MultivariateDiagnosisModel] = {}
    report: dict[str, Any] = {
        "schema_version": 1, "seed": seed, "split_unit": "complete_failure_case",
        "split_membership": {key: list(values) for key, values in split.membership.items()},
        "case_counts": {key: len(values) for key, values in split.membership.items()},
        "models": {}, "baseline": {"name": "max_robust_shift", "feature": baseline_feature},
        "predictions": {}, "selection_split": "validation",
        "limitations": [
            "Classifier scores are relevance estimates, not calibrated causal certainty.",
            "Known-service/fault grouped splits do not establish unseen-system generalization.",
            "DoWhy remains deployed until compatible diagnosis evidence supports a replacement.",
        ],
    }
    partitions = {"train": split.train, "validation": split.validation, "test": split.test}
    for name, rows in partitions.items():
        baseline = rank_scores(rows, [float(row["features"].get(baseline_feature, 0.0)) for row in rows])
        report["baseline"][name] = evaluate_predictions(rows, baseline, seed=seed)
        report["predictions"].setdefault("max_robust_shift", {})[name] = baseline
    for requested_name in model_names:
        model = MultivariateDiagnosisModel(requested_name, seed=seed).fit(split.train)
        models[model.name] = model
        entry = {"fit_seconds": model.fit_seconds, "feature_schema": list(model.schema)}
        report["predictions"][model.name] = {}
        for name, rows in partitions.items():
            predictions, latency = _timed_predictions(model, rows)
            entry[name] = {**evaluate_predictions(rows, predictions, seed=seed), "ranking_latency": latency}
            report["predictions"][model.name][name] = predictions
        report["models"][model.name] = entry
    eligible = [
        name for name, metrics in report["models"].items()
        if metrics["validation"]["cases"] > 0
        and metrics["validation"]["ranking_latency"]["p95_ms"] <= max_p95_ms
    ]
    winner = min(eligible, key=lambda name: (
        -report["models"][name]["validation"]["hit_at_1"],
        -report["models"][name]["validation"]["mrr"],
        name,
    )) if eligible else None
    improved = bool(winner and report["models"][winner]["validation"]["hit_at_1"] >
                    report["baseline"]["validation"]["hit_at_1"])
    report["selection"] = {
        "validation_winner": winner,
        "improves_validation_hit_at_1_over_shift_baseline": improved,
        "max_p95_ranking_ms": max_p95_ms,
        "deployment_action": "retain_dowhy_pending_compatible_comparison",
        "replacement_approved": False,
        "reason": (
            "Validation-selected challenger meets ranking budget and improves the shift baseline; "
            "compare with DoWhy on the same supported latency cases before deployment."
            if improved else
            "No validation improvement over the shift baseline was established within the ranking budget; "
            "retain current diagnosis provider."
        ),
    }
    return models, report
