"""Controlled synthetic component/severity benchmark for latency diagnosis.

These observations are generated from a known synchronous additive system. They
are not public failure captures, live OpenTelemetry runs, or a population
accuracy estimate. Synthetic ground truth is used only for scoring. DoWhy is
compared with a genuinely fitted scikit-learn IsolationForest localizer on
multivariate dependency residual observations. Optional saved public-trained
supervised models are evaluated under domain shift without synthetic refitting.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import random
import statistics
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import NAMESPACE_URL, uuid5

from .domain import AnomalyResult, DependencyEdge, FeatureBucket, Incident
from .dowhy_engine import DoWhyRootCauseRanker
from .features import StreamingAnomalyScorer
from .graph import DirectedDependencyGraph
from .incidents import IncidentDetector

COMPONENTS = ("frontend", "checkout", "payment", "catalog", "postgres")
CALL_EDGES = (
    ("frontend", "checkout"),
    ("frontend", "catalog"),
    ("checkout", "payment"),
    ("catalog", "postgres"),
)
DEFAULT_DELAYS = (20.0, 50.0, 100.0, 250.0, 500.0)
DEFAULT_SEEDS = (1101, 1102, 1103)
MEASUREMENTS = ("latency_ms_p95", "cpu_percent", "memory_bytes", "error_rate", "request_count")
START = datetime(2026, 1, 1, tzinfo=UTC)


@dataclass(frozen=True)
class LatencyCase:
    case_id: str
    root_cause: str | None
    delay_ms: float
    seed: int
    baseline: tuple[Mapping[str, Mapping[str, float]], ...]
    observations: tuple[Mapping[str, Mapping[str, float]], ...]
    bucket_seconds: int = 10


def generate_latency_case(
    component: str | None,
    delay_ms: float,
    seed: int,
    *,
    healthy_buckets: int = 80,
    observation_buckets: int = 6,
) -> LatencyCase:
    """Inject intrinsic latency in one node; propagate only through callers.

    Every component sees the same healthy observations for a given seed. This
    prevents a component label or fault magnitude changing the baseline.
    """

    if component not in {*COMPONENTS, None}:
        raise ValueError(f"unknown latency component: {component}")
    delay_ms = float(delay_ms)
    if not math.isfinite(delay_ms) or delay_ms < 0 or (component is None and delay_ms != 0):
        raise ValueError("delay must be finite and non-negative; healthy controls require zero")
    if healthy_buckets < 30 or observation_buckets < 2:
        raise ValueError("need at least 30 healthy and two observation buckets")
    rng = random.Random(seed)
    rows: list[dict[str, dict[str, float]]] = []
    for index in range(healthy_buckets + observation_buckets):
        intrinsic = {
            "postgres": 8 + rng.gauss(0, 0.4),
            "payment": 18 + rng.gauss(0, 0.8),
            "catalog": 10 + rng.gauss(0, 0.6),
            "checkout": 15 + rng.gauss(0, 0.8),
            "frontend": 8 + rng.gauss(0, 0.8),
        }
        if index >= healthy_buckets and component is not None:
            intrinsic[component] += delay_ms
        latencies = dict(intrinsic)
        latencies["catalog"] += latencies["postgres"]
        latencies["checkout"] += latencies["payment"]
        latencies["frontend"] += latencies["catalog"] + latencies["checkout"]
        rows.append({
            node: {
                "latency_ms_p95": latencies[node],
                "cpu_percent": 20 + rng.gauss(0, 0.7),
                "memory_bytes": 100_000_000 + rng.gauss(0, 1_000_000),
                "error_rate": 0.0,
                "request_count": float(20 + rng.randrange(-2, 3)),
            }
            for node in COMPONENTS
        })
    identity = uuid5(NAMESPACE_URL, f"latency-matrix-v1:{component}:{delay_ms}:{seed}")
    return LatencyCase(
        str(identity), component, float(delay_ms), seed,
        tuple(rows[:healthy_buckets]), tuple(rows[healthy_buckets:]),
    )


def _buckets(case: LatencyCase, row: Mapping, offset: int) -> list[FeatureBucket]:
    when = START + timedelta(seconds=offset * case.bucket_seconds)
    return [
        FeatureBucket(
            when, when + timedelta(seconds=case.bucket_seconds), "service", node,
            case.case_id, dict(row[node]), sample_count=20,
            missingness={"span": 0.0, "metric": 0.0, "log": 0.0},
        )
        for node in COMPONENTS
    ]


def _replay_detection(
    case: LatencyCase, engine: DoWhyRootCauseRanker,
) -> tuple[Incident | None, list[AnomalyResult], int | None]:
    scorer = StreamingAnomalyScorer(min_history=10, lookback=80)
    detector = IncidentDetector()
    for offset, row in enumerate(case.baseline):
        results = [scorer.score(bucket) for bucket in _buckets(case, row, offset)]
        engine.observe(results)
    for index, row in enumerate(case.observations):
        results = [
            scorer.score(bucket)
            for bucket in _buckets(case, row, len(case.baseline) + index)
        ]
        engine.observe(results)
        for event in detector.update(results):
            if event.action == "opened":
                return event.incident, results, index
    return None, [], None


class IsolationForestLatencyLocalizer:
    """Existing ML anomaly localizer; its scores are not causal probabilities.

    LinearRegression learns each caller's normal dependence on its callees.
    IsolationForest then learns the joint distribution of intrinsic-latency
    residual, CPU, memory, errors, and request volume. All fitting uses healthy
    rows only. Candidate names and fault labels never enter estimator arrays.
    """

    def __init__(self, *, seed: int = 42) -> None:
        self.seed = seed
        self.models: dict[str, Any] = {}
        self.regressions: dict[str, Any] = {}
        self.scalers: dict[str, Any] = {}
        self.dependencies = {
            node: sorted(target for source, target in CALL_EDGES if source == node)
            for node in COMPONENTS
        }

    def fit(self, baseline: Sequence[Mapping]) -> IsolationForestLatencyLocalizer:
        import numpy as np
        from sklearn.ensemble import IsolationForest
        from sklearn.linear_model import LinearRegression
        from sklearn.preprocessing import StandardScaler

        if len(baseline) < 30:
            raise ValueError("IsolationForest requires at least 30 healthy baseline rows")
        for node in COMPONENTS:
            dependencies = self.dependencies[node]
            latency = np.asarray([row[node]["latency_ms_p95"] for row in baseline])
            if dependencies:
                parents = np.asarray([
                    [row[dependency]["latency_ms_p95"] for dependency in dependencies]
                    for row in baseline
                ])
                model = LinearRegression().fit(parents, latency)
                self.regressions[node] = model
                residual = latency - model.predict(parents)
            else:
                self.regressions[node] = None
                residual = latency
            values = np.asarray([
                [float(residual[index]), *[row[node][name] for name in MEASUREMENTS[1:]]]
                for index, row in enumerate(baseline)
            ])
            scaler = StandardScaler().fit(values)
            self.scalers[node] = scaler
            self.models[node] = IsolationForest(
                n_estimators=100, contamination=0.05, random_state=self.seed, n_jobs=1,
            ).fit(scaler.transform(values))
        return self

    def rank(self, observation: Mapping) -> list[dict[str, Any]]:
        import numpy as np

        if not self.models:
            raise RuntimeError("IsolationForest localizer is not fitted")
        predictions = []
        for node in COMPONENTS:
            latency = observation[node]["latency_ms_p95"]
            model = self.regressions[node]
            if model is not None:
                parents = [[
                    observation[dependency]["latency_ms_p95"]
                    for dependency in self.dependencies[node]
                ]]
                latency -= float(model.predict(parents)[0])
            values = np.asarray([[latency, *[observation[node][name] for name in MEASUREMENTS[1:]]]])
            transformed = self.scalers[node].transform(values)
            score = -float(self.models[node].score_samples(transformed)[0])
            anomalous = bool(self.models[node].predict(transformed)[0] == -1)
            predictions.append({
                "candidate_id": node, "score": score, "probability": None,
                "anomalous": anomalous,
            })
        return sorted(predictions, key=lambda row: (-row["score"], row["candidate_id"]))


def _percentile(values: Sequence[float], quantile: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    position = (len(ordered) - 1) * quantile
    lower = math.floor(position)
    upper = math.ceil(position)
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (position - lower)


def _summarize(rows: Sequence[Mapping[str, Any]], model: str) -> dict[str, Any]:
    outcomes = [row["models"][model] for row in rows]
    timings = [outcome["elapsed_ms"] for outcome in outcomes if outcome["elapsed_ms"] is not None]
    ranks = [outcome["true_cause_rank"] for outcome in outcomes]
    return {
        "cases": len(rows),
        "diagnosis_coverage": sum(item["status"] == "analyzed" for item in outcomes) / len(rows),
        "hit_at_1": sum(rank == 1 for rank in ranks) / len(rows),
        "hit_at_3": sum(rank is not None and rank <= 3 for rank in ranks) / len(rows),
        "mrr": sum(1 / rank if rank else 0 for rank in ranks) / len(rows),
        "p50_diagnosis_ms": _percentile(timings, 0.5),
        "p95_diagnosis_ms": _percentile(timings, 0.95),
        "fallback_cases": sum(item["status"] == "fallback" for item in outcomes),
        "missed_detection_cases": sum(item["status"] == "not_detected" for item in outcomes),
    }


def _true_rank(predictions: Sequence[Mapping], root_cause: str | None) -> int | None:
    return next((index for index, row in enumerate(predictions, 1) if row["candidate_id"] == root_cause), None)


def _load_public_models(directory: str | Path) -> tuple[dict[str, Any], dict[str, Any]]:
    """Load only trusted local, checksum-identified public-trained artifacts."""
    from .multivariate_data import FEATURE_VERSION
    from .multivariate_models import MODEL_NAMES, MultivariateDiagnosisModel

    root = Path(directory)
    manifest = json.loads((root / "manifest.json").read_text(encoding="utf-8"))
    if manifest.get("feature_version") != FEATURE_VERSION:
        raise ValueError("public model manifest has an incompatible feature version")
    if set(manifest.get("models", {})) != set(MODEL_NAMES):
        raise ValueError("public comparison requires all four declared diagnosis models")
    models = {}
    metadata = {}
    for name in MODEL_NAMES:
        entry = manifest["models"][name]
        filename = str(entry.get("file") or "")
        if Path(filename).name != filename or filename != f"{name}.pkl":
            raise ValueError(f"unsafe or unexpected public model filename: {filename}")
        path = root / filename
        content = path.read_bytes()
        checksum = hashlib.sha256(content).hexdigest()
        if checksum != entry.get("sha256"):
            raise ValueError(f"public model checksum mismatch: {name}")
        model = MultivariateDiagnosisModel.load(path)
        if model.name != name or model.feature_version != FEATURE_VERSION:
            raise ValueError(f"public model identity/schema mismatch: {name}")
        identifier = f"public_{name}"
        models[identifier] = model
        metadata[identifier] = {
            "model_name": name, "sha256": checksum,
            "training_cases": len(model.training_cases),
            "feature_version": model.feature_version,
        }
    return models, {
        "model_directory": root.name,
        "source_revision": manifest.get("source_revision"),
        "training_environment": manifest.get("environment"),
        "models": metadata,
        "test_domain": "controlled synthetic synchronous latency propagation",
        "training_domain": "public RCAEval failure telemetry, as recorded in the artifact manifest",
        "domain_shift": True,
        "retrained_on_synthetic": False,
        "window_policy": "Features use only data available at the common detector's first trigger; no future observations",
        "limitation": "Transfer results differ from within-dataset public evaluation and do not establish production generalization",
    }


def _public_candidate_records(case: LatencyCase, observation_index: int) -> tuple[list[dict], dict]:
    """Apply the same label-blind public feature extractor to available telemetry."""
    import pandas as pd

    from .multivariate_data import case_records

    if not 0 <= observation_index < len(case.observations):
        raise ValueError("observation index is outside the case")
    rows = []
    for offset, observation in enumerate([
        *case.baseline, *case.observations[: observation_index + 1],
    ]):
        row = {"time": float(offset * case.bucket_seconds)}
        row.update({
            f"{component}_{signal}": float(value)
            for component, values in observation.items()
            for signal, value in values.items()
        })
        rows.append(row)
    metadata = {
        "case": f"controlled-latency-{case.case_id}", "dataset": "CONTROLLED-LATENCY",
        "system": "synchronous-fixture", "fault": "intrinsic_latency",
        "root_cause_service": case.root_cause or "no_fault",
        "inject_time": len(case.baseline) * case.bucket_seconds,
    }
    return case_records(pd.DataFrame(rows), metadata)


def evaluate_latency_matrix(
    *,
    components: Sequence[str] = COMPONENTS,
    delays_ms: Sequence[float] = DEFAULT_DELAYS,
    seeds: Sequence[int] = DEFAULT_SEEDS,
    num_samples: int = 100,
    multivariate_model_dir: str | Path | None = None,
) -> dict[str, Any]:
    """Count every requested fault case, including no-detection and fallback.

    Healthy-control false incidents use the same detector as fault cases.
    IsolationForest's per-window flags are reported separately because they are
    anomaly flags, not confirmed causal diagnoses or incident events.
    """

    if not components or not delays_ms or not seeds:
        raise ValueError("matrix dimensions must be non-empty")
    if len(set(components)) != len(components) or len(set(seeds)) != len(seeds):
        raise ValueError("components and seeds must not contain duplicates")
    if len(set(delays_ms)) != len(delays_ms) or any(delay <= 0 for delay in delays_ms):
        raise ValueError("fault delay values must be distinct and positive")
    began = time.perf_counter()
    public_models, transfer_metadata = (
        _load_public_models(multivariate_model_dir)
        if multivariate_model_dir is not None else ({}, {})
    )
    model_names = ("dowhy", "isolation_forest", *public_models)
    engine = DoWhyRootCauseRanker(min_baseline_samples=30, num_samples=num_samples)
    fitted: dict[str, IsolationForestLatencyLocalizer] = {}
    localizer_fit_ms: list[float] = []
    rows = []
    for seed in seeds:
        for component in components:
            for delay in delays_ms:
                case = generate_latency_case(component, delay, seed)
                signature = hashlib.sha256(json.dumps(case.baseline, sort_keys=True).encode()).hexdigest()
                if signature not in fitted:
                    started = time.perf_counter()
                    fitted[signature] = IsolationForestLatencyLocalizer(seed=seed).fit(case.baseline)
                    localizer_fit_ms.append((time.perf_counter() - started) * 1000)
                incident, current, observation_index = _replay_detection(case, engine)
                result: dict[str, Any] = {
                    "case_id": case.case_id, "component": component, "delay_ms": delay,
                    "seed": seed, "data_source": "controlled_synthetic",
                    "detected": incident is not None,
                    "detection_delay_seconds": observation_index * 10 if observation_index is not None else None,
                    "models": {},
                }
                for name in model_names:
                    result["models"][name] = {
                        "status": "not_detected", "true_cause_rank": None,
                        "ranked_candidates": [], "elapsed_ms": None,
                    }
                if incident is not None and observation_index is not None:
                    when = current[0].bucket.bucket_start
                    graph = DirectedDependencyGraph(
                        DependencyEdge(when, source, target, case.case_id, "grpc", 20)
                        for source, target in CALL_EDGES
                    )
                    started = time.perf_counter()
                    decision = engine.rank(incident, current, graph)
                    elapsed = (time.perf_counter() - started) * 1000
                    metadata = incident.metadata["analysis"]
                    predictions = [
                        {"candidate_id": item.entity_id, "score": item.score, "probability": item.probability}
                        for item in decision.actionable_rankings
                    ]
                    analyzed = metadata["status"] == "analyzed"
                    result["models"]["dowhy"] = {
                        "status": metadata["status"], "reason": metadata["reason"],
                        "true_cause_rank": _true_rank(predictions, component) if analyzed else None,
                        "ranked_candidates": predictions if analyzed else [],
                        "fallback_candidates": [] if analyzed else predictions,
                        "elapsed_ms": round(elapsed, 3), "provider_metadata": metadata,
                    }
                    started = time.perf_counter()
                    predictions = fitted[signature].rank(case.observations[observation_index])
                    result["models"]["isolation_forest"] = {
                        "status": "analyzed", "true_cause_rank": _true_rank(predictions, component),
                        "ranked_candidates": predictions,
                        "elapsed_ms": round((time.perf_counter() - started) * 1000, 3),
                    }
                    if public_models:
                        began_features = time.perf_counter()
                        candidate_records, feature_details = _public_candidate_records(case, observation_index)
                        feature_ms = (time.perf_counter() - began_features) * 1000
                        result["public_feature_window"] = feature_details
                        for name, model in public_models.items():
                            case_id = candidate_records[0]["case_id"]
                            if case_id in model.training_cases:
                                raise ValueError("synthetic stress case overlaps public model fitting cases")
                            started = time.perf_counter()
                            predictions = model.rank(candidate_records)[case_id]
                            prediction_ms = (time.perf_counter() - started) * 1000
                            result["models"][name] = {
                                "status": "analyzed",
                                "true_cause_rank": _true_rank(predictions, component),
                                "ranked_candidates": [
                                    {**prediction, "probability": None} for prediction in predictions
                                ],
                                "elapsed_ms": round(feature_ms + prediction_ms, 3),
                                "feature_extraction_ms": round(feature_ms, 3),
                                "prediction_ms": round(prediction_ms, 3),
                                "domain_shift": True,
                                "score_kind": "uncalibrated_classifier_relevance",
                            }
                rows.append(result)
    controls = []
    for seed in seeds:
        case = generate_latency_case(None, 0, seed)
        signature = hashlib.sha256(json.dumps(case.baseline, sort_keys=True).encode()).hexdigest()
        localizer = fitted.get(signature) or IsolationForestLatencyLocalizer(seed=seed).fit(case.baseline)
        incident, _, _ = _replay_detection(case, engine)
        flagged = sum(any(item["anomalous"] for item in localizer.rank(row)) for row in case.observations)
        controls.append({
            "case_id": case.case_id, "seed": seed, "false_incident": incident is not None,
            "observation_windows": len(case.observations),
            "isolation_forest_flagged_windows": flagged,
        })
    by_component = {
        component: {
            model: _summarize([row for row in rows if row["component"] == component], model)
            for model in model_names
        }
        for component in components
    }
    by_delay = {
        str(delay): {
            model: _summarize([row for row in rows if row["delay_ms"] == delay], model)
            for model in model_names
        }
        for delay in delays_ms
    }
    return {
        "schema_version": 1, "data_source": "controlled_synthetic",
        "description": "Known synchronous additive latency system; not public or live captured data",
        "components": list(components), "delays_ms": list(delays_ms), "seeds": list(seeds),
        "healthy_baseline_windows_per_case": 80,
        "score_semantics": {
            "dowhy": "Signed causal anomaly attribution, conditional on the supplied latency graph",
            "isolation_forest": "Negative score_samples of fitted multivariate residual anomaly model; not causal probability",
            **{
                name: "Public-trained classifier relevance on unseen synthetic telemetry; not calibrated causal probability"
                for name in public_models
            },
        },
        "evaluation_policy": {
            "fit_data": (
                "DoWhy and IsolationForest fit only earlier healthy observations; public supervised models were fitted separately on labeled public training cases and are loaded without refitting"
                if public_models else "Only earlier healthy observations from each held-out experiment"
            ),
            "labels_used_for_fitting": bool(public_models),
            "stress_case_labels_used_for_fitting": False,
            "public_supervised_training_uses_labels": bool(public_models),
            "missing_diagnoses": "Counted as misses; DoWhy fallback is not credited to DoWhy",
            "deployment_decision": "Keep DoWhy; controlled synthetic comparison alone does not authorize replacement",
        },
        "timing_policy": {
            "environment": "Single local process; diagnostic measurements, not a production load benchmark",
            "dowhy_diagnosis": "Includes baseline fit on first use of each cached graph/baseline, plus attribution",
            "isolation_forest_diagnosis": "Prediction only; healthy fitting is timed separately and cached",
            "isolation_forest_unique_baseline_fits": len(localizer_fit_ms),
            "isolation_forest_fit_p50_ms": _percentile(localizer_fit_ms, 0.5),
            "isolation_forest_fit_p95_ms": _percentile(localizer_fit_ms, 0.95),
            **({
                "public_supervised_diagnosis": "Shared feature extraction plus saved-model prediction; no refitting",
            } if public_models else {}),
        },
        "overall": {model: _summarize(rows, model) for model in model_names},
        "by_component": by_component, "by_delay_ms": by_delay,
        "healthy_controls": {
            "cases": len(controls),
            "shared_detector_false_incidents": sum(row["false_incident"] for row in controls),
            "shared_detector_false_incident_case_rate": statistics.fmean(row["false_incident"] for row in controls),
            "isolation_forest_flagged_windows": sum(row["isolation_forest_flagged_windows"] for row in controls),
            "observation_windows": sum(row["observation_windows"] for row in controls),
            "observed_healthy_seconds": sum(row["observation_windows"] for row in controls) * 10,
            "limitation": "Short synthetic controls do not establish a production false-alert rate",
            "per_case": controls,
        },
        "total_elapsed_seconds": round(time.perf_counter() - began, 3),
        **({"supervised_transfer": transfer_metadata} if public_models else {}),
        "cases": rows,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--components", nargs="+", choices=COMPONENTS, default=list(COMPONENTS))
    parser.add_argument("--delays-ms", nargs="+", type=float, default=list(DEFAULT_DELAYS))
    parser.add_argument("--seeds", nargs="+", type=int, default=list(DEFAULT_SEEDS))
    parser.add_argument("--num-samples", type=int, default=100)
    parser.add_argument(
        "--multivariate-model-dir", type=Path,
        help="Optional directory of trusted, checksum-identified public-trained models; tests transfer without refitting",
    )
    parser.add_argument("--output", type=Path, default=Path(".runtime/benchmarks/latency-matrix.json"))
    args = parser.parse_args()
    report = evaluate_latency_matrix(
        components=args.components, delays_ms=args.delays_ms,
        seeds=args.seeds, num_samples=args.num_samples,
        multivariate_model_dir=args.multivariate_model_dir,
    )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({key: value for key, value in report.items() if key != "cases"}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
