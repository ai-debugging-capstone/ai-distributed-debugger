"""Optional online adapter for evaluated, trusted-local multivariate models.

The shared public-data feature extractor is reused without fault labels. DoWhy
remains the fallback, and actual provider provenance is preserved if an artifact
or an observed window cannot support the supervised model.
"""

from __future__ import annotations

import hashlib
import logging
import math
from collections import OrderedDict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from itertools import pairwise
from pathlib import Path
from typing import Any

from .domain import AnomalyResult, CandidateRanking, EvidenceItem, Incident
from .dowhy_engine import DoWhyRootCauseRanker
from .entities import DEFAULT_ROLES, EntityRoles
from .features import RESOURCE_OBSERVED_FLAGS
from .graph import DirectedDependencyGraph
from .ranking import RankerDecision, canonical_node_semantics

LOGGER = logging.getLogger("rca.multivariate_online")
_FEATURE_VERSION = "service-window-v1"
_MAX_ARTIFACT_BYTES = 128 * 1024 * 1024
_MIN_RELEVANCE_MARGIN = 0.03
_MIN_TELEMETRY_COMPLETENESS = 0.40
_EXPECTED_SIGNALS = ("span", "metric", "log")
_SPAN_FEATURES = frozenset({"request_count", "error_count", "error_rate"})
_LOG_FEATURES = frozenset({"log_count", "log_error_count"})


@dataclass(frozen=True)
class OnlineServiceWindows:
    normal: Any
    incident: Any
    services: Mapping[str, str]
    baseline_times: tuple[datetime, ...]
    incident_times: tuple[datetime, ...]


def _observed_values(result: AnomalyResult) -> dict[str, float]:
    """Do not turn absent spans/logs/metrics into measured healthy zeros."""
    bucket = result.bucket
    values = {}
    span_missing = bucket.missingness.get("span", 0) >= 1 or bucket.value("request_count") <= 0
    metric_missing = bucket.missingness.get("metric", 0) >= 1
    for name, raw in bucket.features.items():
        if name in RESOURCE_OBSERVED_FLAGS.values():
            continue
        if (name in _SPAN_FEATURES or name.startswith("latency_ms_")) and span_missing:
            continue
        if name in _LOG_FEATURES and bucket.missingness.get("log", 0) >= 1:
            continue
        if (name in RESOURCE_OBSERVED_FLAGS or name.startswith("metric.")) and metric_missing:
            continue
        try:
            value = float(raw)
        except (TypeError, ValueError):
            continue
        if name in RESOURCE_OBSERVED_FLAGS:
            # An older feature bucket's zero could be its SQL/aggregation
            # default. Prefer missing to inventing a resource measurement.
            observed = bucket.features.get(RESOURCE_OBSERVED_FLAGS[name])
            if observed == 0.0 or (observed is None and value == 0.0):
                continue
        if math.isfinite(value):
            values[str(name)] = value
    return values


class MultivariateRootCauseRanker:
    """Score observed services with an explicitly selected supervised artifact."""

    def __init__(
        self,
        model_path: str | Path | None,
        *,
        logger: logging.Logger = LOGGER,
        max_history_buckets: int = 300,
        min_baseline_samples: int = 10,
        healthy_window_seconds: int = 600,
        incident_window_seconds: int = 300,
        roles: EntityRoles = DEFAULT_ROLES,
        reset_gap_seconds: float = 60.0,
    ) -> None:
        if min_baseline_samples < 3 or max_history_buckets < min_baseline_samples + 2:
            raise ValueError("multivariate history must retain the baseline and incident windows")
        if healthy_window_seconds <= 0 or incident_window_seconds <= 0:
            raise ValueError("multivariate time windows must be positive")
        self.logger = logger
        self.max_history_buckets = max_history_buckets
        self.min_baseline_samples = min_baseline_samples
        self.healthy_window_seconds = healthy_window_seconds
        self.incident_window_seconds = incident_window_seconds
        self.roles = roles
        self.reset_gap_seconds = reset_gap_seconds
        self.fallback = DoWhyRootCauseRanker(
            logger=logger, max_history_buckets=max_history_buckets,
            min_baseline_samples=min_baseline_samples,
        )
        self._history: OrderedDict[str | None, dict[datetime, dict[str, AnomalyResult]]] = OrderedDict()
        self._model: Any = None
        self.model_version: str | None = None
        self.artifact_sha256: str | None = None
        self._load_error = "no multivariate artifact is configured"
        if model_path is not None:
            self._load_artifact(Path(model_path))

    def _load_artifact(self, path: Path) -> None:
        try:
            if not path.is_file() or not 0 < path.stat().st_size <= _MAX_ARTIFACT_BYTES:
                raise ValueError("artifact is missing or outside the accepted size range")
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
            from .multivariate_models import MultivariateDiagnosisModel

            model = MultivariateDiagnosisModel.load(path)
            if model.feature_version != _FEATURE_VERSION or not model.schema:
                raise ValueError("artifact feature version/schema does not match the online adapter")
            if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
                raise ValueError("artifact changed while it was being loaded")
            self._model = model
            self.artifact_sha256 = digest
            self.model_version = f"multivariate-{model.name}-sha256:{digest[:12]}"
            self._load_error = ""
        except Exception as error:  # noqa: BLE001 - optional artifacts must preserve diagnosis availability
            self._load_error = f"artifact unavailable ({type(error).__name__}): {str(error)[:200]}"
            self.logger.warning("Multivariate diagnosis %s", self._load_error)

    def observe(self, results: Sequence[AnomalyResult]) -> None:
        self.fallback.observe(results)
        for result in results:
            bucket = result.bucket
            history = self._history.setdefault(bucket.run_id, {})
            self._history.move_to_end(bucket.run_id)
            history.setdefault(bucket.bucket_start, {})[bucket.entity_id] = result
            for timestamp in sorted(history)[:-self.max_history_buckets]:
                del history[timestamp]
        while len(self._history) > 32:
            self._history.popitem(last=False)

    def reset_run(self, run_id: str | None) -> None:
        self._history.pop(run_id, None)
        self.fallback.reset_run(run_id)

    def replace_historical_observation(self, result: AnomalyResult) -> bool:
        self.fallback.replace_historical_observation(result)
        bucket = result.bucket
        observations = self._history.get(bucket.run_id, {}).get(bucket.bucket_start, {})
        if bucket.entity_id not in observations:
            return False
        observations[bucket.entity_id] = result
        return True

    def _prepare_windows(
        self, incident: Incident, anomalies: Sequence[AnomalyResult],
    ) -> OnlineServiceWindows:
        import pandas as pd

        fault_end = incident.started_at + timedelta(seconds=self.incident_window_seconds)
        current = [
            item for item in anomalies if item.bucket.run_id == incident.run_id
            and self.roles.can_trigger_incident(item.bucket.entity_id)
            and incident.started_at <= item.bucket.bucket_start < fault_end
            and (incident.ended_at is None or item.bucket.bucket_start <= incident.ended_at)
        ]
        if not current:
            raise ValueError("no observed closed incident buckets for this run")
        observed_until = max(item.bucket.bucket_start for item in current)
        history = self._history.get(incident.run_id, {})
        # Include the supplied observed rows even when a caller replays a rank
        # operation without an immediately preceding observe call.
        scoped = {timestamp: dict(row) for timestamp, row in history.items() if timestamp <= observed_until}
        for result in current:
            scoped.setdefault(result.bucket.bucket_start, {})[result.bucket.entity_id] = result
        service_ids = sorted({
            result.bucket.entity_id for result in current if _observed_values(result)
        })
        if not service_ids:
            raise ValueError("incident has no observed numeric service measurements")
        aliases = {f"component{index:04d}": service for index, service in enumerate(service_ids)}
        reverse_aliases = {service: alias for alias, service in aliases.items()}
        baseline_rows, incident_rows = [], []
        baseline_times, incident_times = [], []
        earliest = incident.started_at - timedelta(seconds=self.healthy_window_seconds)
        timestamps = sorted(timestamp for timestamp in scoped if earliest <= timestamp <= observed_until)
        # Apply the same restart boundary when history is primed from the database.
        for previous, timestamp in pairwise(timestamps):
            if (timestamp - previous).total_seconds() > self.reset_gap_seconds:
                earliest = timestamp
        for timestamp in timestamps:
            if timestamp < earliest:
                continue
            observations = scoped[timestamp]
            if not all(service in observations for service in service_ids):
                continue
            if timestamp < incident.started_at and any(
                observations[service].score >= 3.5 for service in service_ids
            ):
                continue
            values = {}
            complete = True
            for service in service_ids:
                numeric = _observed_values(observations[service])
                if not numeric:
                    complete = False
                    break
                for signal, value in numeric.items():
                    values[f"{reverse_aliases[service]}_{signal}"] = value
            if not complete:
                continue
            if timestamp < incident.started_at:
                baseline_rows.append(values)
                baseline_times.append(timestamp)
            else:
                incident_rows.append(values)
                incident_times.append(timestamp)
        if len(baseline_rows) < self.min_baseline_samples or len(incident_rows) < 2:
            raise ValueError(
                "insufficient shared observations: "
                f"baseline={len(baseline_rows)}/{self.min_baseline_samples}, incident={len(incident_rows)}/2"
            )
        return OnlineServiceWindows(
            pd.DataFrame(baseline_rows, index=baseline_times),
            pd.DataFrame(incident_rows, index=incident_times), aliases,
            tuple(baseline_times), tuple(incident_times),
        )

    @staticmethod
    def _strongest_signals(windows: OnlineServiceWindows, alias: str) -> list[dict[str, Any]]:
        import numpy as np

        signals = []
        prefix = alias + "_"
        for column in windows.normal.columns.intersection(windows.incident.columns):
            if not str(column).startswith(prefix):
                continue
            normal = windows.normal[column].to_numpy(dtype=float)
            incident = windows.incident[column].to_numpy(dtype=float)
            normal, incident = normal[np.isfinite(normal)], incident[np.isfinite(incident)]
            if not len(normal) or not len(incident):
                continue
            center = float(np.median(normal))
            scale = max(
                1.4826 * float(np.median(np.abs(normal-center))), float(np.std(normal))*0.1,
                abs(center)*0.01, 1e-8,
            )
            value = float(np.median(incident))
            signals.append({
                "signal": str(column)[len(prefix):], "baseline_median": center,
                "incident_median": value, "robust_shift": min(100.0, abs(value-center)/scale),
            })
        return sorted(signals, key=lambda row: (-row["robust_shift"], row["signal"]))[:3]

    def _fallback(
        self, incident: Incident, anomalies: Sequence[AnomalyResult],
        graph: DirectedDependencyGraph, reason: str, top_k: int,
    ) -> RankerDecision:
        decision = self.fallback.rank(incident, anomalies, graph, top_k=top_k)
        # DoWhy may succeed or itself fall back. Keep its actual status/provider
        # and candidate versions, while recording why the requested model did not run.
        incident.metadata.setdefault("analysis", {}).update({
            "requested_provider": "multivariate", "multivariate_status": "fallback",
            "multivariate_fallback_reason": reason,
            "multivariate_model_version": self.model_version,
        })
        return decision

    def rank(
        self, incident: Incident, anomalies: Sequence[AnomalyResult],
        graph: DirectedDependencyGraph, *, top_k: int = 10,
    ) -> RankerDecision:
        if top_k < 1:
            raise ValueError("top_k must be positive")
        if self._model is None:
            return self._fallback(incident, anomalies, graph, self._load_error, top_k)
        try:
            from .multivariate_data import FEATURE_VERSION, service_features

            windows = self._prepare_windows(incident, anomalies)
            predictors = service_features(
                windows.normal, windows.incident, min_samples=self.min_baseline_samples,
            )
            if set(predictors) != set(windows.services):
                raise ValueError("some observed services lack enough usable measurements")
            rows = [{
                "case_id": incident.id, "candidate_id": service,
                "features": predictors[alias],
            } for alias, service in windows.services.items()]
            if any(not set(self._model.schema) <= set(row["features"]) for row in rows):
                raise ValueError("artifact expects predictors unavailable in the shared feature schema")
            scores = self._model.predict_scores(rows)
            if len(scores) != len(rows) or any(not math.isfinite(score) or not 0 <= score <= 1 for score in scores):
                raise ValueError("model returned invalid candidate relevance scores")
        except Exception as error:  # noqa: BLE001 - inference/package failures use the existing provider
            self.logger.warning("Multivariate inference unavailable: %s: %s", type(error).__name__, error)
            return self._fallback(
                incident, anomalies, graph,
                f"inference unavailable ({type(error).__name__}): {str(error)[:200]}", top_k,
            )
        ordering = sorted(zip(rows, scores), key=lambda pair: (-pair[1], pair[0]["candidate_id"]))
        scored_services = set(windows.services.values())
        current = {
            result.bucket.entity_id: result for result in anomalies
            if result.bucket.run_id == incident.run_id
            and result.bucket.bucket_start == windows.incident_times[-1]
            and result.bucket.entity_id in scored_services
        }
        completeness_by_service = {
            service: sum(
                1.0 - min(1.0, max(0.0, item.bucket.missingness.get(signal, 1.0)))
                for signal in _EXPECTED_SIGNALS
            ) / len(_EXPECTED_SIGNALS)
            for service, item in current.items()
        }
        completeness = sum(completeness_by_service.values()) / len(scored_services)
        leader = ordering[0][0]["candidate_id"]
        leader_completeness = completeness_by_service.get(leader, 0.0)
        margin = float(ordering[0][1] - ordering[1][1]) if len(ordering) > 1 else None
        reason = None
        if min(completeness, leader_completeness) < _MIN_TELEMETRY_COMPLETENESS:
            reason = (
                f"Telemetry completeness is too low across the ranked services ({completeness:.0%}) "
                f"or for the leading service ({leader_completeness:.0%}). "
                f"Both must reach {_MIN_TELEMETRY_COMPLETENESS:.0%}."
            )
        elif margin is None:
            reason = "Only one service could be scored, so there is no competing candidate to compare."
        elif margin < _MIN_RELEVANCE_MARGIN:
            reason = (
                f"The two leading relevance scores differ by {margin:.3f}. "
                f"A difference of at least {_MIN_RELEVANCE_MARGIN:.2f} is required."
            )
        context = {
            "provider": "multivariate", "requested_provider": "multivariate",
            "active_provider": "multivariate", "status": "abstained" if reason else "analyzed",
            "score_kind": "uncalibrated_relevance", "model_name": self._model.name,
            "model_version": self.model_version, "artifact_sha256": self.artifact_sha256,
            "feature_version": FEATURE_VERSION, "feature_count": len(self._model.schema),
            "fault_class_basis": "observed signal taxonomy; not a trained fault-mechanism prediction",
            "baseline_samples": len(windows.baseline_times),
            "baseline_start": windows.baseline_times[0].isoformat(),
            "baseline_end": windows.baseline_times[-1].isoformat(),
            "incident_samples": len(windows.incident_times),
            "telemetry_completeness": completeness,
            "leading_service_completeness": leader_completeness,
            "relevance_margin": margin,
            "observation_time": windows.incident_times[-1].isoformat(),
            "reason": reason or "trusted evaluated classifier applied to shared multivariate service features",
            "limitations": [
                "Relevance scores are uncalibrated and do not prove causation or a failure mechanism.",
                "Public dataset validation does not establish generalization to this live workload.",
                "Observed signal shifts describe telemetry, not model-specific causal attributions.",
            ],
        }
        incident.metadata["analysis"] = context
        alias_for = {service: alias for alias, service in windows.services.items()}
        rankings = []
        for index, (row, score) in enumerate(ordering[:top_k], start=1):
            service = row["candidate_id"]
            alias = alias_for[service]
            signals = self._strongest_signals(windows, alias)
            entity_type, fault_class = canonical_node_semantics(service, current.get(service), self.roles)
            rankings.append(CandidateRanking(
                entity_type=entity_type, entity_id=service, rank=index, score=float(score),
                probability=None, confidence="low", fault_class=fault_class,
                evidence_summary=(
                    f"{self._model.name} multivariate relevance={score:.4g}; "
                    f"{len(self._model.schema)} predictors, {len(windows.baseline_times)} healthy "
                    f"and {len(windows.incident_times)} incident buckets; uncalibrated ranking"
                ),
                evidence=(EvidenceItem(
                    evidence_type="multivariate_diagnosis", entity_id=service,
                    occurred_at=windows.incident_times[-1], signal_name="uncalibrated_relevance",
                    value=float(score), baseline=None, contribution=0.0,
                    details={**context, "features": row["features"], "strongest_signals": signals},
                ),),
                model_version=str(self.model_version),
            ))
        if reason:
            rankings.append(CandidateRanking(
                entity_type="system", entity_id="inconclusive", rank=len(rankings) + 1,
                score=0.0, probability=None, confidence="low", fault_class="insufficient_evidence",
                evidence_summary=reason, model_version=str(self.model_version),
            ))
        return RankerDecision(tuple(rankings), reason is not None, reason, completeness)
