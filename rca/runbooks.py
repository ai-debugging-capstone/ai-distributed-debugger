"""Match advisory guidance to observed evidence without changing the ranking."""

from __future__ import annotations

import math

from .domain import CandidateRanking, EvidenceItem

LATENCY_SIGNALS = frozenset({"latency_ms_p50", "latency_ms_p95", "latency_ms_p99"})
ERROR_SIGNALS = frozenset({"error_rate", "error_count", "log_error_count"})
CACHE_ENDPOINTS = frozenset({"redis", "valkey", "valkey-cart", "memcached"})
FALLBACK = "general_investigation"


def _finite(value: object) -> bool:
    return isinstance(value, (int, float)) and math.isfinite(value)


def _above_baseline(item: EvidenceItem) -> bool:
    return _finite(item.value) and _finite(item.baseline) and item.value > item.baseline >= 0


def latency_anomaly(ranking: CandidateRanking, signals: frozenset[str] = LATENCY_SIGNALS) -> EvidenceItem | None:
    """Return measured latency evidence that can scope an independent check."""

    return next((item for item in _signal_anomalies(ranking) if item.signal_name in signals), None)


def _signal_anomalies(ranking: CandidateRanking) -> tuple[EvidenceItem, ...]:
    return tuple(
        item for item in ranking.evidence
        if item.entity_id == ranking.entity_id
        and item.evidence_type == "signal_anomaly"
        and _above_baseline(item)
        and _finite(item.details.get("robust_z"))
        and item.details["robust_z"] >= 3.5
    )


def matching_fault_classes(ranking: CandidateRanking) -> tuple[str, ...]:
    """Return allowed catalog classes in preference order for the leading candidate."""

    entity_type = ranking.entity_type
    if ranking.model_version.startswith("dowhy-gcm-"):
        # The attribution is signed. Require a positive contribution and that the
        # component's own measured latency increased before suggesting latency work.
        for item in ranking.evidence:
            if (
                item.entity_id != ranking.entity_id
                or item.evidence_type != "causal_attribution"
                or item.signal_name != "latency_ms_p95"
                or not _above_baseline(item)
                or not _finite(item.contribution)
                or item.contribution <= 0
                or not _finite(ranking.score)
                or ranking.score <= 0
            ):
                continue
            if entity_type in {"service", "database", "cache"} and any(
                source == ranking.entity_id
                for source, _ in item.details.get("causal_edges", ())
            ):
                # DoWhy's arrows point from dependency to caller.
                return ("dependency_latency", FALLBACK)
            if entity_type == "service":
                return ("service_latency", FALLBACK)
        return (FALLBACK,)

    fault = ranking.fault_class
    signals = {item.signal_name: item for item in _signal_anomalies(ranking)}
    if entity_type == "service" and fault in {"service_error", "resource_saturation"}:
        if fault == "service_error" and ERROR_SIGNALS.intersection(signals):
            return (fault, FALLBACK)
        cpu = signals.get("cpu_percent")
        memory = signals.get("memory_bytes")
        fallback = ("resource_saturation", FALLBACK) if cpu or memory else (FALLBACK,)
        if cpu and 85 <= cpu.value <= 100:
            return ("cpu_saturation", *fallback)
        if memory and memory.baseline > 0 and memory.value >= 1.25 * memory.baseline:
            return ("memory_pressure", *fallback)
        if fault == "service_error" and LATENCY_SIGNALS.intersection(signals):
            return ("service_latency", *fallback)
        return fallback

    if entity_type == "dependency_edge" and fault == "dependency_unreachable":
        for item in ranking.evidence:
            if (
                item.entity_id == ranking.entity_id
                and item.evidence_type == "dependency_health"
                and item.signal_name == "edge_error_rate"
                and _finite(item.value)
                and 0 < item.value <= 1
                and _finite(item.details.get("request_count"))
                and item.details["request_count"] > 0
            ):
                _, _, target = ranking.entity_id.rpartition("->")
                if target.lower() in CACHE_ENDPOINTS or item.details.get("protocol") in CACHE_ENDPOINTS:
                    return ("cache_degradation", fault, FALLBACK)
                return (fault, FALLBACK)
        return (FALLBACK,)

    if fault == "queue_lag" and "queue_lag" in signals:
        return (fault, FALLBACK)
    if fault == "workload_spike" and "request_count" in signals:
        return (fault, FALLBACK)
    return (FALLBACK,)
