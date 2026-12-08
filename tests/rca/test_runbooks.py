from dataclasses import replace
from datetime import UTC, datetime

import pytest

from rca.domain import CandidateRanking, EvidenceItem
from rca.runbooks import matching_fault_classes

WHEN = datetime(2026, 1, 1, tzinfo=UTC)


def anomaly(signal, value, baseline, *, z=6, entity="checkout"):
    return EvidenceItem("signal_anomaly", entity, WHEN, signal, value, baseline, 0.2, {"robust_z": z})


@pytest.mark.parametrize(("fault", "evidence", "expected"), [
    ("resource_saturation", (anomaly("cpu_percent", 94, 45),), "cpu_saturation"),
    ("resource_saturation", (anomaly("cpu_percent", 70, 45),), "resource_saturation"),
    ("resource_saturation", (anomaly("cpu_percent", 1200, 45),), "resource_saturation"),
    ("resource_saturation", (anomaly("memory_bytes", 135, 100),), "memory_pressure"),
    ("resource_saturation", (anomaly("memory_bytes", 135, 0),), "resource_saturation"),
    ("resource_saturation", (anomaly("memory_bytes", 120, 100),), "resource_saturation"),
    ("service_error", (anomaly("latency_ms_p95", 240, 30),), "service_latency"),
    ("service_error", (anomaly("latency_ms_p95", 240, 30, z=2),), "general_investigation"),
    ("service_error", (anomaly("latency_ms_p95", 240, 30, entity="other"),), "general_investigation"),
    ("service_error", (anomaly("error_rate", 0.4, 0), anomaly("latency_ms_p95", 240, 30)), "service_error"),
    ("database_lock", (anomaly("latency_ms_p95", 240, 30),), "general_investigation"),
    ("cache_degradation", (), "general_investigation"),
])
def test_specialization_requires_matching_telemetry(fault, evidence, expected):
    ranking = CandidateRanking("service", "checkout", 1, 0.9, 0.8, "high", fault, "", evidence)
    assert matching_fault_classes(ranking)[0] == expected


def test_gc_fault_label_alone_cannot_select_gc_runbook():
    ranking = CandidateRanking("service", "checkout", 1, 0.9, 0.8, "high", "garbage_collection_pause", "")
    slow = replace(ranking, evidence=(anomaly("latency_ms_p95", 240, 30),))
    assert matching_fault_classes(slow) == ("general_investigation",)


def test_latency_does_not_enable_error_rate_fallback():
    ranking = CandidateRanking("service", "checkout", 1, 0.9, 0.8, "high", "service_error", "",
                               (anomaly("latency_ms_p95", 240, 30),))
    assert matching_fault_classes(ranking) == ("service_latency", "general_investigation")


@pytest.mark.parametrize(("target", "protocol", "error_rate", "expected"), [
    ("valkey-cart", "tcp", 0.2, "cache_degradation"),
    ("shopping-cart", "redis", 0.2, "cache_degradation"),
    ("checkout-cache-warmup", "grpc", 0.2, "dependency_unreachable"),
    ("payment", "grpc", 0.2, "dependency_unreachable"),
    ("valkey", "redis", 0, "general_investigation"),
])
def test_cache_guidance_requires_cache_identity_and_failed_calls(target, protocol, error_rate, expected):
    edge = f"frontend->{target}"
    health = EvidenceItem("dependency_health", edge, WHEN, "edge_error_rate", error_rate,
                          None, 0.2, {"request_count": 15, "protocol": protocol})
    ranking = CandidateRanking("dependency_edge", edge, 1, 0.9, 0.8, "high",
                               "dependency_unreachable", "", (health,))
    assert matching_fault_classes(ranking)[0] == expected


def test_positive_attribution_without_increased_local_latency_is_generic():
    evidence = EvidenceItem("causal_attribution", "postgres", WHEN, "latency_ms_p95", 8, 10,
                            12, {"causal_edges": [("postgres", "checkout")]})
    ranking = CandidateRanking("database", "postgres", 1, 12, None, "low", "service_error",
                               "", (evidence,), model_version="dowhy-gcm-0.14-latency-v1")
    assert matching_fault_classes(ranking) == ("general_investigation",)
