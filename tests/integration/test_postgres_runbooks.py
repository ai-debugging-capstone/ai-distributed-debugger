"""Runbook persistence, API responses, and Grafana SQL on isolated PostgreSQL."""

import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest

from rca.domain import AnomalyResult, CandidateRanking, EvidenceItem, FeatureBucket, Incident
from rca.graph import DirectedDependencyGraph
from rca.incidents import IncidentEvent
from rca.multivariate_online import MultivariateRootCauseRanker
from rca.ranking import HeuristicRootCauseRanker
from rca.worker import RCAWorker, WorkerSettings
from scripts.dowhy_smoke import latency_fixture
from tests.telemetry_samples import add_attributes

pytestmark = pytest.mark.postgres
ROOT = Path(__file__).resolve().parents[2]
WHEN = datetime(2026, 1, 1, tzinfo=UTC)
WORKER = RCAWorker(WorkerSettings("postgresql://unused", analysis_engine="heuristic"))


def open_incident(connection, run_id=None):
    incident = Incident(WHEN, WHEN, "checkout", ["checkout"], 8, "warning", run_id)
    WORKER._persist_incident(connection, IncidentEvent("opened", incident))
    return incident


def recommendation(harness, incident):
    response = harness.client.get(f"/api/v1/incidents/{incident.id}/recommendations")
    assert response.status_code == 200, response.text
    assert response.json()["count"] == 1
    return response.json()["items"][0]


def panel_rows(connection, panel_id, incident, target_index=0):
    dashboard = json.loads((ROOT / "infra/grafana/dashboards/rca-overview.json").read_text(encoding="utf-8"))
    panels = [panel for row in dashboard["panels"] for panel in (row, *row.get("panels", []))]
    panel = next(panel for panel in panels if panel["id"] == panel_id)
    query = panel["targets"][target_index]["rawSql"].replace("${incident_id}", incident.id)
    query = query.replace("$__timeFilter(detected_at)", "true")
    return connection.execute(query).fetchall()


@pytest.mark.parametrize(("entity_type", "entity", "fault", "signal", "value", "baseline", "key"), [
    ("service", "checkout", "service_error", "error_rate", 0.4, 0, "service-error-v1"),
    ("service", "checkout", "service_error", "latency_ms_p95", 200, 20, "service-latency-v1"),
    ("service", "checkout", "resource_saturation", "cpu_percent", 95, 50, "cpu-saturation-v1"),
    ("service", "checkout", "resource_saturation", "memory_bytes", 160, 100, "memory-pressure-v1"),
    ("service", "checkout", "resource_saturation", "cpu_percent", 65, 45, "resource-saturation-v1"),
    ("queue", "kafka", "queue_lag", "queue_lag", 75, 2, "queue-lag-v1"),
    ("external", "load-generator", "workload_spike", "request_count", 600, 100, "workload-spike-v1"),
    ("database", "postgres", "database_lock", "latency_ms_p95", 200, 20, "general-investigation-v1"),
    ("database", "postgres", "service_error", "error_rate", 0.4, 0, "general-investigation-v1"),
])
def test_worker_selects_enabled_compatible_runbook(postgres_api, entity_type, entity, fault, signal, value, baseline, key):
    connection = postgres_api.connection
    incident = open_incident(connection)
    evidence = EvidenceItem("signal_anomaly", entity, WHEN, signal, value, baseline, 0.3, {"robust_z": 6})
    ranked = CandidateRanking(entity_type, entity, 1, 0.8, 0.7, "high", fault, "", (evidence,))
    WORKER._replace_rankings(connection, incident, [ranked])
    result = recommendation(postgres_api, incident)
    assert result["runbook_key"] == key
    assert result["kind"] == "candidate_runbook"
    assert result["candidate_entity"] == entity
    assert result["diagnostic_steps"]
    if key == "general-investigation-v1":
        assert all(result[f"{phase}_steps"] == [] for phase in ("remediation", "verification", "rollback"))


@pytest.mark.parametrize(("target", "key"), [
    ("valkey-cart", "cache-degradation-v1"), ("payment", "dependency-unreachable-v1"),
])
def test_failed_edge_selects_compatible_guidance(postgres_api, target, key):
    connection = postgres_api.connection
    incident = open_incident(connection)
    edge = f"checkout->{target}"
    evidence = EvidenceItem("dependency_health", edge, WHEN, "edge_error_rate", 0.3, None,
                            0.3, {"request_count": 20, "protocol": "tcp"})
    ranked = CandidateRanking("dependency_edge", edge, 1, 0.8, 0.7, "high",
                               "dependency_unreachable", "", (evidence,))
    WORKER._replace_rankings(connection, incident, [ranked])
    assert recommendation(postgres_api, incident)["runbook_key"] == key


def test_disabled_specialized_runbook_uses_existing_fallback(postgres_api):
    connection = postgres_api.connection
    connection.execute("UPDATE runbooks SET enabled = false WHERE runbook_key = 'cpu-saturation-v1'")
    incident = open_incident(connection)
    evidence = EvidenceItem("signal_anomaly", "checkout", WHEN, "cpu_percent", 95, 30, 0.3, {"robust_z": 6})
    ranked = CandidateRanking("service", "checkout", 1, 0.8, 0.7, "high",
                               "resource_saturation", "", (evidence,))
    WORKER._replace_rankings(connection, incident, [ranked])
    assert recommendation(postgres_api, incident)["runbook_key"] == "resource-saturation-v1"


@pytest.mark.parametrize(("service", "event", "wait_type", "offset", "expected"), [
    ("postgres", "db.server.query_sample", "Lock", 3, "database-lock-contention-v1"),
    ("postgres", "db.server.query_sample", "IO", 3, "general-investigation-v1"),
    ("postgres", "custom.message", "Lock", 3, "general-investigation-v1"),
    ("other-postgres", "db.server.query_sample", "Lock", 3, "general-investigation-v1"),
    ("postgres", "db.server.query_sample", "Lock", -30, "general-investigation-v1"),
])
def test_postgres_lock_runbook_requires_matching_otlp_query_sample(postgres_api, service, event, wait_type, offset, expected):
    request = ExportLogsServiceRequest()
    resource_logs = request.resource_logs.add()
    add_attributes(resource_logs.resource.attributes, {"service.name": service})
    log = resource_logs.scope_logs.add().log_records.add(
        event_name=event, time_unix_nano=int((WHEN + timedelta(seconds=offset)).timestamp()) * 10**9,
    )
    add_attributes(log.attributes, {"db.system.name": "postgresql", "postgresql.wait_event_type": wait_type})
    response = postgres_api.client.post("/v1/logs", content=request.SerializeToString(),
                                        headers={"content-type": "application/x-protobuf"})
    assert response.status_code == 200, response.text

    connection = postgres_api.connection
    incident = Incident(WHEN, WHEN, "postgres", ["postgres"], 8, "warning")
    WORKER._persist_incident(connection, IncidentEvent("opened", incident))
    signal = "latency_ms_p95"
    bucket = FeatureBucket(WHEN, WHEN + timedelta(seconds=10), "service", "postgres", None, {signal: 250})
    result = AnomalyResult(bucket, 8, 8, {signal: 8}, {signal: 20}, {signal: 1}, True)
    decision = HeuristicRootCauseRanker().rank(incident, [result], DirectedDependencyGraph())
    assert not decision.abstained
    assert decision.rankings[0].fault_class == "database_lock"
    WORKER._replace_rankings(connection, incident, decision.rankings)
    assert recommendation(postgres_api, incident)["runbook_key"] == expected
    observed = connection.execute(
        "SELECT summary FROM evidence_items WHERE incident_id=%s AND signal_name='postgresql.wait_event_type'",
        (incident.id,),
    ).fetchone()
    assert (observed is not None) == (expected == "database-lock-contention-v1")


@pytest.mark.parametrize("recent", [True, False])
def test_jvm_histogram_must_cover_a_recent_interval(postgres_api, recent):
    connection = postgres_api.connection
    incident = open_incident(connection)
    connection.execute(
        """INSERT INTO metric_points (idempotency_key, service_name, metric_name, metric_type,
                                        start_time, time_unix, count, max, raw)
           VALUES ('gc-test', 'checkout', 'jvm.gc.duration', 'histogram', %s, %s, 2, 0.25,
                   '{"metric":{"unit":"s"}}')""",
        (WHEN if recent else WHEN - timedelta(hours=1), WHEN + timedelta(seconds=4)),
    )
    evidence = EvidenceItem("signal_anomaly", "checkout", WHEN, "latency_ms_p95", 200, 20, 0.3, {"robust_z": 6})
    ranked = CandidateRanking("service", "checkout", 1, 0.8, 0.7, "high", "service_error", "", (evidence,))
    WORKER._replace_rankings(connection, incident, [ranked])
    result = recommendation(postgres_api, incident)
    assert result["runbook_key"] == ("gc-pause-investigation-v1" if recent else "service-latency-v1")
    stored = connection.execute(
        "SELECT value FROM evidence_items WHERE incident_id = %s AND signal_name = 'jvm.gc.duration'",
        (incident.id,),
    ).fetchone()
    assert stored == ({"value": 0.25} if recent else None)


def test_dowhy_service_error_label_uses_latency_and_preserves_attribution(postgres_api):
    connection = postgres_api.connection
    incident = open_incident(connection)
    evidence = EvidenceItem("causal_attribution", "postgres", WHEN, "latency_ms_p95", 220, 20, 12.3,
                            {"causal_edges": [["postgres", "checkout"]]})
    ranked = CandidateRanking("database", "postgres", 1, 12.3, None, "low", "service_error", "",
                               (evidence,), model_version="dowhy-gcm-0.14-latency-v1")
    WORKER._replace_rankings(connection, incident, [ranked])
    result = recommendation(postgres_api, incident)
    assert result["runbook_key"] == "slow-dependency-v1"
    assert result["compatibility_score"] is None
    assert "attribution score=12.300" in result["rationale"]
    [header] = panel_rows(connection, 3, incident)
    assert header["headline"] == "Leading latency contributor: postgres"
    [suspect] = panel_rows(connection, 9, incident)
    assert suspect["what_went_wrong"] == "Latency attribution"
    assert suspect["attribution"] is not None and suspect["score"] is None
    steps = panel_rows(connection, 6, incident)
    assert steps[0]["phase"] == "Advisory runbook"
    assert {row["phase"] for row in steps} >= {"Diagnose", "Remediate if verified", "Verify", "Roll back"}


def test_grafana_distinguishes_multivariate_relevance_from_probability(postgres_api):
    connection = postgres_api.connection
    incident = open_incident(connection)
    model_version = "multivariate-extra_trees-sha256:fixture"
    evidence = EvidenceItem(
        "multivariate_diagnosis", "checkout", WHEN, "multivariate_relevance", 0.73, None, 0.0, {},
    )
    ranked = CandidateRanking(
        "service", "checkout", 1, 0.73, None, "low", "service_error", "",
        (evidence,), model_version=model_version,
    )
    WORKER._replace_rankings(connection, incident, [ranked])

    [header] = panel_rows(connection, 3, incident)
    assert "multivariate relevance 0.730 (uncalibrated, not a probability)" in header["detail"]
    assert "73.0%" not in header["detail"]
    [suspect] = panel_rows(connection, 9, incident)
    assert float(suspect["relevance"]) == 0.73
    assert suspect["score"] is None and suspect["attribution"] is None
    [finding] = panel_rows(connection, 10, incident)
    assert finding["finding"] == "Multivariate relevance 0.730 (uncalibrated, not a probability)"

    probability_ranking = replace(ranked, probability=0.62, model_version="heuristic-v1", evidence=())
    WORKER._replace_rankings(connection, incident, [probability_ranking])
    [header] = panel_rows(connection, 3, incident)
    assert "ranking score 62.0%" in header["detail"]
    [suspect] = panel_rows(connection, 9, incident)
    assert suspect["score"] == 0.62
    assert suspect["relevance"] is None and suspect["attribution"] is None


def test_multivariate_tie_persists_inconclusive_and_diagnostic_guidance(postgres_api, monkeypatch):
    class TiedModel:
        name = "fixture"
        schema = ("latency_present",)

        def predict_scores(self, rows):
            return [0.65 for _ in rows]

    connection = postgres_api.connection
    incident = open_incident(connection)
    ranker = MultivariateRootCauseRanker(None)
    monkeypatch.setattr(ranker, "_model", TiedModel())
    monkeypatch.setattr(ranker, "model_version", "multivariate-fixture")
    observations = []
    for offset in range(-12, 2):
        at = WHEN + timedelta(seconds=10 * offset)
        for service in ("checkout", "payment"):
            bucket = FeatureBucket(
                at, at + timedelta(seconds=10), "service", service, None,
                {"request_count": 10, "latency_ms_p95": 20 if offset < 0 else 80},
                missingness={"span": 0, "metric": 1, "log": 0},
            )
            observations.append(AnomalyResult(bucket, 0, 0, {}, {}, {}, True))
    ranker.observe(observations)
    decision = ranker.rank(incident, observations[-4:], DirectedDependencyGraph())
    assert decision.abstained
    WORKER._replace_rankings(connection, incident, decision.rankings, abstained=decision.abstained)

    candidates = postgres_api.client.get(f"/api/v1/incidents/{incident.id}/candidates").json()["items"]
    assert [(row["entity_type"], row["entity_id"]) for row in candidates][-1] == ("system", "inconclusive")
    assert all(row["probability"] is None for row in candidates)
    [diagnosis] = panel_rows(connection, 3, incident)
    assert diagnosis["headline"] == "Inconclusive diagnosis"
    assert diagnosis["detail"] == decision.abstention_reason
    guidance = recommendation(postgres_api, incident)
    assert guidance["kind"] == "inconclusive_investigation"
    assert guidance["diagnostic_steps"] and guidance["remediation_steps"] == []


def test_live_worker_matches_runbook_on_the_dowhy_smoke_fixture(postgres_api):
    pytest.importorskip("dowhy")
    run = latency_fixture()
    client = postgres_api.client
    experiment = client.post("/api/v1/experiments", json={
        "id": run.run_id, "name": "do-why-runbook-check", "status": "running",
        "started_at": run.started_at.isoformat(),
    })
    assert experiment.status_code == 201, experiment.text
    posted = client.post("/api/v1/events/batch", json={
        "events": [{**event, "run_id": run.run_id} for event in run.events],
    })
    assert posted.status_code == 200, posted.text
    worker = RCAWorker(WorkerSettings(postgres_api.database_url, analysis_engine="dowhy"))
    assert worker.run_once() > 0

    [incident] = client.get("/api/v1/incidents").json()["items"]
    url = f"/api/v1/incidents/{incident['id']}"
    assert incident["metadata"]["analysis"]["status"] == "analyzed"
    lead = client.get(f"{url}/candidates").json()["items"][0]
    assert lead["entity_id"] == "payment" and lead["probability"] is None
    [guidance] = client.get(f"{url}/recommendations").json()["items"]
    assert guidance["runbook_key"] == "slow-dependency-v1"
    assert guidance["candidate_entity"] == "payment" and guidance["compatibility_score"] is None


@pytest.mark.parametrize("with_suspect", [True, False])
def test_inconclusive_guidance_for_abstention_is_diagnostic_only(postgres_api, with_suspect):
    connection = postgres_api.connection
    incident = open_incident(connection)
    error = EvidenceItem("signal_anomaly", "checkout", WHEN, "error_rate", 0.4, 0, 0.3, {"robust_z": 6})
    suspect = CandidateRanking("service", "checkout", 1, 0.8, 0.7, "high", "service_error", "", (error,))
    marker = CandidateRanking("system", "inconclusive", 2 if with_suspect else 1, 0.2, None,
                               "low", "insufficient_evidence", "Insufficient span coverage")
    WORKER._replace_rankings(connection, incident, [suspect])
    assert recommendation(postgres_api, incident)["kind"] == "candidate_runbook"
    WORKER._replace_rankings(connection, incident, [suspect, marker] if with_suspect else [marker], abstained=True)
    assert connection.execute("SELECT count(*) AS total FROM recommendations").fetchone()["total"] == 0

    if with_suspect:
        # A catalog migration can encounter older recommendation rows. The
        # read model should mask a cause-specific row if the incident abstained.
        connection.execute(
            """INSERT INTO recommendations (incident_id, candidate_id, runbook_id)
               SELECT cr.incident_id, cr.id, rb.id FROM candidate_rankings cr, runbooks rb
               WHERE cr.incident_id=%s AND cr.rank=1 AND rb.runbook_key='service-error-v1'""",
            (incident.id,),
        )
    result = recommendation(postgres_api, incident)
    assert result["kind"] == "inconclusive_investigation"
    assert result["rationale"] == marker.evidence_summary
    assert result["candidate_id"] is None and result["compatibility_score"] is None
    assert len(result["diagnostic_steps"]) == 4
    assert all(result[f"{phase}_steps"] == [] for phase in ("remediation", "verification", "rollback"))
    [header] = panel_rows(connection, 3, incident)
    assert header["headline"] == "Inconclusive diagnosis"
    assert header["trust"] == "INCONCLUSIVE"
    assert header["detail"] == marker.evidence_summary
    assert all(header[field] is None for field in ("calls_failing", "p95_ms", "went_bad_at"))
    assert header["after_first"] == "Onset not measured"
    steps = panel_rows(connection, 6, incident)
    assert {row["phase"] for row in steps} == {"Inconclusive · investigate", "Diagnose"}
    suspects = panel_rows(connection, 9, incident)
    assert [row["trust"] for row in suspects] == (["Unconfirmed"] if with_suspect else [])
    [evidence_row] = panel_rows(connection, 10, incident)
    assert evidence_row["verdict"] == "Caution"
    [recent] = panel_rows(connection, 14, incident)
    assert recent["top_suspect"] == "Inconclusive" and recent["failure_type"] is None
    if with_suspect:
        connection.execute(
            "INSERT INTO dependency_edges (bucket_start,source_service,target_service) VALUES (%s,'checkout','payment')",
            (WHEN,),
        )
        nodes = {row["id"]: row for row in panel_rows(connection, 13, incident)}
        assert nodes["checkout"]["color"] == "#f4c46a"
        assert panel_rows(connection, 13, incident, 1)[0]["source"] == "checkout"

    WORKER._replace_rankings(connection, incident, [replace(suspect, evidence_summary="New evidence")])
    assert recommendation(postgres_api, incident)["kind"] == "candidate_runbook"


@pytest.mark.parametrize("postgres_api", [5], indirect=True)
def test_upgrade_is_idempotent_and_preserves_existing_rows(postgres_api):
    connection = postgres_api.connection
    assert connection.execute("SELECT count(*) AS total FROM runbooks").fetchone()["total"] == 6
    run_id = uuid4()
    connection.execute(
        "INSERT INTO experiment_runs (id, name, status, started_at) VALUES (%s, 'preserve', 'running', %s)",
        (run_id, WHEN),
    )
    incident = open_incident(connection, str(run_id))
    error = EvidenceItem("signal_anomaly", "checkout", WHEN, "error_rate", 0.4, 0, 0.3, {"robust_z": 6})
    WORKER._replace_rankings(connection, incident, [
        CandidateRanking("service", "checkout", 1, 0.8, 0.7, "high", "service_error", "", (error,)),
    ])
    connection.execute(
        """INSERT INTO log_records (idempotency_key, service_name, time_unix, body, run_id)
           VALUES ('keep-me', 'checkout', %s, 'existing log', %s)""",
        (WHEN, run_id),
    )
    connection.execute("UPDATE runbooks SET title='Local title' WHERE runbook_key='service-error-v1'")
    before = connection.execute("SELECT * FROM runbooks ORDER BY runbook_key").fetchall()
    stored = connection.execute("SELECT * FROM recommendations").fetchall()

    migration = (ROOT / "db/init/006_expanded_runbooks.sql").read_text(encoding="utf-8")
    connection.execute(migration)
    first = connection.execute("SELECT * FROM runbooks ORDER BY runbook_key").fetchall()
    connection.execute(migration)
    assert connection.execute("SELECT * FROM runbooks ORDER BY runbook_key").fetchall() == first
    assert len(first) == 14
    assert all(row in first for row in before)
    assert connection.execute("SELECT * FROM recommendations").fetchall() == stored
    assert recommendation(postgres_api, incident)["title"] == "Local title"
    assert connection.execute("SELECT name FROM experiment_runs WHERE id=%s", (run_id,)).fetchone()["name"] == "preserve"
    assert connection.execute("SELECT body FROM log_records WHERE run_id=%s", (run_id,)).fetchone()["body"] == "existing log"
    assert connection.execute("SELECT value FROM schema_metadata WHERE key='schema_version'").fetchone()["value"] == "6"
