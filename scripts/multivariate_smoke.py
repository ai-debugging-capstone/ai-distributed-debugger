#!/usr/bin/env python3
"""Load a trained public artifact and exercise the online adapter on synthetic telemetry."""

from __future__ import annotations

import argparse
import json
import sys
import time
from importlib.metadata import version
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from rca.domain import DependencyEdge  # noqa: E402
from rca.graph import DirectedDependencyGraph  # noqa: E402
from rca.latency_benchmark import CALL_EDGES, _replay_detection, generate_latency_case  # noqa: E402
from rca.multivariate_online import MultivariateRootCauseRanker  # noqa: E402


def run_live(base_url: str, timeout: float) -> dict:
    from rca.synthetic import post_run
    from scripts.dowhy_smoke import latency_fixture
    from scripts.synthetic_smoke import experiment_lifecycle, request_json, wait_ready

    run = latency_fixture(42)
    wait_ready(base_url, 60)
    with experiment_lifecycle(run, "multivariate_latency", 42, base_url):
        post_run(run, f"{base_url}/api/v1/events/batch", batch_size=len(run.events))
        deadline = time.monotonic() + timeout
        latest = {}
        while time.monotonic() < deadline:
            incidents = request_json(f"{base_url}/api/v1/incidents?limit=100")["items"]
            for incident in incidents:
                if str(incident.get("run_id")) != run.run_id:
                    continue
                latest = (incident.get("metadata") or {}).get("analysis") or {}
                if latest.get("status") != "analyzed":
                    continue
                if latest.get("active_provider") != "multivariate":
                    raise RuntimeError(f"expected multivariate worker; received {latest}")
                url = f"{base_url}/api/v1/incidents/{incident['id']}"
                candidates = request_json(f"{url}/candidates")["items"]
                evidence = request_json(f"{url}/evidence")["items"]
                graph = request_json(f"{url}/graph")["edges"]
                recommendations = request_json(f"{url}/recommendations")["items"]
                if not evidence or not graph or not recommendations:
                    raise RuntimeError("multivariate diagnosis lacks persisted evidence, graph or guidance")
                if not all(row.get("online_features") == {} for row in candidates):
                    raise RuntimeError("multivariate scores leaked into legacy training features")
                return {
                    "mode": "live", "run_id": run.run_id, "incident_id": incident["id"],
                    "analysis": latest, "candidates": candidates,
                    "evidence_count": len(evidence), "graph_edge_count": len(graph),
                    "recommendation_count": len(recommendations),
                }
            time.sleep(2)
        raise RuntimeError(f"no multivariate diagnosis within {timeout}s; latest={latest}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--model-path", type=Path,
        default=PROJECT_ROOT / "artifacts/multivariate-rcaeval-v1/extra_trees.pkl",
    )
    parser.add_argument("--output", type=Path)
    parser.add_argument("--api-url", help="Test an already configured multivariate worker through its API")
    parser.add_argument("--timeout", type=float, default=90)
    args = parser.parse_args()
    if args.api_url:
        details = run_live(args.api_url.rstrip("/"), args.timeout)
        analysis, candidates = details["analysis"], details["candidates"]
    else:
        engine = MultivariateRootCauseRanker(args.model_path)
        case = generate_latency_case("payment", 100, 1101)
        incident, current, observed_index = _replay_detection(case, engine)
        if incident is None:
            raise RuntimeError("smoke fixture did not open an incident")
        graph = DirectedDependencyGraph([
            DependencyEdge(incident.started_at, source, target, case.case_id, "grpc", 20)
            for source, target in CALL_EDGES
        ])
        decision = engine.rank(incident, current, graph)
        analysis = incident.metadata["analysis"]
        candidates = [
            {"entity_id": row.entity_id, "rank": row.rank, "score": row.score,
             "probability": row.probability, "model_version": row.model_version}
            for row in decision.rankings
        ]
        details = {
            "mode": "offline", "case_id": case.case_id,
            "model_path": str(args.model_path),
            "fault_observations_at_detection": observed_index + 1,
        }
    passed = (
        analysis.get("active_provider") == "multivariate"
        and analysis.get("status") == "analyzed"
        and any(row["entity_id"] == "payment" and row["rank"] <= 3 for row in candidates)
        and all(row["probability"] is None for row in candidates)
        and all(row["model_version"].startswith("multivariate-") for row in candidates)
    )
    report = {
        "passed": passed,
        "data_source": "controlled_synthetic_online_adapter_smoke",
        "limitations": "One integration case; not an accuracy estimate or a live failure capture.",
        **details,
        "analysis": analysis, "candidates": candidates,
        "environment_scope": "CLI process; container inference versions may differ in live mode",
        "environment": {name: version(name) for name in ("dowhy", "scikit-learn", "pandas", "numpy")},
    }
    serialized = json.dumps(report, indent=2, sort_keys=True, allow_nan=False) + "\n"
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(serialized, encoding="utf-8")
    print(serialized, end="")
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
