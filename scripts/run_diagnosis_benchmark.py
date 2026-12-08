#!/usr/bin/env python3
"""Train multivariate service diagnosis models on verified public failure cases."""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
from datetime import UTC, datetime
from importlib.metadata import version
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from rca.multivariate_data import FEATURE_VERSION, load_public_cases  # noqa: E402
from rca.multivariate_models import (  # noqa: E402
    MODEL_NAMES,
    MultivariateDiagnosisModel,
    compare_models,
    evaluate_predictions,
    evaluate_ranker,
    rank_scores,
    split_cases,
)
from scripts.fetch_failure_datasets import REVISION, SOURCES  # noqa: E402


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, indent=2, sort_keys=True, allow_nan=False) + "\n",
        encoding="utf-8",
    )


def verified_source(data_root: Path) -> list[dict[str, Any]]:
    root = data_root.resolve()
    manifests = []
    for path in sorted(data_root.glob("manifest-*.json")):
        payload = json.loads(path.read_text(encoding="utf-8"))
        if (
            payload.get("complete")
            and payload.get("source", {}).get("revision") == REVISION
        ):
            for source_file in payload.get("files", []):
                actual_file = (root / source_file["path"]).resolve()
                if not actual_file.is_relative_to(root):
                    raise ValueError("public input manifest escapes the dataset directory")
                if (
                    not actual_file.is_file()
                    or actual_file.stat().st_size != source_file["size_bytes"]
                    or sha256(actual_file) != source_file["sha256"]
                ):
                    raise ValueError(
                        f"public input changed since verification: {source_file['path']}"
                    )
            if not payload.get("files"):
                raise ValueError("completed public input manifest has no verified files")
            manifests.append(
                {
                    "file": path.name,
                    "sha256": sha256(path),
                    "verified_files": payload["verified_files"],
                    "verified_bytes": payload["verified_bytes"],
                }
            )
    if not manifests:
        raise ValueError("a completed pinned-source download manifest is required")
    return manifests


def evaluate_baselines(train_rows, evaluation_rows, seed: int) -> dict[str, Any]:
    shift = rank_scores(
        evaluation_rows, [row["features"]["severity_max"] for row in evaluation_rows]
    )
    frequencies: dict[str, int] = {}
    for row in train_rows:
        if row["label"]:
            frequencies[row["candidate_id"]] = (
                frequencies.get(row["candidate_id"], 0) + 1
            )
    prior = rank_scores(
        evaluation_rows,
        [float(frequencies.get(row["candidate_id"], 0)) for row in evaluation_rows],
    )
    return {
        "max_robust_shift": {
            **evaluate_predictions(evaluation_rows, shift, seed=seed),
            "predictions": shift,
        },
        "training_service_prior": {
            **evaluate_predictions(evaluation_rows, prior, seed=seed),
            "predictions": prior,
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--data-root", type=Path, default=PROJECT_ROOT / "data/raw/rcaeval" / REVISION
    )
    parser.add_argument(
        "--output-dir", type=Path, default=PROJECT_ROOT / ".runtime/benchmarks/rcaeval"
    )
    parser.add_argument(
        "--model-dir",
        type=Path,
        default=PROJECT_ROOT / "artifacts/multivariate-rcaeval-v1",
    )
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--normal-seconds", type=int, default=600)
    parser.add_argument("--fault-seconds", type=int, default=300)
    parser.add_argument("--skip-cross-system", action="store_true")
    args = parser.parse_args()
    began = time.monotonic()
    manifests = verified_source(args.data_root)
    print(
        "Preparing 250 RE1 development cases and 180 untouched RE2 transfer cases ...",
        flush=True,
    )
    development, development_ledger = load_public_cases(
        args.data_root,
        datasets=("RE1-OB", "RE1-SS"),
        normal_seconds=args.normal_seconds,
        fault_seconds=args.fault_seconds,
    )
    transfer, transfer_ledger = load_public_cases(
        args.data_root,
        datasets=("RE2-OB", "RE2-SS"),
        normal_seconds=args.normal_seconds,
        fault_seconds=args.fault_seconds,
    )
    models, report = compare_models(development, seed=args.seed)
    split = split_cases(development, seed=args.seed)
    all_predictions = report.pop("predictions")
    report["source"] = {**SOURCES, "download_manifests": manifests}
    report["feature_version"] = FEATURE_VERSION
    report["windows"] = {
        "healthy_seconds": args.normal_seconds,
        "fault_seconds": args.fault_seconds,
    }
    report["observed_cases"] = {
        "development": len(development_ledger),
        "external_transfer": len(transfer_ledger),
        "candidate_rows": len(development) + len(transfer),
        "unobserved_root_cases": sum(
            not row["root_present"] for row in development_ledger + transfer_ledger
        ),
    }
    report["external_transfer"] = {
        "description": "RE2 OB/SS cases excluded from all fitting and model selection",
        "models": {},
        "baselines": {},
    }
    transfer_baselines = evaluate_baselines(split.train, transfer, args.seed)
    all_predictions["external_transfer"] = {}
    for name, value in transfer_baselines.items():
        all_predictions["external_transfer"][name] = value.pop("predictions")
        report["external_transfer"]["baselines"][name] = value
    test_baselines = evaluate_baselines(split.train, split.test, args.seed)
    report["additional_test_baselines"] = {}
    for name, value in test_baselines.items():
        all_predictions.setdefault(name, {})["test"] = value.pop("predictions")
        report["additional_test_baselines"][name] = value
    args.model_dir.mkdir(parents=True, exist_ok=True)
    inventory = {}
    for name, model in models.items():
        evaluation = evaluate_ranker(model, transfer, seed=args.seed)
        all_predictions["external_transfer"][name] = evaluation.pop("predictions")
        report["external_transfer"]["models"][name] = evaluation
        path = args.model_dir / f"{name}.pkl"
        model.save(path)
        inventory[name] = {
            "file": path.name,
            "sha256": sha256(path),
            "training_cases": len(model.training_cases),
        }
        print(
            f"{name}: test Hit@1={report['models'][name]['test']['hit_at_1']:.3f}, "
            f"RE2 transfer Hit@1={evaluation['hit_at_1']:.3f}",
            flush=True,
        )
    # A separately fitted model sees Online Boutique training cases only. No
    # Sock Shop case participates in fitting, including the RE1 Sock Shop test.
    if not args.skip_cross_system:
        cross_train = [row for row in split.train if row["system"] == "ob"]
        cross_test = [row for row in development + transfer if row["system"] == "ss"]
        report["unseen_system_stress"] = {
            "train_system": "ob",
            "test_system": "ss",
            "models": {},
        }
        all_predictions["unseen_system_stress"] = {}
        for name in MODEL_NAMES:
            model = MultivariateDiagnosisModel(name, seed=args.seed).fit(cross_train)
            evaluation = evaluate_ranker(model, cross_test, seed=args.seed)
            all_predictions["unseen_system_stress"][name] = evaluation.pop(
                "predictions"
            )
            report["unseen_system_stress"]["models"][name] = evaluation
    report["artifact_inventory"] = inventory
    report["environment"] = {
        name: version(name)
        for name in ("scikit-learn", "pandas", "numpy", "pyarrow", "dowhy")
    }
    report["created_at"] = datetime.now(UTC).isoformat()
    report["elapsed_seconds"] = round(time.monotonic() - began, 3)
    report["limitations"].extend(
        [
            "Public failures were injected in benchmark microservices, not production incident traffic.",
            "Time of injection defines evaluation windows, but fault/service labels never enter predictors.",
            "The RE1 grouped test repeats known fault/service families; RE2 and unseen-system stress are separate.",
            "DoWhy is not scored on metrics-only cases without a supplied defensible causal graph.",
            "Paired DoWhy comparison is in the separate controlled latency-component matrix.",
        ]
    )
    write_json(args.output_dir / "results.json", report)
    write_json(args.output_dir / "predictions.json", all_predictions)
    write_json(
        args.output_dir / "case-ledger.json", development_ledger + transfer_ledger
    )
    write_json(
        args.model_dir / "manifest.json",
        {
            "feature_version": FEATURE_VERSION,
            "seed": args.seed,
            "source_revision": REVISION,
            "models": inventory,
            "validation_selected_model": report["selection"]["validation_winner"],
            "deployment_action": report["selection"]["deployment_action"],
            "environment": report["environment"],
        },
    )
    print(
        json.dumps(
            {
                "status": "completed",
                "cases": report["observed_cases"],
                "selection": report["selection"],
                "elapsed_seconds": report["elapsed_seconds"],
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
