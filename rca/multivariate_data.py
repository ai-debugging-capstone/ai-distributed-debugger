"""Label-blind multivariate service features from public failure telemetry.

Normal and incident windows are compared within each case. Labels and path names
are joined only after feature extraction, never used as numeric predictors.
"""

from __future__ import annotations

import hashlib
import math
from collections import defaultdict
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

FEATURE_VERSION = "service-window-v1"
CATEGORIES = (
    "cpu",
    "memory",
    "disk",
    "latency",
    "network",
    "error",
    "traffic",
    "other",
)
_TIME_NAMES = {"time", "timestamp", "ts", "datetime", "index"}


def metric_identity(name: str) -> tuple[str, str] | None:
    """Parse RCAEval's service_metric names without looking at the fault label."""
    if name.casefold() in _TIME_NAMES or name.startswith("Unnamed:") or "_" not in name:
        return None
    service, signal = name.split("_", 1)
    return (service, signal) if service and signal else None


def metric_category(name: str) -> str:
    lowered = name.casefold()
    if any(token in lowered for token in ("latency", "duration", "response_time")):
        return "latency"
    if any(token in lowered for token in ("cpu", "processor")):
        return "cpu"
    if any(token in lowered for token in ("mem", "heap", "rss")):
        return "memory"
    if any(token in lowered for token in ("disk", "filesystem", "io_", "iops")):
        return "disk"
    if any(token in lowered for token in ("error", "failure", "exception")):
        return "error"
    if any(
        token in lowered for token in ("network", "socket", "tcp", "packet", "net_")
    ):
        return "network"
    if any(
        token in lowered
        for token in ("workload", "request", "throughput", "traffic", "qps")
    ):
        return "traffic"
    return "other"


def numeric_time(frame: pd.DataFrame) -> pd.Series:
    for name in ("time", "timestamp", "ts"):
        if name in frame:
            values = pd.to_numeric(frame[name], errors="coerce")
            valid = values.dropna()
            if not valid.empty and valid.abs().median() > 1e14:
                values = values / 1e9
            elif not valid.empty and valid.abs().median() > 1e11:
                values = values / 1e3
            return values
    raise ValueError("metric frame has no explicit timestamp column")


def service_features(
    normal: pd.DataFrame,
    incident: pd.DataFrame,
    *,
    min_samples: int = 10,
) -> dict[str, dict[str, float]]:
    """Compute the same fixed schema for every observed service, independent of identity."""
    if len(normal) < min_samples or len(incident) < 2:
        raise ValueError("insufficient healthy or incident window observations")
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for column in normal.columns.intersection(incident.columns):
        identity = metric_identity(str(column))
        if identity is None:
            continue
        service, signal = identity
        healthy = pd.to_numeric(normal[column], errors="coerce").to_numpy(dtype=float)
        faulty = pd.to_numeric(incident[column], errors="coerce").to_numpy(dtype=float)
        healthy = healthy[np.isfinite(healthy)]
        observed = faulty[np.isfinite(faulty)]
        if len(healthy) < min_samples or len(observed) < 2:
            continue
        center = float(np.median(healthy))
        mad = float(np.median(np.abs(healthy - center)))
        scale = max(
            1.4826 * mad, float(np.std(healthy)) * 0.1, abs(center) * 0.01, 1e-8
        )
        z = np.clip((observed - center) / scale, -100, 100)
        exceeded = np.flatnonzero(np.abs(z) >= 3.5)
        grouped[service].append(
            {
                "category": metric_category(signal),
                "severity": float(np.quantile(np.abs(z), 0.9)),
                "positive": float(np.quantile(np.maximum(z, 0), 0.9)),
                "negative": float(np.quantile(np.maximum(-z, 0), 0.9)),
                "shift": float(
                    np.clip(abs(np.median(observed) - center) / scale, 0, 100)
                ),
                "anomalous_fraction": float(np.mean(np.abs(z) >= 3.5)),
                "onset_fraction": float(exceeded[0] / max(1, len(z) - 1))
                if len(exceeded)
                else 1.0,
                "trend": float(
                    np.clip(
                        (
                            np.median(observed[-max(2, len(observed) // 4) :])
                            - np.median(observed[: max(2, len(observed) // 4)])
                        )
                        / scale,
                        -100,
                        100,
                    )
                ),
                "missing_fraction": float(1 - len(observed) / len(faulty)),
            }
        )
    output = {}
    for service, measurements in sorted(grouped.items()):
        severity = [item["severity"] for item in measurements]
        features = {
            "severity_max": max(severity),
            "severity_mean": float(np.mean(severity)),
            "severity_p90": float(np.quantile(severity, 0.9)),
            "shift_max": max(item["shift"] for item in measurements),
            "anomalous_fraction_mean": float(
                np.mean([item["anomalous_fraction"] for item in measurements])
            ),
            "onset_fraction_min": min(item["onset_fraction"] for item in measurements),
            "trend_abs_max": max(abs(item["trend"]) for item in measurements),
            "missing_fraction_mean": float(
                np.mean([item["missing_fraction"] for item in measurements])
            ),
            "metric_count": float(len(measurements)),
        }
        for category in CATEGORIES:
            selected = [item for item in measurements if item["category"] == category]
            features.update(
                {
                    f"{category}_present": float(bool(selected)),
                    f"{category}_severity_max": max(
                        (item["severity"] for item in selected), default=0.0
                    ),
                    f"{category}_shift_max": max(
                        (item["shift"] for item in selected), default=0.0
                    ),
                    f"{category}_positive_max": max(
                        (item["positive"] for item in selected), default=0.0
                    ),
                    f"{category}_negative_max": max(
                        (item["negative"] for item in selected), default=0.0
                    ),
                    f"{category}_anomalous_fraction": float(
                        np.mean([item["anomalous_fraction"] for item in selected])
                    )
                    if selected
                    else 0.0,
                }
            )
        if not all(math.isfinite(value) for value in features.values()):
            raise ValueError("feature extraction produced a non-finite measurement")
        output[service] = features
    if not output:
        raise ValueError("no service metrics had enough observed numeric data")
    # Relative evidence compares all services in this incident, without revealing names.
    scale = max(max(row["severity_max"] for row in output.values()), 1e-8)
    for features in output.values():
        features["severity_relative"] = features["severity_max"] / scale
        features["severity_rank_fraction"] = sum(
            other["severity_max"] > features["severity_max"]
            for other in output.values()
        ) / len(output)
    return output


def case_records(
    frame: pd.DataFrame,
    metadata: Mapping[str, Any],
    *,
    normal_seconds: int = 600,
    fault_seconds: int = 300,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Extract predictors first, then attach separately supplied evaluation labels."""
    times = numeric_time(frame)
    inject = float(metadata["inject_time"])
    normal = frame.loc[(times < inject) & (times >= inject - normal_seconds)]
    incident = frame.loc[(times >= inject) & (times < inject + fault_seconds)]
    predictors = service_features(normal, incident)
    source_case = str(metadata["case"])
    # Opaque IDs prevent accidental service/fault discovery from paths in consumers.
    opaque_id = "rca-" + hashlib.sha256(source_case.encode()).hexdigest()[:16]
    root = str(metadata["root_cause_service"])
    rows = [
        {
            "case_id": opaque_id,
            "dataset": str(metadata["dataset"]),
            "system": str(metadata["system"]),
            "fault_type": str(metadata["fault"]),
            "root_cause": root,
            "candidate_id": candidate,
            "label": int(candidate == root),
            "features": features,
        }
        for candidate, features in predictors.items()
    ]
    details = {
        "case_id": opaque_id,
        "source_case": source_case,
        "dataset": str(metadata["dataset"]),
        "system": str(metadata["system"]),
        "root_cause": root,
        "fault_type": str(metadata["fault"]),
        "inject_time": inject,
        "normal_samples": len(normal),
        "incident_samples": len(incident),
        "candidate_count": len(rows),
        "root_present": root in predictors,
        "feature_version": FEATURE_VERSION,
        "normal_window_seconds": normal_seconds,
        "fault_window_seconds": fault_seconds,
    }
    return rows, details


def load_public_cases(
    directory: str | Path,
    *,
    datasets: tuple[str, ...] = ("RE1-OB", "RE1-SS", "RE2-OB", "RE2-SS"),
    normal_seconds: int = 600,
    fault_seconds: int = 300,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    root = Path(directory)
    index = pd.read_parquet(root / "cases.parquet")
    records: list[dict[str, Any]] = []
    ledger: list[dict[str, Any]] = []
    for metadata in (
        index.loc[index.dataset.isin(datasets)].sort_values("case").to_dict("records")
    ):
        path = root / str(metadata["case"]) / "metrics.parquet"
        if not path.is_file():
            raise FileNotFoundError(f"required public case is missing: {path}")
        injection_path = path.with_name("inject_time.txt")
        observed_injection = float(injection_path.read_text(encoding="utf-8").strip())
        if not math.isclose(observed_injection, float(metadata["inject_time"]), rel_tol=0, abs_tol=1e-6):
            raise ValueError(f"case index and injection timestamp disagree: {metadata['case']}")
        rows, details = case_records(
            pd.read_parquet(path),
            metadata,
            normal_seconds=normal_seconds,
            fault_seconds=fault_seconds,
        )
        records.extend(rows)
        ledger.append(details)
    if not ledger:
        raise ValueError("no public cases match the requested datasets")
    return records, ledger
