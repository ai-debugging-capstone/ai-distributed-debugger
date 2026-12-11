#!/usr/bin/env python3
"""Reproduce selected public-log case-study observations, not model predictions."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from scripts.fetch_failure_datasets import REVISION, SOURCES  # noqa: E402

KEYWORDS = r"error|exception|fail|timeout|refused|panic|retry"
CASE_PATTERNS = {
    "re2ss_carts_delay_1": r"UnknownHostException|zipkin",
    "re2ss_orders_cpu_1": r"DockerSpawner|docker.sock",
    "re3ob_emailservice_f1_1": r"AttributeError|no healthy upstream",
    "re3ss_carts_f1_1": r"Request method.*not supported|MongoSocketOpenException|Connection refused",
}
DIAGNOSTIC_PATTERNS = {
    "re2ss_carts_delay_1": {"zipkin_dns": r"UnknownHostException.*zipkin"},
    "re2ss_orders_cpu_1": {"missing_docker_socket": r"socket: /var/run/docker.sock"},
    "re3ob_emailservice_f1_1": {
        "missing_check_attribute": r"AttributeError.*no attribute 'Check'",
        "no_healthy_upstream": r"no healthy upstream",
    },
    "re3ss_carts_f1_1": {
        "unsupported_post": r"Request method 'POST' not supported",
        "mongodb_socket_exception": r"MongoSocketOpenException",
    },
}


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def redact_log(value: Any, limit: int = 900) -> str:
    text = str(value)
    text = re.sub(r"\b(Address|Card)\{[^}]*\}", r"\1{<REDACTED>}", text)
    text = re.sub(r"\b(firstName|lastName|username)='[^']*'", r"\1='<REDACTED>'", text)
    text = re.sub(
        r'("(?:email|firstName|lastName|street|postcode|cardNumber|ccv)"\s*:\s*)"[^"\n]*"',
        r'\1"<REDACTED>"',
        text,
    )
    text = re.sub(r"[\w.+%-]+@[\w.-]+\.[A-Za-z]{2,}", "<EMAIL>", text)
    text = re.sub(r"\b(?:\d{1,3}\.){3}\d{1,3}\b", "<IP>", text)
    text = re.sub(
        r"\b[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}\b", "<UUID>", text
    )
    text = re.sub(r"\b[0-9a-fA-F]{16,}\b", "<HEX_ID>", text)
    text = re.sub(r"0x[0-9a-fA-F]{6,}", "<HEX_ID>", text)
    # Preserve service DNS names (e.g. carts-db:27017), which are evidence.
    text = re.sub(
        r"\bip-(?:\d{1,3}-){3}\d{1,3}(?:[\w.-]*\.internal)?\b", "<HOST>", text
    )
    return text if len(text) <= limit else text[:limit] + "…"


def phase_for_time(
    timestamp: float, inject_time: float, window_seconds: float
) -> str | None:
    if inject_time - window_seconds <= timestamp < inject_time:
        return "before"
    if inject_time <= timestamp < inject_time + window_seconds:
        return "after"
    return None


def _utc(timestamp: float) -> str:
    return datetime.fromtimestamp(timestamp, UTC).isoformat().replace("+00:00", "Z")


def _counts(frame) -> dict[str, int]:
    return {
        phase: int((frame["phase"] == phase).sum()) for phase in ("before", "after")
    }


def analyze_log_frame(
    frame,
    inject_time: int,
    root_service: str,
    *,
    window_seconds: int = 600,
    curated_pattern: str | None = None,
    diagnostic_patterns: dict[str, str] | None = None,
) -> dict[str, Any]:
    import pandas as pd

    required = {"timestamp", "container_name", "message"}
    if not required.issubset(frame.columns):
        raise ValueError(
            "log table must contain timestamp, container_name, and message"
        )
    data = frame.copy()
    data["source_row_index"] = range(len(data))
    data["timestamp"] = pd.to_numeric(data["timestamp"], errors="coerce")
    data = data[data["timestamp"].notna()].copy()
    data["phase"] = data["timestamp"].map(
        lambda ts: phase_for_time(ts, inject_time, window_seconds)
    )
    recording = data.assign(
        phase=data["timestamp"].map(
            lambda ts: "before" if ts < inject_time else "after"
        )
    )
    window = data[data["phase"].notna()].copy()
    matches = window[
        window["message"].str.contains(KEYWORDS, case=False, regex=True, na=False)
    ]
    target = window[window["container_name"] == root_service]
    target_matches = matches[matches["container_name"] == root_service]
    components = []
    for service in sorted(window["container_name"].dropna().astype(str).unique()):
        rows = window[window["container_name"] == service]
        errors = matches[matches["container_name"] == service]
        components.append(
            {
                "service": service,
                "rows": _counts(rows),
                "keyword_matches": _counts(errors),
            }
        )

    selected: list[dict[str, Any]] = []
    seen: set[str] = set()

    def keep(rows, reason: str, count: int) -> None:
        accepted = 0
        for _, row in rows.sort_values(["timestamp", "source_row_index"]).iterrows():
            excerpt = redact_log(row["message"])
            signature = re.sub(r"^\d{4}-\d\d-\d\d\s+[\d:.]+\s+", "", excerpt)
            if signature in seen:
                continue
            seen.add(signature)
            selected.append(
                {
                    "source_row_index": int(row["source_row_index"]),
                    "timestamp": int(row["timestamp"]),
                    "timestamp_utc": _utc(row["timestamp"]),
                    "seconds_after_injection": int(row["timestamp"] - inject_time),
                    "service": str(row["container_name"]),
                    "excerpt": excerpt,
                    "inside_analysis_window": phase_for_time(
                        float(row["timestamp"]), inject_time, window_seconds
                    )
                    is not None,
                    "selection_reason": reason,
                }
            )
            accepted += 1
            if accepted >= count:
                break

    keep(
        target_matches[target_matches["phase"] == "before"],
        "root-service baseline keyword match",
        1,
    )
    keep(
        target_matches[target_matches["phase"] == "after"],
        "root-service post-injection keyword match",
        3,
    )
    if target_matches.empty:
        keep(
            target[target["phase"] == "after"],
            "root-service log present without error keyword",
            1,
        )
    if curated_pattern:
        curated = data[
            data["message"].str.contains(
                curated_pattern, case=False, regex=True, na=False
            )
        ]
        keep(
            curated[curated["timestamp"] >= inject_time],
            "manual diagnostic pattern in complete recording",
            5,
        )
    return {
        "total_source_rows": len(frame),
        "complete_recording": {
            "start_utc": _utc(float(data["timestamp"].min())) if len(data) else None,
            "end_utc": _utc(float(data["timestamp"].max())) if len(data) else None,
            "rows": _counts(recording),
            "phase_definition": "All recorded rows split at injection; separate from the fixed ten-minute windows.",
            "diagnostic_pattern_match_rows": {
                name: _counts(
                    recording[
                        recording["message"].str.contains(
                            pattern, case=False, regex=True, na=False
                        )
                    ]
                )
                for name, pattern in (diagnostic_patterns or {}).items()
            },
        },
        "window_rows": len(window),
        "root_service_rows": _counts(target),
        "keyword_match_rows": _counts(matches),
        "root_service_keyword_match_rows": _counts(target_matches),
        "keyword_definition": KEYWORDS,
        "count_semantics": "Matching log rows, not parsed severity counts, unique failures, or causal proof.",
        "components": components,
        "diagnostic_pattern_match_rows": {
            name: _counts(
                window[
                    window["message"].str.contains(
                        pattern, case=False, regex=True, na=False
                    )
                ]
            )
            for name, pattern in (diagnostic_patterns or {}).items()
        },
        "selected_excerpts": selected,
    }


def summarize_metric_frame(
    frame, inject_time: int, service: str, *, window_seconds: int = 600
) -> dict:
    import numpy as np
    import pandas as pd

    times = pd.to_numeric(frame["time"], errors="coerce")
    before = (times >= inject_time - window_seconds) & (times < inject_time)
    after = (times >= inject_time) & (times < inject_time + window_seconds)
    summaries = {}
    for column in frame.columns:
        if not column.startswith(service + "_"):
            continue
        values = pd.to_numeric(frame[column], errors="coerce").replace(
            [np.inf, -np.inf], np.nan
        )
        pre, post = values[before].dropna(), values[after].dropna()
        if pre.empty or post.empty:
            continue
        baseline, faulty = float(pre.median()), float(post.median())
        summary = {
            "before_samples": len(pre),
            "after_samples": len(post),
            "before_median": baseline,
            "after_median": faulty,
            "before_p95": float(pre.quantile(0.95)),
            "after_p95": float(post.quantile(0.95)),
            "median_ratio": faulty / baseline if abs(baseline) > 1e-12 else None,
            "units": "source-native; no automatic milliseconds/percentage assumption",
        }
        summaries[column] = summary
    return summaries


def annotation(path: Path, inject_time: int, window_seconds: int) -> dict | None:
    if not path.exists():
        return None
    text = path.read_text(encoding="utf-8")
    parsed = next(csv.reader([text.strip()]), [])
    result = {
        "source_file": path.name,
        "sha256": file_sha256(path),
        "excerpt": redact_log(text),
    }
    if len(parsed) > 1 and parsed[1].isdigit():
        seconds = int(parsed[1]) / 1e9
        result.update(
            {
                "timestamp_utc": _utc(seconds),
                "seconds_after_injection": round(seconds - inject_time, 3),
                "inside_analysis_window": phase_for_time(
                    seconds, inject_time, window_seconds
                )
                is not None,
            }
        )
    return result


def analyze_case(root: Path, case: str, index, *, window_seconds: int = 600) -> dict:
    import pandas as pd

    selected = index[index["case"] == case]
    if len(selected) != 1:
        raise ValueError(f"expected one ground-truth index row for {case}")
    label = selected.iloc[0]
    inject_time = int((root / case / "inject_time.txt").read_text().strip())
    if inject_time != int(label["inject_time"]):
        raise ValueError(
            f"injection timestamp does not match the pinned index for {case}"
        )
    logs_path, metrics_path = (
        root / case / "logs.parquet",
        root / case / "metrics.parquet",
    )
    return {
        "case": case,
        "dataset": str(label["dataset"]),
        "inject_time": inject_time,
        "inject_time_utc": _utc(inject_time),
        "label_annotation": {
            "root_cause_service": str(label["root_cause_service"]),
            "fault": str(label["fault"]),
            "fault_description": str(label["fault_description"]),
            "used_as_prediction_features": False,
        },
        "source_files": {
            name: {"path": f"{case}/{name}", "sha256": file_sha256(root / case / name)}
            for name in ("logs.parquet", "metrics.parquet", "inject_time.txt")
        },
        "log_observations": analyze_log_frame(
            pd.read_parquet(logs_path),
            inject_time,
            str(label["root_cause_service"]),
            window_seconds=window_seconds,
            curated_pattern=CASE_PATTERNS[case],
            diagnostic_patterns=DIAGNOSTIC_PATTERNS[case],
        ),
        "root_service_metrics": summarize_metric_frame(
            pd.read_parquet(metrics_path),
            inject_time,
            str(label["root_cause_service"]),
            window_seconds=window_seconds,
        ),
        "separate_source_annotation": annotation(
            root / case / "root_cause.txt", inject_time, window_seconds
        ),
    }


def main() -> int:
    import pandas as pd

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--data-dir", type=Path, default=PROJECT_ROOT / "data/raw/rcaeval" / REVISION
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=PROJECT_ROOT / ".runtime/benchmarks/log-case-analysis.json",
    )
    parser.add_argument("--window-seconds", type=int, default=600)
    args = parser.parse_args()
    if not 60 <= args.window_seconds <= 3600:
        parser.error("window must be between 60 and 3600 seconds")
    index = pd.read_parquet(args.data_dir / "cases.parquet")
    report = {
        "schema_version": 1,
        "created_at": datetime.now(UTC).isoformat(),
        "source": SOURCES,
        "window_seconds_each_side": args.window_seconds,
        "window_boundaries": "[injection-window, injection), [injection, injection+window)",
        "method": "Deterministic counts plus manually selected excerpts; not an automated diagnosis benchmark.",
        "cases": [
            analyze_case(args.data_dir, case, index, window_seconds=args.window_seconds)
            for case in CASE_PATTERNS
        ],
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(
        json.dumps(report, indent=2, allow_nan=False) + "\n", encoding="utf-8"
    )
    print(
        json.dumps(
            {
                "status": "completed",
                "cases": len(report["cases"]),
                "output": str(args.output),
            }
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
