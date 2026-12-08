#!/usr/bin/env python3
"""Fetch bounded, checksum-verified public RCAEval cases from a pinned mirror.

Only per-case metrics, injection timestamps, and explicitly selected logs are
downloaded. Trace archives are never fetched implicitly. Ground-truth labels
remain in the raw case index; feature preparation must isolate them from inputs.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[1]
REPOSITORY = "phamquiluan/RCAEval"
REVISION = "8b6c06a7a15bcecdbf70b611a13b789c5925dc17"
HOST = "https://huggingface.co"
DEFAULT_DATASETS = ("re1ob", "re1ss", "re2ob", "re2ss")
DATASETS = tuple(f"re{suite}{system}" for suite in (1, 2, 3) for system in ("ob", "ss", "tt"))
SOURCES = {
    "repository": REPOSITORY,
    "revision": REVISION,
    "mirror_url": f"{HOST}/datasets/{REPOSITORY}/tree/{REVISION}",
    "original_dataset_url": "https://zenodo.org/records/14590730",
    "original_dataset_doi": "10.5281/zenodo.14590730",
    "original_license": "CC-BY-4.0",
    "mirror_card_license": "MIT",
    "license_note": (
        "The original Zenodo dataset declares CC-BY-4.0 while the author's "
        "Parquet mirror card declares MIT. Preserve attribution to the original "
        "dataset and its authors; do not interpret this importer as resolving "
        "the difference between the source declarations."
    ),
    "citation": (
        "Pham, Luan; Zhang, Hongyu; Ha, Huong; Salim, Flora; Zhang, Xiuzhen. "
        "RCAEval: A Benchmark for Root Cause Analysis of Microservice Systems "
        "with Telemetry Data. Companion Proceedings of The ACM Web Conference "
        "2025, pp. 777-780."
    ),
}


class DatasetFetchError(RuntimeError):
    """The pinned source or local download did not satisfy the fetch contract."""


def open_url(url: str, *, timeout: float = 45.0):
    request = urllib.request.Request(url, headers={"User-Agent": "TraceLens-dataset-fetch/1"})
    for attempt in range(3):
        try:
            return urllib.request.urlopen(request, timeout=timeout)
        except urllib.error.HTTPError as error:
            if error.code not in {429, 500, 502, 503, 504} or attempt == 2:
                raise
        except (urllib.error.URLError, TimeoutError):
            if attempt == 2:
                raise
        time.sleep(0.5 * (attempt + 1))
    raise DatasetFetchError("download retries exhausted")  # pragma: no cover


def fetch_catalog(*, timeout: float = 45.0) -> list[dict[str, Any]]:
    expected_path = f"/api/datasets/{REPOSITORY}/tree/{REVISION}"
    url: str | None = f"{HOST}{expected_path}?recursive=true&limit=1000"
    files: dict[str, dict[str, Any]] = {}
    pages_seen: set[str] = set()
    while url:
        parsed = urllib.parse.urlparse(url)
        if parsed.scheme != "https" or parsed.netloc != "huggingface.co" or parsed.path != expected_path:
            raise DatasetFetchError("catalog pagination left the pinned dataset source")
        if url in pages_seen:
            raise DatasetFetchError("catalog pagination contains a loop")
        pages_seen.add(url)
        with open_url(url, timeout=timeout) as response:
            entries = json.load(response)
            link = response.headers.get("Link", "")
        if not isinstance(entries, list):
            raise DatasetFetchError("catalog response is not a file list")
        for entry in entries:
            if entry.get("type") != "file":
                continue
            path = str(entry.get("path") or "")
            safe_relative_path(path)
            if path in files:
                raise DatasetFetchError(f"duplicate catalog path: {path}")
            files[path] = entry
        next_link = re.search(r'<([^>]+)>;\s*rel="next"', link)
        url = urllib.parse.urljoin(HOST, next_link.group(1)) if next_link else None
    if not files:
        raise DatasetFetchError("pinned dataset catalog is empty")
    return [files[path] for path in sorted(files)]


def safe_relative_path(path: str) -> PurePosixPath:
    relative = PurePosixPath(path)
    if (
        not path or not relative.parts or relative.is_absolute() or "\\" in path or ":" in path
        or ".." in relative.parts or "." in relative.parts
        or relative.as_posix() != path
    ):
        raise DatasetFetchError(f"unsafe dataset-relative path: {path!r}")
    return relative


def select_files(
    catalog: list[dict[str, Any]], datasets: list[str] | tuple[str, ...],
    log_cases: list[str] | tuple[str, ...], *, catalog_only: bool = False,
) -> list[dict[str, Any]]:
    entries = {entry["path"]: entry for entry in catalog}
    requested = {"README.md", "cases.parquet"}
    if not catalog_only:
        cases: set[str] = set()
        for dataset in datasets:
            if dataset not in DATASETS:
                raise DatasetFetchError(f"unknown dataset prefix: {dataset}")
            matched = {
                str(PurePosixPath(path).parent)
                for path in entries
                if path.startswith(f"{dataset}_") and path.endswith("/metrics.parquet")
            }
            if not matched:
                raise DatasetFetchError(f"no metric cases found for {dataset}")
            cases.update(matched)
        for case in log_cases:
            relative = safe_relative_path(case)
            if len(relative.parts) != 1 or not any(case.startswith(f"{prefix}_") for prefix in DATASETS):
                raise DatasetFetchError(f"invalid log case: {case}")
            cases.add(case)
            requested.add(f"{case}/logs.parquet")
            if f"{case}/root_cause.txt" in entries:
                requested.add(f"{case}/root_cause.txt")
        for case in cases:
            requested.update((f"{case}/metrics.parquet", f"{case}/inject_time.txt"))
    missing = requested - entries.keys()
    if missing:
        raise DatasetFetchError("pinned source is missing requested files: " + ", ".join(sorted(missing)))
    return [entries[path] for path in sorted(requested)]


def verify_file(path: Path, entry: dict[str, Any]) -> dict[str, Any]:
    if not path.is_file() or path.is_symlink():
        raise DatasetFetchError(f"download is not a regular file: {entry['path']}")
    size = path.stat().st_size
    if size != int(entry["size"]):
        raise DatasetFetchError(f"size mismatch for {entry['path']}: {size} != {entry['size']}")
    sha256 = hashlib.sha256()
    git_blob = hashlib.sha1(f"blob {size}\0".encode(), usedforsecurity=False)
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            sha256.update(chunk)
            git_blob.update(chunk)
    expected_sha256 = (entry.get("lfs") or {}).get("oid")
    if expected_sha256 and sha256.hexdigest() != expected_sha256:
        raise DatasetFetchError(f"SHA-256 mismatch for {entry['path']}")
    if not expected_sha256:
        expected_blob = entry.get("oid")
        if not expected_blob or git_blob.hexdigest() != expected_blob:
            raise DatasetFetchError(f"Git blob checksum mismatch for {entry['path']}")
    return {
        "path": entry["path"], "size_bytes": size, "sha256": sha256.hexdigest(),
        "source_sha256": expected_sha256, "source_git_blob_oid": entry.get("oid"),
        "url": f"{HOST}/datasets/{REPOSITORY}/resolve/{REVISION}/"
        + urllib.parse.quote(entry["path"], safe="/"),
    }


def download_file(root: Path, entry: dict[str, Any], *, timeout: float = 45.0) -> tuple[dict, bool]:
    relative = safe_relative_path(entry["path"])
    root = root.resolve()
    target = root.joinpath(*relative.parts)
    resolved_target = target.resolve()
    if not resolved_target.is_relative_to(root):
        raise DatasetFetchError(
            "dataset target escapes the requested output directory: "
            f"root={root!s}; target={resolved_target!s}"
        )
    if target.is_symlink():
        raise DatasetFetchError(f"refusing a symbolic-link target: {entry['path']}")
    if target.exists():
        try:
            return verify_file(target, entry), True
        except DatasetFetchError:
            # A corrupted cache is repaired only after the replacement passes
            # the pinned source's size and content digest verification.
            pass
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_name(target.name + ".download")
    if temporary.is_symlink() or not temporary.resolve().is_relative_to(root):
        raise DatasetFetchError(f"refusing an unsafe temporary target: {entry['path']}")
    url = f"{HOST}/datasets/{REPOSITORY}/resolve/{REVISION}/"
    url += urllib.parse.quote(entry["path"], safe="/")
    try:
        with open_url(url, timeout=timeout) as response, temporary.open("wb") as destination:
            received = 0
            while chunk := response.read(1024 * 1024):
                received += len(chunk)
                if received > int(entry["size"]):
                    raise DatasetFetchError(f"response exceeds pinned size for {entry['path']}")
                destination.write(chunk)
        result = verify_file(temporary, entry)
        temporary.replace(target)
        return result, False
    finally:
        temporary.unlink(missing_ok=True)


def write_manifest(root: Path, payload: dict[str, Any], *, failed: bool = False) -> Path:
    identity = json.dumps(payload["selection"], sort_keys=True, separators=(",", ":")).encode()
    selection_hash = hashlib.sha256(identity).hexdigest()[:16]
    root.mkdir(parents=True, exist_ok=True)
    stem = f"manifest-{selection_hash}"
    if failed:
        stem += "-failed-" + datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    path = root / f"{stem}.json"
    if path.exists():
        previous = json.loads(path.read_text(encoding="utf-8"))
        if {k: v for k, v in previous.items() if k != "created_at"} != payload:
            raise DatasetFetchError(f"refusing to overwrite incompatible immutable manifest: {path}")
        return path
    document = {"created_at": datetime.now(UTC).isoformat(), **payload}
    temporary = path.with_suffix(".json.tmp")
    temporary.write_text(json.dumps(document, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    temporary.replace(path)
    return path


def fetch_dataset(
    output_dir: Path, *, datasets: tuple[str, ...] = DEFAULT_DATASETS,
    log_cases: tuple[str, ...] = (), catalog_only: bool = False,
    max_download_mb: float = 250.0, timeout: float = 45.0, workers: int = 8,
) -> dict[str, Any]:
    if max_download_mb <= 0 or not 0 < timeout <= 120 or not 1 <= workers <= 16:
        raise DatasetFetchError("download budget and timeout must be positive and bounded")
    catalog = fetch_catalog(timeout=timeout)
    files = select_files(catalog, datasets, log_cases, catalog_only=catalog_only)
    planned_bytes = sum(int(entry["size"]) for entry in files)
    if planned_bytes > max_download_mb * 1024 * 1024:
        raise DatasetFetchError(
            f"selected files need {planned_bytes / 1024**2:.1f} MiB, "
            f"exceeding the {max_download_mb:g} MiB download budget"
        )
    selection = {
        "revision": REVISION, "datasets": sorted(set(datasets)),
        "log_cases": sorted(set(log_cases)), "catalog_only": catalog_only,
    }
    records, failures = [], []
    cache_hits = 0
    # Resolve an existing directory once before concurrent filesystem work.
    # Windows can canonicalize nonexistent parents differently while another
    # worker creates them; every worker must receive the same canonical root.
    output_dir.mkdir(parents=True, exist_ok=True)
    output_dir = output_dir.resolve()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        pending = {
            pool.submit(download_file, output_dir, entry, timeout=timeout): entry
            for entry in files
        }
        for index, future in enumerate(as_completed(pending), start=1):
            entry = pending[future]
            try:
                record, cached = future.result()
                records.append(record)
                cache_hits += int(cached)
            except (OSError, ValueError, urllib.error.URLError, DatasetFetchError) as error:
                failures.append({"path": entry["path"], "error": f"{type(error).__name__}: {error}"})
            if index % 50 == 0 or index == len(files):
                print(f"Verified {index}/{len(files)} files", flush=True)
    records.sort(key=lambda item: item["path"])
    failures.sort(key=lambda item: item["path"])
    payload = {
        "schema_version": 1, "source": SOURCES, "selection": selection,
        "complete": not failures, "expected_files": len(files),
        "expected_bytes": planned_bytes, "verified_files": len(records),
        "verified_bytes": sum(record["size_bytes"] for record in records),
        "files": records, "failures": failures,
    }
    manifest = write_manifest(output_dir, payload, failed=bool(failures))
    result = {
        "status": "failed" if failures else "completed", "manifest": str(manifest),
        "revision": REVISION, "files": len(records), "cached_files": cache_hits,
        "bytes": payload["verified_bytes"], "failures": failures,
    }
    if failures:
        raise DatasetFetchError(
            f"{len(failures)} requested files failed verification; attempt recorded at {manifest}"
        )
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=PROJECT_ROOT / "data/raw/rcaeval" / REVISION)
    parser.add_argument("--datasets", nargs="+", choices=DATASETS, default=list(DEFAULT_DATASETS))
    parser.add_argument("--log-cases", nargs="*", default=[])
    parser.add_argument("--catalog-only", action="store_true")
    parser.add_argument("--max-download-mb", type=float, default=250.0)
    parser.add_argument("--timeout", type=float, default=45.0)
    parser.add_argument("--workers", type=int, default=8, help="Concurrent downloads, from 1 to 16")
    args = parser.parse_args()
    try:
        result = fetch_dataset(
            args.output_dir, datasets=tuple(args.datasets), log_cases=tuple(args.log_cases),
            catalog_only=args.catalog_only, max_download_mb=args.max_download_mb,
            timeout=args.timeout, workers=args.workers,
        )
    except (OSError, ValueError, urllib.error.URLError, DatasetFetchError) as error:
        parser.exit(1, f"Dataset fetch failed: {error}\n")
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
