from __future__ import annotations

import hashlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts.fetch_failure_datasets import (
    HOST,
    REPOSITORY,
    REVISION,
    DatasetFetchError,
    download_file,
    fetch_catalog,
    fetch_dataset,
    safe_relative_path,
    select_files,
    write_manifest,
)


def entry(path: str, content: bytes = b"data", *, lfs: bool = True) -> dict:
    result = {
        "type": "file", "path": path, "size": len(content),
        "oid": hashlib.sha1(f"blob {len(content)}\0".encode() + content, usedforsecurity=False).hexdigest(),
    }
    if lfs:
        result["lfs"] = {"oid": hashlib.sha256(content).hexdigest(), "size": len(content)}
    return result


class Response(io.BytesIO):
    def __init__(self, content: bytes, link: str = "") -> None:
        super().__init__(content)
        self.headers = {"Link": link}


class FailureDatasetFetchTests(unittest.TestCase):
    def catalog(self) -> list[dict]:
        return [
            entry("README.md", b"attribution", lfs=False),
            entry("cases.parquet"),
            entry("re1ob_adservice_cpu_1/metrics.parquet"),
            entry("re1ob_adservice_cpu_1/inject_time.txt", b"1700000000", lfs=False),
            entry("re1ob_adservice_cpu_1/traces.parquet", b"large-traces"),
            entry("re3ss_carts_f1_1/metrics.parquet"),
            entry("re3ss_carts_f1_1/inject_time.txt", b"1700000000", lfs=False),
            entry("re3ss_carts_f1_1/logs.parquet", b"logs"),
            entry("re3ss_carts_f1_1/root_cause.txt", b"label only", lfs=False),
        ]

    def test_selection_is_bounded_to_metrics_and_explicit_logs(self) -> None:
        chosen = select_files(self.catalog(), ["re1ob"], ["re3ss_carts_f1_1"])
        names = {item["path"] for item in chosen}
        self.assertNotIn("re1ob_adservice_cpu_1/traces.parquet", names)
        self.assertIn("re3ss_carts_f1_1/root_cause.txt", names)
        self.assertIn("re3ss_carts_f1_1/metrics.parquet", names)
        self.assertEqual(len(names), 8)
        index_only = select_files(self.catalog(), ["re1ob"], [], catalog_only=True)
        self.assertEqual([item["path"] for item in index_only], ["README.md", "cases.parquet"])

    def test_missing_requested_dataset_or_log_file_fails_closed(self) -> None:
        with self.assertRaisesRegex(DatasetFetchError, "no metric cases"):
            select_files(self.catalog(), ["re2tt"], [])
        with self.assertRaisesRegex(DatasetFetchError, "missing requested files"):
            select_files(self.catalog(), ["re1ob"], ["re1ob_adservice_cpu_1"])

    def test_catalog_follows_only_pinned_pagination(self) -> None:
        next_url = f"{HOST}/api/datasets/{REPOSITORY}/tree/{REVISION}?cursor=page2"
        first = Response(json.dumps([entry("README.md")]).encode(), f'<{next_url}>; rel="next"')
        second = Response(json.dumps([entry("cases.parquet")]).encode())
        with patch("scripts.fetch_failure_datasets.open_url", side_effect=[first, second]) as fetch:
            rows = fetch_catalog()
        self.assertEqual(len(rows), 2)
        self.assertEqual(fetch.call_args_list[1].args[0], next_url)
        malicious = Response(b"[]", '<https://other.invalid/private>; rel="next"')
        with (
            patch("scripts.fetch_failure_datasets.open_url", return_value=malicious),
            self.assertRaisesRegex(DatasetFetchError, "left the pinned"),
        ):
            fetch_catalog()

    def test_lfs_digest_and_cached_content_are_verified(self) -> None:
        metadata = entry("re1ob_adservice_cpu_1/metrics.parquet", b"telemetry")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with patch("scripts.fetch_failure_datasets.open_url", return_value=Response(b"telemetry")):
                record, cached = download_file(root, metadata)
            self.assertFalse(cached)
            self.assertEqual(record["sha256"], hashlib.sha256(b"telemetry").hexdigest())
            with patch("scripts.fetch_failure_datasets.open_url") as fetch:
                _, cached = download_file(root, metadata)
                fetch.assert_not_called()
            self.assertTrue(cached)
            with patch("scripts.fetch_failure_datasets.open_url", return_value=Response(b"corrupted")):
                bad = entry("bad.parquet", b"telemetry")
                with self.assertRaisesRegex(DatasetFetchError, "SHA-256 mismatch"):
                    download_file(root, bad)
            self.assertFalse((root / "bad.parquet").exists())
            self.assertFalse((root / "bad.parquet.download").exists())

    def test_small_non_lfs_files_use_git_blob_content_checksums(self) -> None:
        metadata = entry("inject_time.txt", b"1700000000", lfs=False)
        with (
            tempfile.TemporaryDirectory() as directory,
            patch("scripts.fetch_failure_datasets.open_url", return_value=Response(b"1700000001")),
            self.assertRaisesRegex(DatasetFetchError, "Git blob checksum mismatch"),
        ):
            download_file(Path(directory), metadata)

    def test_unsafe_paths_and_response_size_are_rejected(self) -> None:
        for path in (".", "../escape", "/absolute", "a\\b", "C:/data", "a/../b", "a//b"):
            with self.subTest(path=path), self.assertRaises(DatasetFetchError):
                safe_relative_path(path)
        with (
            tempfile.TemporaryDirectory() as directory,
            patch("scripts.fetch_failure_datasets.open_url", return_value=Response(b"too long")),
            self.assertRaisesRegex(DatasetFetchError, "exceeds pinned size"),
        ):
            download_file(Path(directory), entry("small.parquet", b"small"))

    def test_budget_is_checked_before_downloading_and_failed_attempts_are_recorded(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with patch("scripts.fetch_failure_datasets.fetch_catalog", return_value=self.catalog()):
                with patch("scripts.fetch_failure_datasets.download_file") as fetch:
                    with self.assertRaisesRegex(DatasetFetchError, "download budget"):
                        fetch_dataset(root, datasets=("re1ob",), max_download_mb=0.000001)
                    fetch.assert_not_called()
                with (
                    patch("scripts.fetch_failure_datasets.download_file", side_effect=DatasetFetchError("bad")),
                    self.assertRaisesRegex(DatasetFetchError, "attempt recorded"),
                ):
                    fetch_dataset(root, datasets=("re1ob",))
            manifest = json.loads(next(root.glob("manifest-*-failed-*.json")).read_text())
            self.assertFalse(manifest["complete"])
            self.assertEqual(len(manifest["failures"]), 4)

    def test_successful_manifests_are_immutable_and_reusable(self) -> None:
        payload = {"selection": {"revision": REVISION}, "complete": True, "files": []}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            manifest = write_manifest(root, payload)
            self.assertEqual(write_manifest(root, payload), manifest)
            with self.assertRaisesRegex(DatasetFetchError, "immutable manifest"):
                write_manifest(root, {**payload, "complete": False})

    def test_parallel_results_have_deterministic_manifest_order(self) -> None:
        def downloaded(root, metadata, **kwargs):
            self.assertTrue(root.is_absolute())
            self.assertTrue(root.is_dir())
            return {"path": metadata["path"], "size_bytes": metadata["size"]}, True

        with tempfile.TemporaryDirectory() as directory:
            with (
                patch("scripts.fetch_failure_datasets.fetch_catalog", return_value=self.catalog()),
                patch("scripts.fetch_failure_datasets.download_file", side_effect=downloaded),
            ):
                result = fetch_dataset(Path(directory), datasets=("re1ob",), workers=2)
            document = json.loads(Path(result["manifest"]).read_text())
            names = [item["path"] for item in document["files"]]
            self.assertEqual(names, sorted(names))
            self.assertEqual(result["cached_files"], 4)


if __name__ == "__main__":
    unittest.main()
