from __future__ import annotations

import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from scripts.fetch_failure_datasets import REVISION
from scripts.run_diagnosis_benchmark import verified_source


class BenchmarkManifestTests(unittest.TestCase):
    def write_manifest(self, root: Path, relative: str = "metrics.parquet") -> Path:
        content = b"original verified public input"
        path = root / relative
        path.write_bytes(content)
        manifest = {
            "complete": True,
            "source": {"revision": REVISION},
            "verified_files": 1,
            "verified_bytes": len(content),
            "files": [{
                "path": relative,
                "size_bytes": len(content),
                "sha256": hashlib.sha256(content).hexdigest(),
            }],
        }
        (root / "manifest-test.json").write_text(json.dumps(manifest), encoding="utf-8")
        return path

    def test_rechecks_public_input_instead_of_trusting_completed_flag(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            path = self.write_manifest(root)
            self.assertEqual(verified_source(root)[0]["verified_files"], 1)
            path.write_bytes(b"tampered verified public input")
            with self.assertRaisesRegex(ValueError, "changed since verification"):
                verified_source(root)

    def test_rejects_escape_in_manifest(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            self.write_manifest(root)
            path = root / "manifest-test.json"
            payload = json.loads(path.read_text())
            payload["files"][0]["path"] = "../outside.parquet"
            path.write_text(json.dumps(payload))
            with self.assertRaisesRegex(ValueError, "escapes"):
                verified_source(root)

    def test_requires_completed_pinned_manifest(self):
        with (
            tempfile.TemporaryDirectory() as folder,
            self.assertRaisesRegex(ValueError, "completed pinned-source"),
        ):
            verified_source(Path(folder))


if __name__ == "__main__":
    unittest.main()
