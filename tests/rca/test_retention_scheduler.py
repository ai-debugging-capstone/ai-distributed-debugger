import unittest
from unittest.mock import patch

from rca.worker import RCAWorker, WorkerSettings


class TestRetentionScheduler(unittest.TestCase):

    def make_worker(self, enabled=False):
        return RCAWorker(
            WorkerSettings(
                database_url="postgresql://unused",
                analysis_engine="heuristic",
                log_retention_enabled=enabled,
                log_retention_days=30,
                log_retention_interval_seconds=60,
            )
        )

    @patch("rca.worker.delete_eligible_logs")
    def test_cleanup_disabled(self, mock_delete):
        worker = self.make_worker()
        worker._maybe_cleanup_logs()

        mock_delete.assert_not_called()

    @patch("rca.worker.delete_eligible_logs")
    def test_cleanup_enabled(self, mock_delete):
        worker = self.make_worker(enabled=True)
        mock_delete.return_value = 5

        worker._maybe_cleanup_logs()

        mock_delete.assert_called_once_with(
            "postgresql://unused", 30
        )

    @patch("rca.worker.delete_eligible_logs")
    @patch("rca.worker.time.monotonic")
    def test_respects_cleanup_interval(self, mock_time, mock_delete):
        worker = self.make_worker(enabled=True)
        mock_delete.return_value = 5

        mock_time.return_value = 100
        worker._maybe_cleanup_logs()

        mock_time.return_value = 130
        worker._maybe_cleanup_logs()

        self.assertEqual(mock_delete.call_count, 1)

    @patch("rca.worker.delete_eligible_logs")
    @patch("rca.worker.time.monotonic")
    def test_cleanup_runs_again_after_interval(
        self, mock_time, mock_delete
    ):
        worker = self.make_worker(enabled=True)
        mock_delete.return_value = 5

        mock_time.return_value = 100
        worker._maybe_cleanup_logs()

        mock_time.return_value = 160
        worker._maybe_cleanup_logs()

        self.assertEqual(mock_delete.call_count, 2)

    @patch("rca.worker.delete_eligible_logs")
    def test_cleanup_failure_does_not_crash_worker(
        self, mock_delete
    ):
        worker = self.make_worker(enabled=True)
        mock_delete.side_effect = RuntimeError("Database unavailable")

        with self.assertLogs("rca.worker", level="ERROR") as logs:
            worker._maybe_cleanup_logs()

        self.assertIn(
            "Log retention cleanup failed",
            "\n".join(logs.output),
        )


if __name__ == "__main__":
    unittest.main()