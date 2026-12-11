
import unittest
from unittest.mock import MagicMock, patch

from rca.log_retention import (
    count_eligible_logs,
    delete_eligible_logs,
    main,
)


class TestLogRetention(unittest.TestCase):

    def test_rejects_zero_retention_days(self):
        with self.assertRaises(ValueError):
            count_eligible_logs("postgresql://unused", 0)

    def test_rejects_negative_retention_days(self):
        with self.assertRaises(ValueError):
            count_eligible_logs("postgresql://unused", -1)

    @patch("rca.log_retention.psycopg.connect")
    def test_counts_eligible_logs(self, mock_connect):
        connection = MagicMock()
        cursor = MagicMock()

        mock_connect.return_value.__enter__.return_value = connection
        connection.cursor.return_value.__enter__.return_value = cursor
        cursor.fetchone.return_value = (15,)

        result = count_eligible_logs("postgresql://unused", 30)

        self.assertEqual(result, 15)
        cursor.execute.assert_called_once()

        query, params = cursor.execute.call_args.args
        self.assertIn("completed", query)
        self.assertIn("failed", query)
        self.assertIn("received_at", query)
        self.assertEqual(params[0], "00000000-0000-0000-0000-000000000000")

    @patch("rca.log_retention.psycopg.connect")
    def test_no_eligible_logs(self, mock_connect):
        connection = MagicMock()
        cursor = MagicMock()

        mock_connect.return_value.__enter__.return_value = connection
        connection.cursor.return_value.__enter__.return_value = cursor
        cursor.fetchone.return_value = (0,)

        self.assertEqual(
            count_eligible_logs("postgresql://unused", 30),
            0,
        )

    @patch("rca.log_retention.psycopg.connect")
    def test_does_not_delete_records(self, mock_connect):
        connection = MagicMock()
        cursor = MagicMock()

        mock_connect.return_value.__enter__.return_value = connection
        connection.cursor.return_value.__enter__.return_value = cursor
        cursor.fetchone.return_value = (5,)

        count_eligible_logs("postgresql://unused", 30)

        query = cursor.execute.call_args.args[0]
        self.assertTrue(query.strip().upper().startswith("SELECT"))
        self.assertNotIn("DELETE", query.upper())

    @patch("rca.log_retention.psycopg.connect")
    def test_deletes_eligible_logs(self, mock_connect):
        connection = MagicMock()
        cursor = MagicMock()

        mock_connect.return_value.__enter__.return_value = connection
        connection.cursor.return_value.__enter__.return_value = cursor
        cursor.rowcount = 15

        result = delete_eligible_logs("postgresql://unused", 30)

        self.assertEqual(result, 15)

        query, params = cursor.execute.call_args.args

        self.assertTrue(query.strip().upper().startswith("DELETE"))
        self.assertIn("completed", query)
        self.assertIn("failed", query)
        self.assertIn("received_at", query)
        self.assertEqual(
            params[0],
            "00000000-0000-0000-0000-000000000000",
        )

        connection.commit.assert_called_once()

    def test_delete_rejects_invalid_retention_days(self):
        for days in (0, -1):
            with self.subTest(days=days):
                with self.assertRaises(ValueError):
                    delete_eligible_logs("postgresql://unused", days)

    @patch("rca.log_retention.delete_eligible_logs")
    @patch("rca.log_retention.count_eligible_logs")
    def test_cli_defaults_to_preview(self, mock_count, mock_delete):
        mock_count.return_value = 10

        with patch("sys.argv", [
            "log_retention",
            "--database-url", "postgresql://unused",
            "--retention-days", "30",
        ]):
            main()

        mock_count.assert_called_once_with("postgresql://unused", 30)
        mock_delete.assert_not_called()

    @patch("rca.log_retention.delete_eligible_logs")
    @patch("rca.log_retention.count_eligible_logs")
    def test_cli_apply_deletes_logs(self, mock_count, mock_delete):
        mock_delete.return_value = 10

        with patch("sys.argv", [
            "log_retention",
            "--database-url", "postgresql://unused",
            "--retention-days", "30",
            "--apply",
        ]):
            main()

        mock_delete.assert_called_once_with("postgresql://unused", 30)
        mock_count.assert_not_called()
if __name__ == "__main__":
    unittest.main()
