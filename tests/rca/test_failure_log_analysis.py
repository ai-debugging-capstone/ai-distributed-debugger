from __future__ import annotations

import unittest

import pandas as pd

from scripts.analyze_failure_logs import (
    analyze_log_frame,
    phase_for_time,
    redact_log,
    summarize_metric_frame,
)


class FailureLogAnalysisTests(unittest.TestCase):
    def test_time_boundaries_are_left_closed_and_right_open(self) -> None:
        self.assertEqual(phase_for_time(400, 1000, 600), "before")
        self.assertEqual(phase_for_time(999, 1000, 600), "before")
        self.assertEqual(phase_for_time(1000, 1000, 600), "after")
        self.assertEqual(phase_for_time(1599, 1000, 600), "after")
        self.assertIsNone(phase_for_time(399, 1000, 600))
        self.assertIsNone(phase_for_time(1600, 1000, 600))

    def test_redaction_keeps_diagnostic_service_names(self) -> None:
        text = redact_log(
            "user@example.net 192.168.1.20 37dd0e6423df9dc9 "
            "92c773ab-7bb7-9f52-5ec7-d5dc53d96a74 carts-db:27017 Connection refused"
        )
        self.assertNotIn("user@example.net", text)
        self.assertNotIn("192.168.1.20", text)
        self.assertNotIn("37dd0e6423df9dc9", text)
        self.assertIn("<UUID>", text)
        self.assertIn("carts-db:27017 Connection refused", text)
        self.assertNotIn("Main Street", redact_log("Address{street='Main Street'}"))
        self.assertNotIn(
            "123456789", redact_log("Card{longNum='123456789', ccv='999'}")
        )

    def test_keyword_counts_do_not_claim_severity_or_causality(self) -> None:
        frame = pd.DataFrame(
            {
                "timestamp": [400, 999, 1000, 1599, 1600],
                "container_name": ["queue", "orders", "queue", "orders", "orders"],
                "message": [
                    "INFO Retrying request",
                    "healthy",
                    "INFO Retrying request",
                    "healthy",
                    "ERROR late",
                ],
            }
        )
        result = analyze_log_frame(frame, 1000, "orders")
        self.assertEqual(result["keyword_match_rows"], {"before": 1, "after": 1})
        self.assertEqual(
            result["root_service_keyword_match_rows"], {"before": 0, "after": 0}
        )
        self.assertIn("not parsed severity", result["count_semantics"])
        self.assertEqual(result["selected_excerpts"][0]["source_row_index"], 3)

    def test_curated_out_of_window_excerpt_is_identified(self) -> None:
        frame = pd.DataFrame(
            {
                "timestamp": [1000, 1716],
                "container_name": ["carts", "carts"],
                "message": ["healthy", "Request method POST not supported"],
            }
        )
        result = analyze_log_frame(
            frame, 1000, "carts", curated_pattern="not supported"
        )
        excerpt = result["selected_excerpts"][-1]
        self.assertFalse(excerpt["inside_analysis_window"])
        self.assertEqual(excerpt["seconds_after_injection"], 716)
        self.assertEqual(
            result["complete_recording"]["rows"], {"before": 0, "after": 2}
        )

    def test_complete_recording_counts_do_not_change_window_counts(self) -> None:
        frame = pd.DataFrame(
            {
                "timestamp": [399, 400, 1000, 1716],
                "container_name": ["carts"] * 4,
                "message": ["POST unsupported"] * 4,
            }
        )
        result = analyze_log_frame(
            frame, 1000, "carts", diagnostic_patterns={"post": "POST unsupported"}
        )
        self.assertEqual(
            result["diagnostic_pattern_match_rows"]["post"],
            {"before": 1, "after": 1},
        )
        self.assertEqual(
            result["complete_recording"]["diagnostic_pattern_match_rows"]["post"],
            {"before": 2, "after": 2},
        )

    def test_metric_summary_preserves_source_units_and_excludes_boundary_end(
        self,
    ) -> None:
        frame = pd.DataFrame(
            {
                "time": [400, 999, 1000, 1599, 1600],
                "orders_cpu": [2, 2, 8, 8, 1000],
                "other_cpu": [1, 1, 1, 1, 1],
            }
        )
        summary = summarize_metric_frame(frame, 1000, "orders")
        self.assertEqual(list(summary), ["orders_cpu"])
        self.assertEqual(summary["orders_cpu"]["after_median"], 8)
        self.assertEqual(summary["orders_cpu"]["median_ratio"], 4)
        self.assertIn("source-native", summary["orders_cpu"]["units"])


if __name__ == "__main__":
    unittest.main()
