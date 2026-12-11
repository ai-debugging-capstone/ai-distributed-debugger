import unittest
from unittest.mock import patch
from datetime import datetime, timedelta, timezone

from rca.domain import FeatureBucket
from rca.features import StreamingAnomalyScorer, score_feature_bucket
from rca.dowhy_engine import DoWhyRootCauseRanker
from rca.worker import RCAWorker, WorkerSettings

START = datetime(2026, 1, 1, tzinfo=timezone.utc)


class TestHistoricalCorrection(unittest.TestCase):

    def make_bucket(self, offset, errors):
        start = START + timedelta(seconds=offset * 10)

        return FeatureBucket(
            bucket_start=start,
            bucket_end=start + timedelta(seconds=10),
            entity_type="service",
            entity_id="checkout",
            run_id="run-1",
            features={"log_error_count": errors},
        )

    def test_replaces_existing_bucket(self):
        scorer = StreamingAnomalyScorer(
            lookback=10, min_history=2
        )

        for offset in range(5):
            scorer.score(self.make_bucket(offset, 0))

        corrected = self.make_bucket(2, 8)
        result = score_feature_bucket(corrected, [])

        replaced = scorer.replace_historical_bucket(result)

        self.assertTrue(replaced)

        key = ("run-1", "service", "checkout")
        history = scorer._history[key]

        self.assertEqual(len(history), 5)
        self.assertEqual(
            history[2].features["log_error_count"], 8
        )

        self.assertEqual(
            [bucket.bucket_start for bucket in history],
            sorted(bucket.bucket_start for bucket in history),
        )

    def test_repeated_replacement_does_not_duplicate(self):
        scorer = StreamingAnomalyScorer(
            lookback=10, min_history=2
        )

        for offset in range(5):
            scorer.score(self.make_bucket(offset, 0))

        corrected = self.make_bucket(2, 8)
        result = score_feature_bucket(corrected, [])

        scorer.replace_historical_bucket(result)
        scorer.replace_historical_bucket(result)

        key = ("run-1", "service", "checkout")

        self.assertEqual(len(scorer._history[key]), 5)

    def test_ignores_bucket_outside_history(self):
        scorer = StreamingAnomalyScorer(
            lookback=3, min_history=2
        )

        for offset in range(5):
            scorer.score(self.make_bucket(offset, 0))

        corrected = self.make_bucket(0, 8)
        result = score_feature_bucket(corrected, [])

        self.assertFalse(
            scorer.replace_historical_bucket(result)
        )

        key = ("run-1", "service", "checkout")

        self.assertEqual(len(scorer._history[key]), 3)

    def test_does_not_restore_history_after_reset(self):
        scorer = StreamingAnomalyScorer(
            lookback=10, min_history=2
        )

        scorer.score(self.make_bucket(0, 0))
        scorer.reset_run("run-1")

        corrected = self.make_bucket(0, 8)
        result = score_feature_bucket(corrected, [])

        self.assertFalse(
            scorer.replace_historical_bucket(result)
        )

        self.assertFalse(scorer._history)

    def test_replacing_latest_bucket_updates_previous_score(self):
        scorer = StreamingAnomalyScorer(
            lookback=10, min_history=2
        )

        history = [
            self.make_bucket(offset, 0)
            for offset in range(5)
        ]

        for bucket in history:
            scorer.score(bucket)

        corrected = self.make_bucket(4, 20)

        result = score_feature_bucket(
            corrected,
            history[:4],
            min_history=2,
        )

        self.assertGreater(result.score, 0)

        scorer.replace_historical_bucket(result)

        key = ("run-1", "service", "checkout")

        self.assertEqual(
            scorer._previous_score[key],
            result.score,
        )

    def test_dowhy_replaces_existing_observation(self):
        ranker = DoWhyRootCauseRanker()

        original = score_feature_bucket(
            self.make_bucket(2, 0), []
        )

        corrected = score_feature_bucket(
            self.make_bucket(2, 8), []
        )

        ranker.observe([original])

        self.assertTrue(
            ranker.replace_historical_observation(corrected)
        )

        history = ranker._history["run-1"]

        self.assertEqual(len(history), 1)

        stored = history[corrected.bucket.bucket_start]["checkout"]

        self.assertEqual(
            stored.bucket.features["log_error_count"], 8
        )

    def test_dowhy_does_not_restore_missing_observation(self):
        ranker = DoWhyRootCauseRanker()

        corrected = score_feature_bucket(
            self.make_bucket(2, 8), []
        )

        self.assertFalse(
            ranker.replace_historical_observation(corrected)
        )

        self.assertFalse(ranker._history)

    def test_worker_reconciles_all_histories(self):
        worker = RCAWorker(
            WorkerSettings(
                database_url="postgresql://unused",
                analysis_engine="heuristic",
            )
        )

        worker.ranker = DoWhyRootCauseRanker()

        original = worker.scorer.score(
            self.make_bucket(2, 0)
        )

        worker.ranker.observe([original])

        worker._recent_anomalies["run-1"] = [original]

        corrected = score_feature_bucket(
            self.make_bucket(2, 8), []
        )

        worker._reconcile_corrected_observations(
            [corrected]
        )

        key = ("run-1", "service", "checkout")

        self.assertEqual(
            len(worker.scorer._history[key]), 1
        )

        self.assertEqual(
            worker.scorer._history[key][0]
            .features["log_error_count"], 8
        )

        stored = worker.ranker._history["run-1"][
            corrected.bucket.bucket_start
        ]["checkout"]

        self.assertEqual(
            stored.bucket.features["log_error_count"], 8
        )

        recent = worker._recent_anomalies["run-1"]

        self.assertEqual(len(recent), 1)

        self.assertEqual(
            recent[0].bucket.features["log_error_count"], 8
        )

    def test_failed_cycle_resets_processing_state(self):
        worker = RCAWorker(
            WorkerSettings(
                database_url="postgresql://unused",
                analysis_engine="heuristic",
            )
        )

        worker.scorer.score(self.make_bucket(0, 5))
        worker._primed = True
        worker._last_bucket["run-1"] = START
        worker._next_retention_cleanup = 12345.0

        original_detector = worker.detector
        original_ranker = worker.ranker

        with patch.object(
            worker,
            "_run_once_transaction",
            side_effect=RuntimeError("Transaction failed"),
        ):
            with self.assertRaises(RuntimeError):
                worker.run_once()

        self.assertFalse(worker._primed)
        self.assertFalse(worker.scorer._history)
        self.assertFalse(worker.scorer._previous_score)
        self.assertFalse(worker._recent_anomalies)
        self.assertFalse(worker._recent_edges)
        self.assertFalse(worker._last_bucket)

        self.assertIsNot(
            worker.detector, original_detector
        )

        self.assertIsNot(
            worker.ranker, original_ranker
        )

        self.assertEqual(
            worker._next_retention_cleanup, 12345.0
        )

        self.assertFalse(worker._stopping)

if __name__ == "__main__":
    unittest.main()