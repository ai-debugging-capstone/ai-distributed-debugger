from datetime import datetime, timedelta, timezone
import psycopg
import pytest
from psycopg.rows import dict_row

from rca.worker import RCAWorker, WorkerSettings
from rca.features import floor_time
from rca.domain import FeatureBucket

pytestmark = pytest.mark.postgres


def test_detects_late_log_buckets(postgres_api):
    database_url = postgres_api.database_url

    worker = RCAWorker(
        WorkerSettings(
            database_url=database_url,
            analysis_engine="heuristic",
            late_data_window_seconds=300,
        )
    )

    cutoff = floor_time(
        datetime.now(timezone.utc), 10
    )

    bucket_start = cutoff - timedelta(seconds=60)
    created_at = bucket_start + timedelta(seconds=40)

    with psycopg.connect(
        database_url, row_factory=dict_row
    ) as connection:

        connection.execute(
            """
            INSERT INTO feature_buckets
                (bucket_start, entity_type, entity_id, created_at)
            VALUES (%s, 'service', 'checkout', %s)
            """,
            (bucket_start, created_at),
        )

        connection.execute(
            """
            INSERT INTO log_records
                (idempotency_key, service_name, time_unix,
                 severity_text, received_at)
            VALUES (%s, %s, %s, %s, %s)
            """,
            (
                "late-checkout-log",
                "checkout",
                bucket_start + timedelta(seconds=5),
                "ERROR",
                created_at + timedelta(seconds=10),
            ),
        )

        connection.commit()

        affected = worker._late_log_buckets(
            connection, cutoff
        )

        assert affected == {(None, bucket_start)}

@pytest.mark.parametrize(
    "age, received_late, window",
    [
        (60, False, 300),
        (600, True, 300),
        (60, True, 0),
    ],
)
def test_ignores_ineligible_late_logs(
    postgres_api, age, received_late, window
):
    database_url = postgres_api.database_url

    worker = RCAWorker(
        WorkerSettings(
            database_url=database_url,
            analysis_engine="heuristic",
            late_data_window_seconds=window,
        )
    )

    cutoff = floor_time(datetime.now(timezone.utc), 10)

    bucket_start = cutoff - timedelta(seconds=age)
    created_at = bucket_start + timedelta(seconds=40)

    received_at = created_at + timedelta(
        seconds=10 if received_late else -10
    )

    with psycopg.connect(
        database_url, row_factory=dict_row
    ) as connection:

        stored_count = 0 if received_late else 1

        connection.execute(
            """
            INSERT INTO feature_buckets
                (bucket_start, entity_type, entity_id,
                 created_at, log_error_count, features)
            VALUES (%s, 'service', 'checkout', %s, %s,
                    jsonb_build_object(
                        'log_count', %s::integer,
                        'log_error_count', %s::integer
                    ))
            """,
            (
                bucket_start,
                created_at,
                stored_count,
                stored_count,
                stored_count,
            ),
        )

        connection.execute(
            """
            INSERT INTO log_records
                (idempotency_key, service_name, time_unix,
                 severity_text, received_at)
            VALUES (%s, %s, %s, %s, %s)
            """,
            (
                "ineligible-checkout-log",
                "checkout",
                bucket_start + timedelta(seconds=5),
                "ERROR",
                received_at,
            ),
        )

        connection.commit()

        affected = worker._late_log_buckets(
            connection, cutoff
        )

        assert affected == set()

def test_rebuild_late_bucket(postgres_api):
    database_url = postgres_api.database_url

    worker = RCAWorker(
        WorkerSettings(
            database_url=database_url,
            analysis_engine="heuristic",
            late_data_window_seconds=300,
        )
    )

    cutoff = floor_time(datetime.now(timezone.utc), 10)
    bucket_start = cutoff - timedelta(seconds=60)

    with psycopg.connect(
        database_url, row_factory=dict_row
    ) as connection:

        connection.execute(
            """
            INSERT INTO log_records
                (idempotency_key, service_name, time_unix,
                 severity_text, severity_number)
            VALUES (%s, %s, %s, %s, %s)
            """,
            (
                "original-error-log",
                "checkout",
                bucket_start + timedelta(seconds=2),
                "ERROR",
                17,
            ),
        )

        original = worker._rebuild_late_bucket(
            connection, None, bucket_start
        )

        assert len(original) == 1
        assert original[0].features["log_error_count"] == 1

        connection.execute(
            """
            INSERT INTO log_records
                (idempotency_key, service_name, time_unix,
                 severity_text, severity_number)
            VALUES (%s, %s, %s, %s, %s)
            """,
            (
                "late-error-log",
                "checkout",
                bucket_start + timedelta(seconds=5),
                "ERROR",
                17,
            ),
        )

        corrected = worker._rebuild_late_bucket(
            connection, None, bucket_start
        )

        assert len(corrected) == 1
        assert corrected[0].features["log_error_count"] == 2

        repeated = worker._rebuild_late_bucket(
            connection, None, bucket_start
        )

        assert len(repeated) == 1
        assert repeated[0].features["log_error_count"] == 2
def test_score_historical_bucket(postgres_api):
    database_url = postgres_api.database_url

    worker = RCAWorker(
        WorkerSettings(
            database_url=database_url,
            analysis_engine="heuristic",
            lookback_buckets=30,
            min_history_buckets=6,
        )
    )

    cutoff = floor_time(datetime.now(timezone.utc), 10)
    bucket_start = cutoff - timedelta(seconds=60)

    with psycopg.connect(
        database_url, row_factory=dict_row
    ) as connection:

        for offset in range(1, 11):
            connection.execute(
                """
                INSERT INTO feature_buckets
                    (bucket_start, entity_type, entity_id,
                     log_error_count, features)
                VALUES (%s, 'service', 'checkout', 0,
                        '{"log_error_count": 0}'::jsonb)
                """,
                (bucket_start - timedelta(seconds=10 * offset),),
            )

        corrected = FeatureBucket(
            bucket_start=bucket_start,
            bucket_end=bucket_start + timedelta(seconds=10),
            entity_type="service",
            entity_id="checkout",
            run_id=None,
            features={"log_error_count": 20},
        )

        result = worker._score_historical_bucket(
            connection, corrected
        )

        assert result.sufficient_history
        assert result.score > 0
        assert result.bucket.features["log_error_count"] == 20

        assert not worker.scorer._history
        assert not worker.scorer._previous_score

def test_correct_late_bucket_persistence(postgres_api):
    database_url = postgres_api.database_url

    worker = RCAWorker(
        WorkerSettings(
            database_url=database_url,
            analysis_engine="heuristic",
            late_data_window_seconds=300,
        )
    )

    cutoff = floor_time(datetime.now(timezone.utc), 10)
    bucket_start = cutoff - timedelta(seconds=60)
    created_at = bucket_start + timedelta(seconds=40)

    with psycopg.connect(
        database_url, row_factory=dict_row
    ) as connection:

        connection.execute(
            """
            INSERT INTO feature_buckets
                (bucket_start, entity_type, entity_id,
                 log_error_count, features, created_at)
            VALUES (%s, 'service', 'checkout', 1,
                    '{"log_error_count": 1}'::jsonb, %s)
            """,
            (bucket_start, created_at),
        )

        for key, offset, received in [
            ("original-error", 2, -10),
            ("late-error", 5, 10),
        ]:
            connection.execute(
                """
                INSERT INTO log_records
                    (idempotency_key, service_name, time_unix,
                     severity_text, severity_number, received_at)
                VALUES (%s, 'checkout', %s, 'ERROR', 17, %s)
                """,
                (
                    key,
                    bucket_start + timedelta(seconds=offset),
                    created_at + timedelta(seconds=received),
                ),
            )

        connection.commit()

        corrected = worker._correct_late_buckets(
            connection, cutoff
        )

        assert len(corrected) == 1
        assert corrected[0].bucket.features["log_error_count"] == 2

        connection.commit()

        rows = connection.execute(
            """
            SELECT log_error_count, features
            FROM feature_buckets
            WHERE bucket_start = %s
              AND entity_type = 'service'
              AND entity_id = 'checkout'
              AND run_id IS NULL
            """,
            (bucket_start,),
        ).fetchall()

        assert len(rows) == 1
        assert rows[0]["log_error_count"] == 2
        assert rows[0]["features"]["log_error_count"] == 2

        repeated = worker._correct_late_buckets(
            connection, cutoff
        )

        assert repeated == []
def test_detects_previously_empty_bucket(postgres_api):
    database_url = postgres_api.database_url

    worker = RCAWorker(
        WorkerSettings(
            database_url=database_url,
            analysis_engine="heuristic",
            late_data_window_seconds=300,
        )
    )

    cutoff = floor_time(datetime.now(timezone.utc), 10)

    missing_bucket = cutoff - timedelta(seconds=60)
    watermark = cutoff - timedelta(seconds=30)

    with psycopg.connect(
        database_url, row_factory=dict_row
    ) as connection:

        connection.execute(
            """
            INSERT INTO feature_buckets
                (bucket_start, entity_type, entity_id,
                 features)
            VALUES (%s, 'service', 'checkout',
                    '{"log_count": 0}'::jsonb)
            """,
            (watermark,),
        )

        connection.execute(
            """
            INSERT INTO log_records
                (idempotency_key, service_name,
                 time_unix, severity_text)
            VALUES (%s, 'checkout', %s, 'INFO')
            """,
            (
                "previously-empty-bucket-log",
                missing_bucket + timedelta(seconds=5),
            ),
        )

        connection.commit()

        affected = worker._late_log_buckets(
            connection, cutoff
        )

        assert affected == {(None, missing_bucket)}

def test_rebuild_preserves_existing_log_counts(postgres_api):
    database_url = postgres_api.database_url

    worker = RCAWorker(
        WorkerSettings(
            database_url=database_url,
            analysis_engine="heuristic",
        )
    )

    cutoff = floor_time(datetime.now(timezone.utc), 10)
    bucket_start = cutoff - timedelta(seconds=60)

    with psycopg.connect(
        database_url, row_factory=dict_row
    ) as connection:

        connection.execute(
            """
            INSERT INTO feature_buckets
                (bucket_start, entity_type, entity_id,
                 log_error_count, features)
            VALUES (%s, 'service', 'checkout', 5,
                    '{"log_count": 5, "log_error_count": 5}'::jsonb)
            """,
            (bucket_start,),
        )

        connection.execute(
            """
            INSERT INTO log_records
                (idempotency_key, service_name, time_unix,
                 severity_text, severity_number)
            VALUES (%s, 'checkout', %s, 'ERROR', 17)
            """,
            (
                "remaining-error-log",
                bucket_start + timedelta(seconds=5),
            ),
        )

        rebuilt = worker._rebuild_late_bucket(
            connection,
            None,
            bucket_start,
        )

        assert rebuilt == []

def test_worker_automatically_corrects_late_logs(postgres_api):
    database_url = postgres_api.database_url

    worker = RCAWorker(
        WorkerSettings(
            database_url=database_url,
            analysis_engine="heuristic",
            late_data_window_seconds=300,
            ingest_grace_seconds=0,
        )
    )

    cutoff = floor_time(datetime.now(timezone.utc), 10)
    bucket_start = cutoff - timedelta(seconds=60)

    with psycopg.connect(
        database_url, row_factory=dict_row
    ) as connection:

        connection.execute(
            """
            INSERT INTO log_records
                (idempotency_key, service_name,
                 time_unix, severity_text, severity_number)
            VALUES (%s, 'checkout', %s, 'ERROR', 17)
            """,
            (
                "worker-original-log",
                bucket_start + timedelta(seconds=2),
            ),
        )

        connection.commit()

        # Initial worker processing.
        assert worker.run_once() == 1

        row = connection.execute(
            """
            SELECT log_error_count, features
            FROM feature_buckets
            WHERE bucket_start = %s
              AND entity_id = 'checkout'
              AND run_id IS NULL
            """,
            (bucket_start,),
        ).fetchone()

        assert row["log_error_count"] == 1
        assert row["features"]["log_count"] == 1

        # A delayed log arrives for the processed bucket.
        connection.execute(
            """
            INSERT INTO log_records
                (idempotency_key, service_name,
                 time_unix, severity_text, severity_number)
            VALUES (%s, 'checkout', %s, 'ERROR', 17)
            """,
            (
                "worker-delayed-log",
                bucket_start + timedelta(seconds=5),
            ),
        )

        connection.commit()

        # The worker should automatically correct the bucket.
        assert worker.run_once() == 1

        rows = connection.execute(
            """
            SELECT log_error_count, features
            FROM feature_buckets
            WHERE bucket_start = %s
              AND entity_id = 'checkout'
              AND run_id IS NULL
            """,
            (bucket_start,),
        ).fetchall()

        assert len(rows) == 1
        assert rows[0]["log_error_count"] == 2
        assert rows[0]["features"]["log_count"] == 2

        # Verify the live scorer also has corrected data.
        key = (None, "service", "checkout")
        history = worker.scorer._history[key]

        assert len(history) == 1
        assert history[0].features["log_error_count"] == 2

        # Another cycle should not repeat the correction.
        assert worker.run_once() == 0

def test_late_correction_preserves_non_log_features(postgres_api):
    database_url = postgres_api.database_url

    worker = RCAWorker(
        WorkerSettings(
            database_url=database_url,
            analysis_engine="heuristic",
        )
    )

    cutoff = floor_time(datetime.now(timezone.utc), 10)
    bucket_start = cutoff - timedelta(seconds=60)

    with psycopg.connect(
        database_url, row_factory=dict_row
    ) as connection:

        connection.execute(
            """
            INSERT INTO feature_buckets
                (bucket_start, entity_type, entity_id,
                 request_count, latency_ms_p95,
                 features, missingness)
            VALUES (
                %s, 'service', 'checkout', 120, 250,
                '{"request_count": 120,
                  "latency_ms_p95": 250,
                  "log_count": 0,
                  "log_error_count": 0}'::jsonb,
                '{"span": 0, "metric": 1, "log": 1}'::jsonb
            )
            """,
            (bucket_start,),
        )

        connection.execute(
            """
            INSERT INTO log_records
                (idempotency_key, service_name,
                 time_unix, severity_text, severity_number)
            VALUES (%s, 'checkout', %s, 'ERROR', 17)
            """,
            (
                "late-log-preserve-features",
                bucket_start + timedelta(seconds=5),
            ),
        )

        corrected = worker._correct_late_buckets(
            connection, cutoff
        )

        assert len(corrected) == 1

        features = corrected[0].bucket.features

        assert features["request_count"] == 120
        assert features["latency_ms_p95"] == 250
        assert features["log_count"] == 1
        assert features["log_error_count"] == 1

        missingness = corrected[0].bucket.missingness

        assert missingness["span"] == 0
        assert missingness["metric"] == 1
        assert missingness["log"] == 0

def test_late_correction_preserves_per_service_log_missingness(postgres_api):
    database_url = postgres_api.database_url

    worker = RCAWorker(
        WorkerSettings(
            database_url=database_url,
            analysis_engine="heuristic",
        )
    )

    cutoff = floor_time(datetime.now(timezone.utc), 10)
    bucket_start = cutoff - timedelta(seconds=60)

    with psycopg.connect(
        database_url, row_factory=dict_row
    ) as connection:

        for service in ("checkout", "payment"):
            connection.execute(
                """
                INSERT INTO feature_buckets
                    (bucket_start, entity_type, entity_id,
                     request_count, features, missingness)
                VALUES (
                    %s, 'service', %s, 100,
                    '{"request_count": 100,
                      "log_count": 0,
                      "log_error_count": 0}'::jsonb,
                    '{"span": 0, "metric": 1, "log": 1}'::jsonb
                )
                """,
                (bucket_start, service),
            )

        connection.execute(
            """
            INSERT INTO log_records
                (idempotency_key, service_name,
                 time_unix, severity_text, severity_number)
            VALUES (%s, 'checkout', %s, 'ERROR', 17)
            """,
            (
                "late-log-checkout-only",
                bucket_start + timedelta(seconds=5),
            ),
        )

        connection.execute(
            """
            INSERT INTO metric_points
                (idempotency_key, service_name, metric_name,
                 metric_type, start_time, time_unix,
                 value, raw)
            VALUES (
                'payment-metric-no-logs',
                'payment',
                'system.cpu.utilization',
                'gauge',
                %s, %s, 0.25,
                '{"metric":{"unit":"1"}}'
            )
            """,
            (
                bucket_start,
                bucket_start + timedelta(seconds=4),
            ),
        )

        corrected = worker._rebuild_late_bucket(
            connection, None, bucket_start
        )

        by_service = {
            bucket.entity_id: bucket
            for bucket in corrected
        }

        assert set(by_service) == {"checkout", "payment"}

        assert by_service["checkout"].features["log_count"] == 1
        assert by_service["checkout"].missingness["log"] == 0.0

        assert by_service["payment"].features["log_count"] == 0
        assert by_service["payment"].missingness["log"] == 1.0

        for bucket in by_service.values():
            assert bucket.missingness["span"] == 0.0
            assert bucket.missingness["metric"] == 1.0

def test_late_correction_rescores_subsequent_buckets(postgres_api):
    database_url = postgres_api.database_url

    worker = RCAWorker(
        WorkerSettings(
            database_url=database_url,
            analysis_engine="heuristic",
            late_data_window_seconds=300,
            ingest_grace_seconds=0,
            min_history_buckets=3,
            lookback_buckets=10,
        )
    )

    cutoff = floor_time(datetime.now(timezone.utc), 10)
    first_bucket = cutoff - timedelta(seconds=100)

    with psycopg.connect(
        database_url, row_factory=dict_row
    ) as connection:

        for offset in range(8):
            start = first_bucket + timedelta(
                seconds=offset * 10
            )

            connection.execute(
                """
                INSERT INTO log_records
                    (idempotency_key, service_name,
                     time_unix, severity_text, severity_number)
                VALUES (%s, 'checkout', %s, 'INFO', 9)
                """,
                (
                    f"baseline-log-{offset}",
                    start + timedelta(seconds=2),
                ),
            )

        connection.commit()

        assert worker.run_once() == 8

        corrected_start = first_bucket + timedelta(seconds=40)
        later_start = first_bucket + timedelta(seconds=50)

        for index in range(10):
            connection.execute(
                """
                INSERT INTO log_records
                    (idempotency_key, service_name,
                     time_unix, severity_text, severity_number)
                VALUES (%s, 'checkout', %s, 'ERROR', 17)
                """,
                (
                    f"delayed-error-{index}",
                    corrected_start + timedelta(seconds=5),
                ),
            )

        connection.commit()

        corrected = worker._correct_late_buckets(
            connection, cutoff
        )

        corrected_times = {
            result.bucket.bucket_start
            for result in corrected
        }

        assert corrected_start in corrected_times
        assert later_start in corrected_times

        rows = connection.execute(
            """
            SELECT bucket_start, log_error_count,
                   anomaly_score, features
            FROM feature_buckets
            WHERE entity_id = 'checkout'
              AND run_id IS NULL
            ORDER BY bucket_start
            """
        ).fetchall()

        assert len(rows) == 8

        by_time = {
            row["bucket_start"]: row
            for row in rows
        }

        assert by_time[corrected_start]["log_error_count"] == 10
        assert by_time[corrected_start]["anomaly_score"] > 0

        assert by_time[later_start]["log_error_count"] == 0
        assert by_time[later_start]["features"]["log_count"] == 1

        later_result = next(
            result
            for result in corrected
            if result.bucket.bucket_start == later_start
        )

        assert by_time[later_start]["anomaly_score"] == (
            later_result.score
        )

        assert worker._correct_late_buckets(
            connection, cutoff
        ) == []

def test_historical_scoring_respects_baseline_reset(postgres_api):
    database_url = postgres_api.database_url

    worker = RCAWorker(
        WorkerSettings(
            database_url=database_url,
            analysis_engine="heuristic",
            min_history_buckets=3,
            lookback_buckets=10,
            reset_gap_seconds=60,
        )
    )

    cutoff = floor_time(datetime.now(timezone.utc), 10)
    bucket_start = cutoff - timedelta(seconds=30)

    with psycopg.connect(
        database_url, row_factory=dict_row
    ) as connection:

        for offset in range(5):
            previous_start = bucket_start - timedelta(
                seconds=120 + offset * 10
            )

            connection.execute(
                """
                INSERT INTO feature_buckets
                    (bucket_start, entity_type, entity_id,
                     log_error_count, features)
                VALUES (
                    %s, 'service', 'checkout', 0,
                    '{"log_error_count": 0}'::jsonb
                )
                """,
                (previous_start,),
            )

        corrected = FeatureBucket(
            bucket_start=bucket_start,
            bucket_end=bucket_start + timedelta(seconds=10),
            entity_type="service",
            entity_id="checkout",
            run_id=None,
            features={"log_error_count": 20},
        )

        result = worker._score_historical_bucket(
            connection, corrected
        )

        assert not result.sufficient_history
        assert result.score == 0