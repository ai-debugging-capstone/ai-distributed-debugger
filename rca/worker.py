"""PostgreSQL polling worker for live feature, incident, and RCA materialization."""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import time
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from itertools import groupby
from typing import Any
from uuid import NAMESPACE_URL, uuid5

from .domain import AnomalyResult, CandidateRanking, DependencyEdge, FeatureBucket, Incident
from .entities import EntityRoles
from .features import (
    StreamingAnomalyScorer,
    aggregate_feature_buckets,
    floor_time,
    score_feature_bucket,
)
from .graph import DirectedDependencyGraph, build_dependency_edges
from .incidents import IncidentDetector, IncidentEvent
from .log_retention import delete_eligible_logs
from .online_ranking import (
    ChampionRerankingRootCauseRanker,
    load_champion_artifact,
    online_candidate_record,
)
from .ranking import HeuristicRootCauseRanker
from .runbooks import latency_anomaly, matching_fault_classes

LOGGER = logging.getLogger("rca.worker")
TERMINAL_RUN_STATUSES = frozenset({"completed", "failed"})


@dataclass(frozen=True)
class RunLifecycle:
    status: str
    ended_at: datetime | None = None
    # Exact intervention boundaries published by the experiment controller.
    fault_started_at: datetime | None = None
    fault_ended_at: datetime | None = None


def incident_processing_mode(
    run_id: str | None,
    lifecycle: RunLifecycle | None,
    *,
    has_active_incident: bool,
    bucket_start: datetime | None = None,
) -> str:
    """Return ``detect``, ``recover``, or ``observe`` for one run bucket.

    A missing run id is legacy/unscoped live telemetry and retains the former
    always-on behavior.  A non-null id without a matching lifecycle fails
    closed: PostgreSQL normally prevents that state through the foreign key,
    but opening an incident is the unsafe fallback if integrity is ever lost.

    When the run publishes its fault window, a bucket is judged by *when it
    happened*, not by the run's status when the worker gets to it. Buckets
    are scored after an ingest grace period, so status-based gating would
    detect on the last warm-up buckets (opening incidents before the fault)
    and refuse to open on the fault's final buckets.
    """

    if run_id is None:
        return "detect"
    if lifecycle is None:
        return "observe"
    if lifecycle.fault_started_at is not None and bucket_start is not None:
        if bucket_start < lifecycle.fault_started_at:
            return "observe"
        if lifecycle.fault_ended_at is not None and bucket_start >= lifecycle.fault_ended_at:
            return "recover" if has_active_incident else "observe"
        return "detect"
    if lifecycle.status == "running":
        return "detect"
    if has_active_incident and lifecycle.status in {"recovering", *TERMINAL_RUN_STATUSES}:
        return "recover"
    return "observe"


@dataclass(frozen=True)
class WorkerSettings:
    database_url: str
    poll_seconds: float = 5.0
    bucket_seconds: int = 10
    lookback_buckets: int = 30
    min_history_buckets: int = 10
    min_incident_buckets: int = 2
    model_path: str | None = None
    analysis_engine: str = "dowhy"
    # A run whose telemetry stops for longer than this (normally a stack
    # restart) starts a fresh baseline instead of comparing process warm-up
    # against pre-gap history.
    reset_gap_seconds: float = 60.0
    # Telemetry reaches PostgreSQL seconds after the event (p95 ~10 s from span
    # end in the Demo: SDK, Demo collector and gateway batching). A bucket is
    # scored only once this much time has passed after it closed; scoring it
    # earlier permanently drops every record that arrives later.
    ingest_grace_seconds: float = 30.0
    late_data_window_seconds: float = 300.0
    roles: EntityRoles = EntityRoles()

    log_retention_enabled: bool = False
    log_retention_days: int = 30
    log_retention_interval_seconds: float = 86400.0
    multivariate_model_path: str | None = None

    @classmethod
    def from_env(cls) -> WorkerSettings:
        database_url = os.environ.get("DATABASE_URL", "")
        return cls(
            database_url=database_url,
            poll_seconds=float(os.environ.get("RCA_POLL_SECONDS", "5")),
            bucket_seconds=int(os.environ.get("RCA_BUCKET_SECONDS", "10")),
            lookback_buckets=int(os.environ.get("RCA_LOOKBACK_BUCKETS", "30")),
            min_history_buckets=int(os.environ.get("RCA_MIN_HISTORY_BUCKETS", "10")),
            min_incident_buckets=int(os.environ.get("RCA_MIN_INCIDENT_BUCKETS", "2")),
            model_path=os.environ.get("RCA_MODEL_PATH") or None,
            analysis_engine=os.environ.get("RCA_ANALYSIS_ENGINE", "dowhy").strip().lower(),
            reset_gap_seconds=float(os.environ.get("RCA_RESET_GAP_SECONDS", "60")),
            ingest_grace_seconds=float(os.environ.get("RCA_INGEST_GRACE_SECONDS", "30")),
            late_data_window_seconds=float(
                os.environ.get("RCA_LATE_DATA_WINDOW_SECONDS", "300")
            ),
            roles=EntityRoles.from_env(),
            log_retention_enabled=(
                os.environ.get(
                    "RCA_LOG_RETENTION_ENABLED", "false"
                ).strip().lower() == "true"
            ),
            log_retention_days=int(
                os.environ.get("RCA_LOG_RETENTION_DAYS", "30")
            ),
            log_retention_interval_seconds=float(
                os.environ.get(
                    "RCA_LOG_RETENTION_INTERVAL_SECONDS", "86400"
                )
            ),
            multivariate_model_path=os.environ.get("RCA_MULTIVARIATE_MODEL_PATH") or None,
        )


def _json(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), default=str)


def is_unprocessed_bucket(
    run_id: str | None,
    bucket_start: datetime,
    watermarks: Mapping[str | None, datetime],
) -> bool:
    """Per-run watermark check; a new historical run must never be skipped."""

    return run_id not in watermarks or bucket_start > watermarks[run_id]


class RCAWorker:
    def __init__(self, settings: WorkerSettings) -> None:
        if not settings.database_url:
            raise ValueError("DATABASE_URL or --database-url is required")
        if settings.lookback_buckets < settings.min_history_buckets:
            raise ValueError("lookback must be at least min_history")
        if settings.analysis_engine not in {"dowhy", "champion", "heuristic", "multivariate"}:
            raise ValueError("analysis_engine must be dowhy, champion, heuristic, or multivariate")
        if settings.log_retention_days <= 0:
            raise ValueError("Log retention days must be positive")
        if not 0 < settings.log_retention_interval_seconds < float("inf"):
            raise ValueError("Log retention interval must be positive and finite")
        if not 0 <= settings.late_data_window_seconds < float("inf"):
            raise ValueError(
                "Late data window must be non-negative and finite"
            )
        self.settings = settings
        self._stopping = False
        self._next_retention_cleanup = 0.0
        self._initialize_processing_state()

    def _initialize_processing_state(self) -> None:
        """Initialize processing state from a clean baseline."""

        settings = self.settings

        self.scorer = StreamingAnomalyScorer(
            lookback=settings.lookback_buckets,
            min_history=settings.min_history_buckets,
        )
        self.detector = IncidentDetector(
            min_consecutive=settings.min_incident_buckets,
            roles=settings.roles,
            bucket_seconds=settings.bucket_seconds,
        )
        baseline_ranker = HeuristicRootCauseRanker(roles=settings.roles)
        if settings.analysis_engine == "dowhy":
            from .dowhy_engine import DoWhyRootCauseRanker

            self.ranker = DoWhyRootCauseRanker(logger=LOGGER)
        elif settings.analysis_engine == "multivariate":
            from .multivariate_online import MultivariateRootCauseRanker

            self.ranker = MultivariateRootCauseRanker(
                settings.multivariate_model_path,
                logger=LOGGER,
                roles=settings.roles,
                reset_gap_seconds=settings.reset_gap_seconds,
            )
        elif settings.analysis_engine == "champion":
            champion = load_champion_artifact(settings.model_path, logger=LOGGER)
            self.ranker = (
                ChampionRerankingRootCauseRanker(
                    champion,
                    baseline=baseline_ranker,
                    logger=LOGGER,
                )
                if champion is not None
                else baseline_ranker
            )
        else:
            self.ranker = baseline_ranker
        LOGGER.info("Configured RCA analysis engine: %s", settings.analysis_engine)
        self._primed = False
        self._recent_anomalies: dict[str | None, list[AnomalyResult]] = defaultdict(list)
        self._recent_edges: dict[str | None, list[DependencyEdge]] = defaultdict(list)
        self._last_bucket: dict[str | None, datetime] = {}
    @staticmethod
    def _connect(database_url: str):
        try:
            import psycopg
            from psycopg.rows import dict_row
        except ImportError as exc:  # pragma: no cover - depends on deployment extra
            raise RuntimeError("PostgreSQL worker requires psycopg; install requirements-worker.txt") from exc
        return psycopg.connect(database_url, row_factory=dict_row)

    def check(self) -> None:
        with self._connect(self.settings.database_url) as connection, connection.cursor() as cursor:
            cursor.execute("SELECT 1 AS ok")
            row = cursor.fetchone()
            if not row or row["ok"] != 1:
                raise RuntimeError("database readiness check failed")

    def stop(self, *_: Any) -> None:
        self._stopping = True

    def run(self, *, once: bool = False) -> None:
        while not self._stopping:
            try:
                processed = self.run_once()
                LOGGER.info("RCA cycle complete: %d closed buckets processed", processed)
                self._maybe_cleanup_logs()
            except Exception:
                LOGGER.exception("RCA worker cycle failed")
                if once:
                    raise
            if once:
                return
            end = time.monotonic() + self.settings.poll_seconds
            while not self._stopping and time.monotonic() < end:
                time.sleep(min(0.25, end - time.monotonic()))
    def _maybe_cleanup_logs(self) -> None:
        """Perform scheduled log retention cleanup."""

        if not self.settings.log_retention_enabled:
            return

        now = time.monotonic()

        if now < self._next_retention_cleanup:
            return

        self._next_retention_cleanup = (
            now + self.settings.log_retention_interval_seconds
        )

        try:
            deleted = delete_eligible_logs(
                self.settings.database_url,
                self.settings.log_retention_days,
            )

            LOGGER.info(
                "Log retention cleanup: %d records deleted",
                deleted,
            )

        except Exception:
            LOGGER.exception("Log retention cleanup failed")

    def run_once(self) -> int:
        """Process a cycle and discard uncommitted state on failure."""

        try:
            return self._run_once_transaction()
        except Exception:
            self._initialize_processing_state()
            raise

    def _run_once_transaction(self) -> int:
        with self._connect(self.settings.database_url) as connection:
            # Keep watermark discovery and raw-data fetches on one snapshot.  Under
            # READ COMMITTED, a historical run committed between _raw_start() and
            # _fetch_raw() can be seen only through the already-selected live-data
            # window, causing its newest bucket to become a watermark that skips
            # every older bucket permanently.
            connection.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            # Avoid two replicas materializing the same interval concurrently.
            with connection.cursor() as cursor:
                cursor.execute("SELECT pg_try_advisory_xact_lock(%s) AS acquired", (0x52434131,))
                if not cursor.fetchone()["acquired"]:
                    LOGGER.info("another RCA worker owns the advisory lock")
                    return 0
            watermarks = self._watermarks(connection)
            if not self._primed:
                self._prime_history(connection)
                self._restore_open_incidents(connection)
                self._primed = True
            self._resolve_terminal_active_incidents(connection)
            cutoff = floor_time(
                datetime.now(timezone.utc)
                - timedelta(seconds=self.settings.ingest_grace_seconds),
                self.settings.bucket_seconds,
            )

            corrected = self._correct_late_buckets(
                connection, cutoff
            )

            self._reconcile_corrected_observations(
                corrected
            )

            corrected_times = {
                result.bucket.bucket_start
                for result in corrected
            }

            start = self._raw_start(connection, watermarks)
            if start is None or start >= cutoff:
                connection.commit()
                return len(corrected_times)
            spans, metrics, logs = self._fetch_raw(connection, start, cutoff)
            buckets = aggregate_feature_buckets(
                spans, metrics, logs, bucket_seconds=self.settings.bucket_seconds
            )
            edges = build_dependency_edges(spans, bucket_seconds=self.settings.bucket_seconds)
            buckets = [
                bucket
                for bucket in buckets
                if is_unprocessed_bucket(bucket.run_id, bucket.bucket_start, watermarks)
            ]
            edges = [
                edge
                for edge in edges
                if is_unprocessed_bucket(edge.run_id, edge.bucket_start, watermarks)
            ]
            for edge in edges:
                self._write_edge(connection, edge)
            edges_by_bucket: dict[
                tuple[str | None, datetime], list[DependencyEdge]
            ] = defaultdict(list)
            for edge in edges:
                edges_by_bucket[(edge.run_id, edge.bucket_start)].append(edge)
            lifecycles = self._run_lifecycles(
                connection, {bucket.run_id for bucket in buckets if bucket.run_id is not None}
            )
            processed_times: set[datetime] = set(corrected_times)
            ordered = sorted(buckets, key=lambda item: (item.run_id or "", item.bucket_start, item.entity_id))
            for (run_id, bucket_start), grouped in groupby(ordered, key=lambda item: (item.run_id, item.bucket_start)):
                current = list(grouped)
                self._handle_telemetry_gap(
                    connection, run_id, bucket_start, watermarks.get(run_id)
                )
                graph = self._dependency_graph_at(
                    run_id,
                    bucket_start,
                    edges_by_bucket.get((run_id, bucket_start), ()),
                )
                results = [self.scorer.score(bucket) for bucket in current]
                self._observe_ranker(results)
                processed_times.add(bucket_start)
                for result in results:
                    self._write_feature(connection, result)
                lifecycle = lifecycles.get(run_id)
                mode, events = self._incident_events_for_lifecycle(results, lifecycle)
                for event in events:
                    incident = event.incident
                    # Establish identity before provider caches/metadata use it.
                    if event.action == "opened":
                        self._identify_incident(incident)
                    decision = None
                    if mode == "detect" and event.action in {"opened", "updated"}:
                        decision = self.ranker.rank(
                            incident,
                            self._recent_anomalies[run_id],
                            graph,
                        )
                        selected = decision.actionable_rankings or decision.rankings
                        if selected:
                            incident.metadata["analysis_model_version"] = selected[0].model_version
                    # Providers add their provenance, assumptions, or fallback
                    # reason during ranking. Persist that completed diagnosis.
                    self._persist_incident(connection, event)
                    if decision is not None:
                        self._replace_rankings(
                            connection,
                            incident,
                            decision.rankings,
                            abstained=decision.abstained,
                            bucket_seconds=self.settings.bucket_seconds,
)
            connection.commit()
            return len(processed_times)

    def _observe_ranker(self, results: Sequence[AnomalyResult]) -> None:
        """Feed provider baseline history independently of incident lifecycle."""

        observe = getattr(self.ranker, "observe", None)
        if callable(observe):
            observe(results)

    def _reconcile_corrected_observations(
        self, results: Sequence[AnomalyResult]
    ) -> None:
        """Replace corrected observations in retained worker history."""

        replace_observation = getattr(
            self.ranker,
            "replace_historical_observation",
            None,
        )

        for result in results:
            bucket = result.bucket

            self.scorer.replace_historical_bucket(result)

            if callable(replace_observation):
                replace_observation(result)

            recent = self._recent_anomalies.get(
                bucket.run_id, []
            )

            for index, previous in enumerate(recent):
                old_bucket = previous.bucket

                if (
                    old_bucket.bucket_start == bucket.bucket_start
                    and old_bucket.entity_type == bucket.entity_type
                    and old_bucket.entity_id == bucket.entity_id
                ):
                    recent[index] = result

    def _dependency_graph_at(
        self,
        run_id: str | None,
        bucket_start: datetime,
        current_edges: Iterable[DependencyEdge],
    ) -> DirectedDependencyGraph:
        """Build a causal, rolling graph without future-bucket leakage."""

        window_start = bucket_start - timedelta(
            seconds=self.settings.lookback_buckets * self.settings.bucket_seconds
        )
        recent = [
            edge
            for edge in self._recent_edges[run_id]
            if window_start <= edge.bucket_start <= bucket_start
        ]
        recent.extend(
            edge
            for edge in current_edges
            if edge.run_id == run_id and edge.bucket_start == bucket_start
        )
        self._recent_edges[run_id] = recent
        return DirectedDependencyGraph(recent)

    def _incident_events_for_lifecycle(
        self,
        results: Sequence[AnomalyResult],
        lifecycle: RunLifecycle | None,
    ) -> tuple[str, list[IncidentEvent]]:
        """Apply lifecycle policy after feature scoring but before persistence."""

        if not results:
            return "observe", []
        run_id = results[0].bucket.run_id
        bucket_start = results[0].bucket.bucket_start
        mode = incident_processing_mode(
            run_id,
            lifecycle,
            has_active_incident=self.detector.has_active_incident(run_id),
            bucket_start=bucket_start,
        )
        if mode == "observe":
            # Warm-up data is intentionally scored and persisted so it trains
            # the rolling baseline, but it must never leak into the evidence
            # window used after fault activation.
            return mode, []
        if mode == "detect":
            recent = self._recent_anomalies[run_id]
            recent.extend(results)
            window_start = bucket_start - timedelta(
                seconds=self.settings.lookback_buckets * self.settings.bucket_seconds
            )
            self._recent_anomalies[run_id] = [
                result
                for result in recent
                if result.bucket.bucket_start >= window_start
            ]
            return mode, self.detector.update(results)
        # Recovery telemetry may close the incident, but cannot create one or
        # add unrelated late anomalies to its scope.
        return mode, self.detector.update(
            results, allow_open=False, allow_growth=False
        )

    def _run_lifecycles(
        self, connection: Any, run_ids: Iterable[str]
    ) -> dict[str, RunLifecycle]:
        ids = sorted(set(run_ids))
        if not ids:
            return {}
        with connection.cursor() as cursor:
            cursor.execute(
                """SELECT id::text AS run_id, status, ended_at,
                          (configuration ->> 'fault_started_at')::timestamptz AS fault_started_at,
                          (configuration ->> 'fault_ended_at')::timestamptz AS fault_ended_at
                   FROM experiment_runs
                   WHERE id = ANY(%s::uuid[])""",
                (ids,),
            )
            return {
                str(row["run_id"]): RunLifecycle(
                    status=str(row["status"]),
                    ended_at=row.get("ended_at"),
                    fault_started_at=row.get("fault_started_at"),
                    fault_ended_at=row.get("fault_ended_at"),
                )
                for row in cursor.fetchall()
            }

    def _resolve_terminal_active_incidents(self, connection: Any) -> None:
        active = self.detector.active_incidents
        run_ids = {incident.run_id for incident in active if incident.run_id is not None}
        lifecycles = self._run_lifecycles(connection, run_ids)
        now = datetime.now(timezone.utc)
        for incident in active:
            lifecycle = lifecycles.get(incident.run_id) if incident.run_id is not None else None
            if lifecycle is None or lifecycle.status not in TERMINAL_RUN_STATUSES:
                continue
            event = self.detector.resolve_active(
                incident.run_id, lifecycle.ended_at or now
            )
            if event is not None:
                self._persist_incident(connection, event)

    def _handle_telemetry_gap(
        self,
        connection: Any,
        run_id: str | None,
        bucket_start: datetime,
        watermark: datetime | None,
    ) -> None:
        """Start a fresh baseline after a run's telemetry stops and resumes.

        A stack restart leaves a gap and then a burst of process warm-up
        (cold caches, JIT, connection pools). Scoring it against pre-gap history
        — possibly days old after a worker restart — opens an incident on every
        component at once. Anomaly and recovery streaks are reset,
        but active incidents remain open until recovery is observed.
        """

        last = self._last_bucket.get(run_id, watermark)
        self._last_bucket[run_id] = bucket_start
        if last is None:
            return
        gap = (bucket_start - last).total_seconds()
        if gap <= self.settings.reset_gap_seconds:
            return
        LOGGER.info(
            "telemetry gap of %.0fs for run %s; resetting its baseline", gap, run_id
        )
        self.scorer.reset_run(run_id)
        if self.settings.analysis_engine == "multivariate":
            self.ranker.reset_run(run_id)
        self._recent_anomalies.pop(run_id, None)
        self._recent_edges.pop(run_id, None)
        self.detector.reset_streaks(run_id)

    def _restore_open_incidents(self, connection: Any) -> None:
        """Adopt incidents a previous worker process left open.

        The detector is in memory, so without this every worker restart orphans
        open incidents permanently. The newest open incident per run is
        re-adopted and can recover normally; any older ones for the same run
        are closed at the last telemetry bucket before their successor began.
        """

        with connection.cursor() as cursor:
            cursor.execute(
                """SELECT id::text AS id, run_id::text AS run_id, status, started_at,
                          detected_at, ended_at, severity, summary, trigger_entity,
                          max_anomaly, affected_entities, metadata
                   FROM incidents WHERE status = 'open'
                   ORDER BY run_id NULLS FIRST, started_at"""
            )
            rows = cursor.fetchall()
        by_run: dict[str | None, list[Incident]] = defaultdict(list)
        for row in rows:
            by_run[row.get("run_id")].append(
                Incident(
                    started_at=row["started_at"],
                    detected_at=row["detected_at"],
                    trigger_entity=row["trigger_entity"],
                    affected_entities=sorted(row.get("affected_entities") or []),
                    max_anomaly=float(row.get("max_anomaly") or 0.0),
                    severity=row["severity"],
                    run_id=row.get("run_id"),
                    id=row["id"],
                    status=row["status"],
                    summary=row.get("summary") or "",
                    metadata=dict(row.get("metadata") or {}),
                )
            )
        for run_id, incidents in by_run.items():
            *superseded, newest = incidents
            for incident, successor in zip(superseded, [*superseded[1:], newest]):
                with connection.cursor() as cursor:
                    cursor.execute(
                        """SELECT MAX(bucket_start) AS last_bucket FROM feature_buckets
                           WHERE run_id IS NOT DISTINCT FROM %s
                             AND bucket_start >= %s AND bucket_start < %s""",
                        (run_id, incident.started_at, successor.started_at),
                    )
                    last_bucket = (cursor.fetchone() or {}).get("last_bucket")
                incident.status = "resolved"
                incident.ended_at = (
                    last_bucket + timedelta(seconds=self.settings.bucket_seconds)
                    if last_bucket
                    else successor.started_at
                )
                incident.metadata["resolution"] = "superseded_after_worker_restart"
                self._persist_incident(connection, IncidentEvent("resolved", incident))
            self.detector.restore(newest)
            LOGGER.info("re-adopted open incident %s for run %s", newest.id, run_id)

    def _watermarks(self, connection: Any) -> dict[str | None, datetime]:
        with connection.cursor() as cursor:
            cursor.execute("SELECT run_id, MAX(bucket_start) AS watermark FROM feature_buckets GROUP BY run_id")
            return {
                str(row["run_id"]) if row.get("run_id") else None: row["watermark"]
                for row in cursor.fetchall()
            }

    def _late_log_buckets(
        self, connection: Any, cutoff: datetime
    ) -> set[tuple[str | None, datetime]]:
        """Find historical buckets with newly available raw logs."""

        if self.settings.late_data_window_seconds == 0:
            return set()

        earliest = floor_time(
            cutoff - timedelta(
                seconds=self.settings.late_data_window_seconds
            ),
            self.settings.bucket_seconds,
        )

        query = """
            WITH watermarks AS (
                SELECT run_id, MAX(bucket_start) AS watermark
                FROM feature_buckets
                GROUP BY run_id
            ),
            raw_counts AS (
                SELECT
                    l.run_id,
                    COALESCE(
                        NULLIF(l.service_name, ''),
                        'unknown'
                    ) AS entity_id,
                    date_bin(
                        %s,
                        COALESCE(l.time_unix, l.observed_time),
                        TIMESTAMPTZ '1970-01-01 00:00:00+00'
                    ) AS bucket_start,
                    COUNT(*) AS log_count
                FROM log_records l
                WHERE COALESCE(
                    l.time_unix, l.observed_time
                ) >= %s
                AND COALESCE(
                    l.time_unix, l.observed_time
                ) < %s
                GROUP BY 1, 2, 3
            )
            SELECT DISTINCT r.run_id, r.bucket_start
            FROM raw_counts r
            JOIN watermarks w
              ON w.run_id IS NOT DISTINCT FROM r.run_id
            LEFT JOIN feature_buckets f
              ON f.run_id IS NOT DISTINCT FROM r.run_id
             AND f.bucket_start = r.bucket_start
             AND f.entity_type = 'service'
             AND f.entity_id = r.entity_id
            WHERE r.bucket_start <= w.watermark
              AND r.log_count > COALESCE(
                  (f.features->>'log_count')::double precision,
                  f.log_error_count,
                  0
              )
        """

        step = timedelta(
            seconds=self.settings.bucket_seconds
        )

        with connection.cursor() as cursor:
            cursor.execute(
                query,
                (step, earliest, cutoff),
            )

            return {
                (
                    str(row["run_id"])
                    if row.get("run_id") else None,
                    row["bucket_start"],
                )
                for row in cursor.fetchall()
            }

    def _rebuild_late_bucket(
        self,
        connection: Any,
        run_id: str | None,
        bucket_start: datetime,
    ) -> list[FeatureBucket]:
        """Recalculate features using all telemetry in a historical bucket."""

        bucket_end = bucket_start + timedelta(
            seconds=self.settings.bucket_seconds
        )

        spans, metrics, logs = self._fetch_raw(
            connection,
            bucket_start,
            bucket_end,
        )

        buckets = aggregate_feature_buckets(
            spans,
            metrics,
            logs,
            bucket_seconds=self.settings.bucket_seconds,
        )

        rebuilt = [
            bucket
            for bucket in buckets
            if bucket.run_id == run_id
            and bucket.bucket_start == bucket_start
        ]

        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT entity_type, entity_id,
                    features, log_error_count, missingness
                FROM feature_buckets
                WHERE run_id IS NOT DISTINCT FROM %s
                  AND bucket_start = %s
                """,
                (run_id, bucket_start),
            )

            existing = {
                (row["entity_type"], row["entity_id"]): row
                for row in cursor.fetchall()
            }

        safe_buckets = []

        for bucket in rebuilt:
            previous = existing.get(
                (bucket.entity_type, bucket.entity_id)
            )

            if previous is not None:
                features = previous["features"] or {}

                previous_count = float(
                    features.get(
                        "log_count",
                        previous["log_error_count"] or 0,
                    )
                )

                previous_errors = float(
                    previous["log_error_count"] or 0
                )

                if (
                    bucket.value("log_count") < previous_count
                    or bucket.value("log_error_count") < previous_errors
                ):
                    LOGGER.warning(
                        "Skipping incomplete historical reconstruction "
                        "for run %s, entity %s, bucket %s",
                        run_id,
                        bucket.entity_id,
                        bucket_start,
                    )
                    continue

            if previous is not None:
                previous_features = dict(
                    previous["features"] or {}
                )

                previous_features["log_count"] = (
                    bucket.value("log_count")
                )

                previous_features["log_error_count"] = (
                    bucket.value("log_error_count")
                )

                bucket = replace(
                    bucket,
                    features=previous_features,
                    missingness={
                        **dict(previous["missingness"] or {}),
                        "log": bucket.missingness["log"],
                    },
                )

            safe_buckets.append(bucket)

        return safe_buckets


    def _score_historical_bucket(
        self,
        connection: Any,
        bucket: FeatureBucket,
    ) -> AnomalyResult:
        """Score a corrected bucket against earlier observations."""

        query = """
            SELECT bucket_start, features, missingness, anomaly_score
            FROM feature_buckets
            WHERE run_id IS NOT DISTINCT FROM %s
              AND entity_type = %s
              AND entity_id = %s
              AND bucket_start < %s
            ORDER BY bucket_start DESC
            LIMIT %s
        """

        with connection.cursor() as cursor:
            cursor.execute(
                query,
                (
                    bucket.run_id,
                    bucket.entity_type,
                    bucket.entity_id,
                    bucket.bucket_start,
                    self.settings.lookback_buckets,
                ),
            )
            rows = cursor.fetchall()

        with connection.cursor() as cursor:
            cursor.execute(
                """
                WITH timeline AS (
                    SELECT DISTINCT bucket_start
                    FROM feature_buckets
                    WHERE run_id IS NOT DISTINCT FROM %s
                      AND bucket_start < %s

                    UNION

                    SELECT %s::timestamptz
                ),
                gaps AS (
                    SELECT bucket_start,
                           LAG(bucket_start) OVER (
                               ORDER BY bucket_start
                           ) AS previous_start
                    FROM timeline
                )
                SELECT MAX(bucket_start) AS reset_boundary
                FROM gaps
                WHERE bucket_start - previous_start > %s
                """,
                (
                    bucket.run_id,
                    bucket.bucket_start,
                    bucket.bucket_start,
                    timedelta(
                        seconds=self.settings.reset_gap_seconds
                    ),
                ),
            )

            boundary = cursor.fetchone()["reset_boundary"]

        if boundary is not None:
            rows = [
                row for row in rows
                if row["bucket_start"] >= boundary
            ]

        history = []

        for row in reversed(rows):
            history.append(
                FeatureBucket(
                    bucket_start=row["bucket_start"],
                    bucket_end=row["bucket_start"] + timedelta(
                        seconds=self.settings.bucket_seconds
                    ),
                    entity_type=bucket.entity_type,
                    entity_id=bucket.entity_id,
                    run_id=bucket.run_id,
                    features=dict(row["features"] or {}),
                    missingness=dict(row["missingness"] or {}),
                )
            )

        previous_score = (
            float(rows[0]["anomaly_score"])
            if rows and rows[0]["anomaly_score"] is not None
            else 0.0
        )

        return score_feature_bucket(
            bucket,
            history,
            min_history=self.settings.min_history_buckets,
            previous_score=previous_score,
        )

    def _subsequent_feature_buckets(
        self,
        connection: Any,
        bucket: FeatureBucket,
    ) -> list[FeatureBucket]:
        """Retrieve later observations for the affected entity."""

        query = """
            SELECT bucket_start, features, missingness
            FROM feature_buckets
            WHERE run_id IS NOT DISTINCT FROM %s
              AND entity_type = %s
              AND entity_id = %s
              AND bucket_start > %s
            ORDER BY bucket_start ASC
        """

        with connection.cursor() as cursor:
            cursor.execute(
                query,
                (
                    bucket.run_id,
                    bucket.entity_type,
                    bucket.entity_id,
                    bucket.bucket_start,
                ),
            )
            rows = cursor.fetchall()

        subsequent = []

        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT DISTINCT bucket_start
                FROM feature_buckets
                WHERE run_id IS NOT DISTINCT FROM %s
                  AND bucket_start > %s
                ORDER BY bucket_start
                """,
                (bucket.run_id, bucket.bucket_start),
            )
            run_times = cursor.fetchall()

        previous_start = bucket.bucket_start
        reset_boundary = None

        for row in run_times:
            start = row["bucket_start"]

            if (
                start - previous_start
            ).total_seconds() > self.settings.reset_gap_seconds:
                reset_boundary = start
                break

            previous_start = start

        for row in rows:
            start = row["bucket_start"]

            if reset_boundary is not None and start >= reset_boundary:
                break

            subsequent.append(
                FeatureBucket(
                    bucket_start=start,
                    bucket_end=start + timedelta(
                        seconds=self.settings.bucket_seconds
                    ),
                    entity_type=bucket.entity_type,
                    entity_id=bucket.entity_id,
                    run_id=bucket.run_id,
                    features=dict(row["features"] or {}),
                    missingness=dict(row["missingness"] or {}),
                )
            )

        return subsequent


    def _correct_late_buckets(
        self,
        connection: Any,
        cutoff: datetime,
    ) -> list[AnomalyResult]:
        """Recalculate and persist affected historical buckets."""

        affected = self._late_log_buckets(connection, cutoff)
        corrected = []

        for run_id, bucket_start in sorted(
            affected,
            key=lambda item: (item[0] or "", item[1]),
        ):
            buckets = self._rebuild_late_bucket(
                connection,
                run_id,
                bucket_start,
            )

            for bucket in buckets:
                result = self._score_historical_bucket(
                    connection,
                    bucket,
                )

                self._write_feature(connection, result)
                corrected.append(result)
                for later_bucket in self._subsequent_feature_buckets(
                    connection, bucket
                ):
                    later_result = self._score_historical_bucket(
                        connection, later_bucket
                    )

                    self._write_feature(
                        connection, later_result
                    )

                    corrected.append(later_result)

        if corrected:
            LOGGER.info(
                "Late telemetry correction: %d feature buckets updated",
                len(corrected),
            )

        return corrected

    def _raw_start(
        self, connection: Any, watermarks: Mapping[str | None, datetime]
    ) -> datetime | None:
        query = """
            WITH watermarks AS (
              SELECT run_id, MAX(bucket_start) AS watermark
              FROM feature_buckets GROUP BY run_id
            )
            SELECT MIN(next_ts) AS start_at FROM (
              SELECT MIN(s.end_time) AS next_ts
              FROM spans s LEFT JOIN watermarks w ON w.run_id IS NOT DISTINCT FROM s.run_id
              WHERE w.watermark IS NULL OR s.end_time >= w.watermark + %s
              UNION ALL
              SELECT MIN(COALESCE(m.time_unix, m.observed_at))
              FROM metric_points m LEFT JOIN watermarks w ON w.run_id IS NOT DISTINCT FROM m.run_id
              WHERE w.watermark IS NULL OR COALESCE(m.time_unix, m.observed_at) >= w.watermark + %s
              UNION ALL
              SELECT MIN(COALESCE(l.time_unix, l.observed_time))
              FROM log_records l LEFT JOIN watermarks w ON w.run_id IS NOT DISTINCT FROM l.run_id
              WHERE w.watermark IS NULL OR COALESCE(l.time_unix, l.observed_time) >= w.watermark + %s
            ) starts
        """
        step = timedelta(seconds=self.settings.bucket_seconds)
        with connection.cursor() as cursor:
            cursor.execute(query, (step, step, step))
            value = cursor.fetchone()["start_at"]
        return floor_time(value, self.settings.bucket_seconds) if value else None

    def _prime_history(self, connection: Any) -> None:
        query = """
            WITH ranked AS (
              SELECT bucket_start, entity_type, entity_id, run_id,
                   request_count, error_count, error_rate,
                   latency_ms_p50, latency_ms_p95, latency_ms_p99,
                   cpu_percent, memory_bytes, log_error_count,
                   features, missingness, anomaly_score, onset_score,
                   ROW_NUMBER() OVER (
                     PARTITION BY run_id, entity_type, entity_id ORDER BY bucket_start DESC
                   ) AS history_rank
              FROM feature_buckets
            )
            SELECT * FROM ranked WHERE history_rank <= %s
            ORDER BY run_id NULLS FIRST, bucket_start, entity_id
        """
        with connection.cursor() as cursor:
            history_limit = max(self.settings.lookback_buckets, 300) if (
                self.settings.analysis_engine in {"dowhy", "multivariate"}
            ) else self.settings.lookback_buckets
            cursor.execute(query, (history_limit,))
            for row in cursor.fetchall():
                features = dict(row.get("features") or {})
                for name in (
                    "request_count", "error_count", "error_rate", "latency_ms_p50",
                    "latency_ms_p95", "latency_ms_p99", "cpu_percent", "memory_bytes",
                    "log_error_count",
                ):
                    if row.get(name) is not None:
                        features[name] = float(row[name])
                bucket = FeatureBucket(
                    bucket_start=row["bucket_start"],
                    bucket_end=row["bucket_start"] + timedelta(seconds=self.settings.bucket_seconds),
                    entity_type=row["entity_type"],
                    entity_id=row["entity_id"],
                    run_id=str(row["run_id"]) if row.get("run_id") else None,
                    features=features,
                    missingness=dict(row.get("missingness") or {}),
                )
                result = self.scorer.score(bucket)
                # Scorer priming starts cold; preserve previously observed
                # anomaly scores when deciding what can fit a healthy baseline.
                observed = replace(
                    result,
                    score=float(row.get("anomaly_score", result.score)),
                    onset_score=float(row.get("onset_score", result.onset_score)),
                )
                self._observe_ranker([observed])

    def _fetch_raw(
        self, connection: Any, start: datetime, cutoff: datetime
    ) -> tuple[list[Mapping[str, Any]], list[Mapping[str, Any]], list[Mapping[str, Any]]]:
        with connection.cursor() as cursor:
            cursor.execute(
                """SELECT trace_id,span_id,parent_span_id,service_name,operation_name,span_kind,
                          start_time,end_time,duration_ms,status_code,attributes,resource_attributes,
                          run_id,observed_at
                   FROM spans WHERE end_time >= %s AND end_time < %s""",
                (start, cutoff),
            )
            spans = cursor.fetchall()
            cursor.execute(
                """SELECT service_name,metric_name,metric_type,time_unix,value,count,sum,min,max,
                          raw #>> '{metric,unit}' AS metric_unit,
                          attributes,resource_attributes,run_id,observed_at
                   FROM metric_points
                   WHERE COALESCE(time_unix, observed_at) >= %s
                     AND COALESCE(time_unix, observed_at) < %s""",
                (start, cutoff),
            )
            metrics = cursor.fetchall()
            cursor.execute(
                """SELECT service_name,time_unix,observed_time,severity_number,severity_text,body,
                          trace_id,span_id,attributes,resource_attributes,run_id
                   FROM log_records
                   WHERE COALESCE(time_unix, observed_time) >= %s
                     AND COALESCE(time_unix, observed_time) < %s""",
                (start, cutoff),
            )
            logs = cursor.fetchall()
        return list(spans), list(metrics), list(logs)

    def _write_edge(self, connection: Any, edge: Any) -> None:
        with connection.cursor() as cursor:
            cursor.execute(
                """DELETE FROM dependency_edges
                   WHERE bucket_start=%s AND source_service=%s AND target_service=%s
                     AND protocol=%s AND run_id IS NOT DISTINCT FROM %s""",
                (edge.bucket_start, edge.source, edge.target, edge.protocol, edge.run_id),
            )
            cursor.execute(
                """INSERT INTO dependency_edges
                   (bucket_start,source_service,target_service,protocol,request_count,error_count,
                    error_rate,latency_ms_p50,latency_ms_p95,latency_ms_p99,run_id,attributes)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)""",
                (
                    edge.bucket_start, edge.source, edge.target, edge.protocol, edge.request_count,
                    edge.error_count, edge.error_rate, edge.latency_ms_p50, edge.latency_ms_p95,
                    edge.latency_ms_p99, edge.run_id, _json(edge.attributes),
                ),
            )

    def _write_feature(self, connection: Any, result: AnomalyResult) -> None:
        bucket = result.bucket
        with connection.cursor() as cursor:
            cursor.execute(
                """DELETE FROM feature_buckets
                   WHERE bucket_start=%s AND entity_type=%s AND entity_id=%s
                     AND run_id IS NOT DISTINCT FROM %s""",
                (bucket.bucket_start, bucket.entity_type, bucket.entity_id, bucket.run_id),
            )
            cursor.execute(
                """INSERT INTO feature_buckets
                   (bucket_start,entity_type,entity_id,run_id,request_count,error_count,error_rate,
                    latency_ms_p50,latency_ms_p95,latency_ms_p99,cpu_percent,memory_bytes,
                    log_error_count,anomaly_score,onset_score,features,missingness)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s::jsonb)""",
                (
                    bucket.bucket_start, bucket.entity_type, bucket.entity_id, bucket.run_id,
                    bucket.value("request_count"), bucket.value("error_count"), bucket.value("error_rate"),
                    bucket.value("latency_ms_p50"), bucket.value("latency_ms_p95"),
                    bucket.value("latency_ms_p99"), bucket.value("cpu_percent"),
                    bucket.value("memory_bytes"), bucket.value("log_error_count"), result.score,
                    result.onset_score, _json(bucket.features), _json(bucket.missingness),
                ),
            )

    @staticmethod
    def _identify_incident(incident: Incident) -> None:
        # A replay/restart must identify the same incident, not generate duplicates.
        # Normalize to UTC so an incident re-read from PostgreSQL (whose session
        # time zone may differ) maps back to the identical row.
        started = incident.started_at.astimezone(timezone.utc).isoformat()
        incident.id = str(uuid5(NAMESPACE_URL, f"rca:{incident.run_id}:{started}:{incident.trigger_entity}"))

    def _persist_incident(self, connection: Any, event: IncidentEvent) -> Incident:
        incident = event.incident
        if event.action == "opened":
            # Every later event keeps the id the incident was opened or
            # restored with: re-deriving it would aim at a different row
            # whenever the stored id came from another release or time zone.
            self._identify_incident(incident)
        with connection.cursor() as cursor:
            cursor.execute(
                """INSERT INTO incidents
                   (id,run_id,status,started_at,detected_at,ended_at,severity,summary,trigger_entity,
                    max_anomaly,affected_entities,model_version,metadata)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)
                   ON CONFLICT (id) DO UPDATE SET
                     run_id=EXCLUDED.run_id, status=EXCLUDED.status, ended_at=EXCLUDED.ended_at, severity=EXCLUDED.severity,
                     summary=EXCLUDED.summary, max_anomaly=EXCLUDED.max_anomaly,
                     affected_entities=EXCLUDED.affected_entities,
                     model_version=EXCLUDED.model_version, metadata=EXCLUDED.metadata""",
                (
                    incident.id, incident.run_id, incident.status, incident.started_at, incident.detected_at,
                    incident.ended_at, incident.severity, incident.summary, incident.trigger_entity,
                    incident.max_anomaly, incident.affected_entities,
                    incident.metadata.get("analysis_model_version"),
                    _json({**incident.metadata, "run_id": incident.run_id}),
                ),
            )
        return incident

    def _replace_rankings(
        self,
        connection: Any,
        incident: Incident,
        rankings: Iterable[CandidateRanking],
        *,
        abstained: bool = False,
        bucket_seconds: int = 10,
    ) -> None:
        with connection.cursor() as cursor:
            cursor.execute("DELETE FROM evidence_items WHERE incident_id=%s", (incident.id,))
            cursor.execute("DELETE FROM candidate_rankings WHERE incident_id=%s", (incident.id,))
            inserted: list[tuple[CandidateRanking, int]] = []
            for ranking in rankings:
                if ranking.model_version.startswith(("dowhy-gcm-", "multivariate-")):
                    # External attributions are not heuristic candidate scores
                    # and must not masquerade as supervised-ranker features.
                    online_features = {}
                else:
                    online_features = dict(ranking.online_features) or dict(
                        online_candidate_record(incident, ranking)["features"]
                    )
                cursor.execute(
                    """INSERT INTO candidate_rankings
                       (incident_id,rank,entity_type,entity_id,score,probability,fault_class,confidence,
                        evidence_summary,model_version,online_features,created_at)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,NOW()) RETURNING id""",
                    (
                        incident.id, ranking.rank, ranking.entity_type, ranking.entity_id,
                        ranking.score, ranking.probability, ranking.fault_class, ranking.confidence,
                        ranking.evidence_summary, ranking.model_version, _json(online_features),
                    ),
                )
                candidate_id = cursor.fetchone()["id"]
                inserted.append((ranking, candidate_id))
                for evidence in ranking.evidence:
                    cursor.execute(
                        """INSERT INTO evidence_items
                           (incident_id,candidate_id,evidence_type,entity_id,occurred_at,signal_name,
                            value,baseline,contribution,details)
                           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)""",
                        (
                            incident.id, candidate_id, evidence.evidence_type, evidence.entity_id,
                            evidence.occurred_at, evidence.signal_name,
                            evidence.value if isinstance(evidence.value, (int, float)) else None,
                            evidence.baseline if isinstance(evidence.baseline, (int, float)) else None,
                            evidence.contribution, _json(evidence.details),
                        ),
                    )
            self._write_recommendation(
                cursor, incident, inserted, abstained=abstained, bucket_seconds=bucket_seconds,
            )

    @staticmethod
    def _write_recommendation(
        cursor: Any,
        incident: Incident,
        inserted: Sequence[tuple[CandidateRanking, int]],
        *,
        abstained: bool = False,
        bucket_seconds: int = 10,
    ) -> None:
        # The read model supplies incident-level guidance from the abstention row.
        if abstained or any(
            ranking.entity_type == "system" and ranking.entity_id == "inconclusive"
            for ranking, _ in inserted
        ):
            return
        if not inserted:
            return
        ranking, candidate_id = min(inserted, key=lambda item: item[0].rank)
        runbook_entity_type = "edge" if ranking.entity_type == "dependency_edge" else ranking.entity_type
        fault_classes = matching_fault_classes(ranking)
        observation = None
        window = timedelta(seconds=bucket_seconds)
        if fault_classes[0] == "service_latency" and not ranking.model_version.startswith("dowhy-gcm-"):
            latency = latency_anomaly(ranking, frozenset({"latency_ms_p95"}))
            if latency is not None:
                # Only recent histogram intervals can put a collection action near
                # the latency anomaly. A cumulative maximum may be from hours ago.
                cursor.execute(
                    """SELECT time_unix, max AS value FROM metric_points
                       WHERE service_name=%s AND metric_name='jvm.gc.duration'
                         AND run_id IS NOT DISTINCT FROM %s AND time_unix >= %s
                         AND time_unix < %s AND start_time >= %s
                         AND metric_type IN ('histogram', 'exponential_histogram') AND count > 0
                         AND raw #>> '{metric,unit}' = 's' AND max >= 0.1
                         AND max <= EXTRACT(EPOCH FROM time_unix - start_time)
                       ORDER BY max DESC, time_unix DESC, id LIMIT 1""",
                    (ranking.entity_id, incident.run_id, latency.occurred_at,
                     latency.occurred_at + window, max(incident.started_at, latency.occurred_at - window)),
                )
                observation = cursor.fetchone()
                if observation:
                    fault_classes = ("garbage_collection_pause", *fault_classes)
                    signal = "jvm.gc.duration"
                    observation_summary = "Maximum measured JVM collection duration in seconds"
                    observed = f"A {observation['value']:.3g} s JVM collection action was observed near the p95 anomaly."
        elif ranking.entity_type == "database" and ranking.fault_class == "database_lock":
            latency = latency_anomaly(ranking)
            if latency is not None:
                cursor.execute(
                    """SELECT time_unix, NULL::double precision AS value FROM log_records
                       WHERE service_name=%s AND run_id IS NOT DISTINCT FROM %s
                         AND time_unix >= %s AND time_unix < %s
                         AND raw->>'event_name' = 'db.server.query_sample'
                         AND attributes->>'db.system.name' = 'postgresql'
                         AND attributes->>'postgresql.wait_event_type' = 'Lock'
                       ORDER BY time_unix DESC, id DESC LIMIT 1""",
                    (ranking.entity_id, incident.run_id, latency.occurred_at, latency.occurred_at + window),
                )
                observation = cursor.fetchone()
                if observation:
                    fault_classes = ("database_lock", *fault_classes)
                    signal = "postgresql.wait_event_type"
                    observation_summary = "PostgreSQL query sample reported a lock wait"
                    observed = f"{observation_summary} in the latency anomaly window."
        cursor.execute(
            """SELECT id, title, entity_type, fault_class FROM runbooks
               WHERE enabled AND fault_class = ANY(%s::text[]) AND entity_type IN (%s, 'any')
               ORDER BY array_position(%s::text[], fault_class), entity_type = %s DESC,
                        version DESC, runbook_key
               LIMIT 1""",
            (list(fault_classes), runbook_entity_type, list(fault_classes), runbook_entity_type),
        )
        runbook = cursor.fetchone()
        if not runbook:
            return
        if ranking.model_version.startswith("dowhy-gcm-"):
            measure = f"attribution score={ranking.score:.3f} (not a probability)"
        elif ranking.model_version.startswith("multivariate-"):
            measure = f"diagnosis relevance={ranking.score:.3f} (not a probability)"
        elif ranking.probability is None:
            measure = f"ranking score={ranking.score:.3f}"
        else:
            measure = f"probability={ranking.probability:.3f}"
        rationale = (
            f"Selected {runbook['title']} for rank-{ranking.rank} {ranking.entity_type} "
            f"{ranking.entity_id}; class={ranking.fault_class}, {measure}."
        )
        if observation and runbook["fault_class"] == fault_classes[0]:
            rationale += f" {observed}"
            cursor.execute(
                """INSERT INTO evidence_items
                   (incident_id,candidate_id,evidence_type,entity_id,occurred_at,signal_name,
                    value,summary)
                   VALUES (%s,%s,'signal_observation',%s,%s,%s,%s,%s)""",
                (incident.id, candidate_id, ranking.entity_id, observation["time_unix"], signal,
                 observation["value"], observation_summary),
            )
        cursor.execute(
            """INSERT INTO recommendations
               (incident_id,candidate_id,runbook_id,compatibility_score,rationale)
               VALUES (%s,%s,%s,%s,%s)
               ON CONFLICT (incident_id,candidate_id,runbook_id) DO UPDATE SET
                 compatibility_score=EXCLUDED.compatibility_score,
                 rationale=EXCLUDED.rationale,
                 created_at=NOW()""",
            (incident.id, candidate_id, runbook["id"], ranking.probability, rationale),
        )


def main(argv: Sequence[str] | None = None) -> int:
    defaults = WorkerSettings.from_env()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database-url", default=defaults.database_url)
    parser.add_argument("--poll-seconds", type=float, default=defaults.poll_seconds)
    parser.add_argument("--bucket-seconds", type=int, default=defaults.bucket_seconds)
    parser.add_argument("--lookback-buckets", type=int, default=defaults.lookback_buckets)
    parser.add_argument("--min-history-buckets", type=int, default=defaults.min_history_buckets)
    parser.add_argument("--min-incident-buckets", type=int, default=defaults.min_incident_buckets)
    parser.add_argument("--model-path", default=defaults.model_path)
    parser.add_argument("--multivariate-model-path", default=defaults.multivariate_model_path)
    parser.add_argument(
        "--analysis-engine", choices=("dowhy", "champion", "heuristic", "multivariate"),
        default=defaults.analysis_engine,
    )
    parser.add_argument("--once", action="store_true", default=os.environ.get("RCA_ONCE") == "1")
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--log-level", default=os.environ.get("LOG_LEVEL", "INFO"))
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    worker = RCAWorker(
        replace(
            defaults,
            database_url=args.database_url,
            poll_seconds=args.poll_seconds,
            bucket_seconds=args.bucket_seconds,
            lookback_buckets=args.lookback_buckets,
            min_history_buckets=args.min_history_buckets,
            min_incident_buckets=args.min_incident_buckets,
            model_path=args.model_path,
            analysis_engine=args.analysis_engine,
            multivariate_model_path=args.multivariate_model_path,
        )
    )
    if args.check:
        worker.check()
        return 0
    signal.signal(signal.SIGTERM, worker.stop)
    signal.signal(signal.SIGINT, worker.stop)
    worker.run(once=args.once)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
