# Final runbook improvements

This change covers the runbook expansion in [Issue #8](https://github.com/ai-debugging-capstone/ai-distributed-debugger/issues/8) and the inconclusive diagnosis guidance in [Issue #5, item 5](https://github.com/ai-debugging-capstone/ai-distributed-debugger/issues/5).

## Previous behavior

The original catalog contained six runbooks. The worker matched the leading
candidate by fault class. It preferred a compatible entity type but could still
return an incompatible row. DoWhy used the `service_error` label for latency
attributions, so a pure slowdown could display service error-rate instructions.
The ranker already suppressed cause-specific recommendations when it abstained,
leaving the recommendation panel empty even though the suspects remained visible.

## Selection and display

The catalog now has 14 entries. Six new runbooks cover specific observations.
Their remediation steps require the operator to verify the suspected mechanism
first. TraceLens displays guidance and never executes it.

| Runbook | Evidence required |
| --- | --- |
| Elevated service latency | A service span latency anomaly with a robust z-score of at least 3.5, or a positive DoWhy contribution with service p95 above its healthy baseline. A strong error signal keeps the existing heuristic service-error runbook. |
| High CPU utilization | CPU telemetry above its baseline with a robust z-score of at least 3.5 and reported utilization from 85% to 100%. The operator verifies the effective quota and throttling. |
| Memory growth and a possible leak | Usage at least 25% above a positive baseline with a robust z-score of at least 3.5. Retained growth after collections at comparable load is a diagnostic check. |
| Garbage collection near latency spikes | For a heuristic service p95 anomaly, a same-service, same-run `jvm.gc.duration` histogram reports a recent maximum duration of at least 100 ms. The interval must be near the latency observation, within the incident. Runtime logs are needed to verify a pause. [OpenTelemetry JVM metric convention](https://opentelemetry.io/docs/specs/semconv/runtime/jvm-metrics/#metric-jvmgcduration) |
| Failing cache connection | A ranked failing dependency edge has recorded failed calls and a recognized Redis, Valkey, or Memcached protocol or endpoint. |
| Slow dependency responses | DoWhy reports a positive attribution, the contributing component's p95 exceeds its own healthy baseline, and the modeled path links the component to a caller. |

The worker starts with the leading candidate and selects an enabled runbook for
the matching entity type or `any`. When evidence or a catalog entry is missing,
it tries an eligible legacy runbook and then the general diagnostic fallback.
Direct failed calls support the dependency runbook and measured queue lag
supports the queue runbook. A heuristic database-latency lead can receive the
lock runbook when an OTLP `db.server.query_sample` from the same service, run,
and anomalous bucket reports `postgresql.wait_event_type=Lock`. Resource
guidance uses current CPU or memory readings. Histogram totals, cumulative
counters, and unsupported units cannot supply those readings. The ranking and
confidence algorithms are unchanged. DoWhy compatibility scores remain null
and the signed attribution is displayed as a raw score.
[PostgreSQL receiver event attributes](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/v0.160.0/receiver/postgresqlreceiver/documentation.md#dbserverquery_sample)

The API keeps the existing endpoint and adds `kind` to each item.
`candidate_runbook` identifies guidance linked to the ranked lead.
`inconclusive_investigation` identifies the diagnostic steps derived from the
stored abstention result. The latter includes the abstention reason in
`rationale`, a null candidate and compatibility score, and empty remediation,
verification, and rollback arrays. PostgreSQL exposes the same guidance to
Grafana. The Incident Brief shows **Inconclusive diagnosis** in the headline
and **Inconclusive · investigate** in the guidance panel. Ranked leads remain
visible as unconfirmed, with no highlighted top suspect or suspect-specific
headline metrics. Existing abstained incidents receive this guidance immediately
after migration.

## Upgrade an existing deployment

Fresh PostgreSQL volumes apply `db/init/*.sql` automatically during database
initialization. With an existing volume, run the following from the repository
root before starting the updated API and dashboard. The database should already
have migrations `001` through `005`.

```powershell
docker compose up -d rca-db
# Wait for docker compose ps rca-db to report healthy.
docker compose exec -T rca-db sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -f /docker-entrypoint-initdb.d/006_expanded_runbooks.sql'
docker compose up -d --build rca-api rca-worker grafana
```

The migration adds catalog rows and the shared `v_incident_guidance` view in
one transaction. Reapplying it preserves runbook IDs, local catalog edits, and
existing telemetry, incidents, recommendations, and experiment records. Past
candidate runbooks retain their stored selection. For a standalone PostgreSQL
deployment, apply the same file with `psql -v ON_ERROR_STOP=1 -f` against the
intended application database. The upgrade requires no volume resets.

## Tests and verified results

On December 7, 2026, the full suite ran with Python 3.13, the pinned DoWhy 0.14,
and a dedicated PostgreSQL 17.6 container on localhost port `55433`, following
the fixture and isolation procedure in [TESTING.md](TESTING.md).

| Group | Passed | Failed | Skipped |
| --- | ---: | ---: | ---: |
| Unit and in-memory component tests | 305 | 0 | 0 |
| PostgreSQL integration tests | 38 | 0 | 0 |
| Full suite | 343 | 0 | 0 |

Results are in `tmp/final-runbook-review.xml`. The suite exercised all 14
catalog entries, evidence and entity mismatches, fallback, advisory phases,
and abstention in the API and Grafana SQL. A separate browser check rendered
the advisory runbook and inconclusive guidance in Grafana 11.5.2. The suite also
ran the synthetic latency fixture from ingestion through the actual DoWhy
worker and found `payment` with `slow-dependency-v1` and a null probability.
The upgrade test applied `006` twice to a database seeded at `005`, with
existing telemetry, experiment data, and a recommendation. The suite emitted
one Starlette TestClient deprecation warning.

The offline and live `dowhy_smoke.py` commands also passed. The live run used
a temporary loopback API and worker with the dedicated test PostgreSQL server.
It returned `slow-dependency-v1` for `payment`. The reports are in
`tmp/final-runbook-dowhy-offline.json` and `tmp/final-runbook-dowhy-live.json`.

## M8 demonstration

1. Apply the upgrade or start a fresh stack. Use the default `dowhy` engine.
2. Run the existing deterministic latency fixture from the repository root.

   ```powershell
   .\.venv\Scripts\python.exe scripts/dowhy_smoke.py --api-url http://localhost:8000 --output tmp/m8-dowhy-runbook.json
   ```

3. Open the [Incident Brief](http://localhost:3000/d/rca-overview) and select
   the incident ID printed by the smoke check. Show `payment` as the leading
   latency contributor, its raw attribution and unavailable probability, and
   **Investigate slow dependency responses** in the guidance panel. Open the
   trace waterfall to compare caller and dependency spans.
4. For the inconclusive example, find an earlier incident under the Incident
   picker or retrieve one with the following read-only query. Select its ID in
   Grafana, then show the reason and the diagnostic-only steps.

   ```powershell
   $incidentQuery = @'
   SELECT g.incident_id, i.detected_at, g.rationale
   FROM v_incident_guidance g JOIN incidents i ON i.id = g.incident_id
   WHERE g.kind = 'inconclusive_investigation'
   ORDER BY i.detected_at DESC LIMIT 5;
   '@
   $incidentQuery | docker compose exec -T rca-db sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
   ```

   If the demo database has no such incident, the deterministic PostgreSQL test
   `test_inconclusive_guidance_for_abstention_is_diagnostic_only` demonstrates
   the endpoint and both Grafana queries with and without ranked suspects.

## Remaining limitations

- Runbook selection depends on telemetry actually reaching the worker. Sparse
  sampling, absent CPU or heap telemetry, and cache endpoints without a
  recognized protocol or name can lead to general investigation.
- A high memory snapshot cannot establish a leak. JVM collection duration does
  not necessarily equal stop-the-world time. The cache rule observes request
  failures and does not measure hit-rate-only degradation or in-process caches.
- Slow-dependency specialization currently uses DoWhy's synchronous latency
  path. The heuristic edge view has no baseline for a specific dependency's
  response time. PostgreSQL lock guidance requires the opt-in query samples
  with a `service.name` that matches the ranked database. The default gateway
  forwards those logs when supplied by instrumentation.
- Stored historical candidate runbooks are retained as written. These tests use
  controlled telemetry and PostgreSQL, so they verify behavior and integration
  rather than production diagnosis accuracy.
