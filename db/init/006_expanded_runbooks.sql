-- Add advisory runbooks and the shared API/Grafana guidance view.
-- Existing catalog entries and incident records retain their identities.
BEGIN;

INSERT INTO runbooks (
    runbook_key, fault_class, entity_type, title, description, required_evidence,
    diagnostic_steps, remediation_steps, verification_steps, rollback_steps
) VALUES
(
    'service-latency-v1', 'service_latency', 'service',
    'Investigate elevated service latency',
    'Service duration increased. Use comparable traces to locate where requests spend the extra time.',
    '["elevated_service_span_latency"]',
    jsonb_build_array('Compare p95, request volume, and error rate for the same route before and during the incident',
                      'Compare matched trace waterfalls and separate local work from time spent awaiting dependencies',
                      'Check which operations changed after a release, configuration change, or shift in request mix'),
    jsonb_build_array('If a recent change reproduces the slowdown, revert it through the normal release procedure',
                      'If profiling identifies a slow operation, make one bounded change and canary it'),
    jsonb_build_array('Replay the same route at comparable load and confirm p95, error rate, and throughput recover'),
    jsonb_build_array('Revert the canary if latency, errors, or throughput regress')
),
(
    'cpu-saturation-v1', 'cpu_saturation', 'service',
    'Investigate high CPU utilization',
    'CPU utilization is high relative to baseline. Confirm the effective CPU quota and source of load.',
    '["high_cpu_utilization"]',
    jsonb_build_array('Compare per-replica CPU, throttled time, and configured CPU quota',
                      'Compare request volume and cost per request with baseline, then profile a representative busy replica'),
    jsonb_build_array('If profiling isolates a hot path, canary a fix or revert the responsible release',
                      'If verified healthy demand exhausts capacity, add capacity gradually'),
    jsonb_build_array('Check CPU headroom, throttling, throughput, and tail latency under comparable load'),
    jsonb_build_array('Revert the hot-path change if performance worsens and remove temporary capacity after headroom recovers')
),
(
    'memory-pressure-v1', 'memory_pressure', 'service',
    'Investigate memory growth and a possible leak',
    'Memory usage is elevated. Verify retained growth before diagnosing a leak.',
    '["elevated_memory_usage"]',
    jsonb_build_array('Graph per-replica working set, memory limits, and post-collection heap across several cycles at stable traffic',
                      'Check whether memory returns after load subsides and compare heap profiles if retention persists',
                      'Check for restarts or OOM events and separate caching behavior from unbounded growth'),
    jsonb_build_array('If profiles identify unbounded retention, canary the fix or roll back the responsible release',
                      'If an OOM is imminent, use the service recovery procedure for one replica at a time after checking disruption risk'),
    jsonb_build_array('Confirm post-collection memory plateaus under the same sustained load and OOM events cease'),
    jsonb_build_array('Revert the canary if memory or service health worsens and withdraw any temporary mitigation gradually')
),
(
    'gc-pause-investigation-v1', 'garbage_collection_pause', 'service',
    'Investigate garbage collection near latency spikes',
    'A measured JVM collection action coincided with elevated service latency. Confirm pause time in runtime logs.',
    '["elevated_service_span_latency", "recent_jvm_gc_duration"]',
    jsonb_build_array('Compare GC and safepoint logs with slow trace timestamps to confirm stop-the-world pauses',
                      'Check allocation rate and post-collection heap for the affected replicas at comparable traffic'),
    jsonb_build_array('If profiles isolate excessive allocations, canary an allocation fix or revert the responsible release',
                      'If a recent JVM configuration change reproduces the pauses, restore the tested settings on a canary'),
    jsonb_build_array('Compare pause duration, pause frequency, heap headroom, and request p95 at equal load'),
    jsonb_build_array('Restore the previous JVM settings or revert the canary if latency, CPU, or memory worsens')
),
(
    'cache-degradation-v1', 'cache_degradation', 'edge',
    'Investigate a failing cache connection',
    'Traces record failed calls to a recognized cache endpoint or cache protocol.',
    '["observed_edge_errors", "cache_endpoint_or_protocol"]',
    jsonb_build_array('Inspect failed cache spans for timeout, authentication, and connection errors',
                      'Check cache endpoint health, client pool usage, and recent configuration changes',
                      'Compare hit rate, eviction rate, and backing-store load if the cache exports them'),
    jsonb_build_array('Restore endpoint or client configuration after confirming the mismatch',
                      'If a reviewed failover procedure applies, verify backing-store capacity and data consistency before switching'),
    jsonb_build_array('Confirm cache calls succeed, caller p95 recovers, and backing-store traffic stays within limits'),
    jsonb_build_array('Restore the previous cache route or settings if consistency or service health worsens')
),
(
    'slow-dependency-v1', 'dependency_latency', 'any',
    'Investigate slow dependency responses',
    'The component took longer than its healthy baseline and contributed to a caller latency anomaly in the modeled path.',
    '["positive_latency_attribution", "elevated_component_latency", "modeled_caller"]',
    jsonb_build_array('Compare caller and dependency spans for the same route, endpoint, and request mix',
                      'Compare client wait time with server execution time to locate network, pool, or server delay',
                      'Check other callers and the dependency''s own downstream calls to narrow the incident scope'),
    jsonb_build_array('If the dependency owner confirms a regression, coordinate a canary fix or revert the responsible change',
                      'If retries amplify load, use a reviewed retry budget change and canary it'),
    jsonb_build_array('Confirm dependency and caller p95 recover and verify error rate, retry volume, and throughput'),
    jsonb_build_array('Revert the canary or retry policy if user-facing errors increase or throughput declines')
),
(
    'general-investigation-v1', 'general_investigation', 'any',
    'Investigate the observed symptoms',
    'The available evidence supports further investigation of the ranked lead.',
    '[]',
    jsonb_build_array('Review the evidence and identify which signals changed first',
                      'Compare affected and healthy traces for the same operation and check relevant dependencies',
                      'Look for missing spans, metrics, or logs and collect the observations needed to distinguish plausible causes'),
    '[]', '[]', '[]'
),
(
    'inconclusive-investigation-v1', 'insufficient_evidence', 'any',
    'Gather evidence for an inconclusive diagnosis',
    'TraceLens could not establish a leading cause from the available evidence.',
    '[]',
    jsonb_build_array('Check telemetry freshness, completeness, and sampling for each affected service',
                      'Compare healthy and abnormal traces for the same route and request mix',
                      'Inspect the dependency graph and check whether errors or slow calls started upstream or downstream',
                      'Collect missing spans, runtime metrics, or correlated logs and repeat the comparison'),
    '[]', '[]', '[]'
)
ON CONFLICT (runbook_key) DO NOTHING;

CREATE OR REPLACE VIEW v_incident_guidance AS
WITH abstentions AS NOT MATERIALIZED (
    SELECT incident_id, evidence_summary
    FROM candidate_rankings
    WHERE entity_type = 'system' AND entity_id = 'inconclusive'
)
SELECT r.id, r.incident_id, r.candidate_id, r.compatibility_score, r.rationale,
       cr.rank AS candidate_rank, cr.entity_type AS candidate_type, cr.entity_id AS candidate_entity,
       rb.runbook_key, rb.title, rb.description, rb.diagnostic_steps, rb.remediation_steps,
       rb.verification_steps, rb.rollback_steps, rb.version AS runbook_version,
       'candidate_runbook'::text AS kind
FROM recommendations r
JOIN runbooks rb ON rb.id = r.runbook_id
LEFT JOIN candidate_rankings cr ON cr.id = r.candidate_id
WHERE NOT EXISTS (SELECT 1 FROM abstentions a WHERE a.incident_id = r.incident_id)
UNION ALL
SELECT NULL, a.incident_id, NULL, NULL, a.evidence_summary, NULL, NULL, NULL,
       rb.runbook_key, rb.title, rb.description, rb.diagnostic_steps, '[]'::jsonb,
       '[]'::jsonb, '[]'::jsonb, rb.version, 'inconclusive_investigation'
FROM abstentions a
JOIN runbooks rb ON rb.runbook_key = 'inconclusive-investigation-v1' AND rb.enabled;

INSERT INTO schema_metadata (key, value)
VALUES ('schema_version', '6')
ON CONFLICT (key) DO UPDATE
SET value = EXCLUDED.value, updated_at = now()
WHERE schema_metadata.value::integer < EXCLUDED.value::integer;

COMMIT;
