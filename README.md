# TraceLens RCA

TraceLens RCA is a dependency-aware debugging system for distributed applications.
It consumes OpenTelemetry traces, metrics, and logs, detects sustained incidents,
reconstructs the dependency path active during each incident, ranks likely root
causes, and presents the evidence and a reviewed debugging runbook in Grafana.
The default analysis engine integrates the free, MIT-licensed **DoWhy GCM**
library for supported latency incidents. Existing statistical detection and
heuristic diagnosis remain available when causal attribution is not applicable.
No paid service, API key, or LLM is required.

The multivariate evaluation pipeline also trains four existing scikit-learn
models on public RCAEval failure telemetry: logistic regression, random forest,
histogram gradient boosting, and Extra Trees. They jointly analyze changes in
resource, latency, error, traffic, and other observed signals to rank services.
An optional worker mode runs these saved models with supporting evidence and
explicit fallback. DoWhy remains the default while alternatives are evaluated.

PostgreSQL is the durable store behind the system. It is deliberately not the
center of the product: the product is the analysis loop that turns telemetry into
an explainable debugging decision.

## What the system does

```text
Instrumented services
        |
        | OTLP traces, metrics, logs
        v
OpenTelemetry gateway
        |
        v
Telemetry API ----> validation quarantine
        |
        v
Normalized event-time telemetry in PostgreSQL
        |
        v
Feature windows + observed dependency graph
        |
        v
Sustained incident detector
        |
        v
Existing DoWhy GCM latency attribution
        |
        +---- healthy baseline + reviewed latency causal assumptions
        +---- explicit heuristic fallback for unsupported/insufficient data
        +---- optional tabular champion for comparison
        +---- optional trained multivariate service diagnosis
        |
        v
Evidence, uncertainty, runbook, and developer feedback
        |
        v
Grafana debugging workspace
```

For one concrete example, if checkout requests become slow because the payment
service is unreachable, TraceLens does not merely report a latency alert. It:

1. detects that the checkout symptoms persist beyond normal variation;
2. rebuilds the active path from frontend to checkout to payment;
3. compares anomaly onset times along that path;
4. ranks the `checkout -> payment` dependency edge and payment service above
   downstream victims;
5. shows the error, latency, trace, topology, and missing-signal observations that
   produced the decision; and
6. attaches a reviewed dependency-unreachable runbook with diagnostic,
   remediation, verification, and rollback steps.

If the evidence is weak or contradictory, the result is **inconclusive**. The
dashboard shows diagnostic steps for collecting more evidence. The system never
presents an attention weight or simple correlation as causal proof, and it never
performs remediation automatically.

The local detector requires two consecutive closed 10-second abnormal buckets
by default. That filters one-off spikes without losing short bursts from
low-traffic dependencies; `RCA_MIN_INCIDENT_BUCKETS` remains configurable.

For an observed synchronous dependency slowdown, DoWhy fits its built-in causal
mechanisms to healthy observations before the incident and attributes abnormal
target latency to contributing components. It requires an acyclic latency graph
and aligned observations; call direction is reversed to express how dependency
latency affects its caller. A failed or unsupported analysis is recorded as a
fallback with a reason, never as a DoWhy diagnosis. Signed attribution values are
not probabilities or proof of causation. See
[`docs/DOWHY_INTEGRATION.md`](docs/DOWHY_INTEGRATION.md) for assumptions, limits,
configuration, and verification.

## Product surfaces

- **Grafana:** the developer-facing debugging workspace at
  `http://localhost:3000`.
- **Incident API:** machine-readable incidents, candidates, evidence, graph, and
  feedback at `http://localhost:8000`.
- **OTLP gateway:** OTLP/gRPC on port `4317` and OTLP/HTTP on port `4318`.
- **PostgreSQL:** the local persistence and analytical read-model store on host
  port `55432` by default (the containers use PostgreSQL's normal internal port
  `5432`).

The default local credentials are intentionally development-only and are listed
in `.env.example`.

## Quick start

### Prerequisites

- Docker Desktop with Docker Compose v2
- at least 8 GB of free memory for the product plus the complete OpenTelemetry
  Demo; the product stack alone needs substantially less
- PowerShell 7 on Windows, or Bash and `make` on Linux/macOS

### 1. Start TraceLens

PowerShell:

```powershell
Copy-Item .env.example .env
docker compose config --quiet
docker compose up --build -d
docker compose ps
```

Bash:

```bash
cp .env.example .env
make up
make ps
```

Wait until `rca-db`, `rca-api`, `rca-worker`, `otel-gateway`, and `grafana` are
healthy. Then open Grafana and sign in with `admin` / `admin` unless you changed
the values in `.env`.

If the stack already has a PostgreSQL volume, apply the
[runbook catalog upgrade](docs/FINAL_RUNBOOK_IMPROVEMENTS.md#upgrade-an-existing-deployment)
before starting the updated API and dashboard.

`RCA_ANALYSIS_ENGINE=dowhy` is the default. Set it to `multivariate` with a
locally trained artifact for the supervised comparison described below,
`heuristic` for the deterministic comparison, or `champion` for the historical
tabular model. Then
recreate `rca-worker` with `docker compose up -d --build rca-worker`. The dashboard
shows the engine that actually produced the selected incident's candidates,
including a fallback reason when DoWhy did not run.

### 2. Run the self-contained smoke experiment

PowerShell:

```powershell
.\scripts\run-synthetic-demo.ps1
```

Bash:

```bash
./scripts/run-synthetic-demo.sh
```

The script sends a healthy baseline followed by a labeled failure episode. The
worker should open an incident and persist ranked candidates, evidence, a graph,
and an applicable runbook. This is the fastest way to prove the complete product
path before running the larger microservice demo.

To verify the DoWhy library directly with a controlled latency experiment, run:

```powershell
python -m pip install -r rca/requirements.txt
python scripts/dowhy_smoke.py
```

This check exercises external causal attribution without requiring Docker. It
does not establish accuracy on the real OpenTelemetry Demo; that requires fresh
fault captures evaluated independently of whether a diagnosis succeeds.

### 3. Use the pinned OpenTelemetry Demo testbed

The repository includes the upstream source at the exact commit used by the
experiment manifest. To fetch or verify it again and start the reduced profile:

```powershell
.\scripts\fetch-demo.ps1
.\scripts\start-demo.ps1 -Profile core
```

For the full demo:

```powershell
.\scripts\start-demo.ps1 -Profile full
```

On Bash systems, use the corresponding `fetch-demo.sh` and `start-demo.sh`
scripts. The integration deliberately excludes the demo's generative-AI agent
compose file and leaves raw-PII emission disabled.

To stop the demo without deleting TraceLens data:

```powershell
.\scripts\stop-demo.ps1
```

### 4. Capture a labeled fault experiment

With the demo running, execute a reversible feature-flag fault. The runner gives
the warm-up, fault, and recovery telemetry one experiment UUID, records the
exact upstream commit and flag interval through the API, and restores both the
flag and collector state even when the run is interrupted:

```powershell
.\scripts\run-demo-experiment.ps1 `
  -Scenario paymentFailure -Variant "50%" -Seed 1101 -Split train
```

For a quick integration check, shorten the three phases with
`-WarmupSeconds`, `-DurationSeconds`, and `-RecoverySeconds`. Use longer defaults
for a useful training capture. Before a run can become `completed`, the runner
checks PostgreSQL-backed capture evidence through the API: spans, metrics, and
logs must all exist; the worker must have produced an incident and candidates;
and the injected causal service or explicitly declared dependency edge must
rank in the top three. Override only the
ranking cutoff with `-AcceptanceTopK`; a failed check terminates the run as
`failed` with `training_eligible=false` and preserves the rejection reasons in
the experiment manifest. Set `-Split` to `train`, `validation`, `test`, or
`holdout` before capture; its default `unassigned` value leaves the API field
unset rather than inventing a post-hoc partition.

The mounted flag file is applied by flagd's live file watcher. The runner does
not restart flagd at fault boundaries, avoiding a second outage that would
contaminate the causal ranking.

Healthy controls use the same runner with every flag left off:
`healthy-normal-load`, `healthy-high-load` (4x Locust users) and
`healthy-bursty-load` (6x users, alternating every minute). A control never
creates training labels. Each incident it opens is recorded as a false
positive in its manifest.

To capture a dataset, the batch runner plans every Docker-runnable scenario
plus the three controls across several capture seeds. It assigns
train/validation/test splits per whole run, interleaves scenarios so a partial
batch stays balanced, and appends progress to a JSONL state file so it can
resume:

```powershell
python scripts/run_demo_batch.py --dry-run              # print the plan and estimate
python scripts/run_demo_batch.py --seeds 3              # strongest variant per scenario
python scripts/run_demo_batch.py --variants all --holdout-scenario paymentUnreachable
python scripts/run_demo_batch.py --state .runtime/batches/<file>.jsonl --retry-failed
```

Warm-up defaults to the experiment definition's 600 s, so the baseline is not
built from post-restart settling. The runner refuses less than 120 s, because
the worker needs ten closed buckets of baseline before the fault starts. The batch ends
by printing hit@1 and top-k acceptance per scenario, alongside false-positive
counts per control.

### 5. Optional: export a dataset and train the tabular comparison

DoWhy uses its existing causal-analysis implementations and fits healthy
system-specific observations at runtime. The following pipeline trains the
separate historical tabular ranker; it is not required to enable DoWhy. Select
`RCA_ANALYSIS_ENGINE=champion` explicitly to deploy that comparison.

Only completed runs with explicit labels are exported. Candidate features come
from the online diagnosis that existed before the label was joined; runs remain
whole when assigned to train, validation, or test splits.

```powershell
python -m rca.export_dataset `
  --database-url postgresql://rca:rca-local-password@localhost:55432/rca `
  --include-run <completed-real-run-uuid-1> `
  --include-run <completed-real-run-uuid-2> `
  --source-repository https://github.com/open-telemetry/opentelemetry-demo.git `
  --source-version 3.1.0 `
  --source-sha dedc0178918e260823323b8d95005a8cb924b007 `
  --snapshot-name otel-demo-candidate-ranking `
  --snapshot-version <immutable-snapshot-version> `
  --output data/exports/otel-demo-candidates-<immutable-snapshot-version>.jsonl

python -m rca.train data/exports/otel-demo-candidates-<immutable-snapshot-version>.jsonl `
  --output-dir artifacts/champion `
  --portable `
  --feature-profile compact `
  --seed <training-seed> `
  --database-url postgresql://rca:rca-local-password@localhost:55432/rca

python -m rca.promote `
  --database-url postgresql://rca:rca-local-password@localhost:55432/rca `
  --model-name candidate-ranker `
  --model-version <model-version-from-training> `
  --output-dir artifacts/champion

docker compose up -d --build rca-worker
```

The portable option proves the full training/evaluation contract without an
optional ML installation. `--feature-profile compact` deliberately limits a
smoke-scale fit to five stable candidate-level inputs; use the higher-dimensional
`full` profile only after collecting substantially more independent incidents.
Training writes an immutable content-addressed model
and—with the database option—registers it as a **challenger** linked to the exact
dataset snapshot; it never changes the worker's stable alias. The separate
promotion command validates the registered checksum and challenger lifecycle,
commits the registry promotion, then atomically publishes
`artifacts/champion/model.json`. A publish failure triggers a best-effort
registry compensation while promotion is serialized by a database advisory
lock. When scikit-learn is available, omit
`--portable` to train the optional scikit-learn tabular implementation; its runtime image
must also include the optional ML dependencies before a pickle is selected.
The numeric temporal Transformer and edge-aware graph-attention forward
architecture lives in `rca/models.py` as separate research scaffolding, with no
trained checkpoint or deployment path. The comparison dataset exporter,
trainer, and serialization remain tabular; DoWhy uses its own numerical causal
mechanisms. Neither path uses an LLM.
Promotion is manual after evaluation review; registry lifecycle and checksum
validation intentionally do not pretend to be an automatic quality gate.

In `champion` mode the worker verifies the selected artifact, records a checksum-derived model
version in every decision, and falls back to `heuristic-v1` if loading or
inference fails. Only load pickle artifacts produced and reviewed inside this
project. Dataset and model files are immutable by checksum, so use a new output
name/snapshot version when exporting a later experiment batch.

`--include-run` is a repeatable, fail-closed allowlist: every requested UUID
must be an eligible positively labeled run. The repository, version, and SHA
filters are exact matches and apply to every exporter query. The complete
selector is frozen into the metadata sidecar and PostgreSQL snapshot record, so
a later training result can be traced to the precise set of real captures.

## Public failure data and trained multivariate diagnosis

The completed [benchmark and model comparison](docs/benchmarks/2026-12-08/RESULTS.md)
uses **430 public injected-failure recordings** from RCAEval's Online Boutique
and Sock Shop systems. Entire cases stay together: 150 RE1 cases train the
models, 50 select a challenger, and 50 test it. Another 180 RE2 cases remain
outside training and selection. Ground-truth labels and service identities are
excluded from the 59 numeric predictors. The raw inputs, splits, per-case
predictions, artifact hashes, and package versions are auditable.

The validation-selected Extra Trees model achieves **48/50 Hit@1** on the RE1
test and **166/180 Hit@1** on RE2, versus 33/50 and 114/180 for the metric-shift
baseline. Delay faults remain harder: **21/30** RE2 cases. These are benchmark
results, not production accuracy or calibrated causal probabilities. See the
report for all four models, confidence intervals, errors, domain-transfer
stress, and the separate paired latency comparison with DoWhy.

Reproduce training and analysis from the repository root:

```powershell
python -m pip install -r rca/requirements-benchmark.txt
python scripts/fetch_failure_datasets.py --log-cases re2ss_carts_delay_1 re2ss_orders_cpu_1 re3ob_emailservice_f1_1 re3ss_carts_f1_1
python scripts/run_diagnosis_benchmark.py
python -m rca.latency_benchmark --multivariate-model-dir artifacts/multivariate-rcaeval-v1 --output .runtime/benchmarks/latency-matrix-transfer.json
python scripts/analyze_failure_logs.py
python scripts/publish_diagnosis_report.py
```

Downloads are pinned to the author's dataset revision and checksum-verified.
The selected inputs total about 80 MB. The pipeline fits actual estimators;
it does not assign a model name to a hand-written ranking rule. Fitting and
preprocessing use training cases only. The four public-trained models remain
separate from the synthetic latency generator and from the historical compact
champion. The [four reviewed log case studies](docs/benchmarks/2026-12-08/LOG_CASE_STUDIES.md)
show why errors alone, or latency alone, can identify the wrong component.

To exercise the saved challenger through the application, set these values in
`.env`, then recreate the worker:

```dotenv
RCA_ANALYSIS_ENGINE=multivariate
RCA_MULTIVARIATE_MODEL_PATH=/app/artifacts/multivariate-rcaeval-v1/extra_trees.pkl
```

```powershell
docker compose up -d --build rca-worker
```

The adapter requires at least ten aligned healthy observations and two incident
observations, reuses the same feature extractor, and records the artifact SHA
in each diagnosis. It uses up to 600 seconds before the detected incident and
the first 300 seconds after it, bounded by available observations. Missing or
incompatible artifacts and insufficient windows explicitly fall back to DoWhy,
which retains its own heuristic fallback. The dashboard displays raw relevance
scores. The probability field stays null. The ranker marks a result inconclusive
when there is only one candidate, the top two relevance scores differ by less than
0.03, or signal coverage falls below 40% for the leading service or across the
ranked services. Inconclusive results retain the suspects and offer diagnostic
guidance. Raw public data and generated model binaries
remain local and can be regenerated with the commands above. Use the recorded
package versions when moving trusted pickle models between environments.

## Verified real-data snapshot

The results below belong to the earlier heuristic/tabular pipeline. They are
preserved as historical evidence and are **not DoWhy evaluation results**.

The checked-in real-data snapshot was captured from the full OpenTelemetry Demo
`3.1.0` deployment at commit
`dedc0178918e260823323b8d95005a8cb924b007`. Four independently reset and
accepted runs contain 156,942 spans, 127,038 metric points, and 50,739 log
records. Their immutable export contains 40 candidate rows and has SHA-256
`39270c57baca1bd9182f29a32b367cb4d4fd80e8868749887d187a94fdb764db`.

The promoted compact portable model has SHA-256
`1df99581e825cf1a03f7162ed4bd4143a54271931e40e032b415a7e7ee283533`.
It achieved Hit@3 of 1.0 on one validation run and one test run. Those are
smoke-scale checks, not statistically persuasive evidence of generalization or
production readiness. A separately frozen, independent and previously unseen
`paymentUnreachable` run then passed the live top-3 gate at rank 1 while the
checksum-identified champion was active. The five runs represented in the
audit export produced 199,218 spans, 158,966 metric points, and 64,240 logs;
the export contains 50 candidate rows. The holdout remained outside fitting,
validation, and test selection.

See [`docs/REAL_DATA_RESULTS.md`](docs/REAL_DATA_RESULTS.md) for the accepted run
ledger, exact artifact paths and checksums, feature schema, reproduction
commands, and the completed holdout evidence.

## Debugging workflow

The main Grafana dashboard is designed to answer the questions in the order an
engineer actually asks them:

1. **Is this a real incident?** Incident state, duration, severity, and affected
   services are shown alongside telemetry freshness.
2. **Where did it begin?** The onset timeline compares anomalies across services
   and edges.
3. **What is most likely responsible?** A ranked candidate table includes entity
   type, failure mechanism, score semantics, analysis engine/version, and
   abstention state.
4. **Why is it ranked there?** Evidence panels show observed values, baselines,
   deviations, traces, affected paths, and contradicting signals.
5. **What should I inspect next?** The runbook for the leading suspect provides
   diagnostic steps and, when applicable, conditional remediation, verification,
   and rollback instructions. Inconclusive diagnoses show investigation steps
   without attaching them to a suspect.
6. **Was the diagnosis useful?** Developer feedback records acceptance and the
   eventual cause for later evaluation; it does not silently retrain a model.

To follow a single request span by span, open the **Trace waterfall** link at
the top of the dashboard, or click a suspect in the ranked list to see only the
traces that pass through it (`http://localhost:3000/d/rca-traces`). With no
trace chosen it opens the trace with the most errors around the selected
incident.

Equivalent API calls are available for automation:

```text
GET  /health/live
GET  /health/ready
POST /api/v1/events/batch
POST /otlp/v1/traces
POST /otlp/v1/metrics
POST /otlp/v1/logs
POST /api/v1/experiments
GET  /api/v1/experiments/{run_id}
GET  /api/v1/experiments/{run_id}/capture-summary
PATCH /api/v1/experiments/{run_id}
POST /api/v1/experiments/{run_id}/faults
POST /api/v1/experiments/{run_id}/labels
GET  /api/v1/incidents
GET  /api/v1/incidents/{incident_id}
GET  /api/v1/incidents/{incident_id}/candidates
GET  /api/v1/incidents/{incident_id}/evidence
GET  /api/v1/incidents/{incident_id}/recommendations
GET  /api/v1/incidents/{incident_id}/graph
POST /api/v1/incidents/{incident_id}/feedback
```

The canonical OTLP endpoints are also mounted at `/v1/traces`, `/v1/metrics`, and
`/v1/logs` for direct collector compatibility.

The recommendations endpoint identifies a candidate runbook as
`candidate_runbook` and a diagnosis that needs more evidence as
`inconclusive_investigation`. See the
[runbook implementation and demonstration guide](docs/FINAL_RUNBOOK_IMPROVEMENTS.md).

## Analysis design

### Incident detection

Telemetry is aligned into event-time buckets. Robust baselines use the median and
median absolute deviation, with explicit cold-start and missingness indicators.
An incident opens only after anomaly conditions persist for the configured number
of buckets. The current detector groups sustained symptoms within one experiment
run; separating unrelated concurrent faults remains future work.

### Dependency understanding

The graph is derived from span parent/child relationships and peer/resource
attributes. Its primary nodes are observed services and named dependencies such
as PostgreSQL or Kafka. Directed edges retain request volume, errors, latency,
protocol, and observation windows. This call graph supplies context, not proof
of a causal relationship.

### Root-cause ranking

The baseline ranker combines:

- temporal precedence;
- robust anomaly magnitude;
- propagation-path coverage;
- graph direction and neighborhood consistency;
- service and edge error/latency changes;
- resource saturation and queue signals; and
- telemetry quality and missingness.

The default engine integrates DoWhy GCM for numerical latency attribution using
healthy pre-incident samples and a bounded, acyclic dependency model. The
deterministic ranker above provides explicit fallback for errors-only or resource
incidents, unsuitable graphs, missing observations, and cold starts. The
historical compact tabular champion remains an explicit comparison mode.
The optional `multivariate` provider uses trained scikit-learn classifiers and
baseline-relative features across observed metrics, with model identity,
supporting measurements, and explicit fallback recorded in the same API.
Transformer/graph-attention code is research scaffolding and is not used by the
DoWhy integration. No engine consumes prompts or calls an LLM.

### Evaluation without leakage

The OpenTelemetry Demo is a reproducible workload and fault generator, not a
pre-labeled static dataset. Each run records the source commit, configuration,
random seed, traffic profile, fault command, injection interval, and ground-truth
entity/mechanism. Ground truth is isolated from online features.

Splits are performed by complete experiment run—not by individual telemetry row—
so adjacent windows from the same fault cannot leak across training and test
sets. Ranking and calibration metric functions exist; false incidents per healthy
hour, detection delay, robustness under missing signals, and per-fault-family
performance on live captures remain evaluation requirements. Public case ranking,
per-fault breakdowns, and controlled latency/detection measurements are now
reported in the [multivariate benchmark](docs/benchmarks/2026-12-08/RESULTS.md).
Its short healthy controls do not establish false incidents per healthy hour. DoWhy
attribution scores are not calibrated probabilities. The existing capture
acceptance gate selects successful top-3 diagnoses, so its accepted runs alone
cannot establish an unbiased success rate. Evaluation must retain failed
diagnoses and healthy controls as well.

The complete scenario catalog is in
[`experiments/otel-demo-v3.1.0.yaml`](experiments/otel-demo-v3.1.0.yaml).

## Repository map

```text
app/                    Telemetry and incident HTTP API
db/init/                PostgreSQL schema, views, and seeded runbooks
docs/                   Architecture, requirements, and evaluation contract
experiments/            Versioned OpenTelemetry Demo experiment manifest
infra/grafana/          Provisioned datasource and RCA dashboard
infra/otel-collector/   OTLP gateway configurations
infra/demo/             Safe upstream-demo compose override
rca/                    Detection, graph, ranking, training, and worker code
scripts/                Setup, smoke-test, demo, training, and evaluation tools
tests/                  Automated behavior and integration tests
vendor/                 Pinned OpenTelemetry Demo source
```

Important design documents:

- [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md)
- [`docs/PRODUCT_REQUIREMENTS.md`](docs/PRODUCT_REQUIREMENTS.md)
- [`docs/DATASET_AND_EVALUATION.md`](docs/DATASET_AND_EVALUATION.md)
- [`docs/DOWHY_INTEGRATION.md`](docs/DOWHY_INTEGRATION.md)

## Automated tests

See [docs/TESTING.md](docs/TESTING.md) for Windows setup, unit/component commands,
and real PostgreSQL integration tests using disposable databases. From the
repository root, the offline suite is:

```powershell
.\.venv\Scripts\python.exe -m pytest -c pytest.ini -m "not postgres"
```

Run both offline and PostgreSQL tests before each subsequent milestone. Database
tests require explicit opt-in; a default run that skips them does not establish
real persistence. These tests verify integration, not root-cause accuracy.

## Operations

Follow logs:

```powershell
docker compose logs -f --tail=200 rca-api rca-worker otel-gateway
```

Check ingest and incident state directly:

```powershell
Invoke-RestMethod http://localhost:8000/health/ready
Invoke-RestMethod http://localhost:8000/api/v1/incidents
```

Stop containers while retaining database and Grafana volumes:

```powershell
docker compose down
```

Deleting volumes permanently removes local telemetry, incidents, feedback, and
dashboard state and is therefore intentionally not part of the normal commands.

### PostgreSQL log retention
Log retention supports manual and automatic cleanup of
historical experiment logs.
| Environment variable | Default |
|---|---|
| RCA_LOG_RETENTION_DAYS | 30 |
| RCA_LOG_RETENTION_ENABLED | false |
| RCA_LOG_RETENTION_INTERVAL_SECONDS | 86400 |
Preview eligible logs without deleting anything:
```bash
docker compose exec rca-worker python -m rca.log_retention --retention-days 30```
Delete eligible logs manually:
```bash
docker compose exec rca-worker python -m rca.log_retention --retention-days 30 --apply
```
Automatic cleanup can be enabled by setting
RCA_LOG_RETENTION_ENABLED=true and recreating the worker
container with the updated configuration.
Cleanup failures are logged without terminating the worker.
Only old logs belonging to completed or failed experiments
are eligible for deletion. Active experiments, live telemetry,
unassigned logs, and recent records are preserved.
Automatic deletion is disabled by default. Live and unassigned
telemetry are not currently covered by the retention policy.

### Late-Arriving Log Corrections

The RCA worker supports automatic correction of previously
processed feature buckets when delayed logs arrive.

The worker compares raw log counts against stored feature
counts within a configurable historical correction window.

When a discrepancy is detected, the worker:

- Recalculates historical log-derived features.
- Preserves existing span and metric features.
- Corrects historical anomaly scores.
- Recalculates subsequent affected anomaly scores.
- Updates retained scorer and root cause ranker history.
- Avoids duplicate feature records and repeated corrections.
- Protects previously recorded log counts against incomplete
  raw telemetry reconstruction.

If a processing transaction fails, the worker discards its
in-memory processing state and reinitializes from committed
database records during the next processing cycle.

#### Configuration

| Environment variable | Default | Description |
|---|---|---|
| RCA_LATE_DATA_WINDOW_SECONDS | 300 | Historical correction window in seconds. Set to 0 to disable. |

#### Limitations

- Automatic historical correction currently targets logs,
  rather than delayed spans or metrics.
- Previously issued incident decisions and root cause
  rankings are not retroactively replayed.
- Previously empty historical buckets are corrected in the
  database but are not inserted into established live
  scorer histories.
- Corrections depend on available raw telemetry.
- Failed-cycle recovery uses existing startup restoration
  logic and does not reconstruct all transient incident state.
- Count-based detection assumes append-only log ingestion
  within the correction window.

### Incident recovery across telemetry gaps

The RCA worker distinguishes missing telemetry from
observed healthy behavior.

- Prolonged telemetry gaps reset anomaly baselines and
  incident streaks without automatically resolving incidents.
- Missing telemetry resets consecutive recovery progress.
- All affected entities must provide non-anomalous
  observations with sufficient baseline history.
- Request-driven incidents require observed request
  traffic before recovery.
- Extended idle periods do not count as recovery evidence
  for request-driven incidents.
- Low-traffic anomaly detection retains its bounded
  idle-hold behavior.

Active incidents remain open until sufficient recovery
evidence is observed or an explicit experiment lifecycle
event resolves them.

Older persisted incidents may not contain request-driven
entity metadata, limiting traffic-aware recovery
classification for those incidents.

## Safety and scope

- TraceLens is advisory: developers choose and execute remediation.
- Runbooks are versioned reviewed records, not generated instructions.
- Scores retain their engine-specific meaning; DoWhy attribution has no
  calibrated probability and the system may abstain or record a fallback.
- The target demo database and TraceLens database are separate failure domains.
- Collector retry plus idempotent storage protects against transient delivery
  failures.
- This capstone release is a rigorous local/research system, not a claim of
  arbitrary multi-tenant production scale.
