# Diagnosis evaluation — 8 December 2026

The system now trains and evaluates four real multivariate service-ranking models on public failure telemetry, compares existing DoWhy GCM and IsolationForest implementations on a controlled latency grid, and preserves per-case evidence for review. **Keep DoWhy as the default latency diagnosis engine.** The public-data challenger, ExtraTrees (validation selected), is available as an explicit optional engine, with honest fallback when its artifact or usable baseline is absent.

The validation-selected model ranks the annotated service first in **48/50 RE1 test cases (96.0%)** and **166/180 untouched RE2 cases (92.2%)**. These are benchmark service-localization results, not a production accuracy claim, a discovered code-level explanation, or calibrated probabilities of causation. On the paired synthetic latency grid, DoWhy remains stronger at 92.0% Hit@1.

## What was actually run

1. Download pinned, existing RCAEval failure recordings; verify every selected source file's size and SHA-256 before training. No telemetry was invented for the public benchmark.
2. For every observed candidate service, compare the 600-second healthy window immediately before injection with the first 300 seconds after injection. Extract 59 numeric features describing robust shifts, positive and negative changes, anomaly fractions, onset, trends, missingness and relative severity across CPU, memory, disk, latency, network, errors, traffic and other signals.
3. Split **complete failure cases**, keeping all candidate services and time samples together. Fit preprocessing and estimators on 150 RE1 cases; use 50 RE1 cases for model selection; report the other 50 RE1 cases once as the test partition. Evaluate 180 RE2 cases excluded from fitting and selection.
4. Train scikit-learn LogisticRegression, RandomForestClassifier, HistGradientBoostingClassifier and ExtraTreesClassifier. Imputation is fitted on training features; logistic regression also standardizes them. Tree and logistic class weights address the many negative candidate rows. Fixed seeds and bounded CPU execution make the runs reproducible in the recorded environment.
5. Rank candidates, retain every evaluation case, compare a maximum robust-shift baseline and a training-service-frequency prior, save complete per-case predictions, and inspect selected raw logs independently.
6. Test component and severity sensitivity on a separate, explicitly **controlled synthetic** synchronous latency system. DoWhy, IsolationForest and the saved public models see the same case identities and common detection trigger. All four saved public classifiers were also evaluated on these exact 75 cases without refitting. Their feature windows stop at the common detector's first trigger; future observations are excluded. This directly measures transfer to a different telemetry domain.

The model inputs contain no service names, case IDs, dataset IDs, system IDs, fault annotations or target labels. An annotation is used to define evaluation windows and score the ranking after prediction. The online adapter uses the same feature function; it obtains windows from the detected incident rather than a known injection timestamp. Public full-window metrics therefore do not measure early online detection quality. There is no LLM dependency in these diagnosis models.

## Public data, provenance and attribution

| Dataset | Failure cases in this run |
| --- | --- |
| RE1-OB | 125 |
| RE1-SS | 125 |
| RE2-OB | 90 |
| RE2-SS | 90 |

There are 430 distinct metric cases and 5,977 candidate-service rows. The verified download selection also includes four log case studies, two of them RE3 code-fault recordings used only for qualitative analysis; RE3 is not part of the classifier's numerical benchmark. This is a documented subset of RCAEval, not an evaluation of every case in the full collection. Online Boutique is abbreviated OB and Sock Shop SS. The included applications and injected faults limit generalization to other systems.

Source: [author's RCAEval Parquet mirror at immutable revision `8b6c06a7a15bcecdbf70b611a13b789c5925dc17`](https://huggingface.co/datasets/phamquiluan/RCAEval/tree/8b6c06a7a15bcecdbf70b611a13b789c5925dc17); original dataset [Zenodo DOI 10.5281/zenodo.14590730](https://zenodo.org/records/14590730). The successful download manifest verifies **871 files / 80,017,947 bytes**. [source-download-manifest.json](source-download-manifest.json) preserves pinned per-file URLs, sizes and checksums. Source checksums and selection are also linked from [results.json](results.json).

**License discrepancy:** the original Zenodo dataset declares **CC-BY-4.0**; the author's mirror card declares **MIT**. These source declarations differ. Preserve original attribution and consult the original terms; this importer does not resolve or relicense the data. Raw recordings and trained pickle artifacts remain outside this published evidence directory.

Citation: Pham, Luan; Zhang, Hongyu; Ha, Huong; Salim, Flora; Zhang, Xiuzhen. RCAEval: A Benchmark for Root Cause Analysis of Microservice Systems with Telemetry Data. Companion Proceedings of The ACM Web Conference 2025, pp. 777-780.

## Model comparison and selection

| Model | Train Hit@1 | Validation Hit@1 | Validation MRR | RE1 test Hit@1 | Test 95% CI | RE2 Hit@1 | RE2 95% CI |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Logistic regression | 93.3% | 90.0% | 0.942 | 90.0% | 82.0%–98.0% | 83.9% | 78.3%–89.4% |
| Random forest | 100.0% | 94.0% | 0.965 | 98.0% | 94.0%–100.0% | 92.8% | 88.9%–96.1% |
| Histogram gradient boosting | 100.0% | 94.0% | 0.967 | 94.0% | 86.0%–100.0% | 93.9% | 89.4%–97.2% |
| ExtraTrees (validation selected) | 100.0% | 94.0% | 0.970 | 96.0% | 90.0%–100.0% | 92.2% | 88.3%–96.1% |
| Max robust shift | 76.0% | 66.0% | — | 66.0% | 54.0%–80.0% | 63.3% | 56.7%–70.6% |
| Training service prior | — | — | — | 20.0% | 10.0%–32.0% | 10.0% | 6.1%–14.4% |

![Public ranking results with confidence intervals](public-hit-at-1.png)

Selection first requires validation ranking p95 within the configured 1000 ms budget, then uses **validation Hit@1, followed by validation MRR**, with deterministic tie breaking. ExtraTrees, random forest and histogram gradient boosting tie at 94.0% validation Hit@1; ExtraTrees wins on validation MRR (0.970). Random forest's stronger held-out test score does not retroactively change the selection. The selected artifact is still fitted only on the original 150 training cases; validation and test examples were not added afterward. The 100% training scores of the tree models demonstrate fitting capacity and must not be presented as held-out accuracy.

Hit@1/3/5 means that the annotated service appears within the first 1/3/5 candidates; MRR is the mean reciprocal true-service rank, with a missing answer scored zero. Each reported 95% Hit@1 interval uses 500 whole-case bootstrap resamples, seed 42. Intervals describe sampling uncertainty within this selected benchmark; repeated injections share applications and conditions, so these intervals do not establish uncertainty for an arbitrary production population. Published JSON also includes nDCG, MAP, prediction coverage, per-system/per-fault/per-service breakdowns and macro averages.

The primary split stratifies by dataset, system, annotated service and fault type. Five repetitions per RE1 stratum yield 3 training, 1 validation and 1 test case. It tests **new repetitions of known service/fault combinations**, not an entirely unseen application or service. RE2 is an untouched second-recording transfer set; it still shares applications and many mechanisms with RE1. Its socket fault category was absent from the RE1 fault types. No model selection used RE2 scores.

## Runtime measurements and saved models

| Model | Fit seconds | RE1 rank p50 ms | RE1 rank p95 ms | RE2 rank p50 ms | RE2 rank p95 ms |
| --- | --- | --- | --- | --- | --- |
| Logistic regression | 0.626 | 12.17 | 13.54 | 18.70 | 33.55 |
| Random forest | 1.004 | 25.89 | 29.57 | 40.71 | 52.85 |
| Histogram gradient boosting | 4.217 | 16.04 | 24.66 | 16.72 | 22.52 |
| ExtraTrees (validation selected) | 0.884 | 44.22 | 63.92 | 20.36 | 38.48 |

Public ranking timings measure one case's already extracted numeric features, including matrix construction and classifier inference, in a single local process. **They exclude raw telemetry loading, feature extraction, detection, database access and network transport.** These timings are diagnostic measurements without a production throughput or service-level guarantee. Fit time includes training preprocessing and the classifier; the complete public benchmark took 93.891 seconds in the captured environment.

Environment: dowhy 0.14, numpy 2.4.6, pandas 3.1.0, pyarrow 24.0.0, scikit-learn 1.9.1. The exact model hashes, feature version `service-window-v1`, training counts and selection are preserved in [model-manifest.json](model-manifest.json). We publish hashes rather than pickle payloads; load only trusted local artifacts. Classifier outputs are uncalibrated ranking relevance. The worker leaves `probability` null.

## Failure audit and transfer weaknesses

The selected-model audit checks all 430 cases against saved predictions and refuses publication if its Hit@1 totals disagree with the result JSON. It finds **0 missing predictions** and **0 cases whose annotated root is unobserved**. These happen to be zero in this run; the evaluator retains such cases and counts missing or unobservable answers as misses rather than excluding them. [case-audit.json](case-audit.json) preserves the joined evaluation metadata, true rank and first prediction for each case; none of that annotation is a model feature.

The independent [source and reproducibility audit](evaluation-audit.json) records status `passed` and 0 unresolved issues. It checks complete-case partitions, source checksums and duplicate recordings, numeric feature/metadata invariance, saved-model training membership and prediction reproduction. Its score-reproduction notes distinguish floating-point batch effects from ranking changes rather than treating every last-bit difference as a diagnosis error.

ExtraTrees misses 2 RE1 test cases and 14 RE2 transfer cases at rank 1. The RE2 misses comprise 9 delay, 5 loss. It achieves 99.4% RE2 Hit@3 and 100.0% Hit@5, so shortlists help but do not solve every case. Packet loss and injected delay can create stronger downstream symptoms than the injected service; a strong shift alone does not establish an initiating cause.

![RE2 results by fault type](transfer-by-fault.png)

All selected-model held-out rank-1 errors are shown below. These are annotation-versus-ranking mismatches; this table does not independently prove the physical mechanism of each failure.

| Scope | Recorded case | Annotated service | First prediction | True rank |
| --- | --- | --- | --- | --- |
| RE2 transfer | `re2ob_checkoutservice_delay_1` | checkoutservice | emailservice | 2 |
| RE2 transfer | `re2ob_checkoutservice_delay_2` | checkoutservice | emailservice | 2 |
| RE2 transfer | `re2ob_productcatalogservice_delay_1` | productcatalogservice | frontend | 2 |
| RE2 transfer | `re2ob_productcatalogservice_delay_3` | productcatalogservice | recommendationservice | 2 |
| RE2 transfer | `re2ob_productcatalogservice_loss_1` | productcatalogservice | recommendationservice | 2 |
| RE2 transfer | `re2ss_carts_loss_1` | carts | front-end | 2 |
| RE2 transfer | `re2ss_carts_loss_3` | carts | orders | 2 |
| RE2 transfer | `re2ss_orders_delay_1` | orders | shipping | 4 |
| RE2 transfer | `re2ss_orders_delay_2` | orders | carts | 2 |
| RE2 transfer | `re2ss_orders_delay_3` | orders | shipping | 3 |
| RE2 transfer | `re2ss_payment_delay_2` | payment | orders | 2 |
| RE2 transfer | `re2ss_payment_delay_3` | payment | orders | 2 |
| RE2 transfer | `re2ss_user_loss_2` | user | orders | 3 |
| RE2 transfer | `re2ss_user_loss_3` | user | orders | 3 |
| test | `re1ob_checkoutservice_loss_5` | checkoutservice | paymentservice | 2 |
| test | `re1ob_productcatalogservice_loss_4` | productcatalogservice | checkoutservice | 5 |

An additional application-transfer stress test fits a **separate** model on the Online Boutique portion of the 150-case training partition only, then evaluates all 215 Sock Shop recordings across RE1 and RE2. It excludes every Sock Shop example from this fit. These scores concern separately fitted stress models and do not describe the saved primary artifact.

| Separately fitted model | Sock Shop cases | Hit@1 | Hit@3 | MRR |
| --- | --- | --- | --- | --- |
| ExtraTrees | 215 | 88.4% | 99.1% | 0.934 |
| Histogram gradient boosting | 215 | 92.6% | 97.7% | 0.955 |
| Logistic regression | 215 | 85.1% | 92.1% | 0.894 |
| Random forest | 215 | 91.2% | 98.6% | 0.947 |

## Latency: paired components and severities

The matrix uses 5 components (frontend, checkout, payment, catalog, postgres), 5 injected delays (20, 50, 100, 250, 500 ms), and seeds 1101, 1102, 1103: 75 fault cases. Each experiment supplies 80 earlier healthy 10-second buckets. Missing diagnoses and DoWhy fallbacks are counted as misses for that provider; a fallback is never credited as a DoWhy result. Full case IDs, ranks, signed attribution scores, model hashes and provider metadata appear in [latency-matrix.json](latency-matrix.json).

| Provider | Cases | Hit@1 | Hit@3 | MRR | p50 diagnosis ms | p95 diagnosis ms | Fallbacks |
| --- | --- | --- | --- | --- | --- | --- | --- |
| DoWhy GCM | 75 | 92.0% | 100.0% | 0.949 | 94.12 | 155.57 | 0 |
| IsolationForest | 75 | 46.7% | 90.7% | 0.694 | 52.75 | 87.58 | 0 |
| Public-trained Logistic regression | 75 | 82.7% | 100.0% | 0.900 | 15.53 | 30.38 | 0 |
| Public-trained Random forest | 75 | 82.7% | 100.0% | 0.909 | 22.80 | 40.69 | 0 |
| Public-trained Histogram gradient boosting | 75 | 82.7% | 100.0% | 0.909 | 15.98 | 28.49 | 0 |
| Public-trained ExtraTrees | 75 | 80.0% | 100.0% | 0.900 | 22.40 | 40.15 | 0 |

![DoWhy sensitivity by component and injected latency](dowhy-latency-heatmap.png)

DoWhy's rank-1 misses are concentrated in these component/severity cells: **payment at 100 ms: 1 misses; payment at 250 ms: 2 misses; payment at 500 ms: 3 misses**. Increasing injected delay does not guarantee a more accurate first diagnosis in this fixture; the aggregate score hides that sensitivity. The heatmap preserves the denominator in every cell so three-seed results are not mistaken for a large sample.

This is a supplied, synchronous additive latency DAG. DoWhy's attribution is conditional on that graph, measured common causes and stable healthy mechanisms. It does not prove a lock, code defect or resource mechanism. DoWhy scores are signed anomaly contributions; IsolationForest scores measure abnormality; supervised scores express classifier relevance. None is a calibrated causal probability, and scores from different engines are not directly comparable.

The matrix timing scopes also differ: DoWhy diagnosis includes baseline fitting on the first use of a cached graph and subsequent attribution; IsolationForest diagnosis measures prediction, with healthy fitting timed separately; public-model diagnosis includes shared feature extraction plus saved-model prediction without refitting. These p50/p95 columns are **not a complete end-to-end speed ranking**. See `timing_policy` in the JSON for the separate IsolationForest fit cost and cache policy. Public-table timings above exclude extraction and must not be equated to this matrix's supervised diagnosis timings.

Healthy controls recorded 3 experiments / 18 observed windows (180 seconds): the common detector created 0 false incidents and IsolationForest flagged 5 windows. This short synthetic exposure cannot establish a production false-alert rate. DoWhy is not scored on the public metric-only cases because the importer does not invent a defensible causal graph for those recordings. Its synthetic 92.0% and the public ExtraTrees 92.2% describe different tasks and cannot be compared as if they share a test set.

## Presentation evidence and practical decision

[LOG_CASE_STUDIES.md](LOG_CASE_STUDIES.md) reviews four actual recordings with timestamps, source rows, pre/post counts and selected excerpts. The machine-readable, already redacted evidence is preserved in [log-case-analysis.json](log-case-analysis.json). Counts are matching log rows, not unique failures or proof of causation; the study explicitly distinguishes pre-existing Zipkin noise, resource changes, application exceptions and propagated symptoms. Log cases are selected qualitative evidence and do not add observations to the numerical accuracy denominator.

The measured decision is to **retain DoWhy as the default latency engine**, retain IsolationForest as a comparison/anomaly tool, and expose public-trained multivariate ranking as an optional challenger for broader resource and network patterns. The paired latency results do not justify replacing DoWhy. Further work should use captured OpenTelemetry incidents with independently reviewed labels, evaluate the optional engine prospectively, measure earlier detection windows and missing modalities, and collect a longer healthy exposure. Promoting a new default requires compatible-case diagnosis improvement and acceptable end-to-end latency, not public-data validation alone.

## Reproduce from the repository root

Install the project's declared benchmark dependencies, then run these PowerShell commands. The first command downloads the pinned selection; the second trains models and therefore overwrites local ignored model artifacts. This publication script only reads results and verifies hashes; it never retrains or regenerates source data.

```powershell
.venv\Scripts\python.exe scripts\fetch_failure_datasets.py --datasets re1ob re1ss re2ob re2ss --log-cases re2ss_carts_delay_1 re2ss_orders_cpu_1 re3ob_emailservice_f1_1 re3ss_carts_f1_1
.venv\Scripts\python.exe scripts\run_diagnosis_benchmark.py --seed 42
.venv\Scripts\python.exe -m rca.latency_benchmark --multivariate-model-dir artifacts/multivariate-rcaeval-v1 --output .runtime/benchmarks/latency-matrix-transfer.json
.venv\Scripts\python.exe scripts\analyze_failure_logs.py
.venv\Scripts\python.exe scripts\publish_diagnosis_report.py
.venv\Scripts\python.exe -m pytest tests/rca -q
```

The optional worker is enabled explicitly after local training, with `RCA_ANALYSIS_ENGINE=multivariate` and `RCA_MULTIVARIATE_MODEL_PATH=artifacts/multivariate-rcaeval-v1/extra_trees.pkl` (use the path inside the worker container when deploying with Compose). It validates the trusted artifact and feature version, requires a usable run-specific healthy baseline, and records the actual active provider and fallback reason. The default remains `RCA_ANALYSIS_ENGINE=dowhy`. Early or incomplete observations can invoke fallback; the interface never claims that an unavailable classifier ran.

The separately recorded [Docker integration smoke](multivariate-smoke-docker.json) reports `passed=true` with active provider `multivariate`, 60 healthy samples, 2 incident samples and 59 features. Its actual artifact hash is `e6690e11044d954a894e8f2fb48bb11f5324b1dd4fd99629189b004a1f686965`. The payment candidate ranks first in this single controlled synthetic case, and candidate probabilities are null. This verifies artifact loading, shared features and provider provenance inside the worker image; it is not an accuracy estimate or a captured production failure. The JSON records the container's package versions separately from the training environment.

Two separate live-stack checks send controlled synthetic telemetry through the running API, worker and PostgreSQL. They test persisted integration output, rather than replaying a production incident or expanding the accuracy sample:

- [dowhy-gcm live-stack evidence](dowhy-live-smoke.json): status `passed`, first candidate `payment`, 3 evidence items, 44 stored graph edges and 1 recommendation. Candidate probabilities remain null; provider metadata and incident/run IDs are preserved in the JSON.

- [multivariate live-stack evidence](multivariate-live-smoke.json): status `passed`, first candidate `payment`, 3 evidence items, 44 stored graph edges and 1 recommendation. Candidate probabilities remain null; provider metadata and incident/run IDs are preserved in the JSON.

## Published evidence files

- [results.json](results.json): aggregate metrics, exact split membership, source revision, environment and limits.
- [case-ledger.json](case-ledger.json): every observed public case, window sizes, candidates and root observability.
- [case-audit.json](case-audit.json): selected-model prediction audit for all partitions.
- [predictions.json.gz](predictions.json.gz): deterministic gzip of all model/baseline per-case rankings, including transfer and separate application stress results.
- [latency-matrix.json](latency-matrix.json): paired synthetic grid and timing/provenance policies.
- [model-manifest.json](model-manifest.json) and [source-download-manifest.json](source-download-manifest.json): exact model/source identity.
- [log-case-analysis.json](log-case-analysis.json) and [LOG_CASE_STUDIES.md](LOG_CASE_STUDIES.md): redacted qualitative evidence and interpretation.
- [multivariate-smoke-docker.json](multivariate-smoke-docker.json): actual optional-provider execution inside the worker image.
- [evaluation-audit.json](evaluation-audit.json): independent source, leakage and prediction-reproduction checks.
- [dowhy-live-smoke.json](dowhy-live-smoke.json): synthetic-telemetry smoke through the live API, worker and PostgreSQL.
- [multivariate-live-smoke.json](multivariate-live-smoke.json): synthetic-telemetry smoke through the live API, worker and PostgreSQL.
- [evidence-manifest.json](evidence-manifest.json): SHA-256 and byte counts of this publication's generated files.
