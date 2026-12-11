# Manual analysis of real RCAEval failure logs

These four case studies explain what the recorded telemetry supports and where it can mislead a diagnosis system. They use public failure recordings from two applications: Sock Shop (SS) and Online Boutique (OB). They are a small, deliberately selected qualitative sample, not an accuracy estimate or an independent test of the diagnosis models.

The strongest finding is that diagnosis needs multiple signals. The latency fault has fewer generic error-keyword matches after injection. The CPU fault has no such matches in its annotated service. The email fault has a specific application exception followed by a downstream symptom. The carts code fault has an early database connection symptom, a later unsupported-method warning annotated by the dataset author, and a median latency that falls while errors increase.

## Reproduce the analysis

From the repository root, after installing the project's benchmark dependencies:

```powershell
.venv\Scripts\python.exe scripts\fetch_failure_datasets.py --log-cases re2ss_carts_delay_1 re2ss_orders_cpu_1 re3ob_emailservice_f1_1 re3ss_carts_f1_1
.venv\Scripts\python.exe scripts\analyze_failure_logs.py
.venv\Scripts\python.exe -m pytest tests\rca\test_failure_log_analysis.py -q
```

The downloader also selects the default metric benchmark datasets unless `--datasets` is supplied. It downloads individual files within a byte budget, verifies source hashes, and pins the source revision. The analyzer reads the downloaded files without contacting a service. It writes the complete machine-readable evidence to `.runtime/benchmarks/log-case-analysis.json`, including per-component counts, source hashes, source-row indices, redacted excerpts, and metric summaries.

Input files are under `data/raw/rcaeval/8b6c06a7a15bcecdbf70b611a13b789c5925dc17/`. Raw data and runtime outputs stay outside version control. A deliberately published [redacted evidence snapshot](log-case-analysis.json) accompanies this document so the reviewed counts, excerpts and source hashes are inspectable without downloading the raw recordings.

## Counting and interpretation rules

- The fixed baseline is `[injection − 600 seconds, injection)`; the fixed fault window is `[injection, injection + 600 seconds)`. A row at the final boundary is excluded. All dates below are UTC.
- Generic keyword counts match `error|exception|fail|timeout|refused|panic|retry`, case-insensitively. These are **matching log rows**, not parsed severity counts, unique failures, or root causes. One exception can occupy several rows. A WARN about an unsupported method can fail to match this expression.
- Separate diagnostic patterns count the specific messages discussed below. The report also gives complete-recording counts, split at injection. These use roughly twelve minutes on each side and must not be substituted for the fixed ten-minute results.
- Row numbers are zero-based positions in the original `logs.parquet`, before filtering. Timestamp precision is that of the Parquet field; a message's embedded timestamp can differ slightly from the collection timestamp.
- Metric summaries retain source-native units and exclude missing/non-finite observations. Ratios compare observed medians; the script does not assume every CPU value is a percentage or every latency value is milliseconds. A p95 across a recorded `latency-90` series is a percentile across time, not request-level p95 latency.
- Dataset service/fault labels and `root_cause.txt` are ground-truth annotations for this retrospective review. They are kept separate from observations and are not prediction features. The service-focused summaries deliberately use those annotations; this script is not a diagnosis model.
- Excerpts mask emails, IP addresses, customer/card/address fields, UUIDs and long identifiers. Diagnostic service names such as `carts-db:27017` remain visible. These transformations affect displayed excerpts, not counts.

## Fixed-window overview

| Case / source annotation | Generic matches, all components, before → after | Generic matches, annotated service, before → after | Main observed change |
| --- | ---: | ---: | --- |
| `re2ss_carts_delay_1`: carts / network delay | 4,351 → 3,939 | 32 → 54 | Carts `latency-90` median rises 94.29× |
| `re2ss_orders_cpu_1`: orders / CPU stress | 4,386 → 4,267 | 0 → 0 | Orders CPU median rises 50.87× |
| `re3ob_emailservice_f1_1`: emailservice / code-level F1 | 0 → 121 | 0 → 7 | Missing `Check` attribute precedes checkout's unavailable-upstream message |
| `re3ss_carts_f1_1`: carts / code-level F1 | 4,037 → 3,829 | 0 → 41 | Unsupported POST warnings appear; errors rise despite lower median latency |

## Case 1: network delay in carts

**Source annotation:** carts, network delay. Injection: **2024-01-19 11:10:24Z**. The recording has 83,040 log rows; 69,151 fall in the two fixed windows.

**Observed:** carts `latency-90` median increases from 0.0239668 to 2.2597222 in source units, **94.29×**. Its `latency-50` median rises **84.73×**. CPU falls from 3.5614 to 2.1242, and workload falls from 8.267 to 7.4. This is not an observed increase in load accompanied by a corresponding CPU increase.

The carts DNS pattern `UnknownHostException.*zipkin` matches 32 rows before and 54 after. It already appears at row **8710**, **11:00:50Z**, **574 seconds before** injection. Row **44189**, **11:10:37Z**, **13 seconds after** injection, contains `java.net.UnknownHostException: zipkin`. These messages therefore cannot be treated as a newly introduced fault merely because they occur after injection. Across the complete recording this pattern has 36 baseline and 62 post-injection rows.

After injection, queue-master contributes 3,885 generic keyword matches, versus 54 from carts. Total generic matches across components actually decrease.

**Interpretation:** the latency change supports an effect in the annotated service. The existing Zipkin DNS problem and the high-volume queue-master messages are competing background signals. Counts alone would give a poor explanation and can point at the wrong component. This evidence does not establish that the Zipkin problem caused the injected delay.

**Speaker point:** “A severe latency failure can occur while total error-keyword volume falls. We compare each component with its own baseline and combine latency with resource and workload signals.”

## Case 2: CPU stress in orders without an orders error message

**Source annotation:** orders, CPU stress. Injection: **2024-01-18 19:17:11Z**. The recording has 86,534 log rows; 72,222 fall in the fixed windows.

**Observed:** orders CPU median rises from 0.9825969 to 49.9856893, **50.87×**. Its `latency-90` median rises from 0.0476437 to 0.0938235, **1.97×**. Median workload remains 2.0 and median error remains 0. Orders emits 1,240 baseline and 1,202 fault-window log rows, with **zero generic keyword matches in either window**.

Row **43391**, **19:17:11Z**, contains an orders INFO payment request; customer and payment fields are redacted in the report. At the same collected second, queue-master row **43403** records a missing Docker socket failure, including `AFUNIXSocketException`. The specific `/var/run/docker.sock` pattern already matches 620 baseline rows and then 601 fault-window rows (738 and 728 across the complete recording). Queue-master accounts for 4,207 post-injection generic matches.

**Interpretation:** orders has a strong CPU shift and a latency increase with stable observed median workload. Its logs do not announce the injected CPU stress. Blaming queue-master because it has the most exception text would ignore an established baseline problem. This recording supports multivariate diagnosis even when the target service's logs look routine.

**Speaker point:** “No error log does not mean no failure. Here resource and latency behavior expose a problem that the service's ordinary INFO messages do not explain.”

## Case 3: emailservice exception and a downstream checkout symptom

**Source annotation:** emailservice, code-level F1. Injection: **2024-11-18 06:34:40Z**. The recording has 70,076 log rows; 58,336 fall in the fixed windows.

**Observed sequence:** emailservice row **35191**, **06:34:49Z** (**+9 seconds**), contains `AttributeError: '_Server' object has no attribute 'Check'`. Checkoutservice row **35264**, **06:34:50Z** (**+10 seconds**), reports a failed confirmation with `no healthy upstream`. The fixed fault window has 7 missing-attribute matches and 107 no-healthy-upstream matches, compared with zero of either pattern in the baseline. Complete-recording totals are 8 and 129 after injection, respectively.

Checkoutservice has 114 generic fault-window matches, while emailservice has 7. The more verbose downstream service is not the dataset's annotated origin. Emailservice workload median falls from 0.4 to 0. Its observed `latency-90` median rises from 0.0046 to 0.19 (**41.30×**), but only **230** post-injection latency samples exist versus **600** baseline samples. CPU has only 28 post-injection observations. Missing observations must not become healthy zeroes.

**Interpretation:** message content and ordering support a failure in emailservice followed by an effect observed in checkout, consistent with the dataset annotation. Time ordering and an injection label are evidence for this case study; they are not a general proof of causality from logs. Lost telemetry and reduced workload also affect the available measurements.

**Speaker point:** “A dependency can fail quietly while its caller generates most of the visible errors. We need component relationships and message context, not a ranking of error counts.”

## Case 4: carts code fault, concurrent database symptom, and the author's later annotation

**Source annotation:** carts, code-level F1. Injection: **2024-11-22 02:40:03Z**. The recording has 84,665 log rows; 70,396 fall in the fixed windows.

**Observed sequence:** carts rows **44327–44329**, **02:40:21Z** (**+18 seconds**), describe an exception connecting to `carts-db:27017`, `MongoSocketOpenException`, and connection refusal. This is one post-injection match of the specific Mongo socket exception pattern, with none before.

An unsupported-method warning is independently present within the fixed window: row **51470**, **02:42:51Z** (**+168 seconds**), contains `Request method 'POST' not supported`. This pattern has **0 baseline and 448 fault-window matches**. Because that warning contains none of the generic keywords, the generic match count misses this message family. Across the complete recording there are **569 post-injection unsupported-POST matches**, with none before.

**Separate author annotation:** `root_cause.txt` identifies an unsupported-POST warning at **02:51:59.404638Z**, **+716.405 seconds**. That referenced occurrence is **outside the ten-minute fault window** and inside the complete recording, which ends at 02:52:03Z. It is the same warning family already observed at +168 seconds. The report preserves the author annotation separately and marks it outside the fixed window; it does not count that later occurrence in the 448 fixed-window matches.

**Observed metrics:** carts error median rises from 0 to 2.2. Memory median rises from 329,826,304 to 446,873,600 (**1.35×**). The median `latency-90` value falls from 0.0467230 to 0.0247085 (**0.53×**), while its p95 across observed time samples rises from 0.0975 to 1.189014 (**12.20×**). A request can fail quickly, so a lower latency median cannot by itself establish recovery.

**Interpretation:** the early database connection symptom is real, but this recording does not justify replacing the author's code-fault annotation with a proven database root cause. The later annotation specifically points to the unsupported-method warning. The combination of errors, the tail of the latency series, memory behavior and warning context is more informative than median latency or generic error counts alone. Establishing the implementation-level cause would require the injected code change and request-level analysis.

**Speaker point:** “We distinguish the first observed symptom from the annotated cause. A fast response can still be a failed request, and a warning may be more diagnostic than an exception.”

## Implications for the diagnosis system

These observations motivate baseline-relative multivariate features, component-level ranking, separate handling of missing telemetry, and evidence that retains time and service identity. Generic log expressions are useful filters, but they cannot substitute for parsed message templates or dependency-aware diagnosis. A displayed explanation should distinguish a model's ranked candidate, observed supporting signals, the dataset's annotation, and unresolved alternatives.

The four cases were selected for a presentation because they demonstrate different failure mechanisms and misleading signals. They must not be used to choose a winning model or claim generalization. Quantitative accuracy, held-out evaluation and inference performance belong to the separate benchmark results.

## Provenance, attribution and license declarations

Source mirror: [author's RCAEval Parquet dataset, pinned revision](https://huggingface.co/datasets/phamquiluan/RCAEval/tree/8b6c06a7a15bcecdbf70b611a13b789c5925dc17). Original release: [Zenodo record 14590730](https://zenodo.org/records/14590730), DOI [10.5281/zenodo.14590730](https://doi.org/10.5281/zenodo.14590730). Benchmark implementation and background: [official RCAEval repository](https://github.com/phamquiluan/RCAEval).

The original Zenodo dataset declares **CC-BY-4.0**; the author's mirror card declares **MIT**. This project preserves original attribution and records both declarations rather than treating the mirror as resolving that difference. The raw public data are not committed here.

Citation: Pham, Luan; Zhang, Hongyu; Ha, Huong; Salim, Flora; Zhang, Xiuzhen. *RCAEval: A Benchmark for Root Cause Analysis of Microservice Systems with Telemetry Data*. Companion Proceedings of The ACM Web Conference 2025, pp. 777–780.

The generated JSON records SHA256 for logs, metrics and injection times. The reviewed raw log hashes are:

| Case | `logs.parquet` SHA256 |
| --- | --- |
| `re2ss_carts_delay_1` | `63658d9ad8e0e88f1b82d811219f1dde863e4603ffe1d62cde15fdca10d64488` |
| `re2ss_orders_cpu_1` | `4885fb15dd12517fa77d0e5b4e1ebce85954308e5cf353c1c89aef9c64d19ec1` |
| `re3ob_emailservice_f1_1` | `463675c417315ef5538c4b728698e6964bf0fe618daa94f06693f4f54989d511` |
| `re3ss_carts_f1_1` | `eea9d351ff71dbd1eb2bf77a39db60dc8dc1cead962d8672ffb41627dae9bfbb` |

The carts F1 `root_cause.txt` SHA256 is `915d20898a9754a00cf72a613065c3c01c04e5389766c88c260ba2fe845f3e4a`.
