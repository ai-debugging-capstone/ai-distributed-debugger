#!/usr/bin/env python3
"""Publish verified diagnosis evidence and figures without fitting any model."""

from __future__ import annotations

import argparse
import gzip
import hashlib
import io
import json
from collections import Counter
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[1]
MODEL_NAMES = (
    "logistic_regression", "random_forest", "hist_gradient_boosting", "extra_trees"
)
LABELS = {
    "logistic_regression": "Logistic regression",
    "random_forest": "Random forest",
    "hist_gradient_boosting": "Histogram gradient boosting",
    "extra_trees": "ExtraTrees (validation selected)",
    "max_robust_shift": "Max robust shift",
    "training_service_prior": "Training service prior",
    "dowhy": "DoWhy GCM",
    "isolation_forest": "IsolationForest",
}


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path: Path, payload: Any) -> None:
    path.write_text(
        json.dumps(payload, indent=2, sort_keys=True, allow_nan=False) + "\n",
        encoding="utf-8",
    )


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def pct(value: float) -> str:
    return f"{100 * value:.1f}%"


def interval(metric: dict[str, Any]) -> str:
    low, high = metric["hit_at_1_bootstrap_95"]
    return f"{pct(low)}–{pct(high)}"


def label(name: str) -> str:
    if name.startswith("public_"):
        return "Public-trained " + LABELS[name.removeprefix("public_")].replace(
            " (validation selected)", ""
        )
    return LABELS.get(name, name)


def markdown_table(headers: list[str], rows: list[list[Any]]) -> str:
    def clean(value: Any) -> str:
        return str(value).replace("|", "\\|").replace("\n", " ")

    return "\n".join(
        ["| " + " | ".join(headers) + " |", "| " + " | ".join(["---"] * len(headers)) + " |"]
        + ["| " + " | ".join(map(clean, row)) + " |" for row in rows]
    )


def audit_cases(
    report: dict[str, Any], ledger: list[dict[str, Any]], predictions: dict[str, Any]
) -> list[dict[str, Any]]:
    """Join labels after prediction, and fail publication if scored totals disagree."""
    by_id = {row["case_id"]: row for row in ledger}
    if len(by_id) != len(ledger):
        raise ValueError("duplicate cases in evidence ledger")
    membership = report["split_membership"]
    if sum(map(len, membership.values())) != len(set().union(*map(set, membership.values()))):
        raise ValueError("development split membership overlaps")
    winner = report["selection"]["validation_winner"]
    development = set().union(*map(set, membership.values()))
    external = set(by_id) - development
    groups = [(s, ids, predictions[winner][s], report["models"][winner][s]) for s, ids in membership.items()]
    groups.append((
        "RE2 transfer", sorted(external), predictions["external_transfer"][winner],
        report["external_transfer"]["models"][winner],
    ))
    rows = []
    for scope, ids, ranked, metrics in groups:
        hits = 0
        for case_id in ids:
            case = by_id[case_id]
            candidates = ranked.get(case_id, [])
            names = [item["candidate_id"] for item in candidates]
            if len(names) != len(set(names)):
                raise ValueError("duplicate ranked candidate")
            rank = names.index(case["root_cause"]) + 1 if case["root_cause"] in names else None
            hits += rank == 1
            rows.append({
                "case_id": case_id, "source_case": case["source_case"],
                "dataset": case["dataset"], "system": case["system"],
                "fault_type": case["fault_type"], "root_cause": case["root_cause"],
                "scope": scope, "model": winner,
                "top_candidate": names[0] if names else None, "true_cause_rank": rank,
                "candidate_count": case["candidate_count"],
                "root_present": case["root_present"], "missing_prediction": not candidates,
            })
        if len(ids) != metrics["cases"] or abs(hits / len(ids) - metrics["hit_at_1"]) > 1e-12:
            raise ValueError(f"prediction audit disagrees with reported metrics: {scope}")
    return sorted(rows, key=lambda row: (row["scope"], row["source_case"]))


def figures(output: Path, report: dict[str, Any], latency: dict[str, Any]) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import numpy as np

    plt.rcParams.update({
        "font.family": "DejaVu Sans", "font.size": 10, "axes.spines.top": False,
        "axes.spines.right": False, "figure.facecolor": "white", "savefig.facecolor": "white",
    })
    names = ["max_robust_shift", *MODEL_NAMES]
    colors = ["#8a98a7", "#5475b4", "#38a088", "#b184c6", "#e59a3a"]
    scopes = ["train", "validation", "test", "RE2 transfer"]
    fig, ax = plt.subplots(figsize=(13, 6.6), layout="constrained")
    x = np.arange(len(scopes))
    for i, (name, color) in enumerate(zip(names, colors, strict=True)):
        values, lower, upper = [], [], []
        for scope in scopes:
            if scope == "RE2 transfer":
                group = "baselines" if name == "max_robust_shift" else "models"
                metric = report["external_transfer"][group][name]
            else:
                metric = report["baseline"][scope] if name == "max_robust_shift" else report["models"][name][scope]
            value = 100 * metric["hit_at_1"]
            low, high = metric["hit_at_1_bootstrap_95"]
            values.append(value)
            lower.append(max(0, value - 100 * low))
            upper.append(max(0, 100 * high - value))
        bars = ax.bar(x + (i - 2) * 0.16, values, 0.15, label=label(name), color=color)
        ax.errorbar(x + (i - 2) * 0.16, values, yerr=[lower, upper], fmt="none", ecolor="#334155", capsize=2, lw=0.8)
        ax.bar_label(bars, [f"{v:.0f}" for v in values], padding=4, fontsize=8)
    ax.set_xticks(x, ["Training\n150 RE1 cases", "Validation / selection\n50 RE1 cases", "Held-out test\n50 RE1 cases", "Untouched transfer\n180 RE2 cases"])
    ax.set(ylim=(0, 118), ylabel="Correct first-ranked service (%)", title="Public RCAEval: separate fitting, selection, test and transfer results")
    ax.set_yticks([0, 25, 50, 75, 100])
    ax.grid(axis="y", alpha=0.18)
    ax.set_axisbelow(True)
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.16), ncol=3, frameon=False)
    fig.suptitle("Error bars: 95% case-bootstrap intervals; training performance is not held-out accuracy", fontsize=10, y=0.96)
    fig.savefig(output / "public-hit-at-1.png", dpi=160)
    plt.close(fig)

    winner = report["selection"]["validation_winner"]
    selected = report["external_transfer"]["models"][winner]["by"]["fault_type"]
    baseline = report["external_transfer"]["baselines"]["max_robust_shift"]["by"]["fault_type"]
    faults = sorted(selected)
    x = np.arange(len(faults))
    fig, ax = plt.subplots(figsize=(10.8, 5.3), layout="constrained")
    for offset, values, name, color in [
        (-0.19, baseline, "Max robust shift", colors[0]),
        (0.19, selected, label(winner), colors[-1]),
    ]:
        heights = [100 * values[f]["hit_at_1"] for f in faults]
        bars = ax.bar(x + offset, heights, 0.36, label=name, color=color)
        ax.bar_label(bars, [f"{v:.1f}%" for v in heights], padding=4, fontsize=9)
    ax.set_xticks(x, [f"{fault}\nn={selected[fault]['cases']}" for fault in faults])
    ax.set(ylim=(0, 115), ylabel="Correct first-ranked service (%)", title="RE2 transfer: delay and packet loss remain the main weaknesses")
    ax.grid(axis="y", alpha=0.18)
    ax.set_axisbelow(True)
    ax.legend(loc="lower right", frameon=False)
    fig.savefig(output / "transfer-by-fault.png", dpi=160)
    plt.close(fig)

    components, delays = latency["components"], latency["delays_ms"]
    matrix = np.full((len(components), len(delays)), np.nan)
    counts: dict[tuple[int, int], tuple[int, int]] = {}
    for i, component in enumerate(components):
        for j, delay in enumerate(delays):
            cases = [c for c in latency["cases"] if c["component"] == component and c["delay_ms"] == delay]
            hits = sum(c["models"]["dowhy"]["true_cause_rank"] == 1 for c in cases)
            if cases:
                matrix[i, j] = hits / len(cases)
            counts[i, j] = hits, len(cases)
    fig, ax = plt.subplots(figsize=(9.5, 5.7), layout="constrained")
    im = ax.imshow(matrix, vmin=0, vmax=1, cmap="YlGnBu", aspect="auto")
    for (i, j), (hits, count) in counts.items():
        ax.text(j, i, f"{pct(matrix[i, j])}\n{hits}/{count} cases", ha="center", va="center", color="white" if matrix[i, j] > 0.7 else "#15253c", fontsize=11)
    ax.set_xticks(range(len(delays)), [f"{delay:g}" for delay in delays])
    ax.set_yticks(range(len(components)), components)
    ax.set(xlabel="Injected intrinsic delay (ms)", ylabel="Injected component", title="DoWhy latency diagnosis: controlled synthetic stress test")
    ax.spines[["top", "right", "bottom", "left"]].set_visible(False)
    colorbar = fig.colorbar(im, ax=ax, shrink=0.9, ticks=[0, 0.5, 1])
    colorbar.ax.set_yticklabels(["0%", "50%", "100%"])
    fig.suptitle("Each cell uses the recorded seeds; this is separate from public-data accuracy", fontsize=10)
    fig.savefig(output / "dowhy-latency-heatmap.png", dpi=160)
    plt.close(fig)


def build_report(
    report: dict[str, Any], ledger: list[dict[str, Any]], latency: dict[str, Any],
    manifest: dict[str, Any], source_manifest: dict[str, Any], audit: list[dict[str, Any]],
    smoke: dict[str, Any] | None = None,
    evaluation_audit: dict[str, Any] | None = None,
    live_smokes: dict[str, Any] | None = None,
) -> str:
    winner = report["selection"]["validation_winner"]
    selected = report["models"][winner]
    transfer = report["external_transfer"]["models"][winner]
    test = selected["test"]
    counts = Counter(case["dataset"] for case in ledger)
    errors = [row for row in audit if row["scope"] in ("test", "RE2 transfer") and row["true_cause_rank"] != 1]
    fault_errors = Counter(row["fault_type"] for row in errors if row["scope"] == "RE2 transfer")
    missing = sum(row["missing_prediction"] for row in audit)
    root_missing = sum(not row["root_present"] for row in audit)
    public_rows = []
    for name in MODEL_NAMES:
        entry = report["models"][name]
        ext = report["external_transfer"]["models"][name]
        public_rows.append([
            label(name), pct(entry["train"]["hit_at_1"]), pct(entry["validation"]["hit_at_1"]),
            f"{entry['validation']['mrr']:.3f}", pct(entry["test"]["hit_at_1"]),
            interval(entry["test"]), pct(ext["hit_at_1"]), interval(ext),
        ])
    for name in ("max_robust_shift", "training_service_prior"):
        test_baseline = report["additional_test_baselines"][name]
        ext = report["external_transfer"]["baselines"][name]
        public_rows.append([
            label(name), pct(report["baseline"]["train"]["hit_at_1"]) if name == "max_robust_shift" else "—",
            pct(report["baseline"]["validation"]["hit_at_1"]) if name == "max_robust_shift" else "—", "—",
            pct(test_baseline["hit_at_1"]), interval(test_baseline), pct(ext["hit_at_1"]), interval(ext),
        ])
    timing_rows = [[
        label(name), f"{report['models'][name]['fit_seconds']:.3f}",
        f"{report['models'][name]['test']['ranking_latency']['p50_ms']:.2f}",
        f"{report['models'][name]['test']['ranking_latency']['p95_ms']:.2f}",
        f"{report['external_transfer']['models'][name]['ranking_latency']['p50_ms']:.2f}",
        f"{report['external_transfer']['models'][name]['ranking_latency']['p95_ms']:.2f}",
    ] for name in MODEL_NAMES]
    latency_rows = [[
        label(name), str(metric["cases"]), pct(metric["hit_at_1"]), pct(metric["hit_at_3"]),
        f"{metric['mrr']:.3f}", f"{metric['p50_diagnosis_ms']:.2f}", f"{metric['p95_diagnosis_ms']:.2f}",
        str(metric["fallback_cases"]),
    ] for name, metric in latency["overall"].items()]
    stress = report.get("unseen_system_stress", {}).get("models", {})
    stress_table = markdown_table(
        ["Separately fitted model", "Sock Shop cases", "Hit@1", "Hit@3", "MRR"],
        [[label(name).replace(" (validation selected)", ""), m["cases"], pct(m["hit_at_1"]), pct(m["hit_at_3"]), f"{m['mrr']:.3f}"] for name, m in stress.items()],
    ) if stress else "This optional stress test was not run."
    error_table = markdown_table(
        ["Scope", "Recorded case", "Annotated service", "First prediction", "True rank"],
        [[r["scope"], f"`{r['source_case']}`", r["root_cause"], r["top_candidate"], r["true_cause_rank"]] for r in errors],
    )
    healthy = latency["healthy_controls"]
    latency_failures = Counter(
        (case["component"], case["delay_ms"]) for case in latency["cases"]
        if case["models"]["dowhy"]["true_cause_rank"] != 1
    )
    latency_failure_text = "; ".join(
        f"{component} at {delay:g} ms: {count} misses"
        for (component, delay), count in sorted(latency_failures.items())
    ) or "no rank-1 misses in this matrix"
    feature_count = len(selected["feature_schema"])
    revision = report["source"]["revision"]
    transfer_note = (
        "All four saved public classifiers were also evaluated on these exact 75 cases without refitting. "
        "Their feature windows stop at the common detector's first trigger; future observations are excluded. "
        "This directly measures transfer to a different telemetry domain."
        if latency.get("supervised_transfer") else "This matrix did not include the public classifiers."
    )
    smoke_text = ""
    if smoke is not None:
        analysis = smoke["analysis"]
        smoke_text = (
            "\n\nThe separately recorded [Docker integration smoke](multivariate-smoke-docker.json) "
            f"reports `passed={str(smoke['passed']).lower()}` with active provider "
            f"`{analysis['active_provider']}`, {analysis['baseline_samples']} healthy samples, "
            f"{analysis['incident_samples']} incident samples and {analysis['feature_count']} "
            f"features. Its actual artifact hash is `{analysis['artifact_sha256']}`. "
            "The payment candidate ranks first in this single controlled synthetic case, and "
            "candidate probabilities are null. This verifies artifact loading, shared features "
            "and provider provenance inside the worker image; it is not an accuracy estimate "
            "or a captured production failure. The JSON records the container's package versions "
            "separately from the training environment."
        )
    audit_text = ""
    if evaluation_audit is not None:
        audit_text = (
            "\n\nThe independent [source and reproducibility audit](evaluation-audit.json) "
            f"records status `{evaluation_audit['status']}` and "
            f"{len(evaluation_audit['issues'])} unresolved issues. It checks complete-case "
            "partitions, source checksums and duplicate recordings, numeric feature/metadata "
            "invariance, saved-model training membership and prediction reproduction. "
            "Its score-reproduction notes distinguish floating-point batch effects from "
            "ranking changes rather than treating every last-bit difference as a diagnosis error."
        )
    optional_files = ""
    if smoke is not None:
        optional_files += "\n- [multivariate-smoke-docker.json](multivariate-smoke-docker.json): actual optional-provider execution inside the worker image."
    if evaluation_audit is not None:
        optional_files += "\n- [evaluation-audit.json](evaluation-audit.json): independent source, leakage and prediction-reproduction checks."
    if live_smokes:
        smoke_text += (
            "\n\nTwo separate live-stack checks send controlled synthetic telemetry through "
            "the running API, worker and PostgreSQL. They test persisted integration output, "
            "rather than replaying a production incident or expanding the accuracy sample:"
        )
        for filename, live in sorted(live_smokes.items()):
            provider = live["analysis"]["active_provider"]
            status = live.get("status", "passed" if live.get("passed") else "failed")
            first = min(live["candidates"], key=lambda item: item["rank"])
            smoke_text += (
                f"\n\n- [{provider} live-stack evidence]({filename}): status `{status}`, "
                f"first candidate `{first['entity_id']}`, {live['evidence_count']} evidence "
                f"items, {live['graph_edge_count']} stored graph edges and "
                f"{live['recommendation_count']} recommendation. Candidate probabilities "
                "remain null; provider metadata and incident/run IDs are preserved in the JSON."
            )
            optional_files += f"\n- [{filename}]({filename}): synthetic-telemetry smoke through the live API, worker and PostgreSQL."
    return f"""# Diagnosis evaluation — 8 December 2026

The system now trains and evaluates four real multivariate service-ranking models on public failure telemetry, compares existing DoWhy GCM and IsolationForest implementations on a controlled latency grid, and preserves per-case evidence for review. **Keep DoWhy as the default latency diagnosis engine.** The public-data challenger, {label(winner)}, is available as an explicit optional engine, with honest fallback when its artifact or usable baseline is absent.

The validation-selected model ranks the annotated service first in **{round(test['hit_at_1'] * test['cases'])}/{test['cases']} RE1 test cases ({pct(test['hit_at_1'])})** and **{round(transfer['hit_at_1'] * transfer['cases'])}/{transfer['cases']} untouched RE2 cases ({pct(transfer['hit_at_1'])})**. These are benchmark service-localization results, not a production accuracy claim, a discovered code-level explanation, or calibrated probabilities of causation. On the paired synthetic latency grid, DoWhy remains stronger at {pct(latency['overall']['dowhy']['hit_at_1'])} Hit@1.

## What was actually run

1. Download pinned, existing RCAEval failure recordings; verify every selected source file's size and SHA-256 before training. No telemetry was invented for the public benchmark.
2. For every observed candidate service, compare the {report['windows']['healthy_seconds']}-second healthy window immediately before injection with the first {report['windows']['fault_seconds']} seconds after injection. Extract {feature_count} numeric features describing robust shifts, positive and negative changes, anomaly fractions, onset, trends, missingness and relative severity across CPU, memory, disk, latency, network, errors, traffic and other signals.
3. Split **complete failure cases**, keeping all candidate services and time samples together. Fit preprocessing and estimators on 150 RE1 cases; use 50 RE1 cases for model selection; report the other 50 RE1 cases once as the test partition. Evaluate 180 RE2 cases excluded from fitting and selection.
4. Train scikit-learn LogisticRegression, RandomForestClassifier, HistGradientBoostingClassifier and ExtraTreesClassifier. Imputation is fitted on training features; logistic regression also standardizes them. Tree and logistic class weights address the many negative candidate rows. Fixed seeds and bounded CPU execution make the runs reproducible in the recorded environment.
5. Rank candidates, retain every evaluation case, compare a maximum robust-shift baseline and a training-service-frequency prior, save complete per-case predictions, and inspect selected raw logs independently.
6. Test component and severity sensitivity on a separate, explicitly **controlled synthetic** synchronous latency system. DoWhy, IsolationForest and the saved public models see the same case identities and common detection trigger. {transfer_note}

The model inputs contain no service names, case IDs, dataset IDs, system IDs, fault annotations or target labels. An annotation is used to define evaluation windows and score the ranking after prediction. The online adapter uses the same feature function; it obtains windows from the detected incident rather than a known injection timestamp. Public full-window metrics therefore do not measure early online detection quality. There is no LLM dependency in these diagnosis models.

## Public data, provenance and attribution

{markdown_table(['Dataset', 'Failure cases in this run'], [[name, n] for name, n in sorted(counts.items())])}

There are {len(ledger)} distinct metric cases and {report['observed_cases']['candidate_rows']:,} candidate-service rows. The verified download selection also includes four log case studies, two of them RE3 code-fault recordings used only for qualitative analysis; RE3 is not part of the classifier's numerical benchmark. This is a documented subset of RCAEval, not an evaluation of every case in the full collection. Online Boutique is abbreviated OB and Sock Shop SS. The included applications and injected faults limit generalization to other systems.

Source: [author's RCAEval Parquet mirror at immutable revision `{revision}`]({report['source']['mirror_url']}); original dataset [Zenodo DOI {report['source']['original_dataset_doi']}]({report['source']['original_dataset_url']}). The successful download manifest verifies **{source_manifest['verified_files']:,} files / {source_manifest['verified_bytes']:,} bytes**. [source-download-manifest.json](source-download-manifest.json) preserves pinned per-file URLs, sizes and checksums. Source checksums and selection are also linked from [results.json](results.json).

**License discrepancy:** the original Zenodo dataset declares **{report['source']['original_license']}**; the author's mirror card declares **{report['source']['mirror_card_license']}**. These source declarations differ. Preserve original attribution and consult the original terms; this importer does not resolve or relicense the data. Raw recordings and trained pickle artifacts remain outside this published evidence directory.

Citation: {report['source']['citation']}

## Model comparison and selection

{markdown_table(['Model', 'Train Hit@1', 'Validation Hit@1', 'Validation MRR', 'RE1 test Hit@1', 'Test 95% CI', 'RE2 Hit@1', 'RE2 95% CI'], public_rows)}

![Public ranking results with confidence intervals](public-hit-at-1.png)

Selection first requires validation ranking p95 within the configured {report['selection']['max_p95_ranking_ms']:g} ms budget, then uses **validation Hit@1, followed by validation MRR**, with deterministic tie breaking. ExtraTrees, random forest and histogram gradient boosting tie at {pct(selected['validation']['hit_at_1'])} validation Hit@1; ExtraTrees wins on validation MRR ({selected['validation']['mrr']:.3f}). Random forest's stronger held-out test score does not retroactively change the selection. The selected artifact is still fitted only on the original 150 training cases; validation and test examples were not added afterward. The 100% training scores of the tree models demonstrate fitting capacity and must not be presented as held-out accuracy.

Hit@1/3/5 means that the annotated service appears within the first 1/3/5 candidates; MRR is the mean reciprocal true-service rank, with a missing answer scored zero. Each reported 95% Hit@1 interval uses 500 whole-case bootstrap resamples, seed {report['seed']}. Intervals describe sampling uncertainty within this selected benchmark; repeated injections share applications and conditions, so these intervals do not establish uncertainty for an arbitrary production population. Published JSON also includes nDCG, MAP, prediction coverage, per-system/per-fault/per-service breakdowns and macro averages.

The primary split stratifies by dataset, system, annotated service and fault type. Five repetitions per RE1 stratum yield 3 training, 1 validation and 1 test case. It tests **new repetitions of known service/fault combinations**, not an entirely unseen application or service. RE2 is an untouched second-recording transfer set; it still shares applications and many mechanisms with RE1. Its socket fault category was absent from the RE1 fault types. No model selection used RE2 scores.

## Runtime measurements and saved models

{markdown_table(['Model', 'Fit seconds', 'RE1 rank p50 ms', 'RE1 rank p95 ms', 'RE2 rank p50 ms', 'RE2 rank p95 ms'], timing_rows)}

Public ranking timings measure one case's already extracted numeric features, including matrix construction and classifier inference, in a single local process. **They exclude raw telemetry loading, feature extraction, detection, database access and network transport.** These timings are diagnostic measurements without a production throughput or service-level guarantee. Fit time includes training preprocessing and the classifier; the complete public benchmark took {report['elapsed_seconds']:.3f} seconds in the captured environment.

Environment: {', '.join(f'{name} {value}' for name, value in sorted(report['environment'].items()))}. The exact model hashes, feature version `{manifest['feature_version']}`, training counts and selection are preserved in [model-manifest.json](model-manifest.json). We publish hashes rather than pickle payloads; load only trusted local artifacts. Classifier outputs are uncalibrated ranking relevance. The worker leaves `probability` null.

## Failure audit and transfer weaknesses

The selected-model audit checks all {len(audit)} cases against saved predictions and refuses publication if its Hit@1 totals disagree with the result JSON. It finds **{missing} missing predictions** and **{root_missing} cases whose annotated root is unobserved**. These happen to be zero in this run; the evaluator retains such cases and counts missing or unobservable answers as misses rather than excluding them. [case-audit.json](case-audit.json) preserves the joined evaluation metadata, true rank and first prediction for each case; none of that annotation is a model feature.{audit_text}

ExtraTrees misses {sum(row['scope'] == 'test' for row in errors)} RE1 test cases and {sum(row['scope'] == 'RE2 transfer' for row in errors)} RE2 transfer cases at rank 1. The RE2 misses comprise {', '.join(f'{n} {fault}' for fault, n in sorted(fault_errors.items()))}. It achieves {pct(transfer['hit_at_3'])} RE2 Hit@3 and {pct(transfer['hit_at_5'])} Hit@5, so shortlists help but do not solve every case. Packet loss and injected delay can create stronger downstream symptoms than the injected service; a strong shift alone does not establish an initiating cause.

![RE2 results by fault type](transfer-by-fault.png)

All selected-model held-out rank-1 errors are shown below. These are annotation-versus-ranking mismatches; this table does not independently prove the physical mechanism of each failure.

{error_table}

An additional application-transfer stress test fits a **separate** model on the Online Boutique portion of the 150-case training partition only, then evaluates all 215 Sock Shop recordings across RE1 and RE2. It excludes every Sock Shop example from this fit. These scores concern separately fitted stress models and do not describe the saved primary artifact.

{stress_table}

## Latency: paired components and severities

The matrix uses {len(latency['components'])} components ({', '.join(latency['components'])}), {len(latency['delays_ms'])} injected delays ({', '.join(f'{v:g}' for v in latency['delays_ms'])} ms), and seeds {', '.join(map(str, latency['seeds']))}: {len(latency['cases'])} fault cases. Each experiment supplies {latency['healthy_baseline_windows_per_case']} earlier healthy 10-second buckets. Missing diagnoses and DoWhy fallbacks are counted as misses for that provider; a fallback is never credited as a DoWhy result. Full case IDs, ranks, signed attribution scores, model hashes and provider metadata appear in [latency-matrix.json](latency-matrix.json).

{markdown_table(['Provider', 'Cases', 'Hit@1', 'Hit@3', 'MRR', 'p50 diagnosis ms', 'p95 diagnosis ms', 'Fallbacks'], latency_rows)}

![DoWhy sensitivity by component and injected latency](dowhy-latency-heatmap.png)

DoWhy's rank-1 misses are concentrated in these component/severity cells: **{latency_failure_text}**. Increasing injected delay does not guarantee a more accurate first diagnosis in this fixture; the aggregate score hides that sensitivity. The heatmap preserves the denominator in every cell so three-seed results are not mistaken for a large sample.

This is a supplied, synchronous additive latency DAG. DoWhy's attribution is conditional on that graph, measured common causes and stable healthy mechanisms. It does not prove a lock, code defect or resource mechanism. DoWhy scores are signed anomaly contributions; IsolationForest scores measure abnormality; supervised scores express classifier relevance. None is a calibrated causal probability, and scores from different engines are not directly comparable.

The matrix timing scopes also differ: DoWhy diagnosis includes baseline fitting on the first use of a cached graph and subsequent attribution; IsolationForest diagnosis measures prediction, with healthy fitting timed separately; public-model diagnosis includes shared feature extraction plus saved-model prediction without refitting. These p50/p95 columns are **not a complete end-to-end speed ranking**. See `timing_policy` in the JSON for the separate IsolationForest fit cost and cache policy. Public-table timings above exclude extraction and must not be equated to this matrix's supervised diagnosis timings.

Healthy controls recorded {healthy['cases']} experiments / {healthy['observation_windows']} observed windows ({healthy['observed_healthy_seconds']} seconds): the common detector created {healthy['shared_detector_false_incidents']} false incidents and IsolationForest flagged {healthy['isolation_forest_flagged_windows']} windows. This short synthetic exposure cannot establish a production false-alert rate. DoWhy is not scored on the public metric-only cases because the importer does not invent a defensible causal graph for those recordings. Its synthetic {pct(latency['overall']['dowhy']['hit_at_1'])} and the public ExtraTrees {pct(transfer['hit_at_1'])} describe different tasks and cannot be compared as if they share a test set.

## Presentation evidence and practical decision

[LOG_CASE_STUDIES.md](LOG_CASE_STUDIES.md) reviews four actual recordings with timestamps, source rows, pre/post counts and selected excerpts. The machine-readable, already redacted evidence is preserved in [log-case-analysis.json](log-case-analysis.json). Counts are matching log rows, not unique failures or proof of causation; the study explicitly distinguishes pre-existing Zipkin noise, resource changes, application exceptions and propagated symptoms. Log cases are selected qualitative evidence and do not add observations to the numerical accuracy denominator.

The measured decision is to **retain DoWhy as the default latency engine**, retain IsolationForest as a comparison/anomaly tool, and expose public-trained multivariate ranking as an optional challenger for broader resource and network patterns. The paired latency results do not justify replacing DoWhy. Further work should use captured OpenTelemetry incidents with independently reviewed labels, evaluate the optional engine prospectively, measure earlier detection windows and missing modalities, and collect a longer healthy exposure. Promoting a new default requires compatible-case diagnosis improvement and acceptable end-to-end latency, not public-data validation alone.

## Reproduce from the repository root

Install the project's declared benchmark dependencies, then run these PowerShell commands. The first command downloads the pinned selection; the second trains models and therefore overwrites local ignored model artifacts. This publication script only reads results and verifies hashes; it never retrains or regenerates source data.

```powershell
.venv\\Scripts\\python.exe scripts\\fetch_failure_datasets.py --datasets re1ob re1ss re2ob re2ss --log-cases re2ss_carts_delay_1 re2ss_orders_cpu_1 re3ob_emailservice_f1_1 re3ss_carts_f1_1
.venv\\Scripts\\python.exe scripts\\run_diagnosis_benchmark.py --seed 42
.venv\\Scripts\\python.exe -m rca.latency_benchmark --multivariate-model-dir artifacts/multivariate-rcaeval-v1 --output .runtime/benchmarks/latency-matrix-transfer.json
.venv\\Scripts\\python.exe scripts\\analyze_failure_logs.py
.venv\\Scripts\\python.exe scripts\\publish_diagnosis_report.py
.venv\\Scripts\\python.exe -m pytest tests/rca -q
```

The optional worker is enabled explicitly after local training, with `RCA_ANALYSIS_ENGINE=multivariate` and `RCA_MULTIVARIATE_MODEL_PATH=artifacts/multivariate-rcaeval-v1/extra_trees.pkl` (use the path inside the worker container when deploying with Compose). It validates the trusted artifact and feature version, requires a usable run-specific healthy baseline, and records the actual active provider and fallback reason. The default remains `RCA_ANALYSIS_ENGINE=dowhy`. Early or incomplete observations can invoke fallback; the interface never claims that an unavailable classifier ran.{smoke_text}

## Published evidence files

- [results.json](results.json): aggregate metrics, exact split membership, source revision, environment and limits.
- [case-ledger.json](case-ledger.json): every observed public case, window sizes, candidates and root observability.
- [case-audit.json](case-audit.json): selected-model prediction audit for all partitions.
- [predictions.json.gz](predictions.json.gz): deterministic gzip of all model/baseline per-case rankings, including transfer and separate application stress results.
- [latency-matrix.json](latency-matrix.json): paired synthetic grid and timing/provenance policies.
- [model-manifest.json](model-manifest.json) and [source-download-manifest.json](source-download-manifest.json): exact model/source identity.
- [log-case-analysis.json](log-case-analysis.json) and [LOG_CASE_STUDIES.md](LOG_CASE_STUDIES.md): redacted qualitative evidence and interpretation.{optional_files}
- [evidence-manifest.json](evidence-manifest.json): SHA-256 and byte counts of this publication's generated files.
"""


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--benchmark-dir", type=Path, default=PROJECT_ROOT / ".runtime/benchmarks/rcaeval")
    parser.add_argument("--model-dir", type=Path, default=PROJECT_ROOT / "artifacts/multivariate-rcaeval-v1")
    parser.add_argument("--latency", type=Path, help="Defaults to the supervised-transfer matrix when available")
    parser.add_argument("--output-dir", type=Path, default=PROJECT_ROOT / "docs/benchmarks/2026-12-08")
    args = parser.parse_args()
    report = read_json(args.benchmark_dir / "results.json")
    ledger = read_json(args.benchmark_dir / "case-ledger.json")
    predictions = read_json(args.benchmark_dir / "predictions.json")
    manifest_path = args.model_dir / "manifest.json"
    manifest = read_json(manifest_path)
    if manifest["source_revision"] != report["source"]["revision"]:
        raise ValueError("model and report source revisions disagree")
    if manifest["validation_selected_model"] != report["selection"]["validation_winner"]:
        raise ValueError("model and report selections disagree")
    for item in manifest["models"].values():
        if digest(args.model_dir / item["file"]) != item["sha256"]:
            raise ValueError(f"model checksum mismatch: {item['file']}")
    source_info = report["source"]["download_manifests"]
    if len(source_info) != 1:
        raise ValueError("publication expects one explicit successful source download selection")
    source_path = PROJECT_ROOT / "data/raw/rcaeval" / report["source"]["revision"] / source_info[0]["file"]
    if digest(source_path) != source_info[0]["sha256"]:
        raise ValueError("source manifest checksum differs from fitted benchmark")
    source_manifest = read_json(source_path)
    if not source_manifest["complete"]:
        raise ValueError("cannot publish an incomplete source selection")
    latency_path = args.latency
    if latency_path is None:
        options = [PROJECT_ROOT / ".runtime/benchmarks" / name for name in ("latency-matrix-transfer.json", "latency-matrix.json")]
        latency_path = next((p for p in options if p.is_file()), options[0])
    latency = read_json(latency_path)
    for name, item in latency.get("supervised_transfer", {}).get("models", {}).items():
        if item["sha256"] != manifest["models"][name.removeprefix("public_")]["sha256"]:
            raise ValueError("latency transfer used a different model artifact")
    smoke_path = PROJECT_ROOT / ".runtime/benchmarks/multivariate-smoke-docker.json"
    smoke = read_json(smoke_path) if smoke_path.is_file() else None
    if smoke and smoke["analysis"]["artifact_sha256"] != manifest["models"][smoke["analysis"]["model_name"]]["sha256"]:
        raise ValueError("container smoke used a different model artifact")
    audit_path = PROJECT_ROOT / ".runtime/benchmarks/evaluation-audit.json"
    evaluation_audit = read_json(audit_path) if audit_path.is_file() else None
    live_smokes = {}
    for name in ("dowhy-live-smoke.json", "multivariate-live-smoke.json"):
        path = PROJECT_ROOT / ".runtime/benchmarks" / name
        if path.is_file():
            live = read_json(path)
            if live.get("mode") != "live":
                raise ValueError("live-stack evidence does not identify live mode")
            if (
                live["analysis"].get("artifact_sha256")
                and live["analysis"]["artifact_sha256"] != manifest["models"][live["analysis"]["model_name"]]["sha256"]
            ):
                raise ValueError("live-stack smoke used a different model artifact")
            if any(item["probability"] is not None for item in live["candidates"]):
                raise ValueError("smoke evidence unexpectedly claims calibrated probabilities")
            live_smokes[name] = live
    audit = audit_cases(report, ledger, predictions)
    output = args.output_dir
    output.mkdir(parents=True, exist_ok=True)
    copies = {
        "results.json": args.benchmark_dir / "results.json",
        "case-ledger.json": args.benchmark_dir / "case-ledger.json",
        "latency-matrix.json": latency_path, "model-manifest.json": manifest_path,
        "source-download-manifest.json": source_path,
        "log-case-analysis.json": PROJECT_ROOT / ".runtime/benchmarks/log-case-analysis.json",
    }
    for name in ("multivariate-smoke-docker.json", "evaluation-audit.json", *live_smokes):
        optional = PROJECT_ROOT / ".runtime/benchmarks" / name
        if optional.is_file():
            copies[name] = optional
    for name, source in copies.items():
        (output / name).write_bytes(source.read_bytes())
    write_json(output / "case-audit.json", {"model": report["selection"]["validation_winner"], "annotation_usage": "Evaluation only, joined after predictions", "cases": audit})
    buffer = io.BytesIO()
    with gzip.GzipFile(fileobj=buffer, mode="wb", filename="", mtime=0) as handle:
        handle.write((args.benchmark_dir / "predictions.json").read_bytes())
    (output / "predictions.json.gz").write_bytes(buffer.getvalue())
    figures(output, report, latency)
    (output / "RESULTS.md").write_text(build_report(report, ledger, latency, manifest, source_manifest, audit, smoke, evaluation_audit, live_smokes), encoding="utf-8")
    names = [*copies, "case-audit.json", "predictions.json.gz", "public-hit-at-1.png", "transfer-by-fault.png", "dowhy-latency-heatmap.png", "RESULTS.md"]
    if (output / "LOG_CASE_STUDIES.md").is_file():
        names.append("LOG_CASE_STUDIES.md")
    write_json(output / "evidence-manifest.json", {
        "schema_version": 1, "benchmark_created_at": report["created_at"],
        "source_revision": report["source"]["revision"], "latency_input": latency_path.name,
        "model_selection": report["selection"],
        "files": [{"file": name, "size_bytes": (output / name).stat().st_size, "sha256": digest(output / name)} for name in sorted(names)],
    })
    print(json.dumps({"status": "published", "output": str(output), "cases": len(audit), "latency_input": latency_path.name, "files": len(names) + 1}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
