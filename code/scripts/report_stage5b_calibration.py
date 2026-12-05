#!/usr/bin/env python3
"""Render frozen Stage 5b calibration evidence; never fit or modify a profile.

Both error series use the stored, same-component/scope validation comparison.
Unsupported predictions remain in the error table and plot. Censored original
operations and missing endpoint pairs remain in separate coverage tables.
Plots describe completed endpoints, not all-offered latency distributions.

Example (run only in an authorized, otherwise idle plotting window)::

    python scripts/report_stage5b_calibration.py \
      --output results/stage5b_calibration_figures_001

No project runtime modules are imported. --no-plot exports the same frozen
tables and provenance receipt without importing matplotlib.
"""
from __future__ import annotations

import argparse
from collections import Counter
import csv
from hashlib import sha256
import json
from pathlib import Path


PROJECT = Path(__file__).resolve().parents[1]
ESTIMATORS = ("measured_constant", "queue")
SCOPES = (
    ("controller_observed_interval", "Controller-observed transition phases"),
    ("monotonic_duration", "Local monotonic intervals"),
    ("same_host_wall_duration", "Cross-process intervals on one host"),
    ("poll_upper_bound", "Global visibility: polling upper bounds"),
)
PHASES = ("prepare_order", "ready_phase", "activate_order")


def _load(path):
    return json.loads(path.read_text())


def _hash(path):
    return sha256(path.read_bytes()).hexdigest()


def _require(condition, message):
    if not condition:
        raise ValueError(message)


def _csv(path, rows):
    if not rows:
        path.write_text("")
        return
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def _prepare(raw, coverage_path):
    names = ("plan.json", "receipt.json", "profile_freeze_receipt.json",
             "frozen_profile.json", "training_observations.json",
             "validation_observations.json", "validation_errors.json")
    data = {name: _load(raw / name) for name in names}
    receipt = data["receipt.json"]
    freeze = data["profile_freeze_receipt.json"]
    profile = data["frozen_profile.json"]
    errors = data["validation_errors.json"]
    training = data["training_observations.json"]
    validation = data["validation_observations.json"]
    plan = data["plan.json"]
    _require(_hash(raw / "frozen_profile.json") == freeze["profile_file_sha256"],
             "frozen profile bytes differ from the prevalidation freeze receipt")
    _require(all(record["profile_id"] == profile["profile_id"]
                 for record in (freeze, receipt, errors)), "profile IDs differ")
    _require(profile["frozen"] is True and freeze["validation_runs_executed"] == 0,
             "profile was not frozen before validation")
    _require(freeze["fit_inputs"] == "training only", "unexpected fitting inputs")
    _require(plan["split_frozen_before_outcomes"] is True, "split was not frozen")
    _require(receipt["completed_declared_matrix"] and receipt["all_cases_passed"]
             and receipt["source_dependencies_unchanged"], "incomplete execution receipt")
    _require(len(receipt["runs"]) == len(plan["runs"]) == receipt["declared_runs"],
             "run counts differ")
    _require(all(row["completed"] and row["audit_passed"] and row["error"] is None
                 for row in receipt["runs"]), "a run failed or lacks an audit")
    _require(len(training) == receipt["training_observations"]
             == profile["observation_count"] == freeze["training_observations"],
             "training counts differ")
    _require(len(validation) == receipt["validation_observations"],
             "validation counts differ")
    train_ids = {row["trace_id"] for row in training}
    validation_ids = {row["trace_id"] for row in validation}
    _require(not train_ids & validation_ids, "fitting/validation traces overlap")
    _require(train_ids == set(profile["training_trace_ids"])
             == set(freeze["training_trace_ids"]), "training trace IDs differ")
    _require(len({row["observation_id"] for row in training + validation})
             == len(training) + len(validation), "duplicate observation IDs")

    key = lambda row: (row["engine"], row["component"], row["scope"])
    counts = Counter((key(row), row.get("event_observed", True)) for row in validation)
    grouped = {}
    for row in errors["comparisons"]:
        group = grouped.setdefault(key(row), {})
        _require(row["estimator"] not in group, "duplicate comparison estimator")
        _require(row["actual_observed_count"] == counts[(key(row), True)]
                 and row["censored_count"] == counts[(key(row), False)],
                 "stored validation count differs from raw observations")
        _require(row["predicted_count"] == row["actual_observed_count"],
                 "unavailable numeric predictions require explicit plot handling")
        group[row["estimator"]] = row
    _require(set(grouped) == {key(row) for row in validation
                             if row.get("event_observed", True)},
             "stored errors omit or add a completed validation construct")
    for group in grouped.values():
        _require(set(group) == set(ESTIMATORS), "missing paired estimator")

    coverage = _load(coverage_path)
    _require(coverage["completed"] and coverage["traces"] == len(plan["runs"]),
             "coverage audit is incomplete")
    _require({row["name"] for row in coverage["runs"]}
             == {row["name"] for row in receipt["runs"]},
             "coverage audit/run names differ")
    totals = Counter()
    partials = Counter()
    for row in coverage["runs"]:
        totals.update(row["counts"])
        partials.update(row["partial_stage_classes"])
    _require(dict(totals) == coverage["totals"]
             and dict(partials) == coverage["partial_stage_classes"],
             "coverage totals do not match per-run entries")
    hashes = {name: _hash(raw / name) for name in names}
    hashes[str(coverage_path.resolve())] = _hash(coverage_path)
    return data, grouped, coverage, hashes


def make_plots(grouped, observations, output):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plt.rcParams.update({"font.size": 9, "pdf.fonttype": 42,
                         "ps.fonttype": 42, "axes.spines.top": False,
                         "axes.spines.right": False})
    colors = ("#315E86", "#BD6A2B")
    labels = ("Measured constant (predeclared controller model)",
              "Queue / size-conditioned (descriptive comparison)")
    fig, axes = plt.subplots(2, 2, figsize=(12.6, 8.6))
    for ax, (scope, title) in zip(axes.flat, SCOPES):
        blocks = [(key, group) for key, group in sorted(grouped.items()) if key[2] == scope]
        _require(bool(blocks), "no observed comparison for scope: " + scope)
        yticks = []
        for index, (key, group) in enumerate(blocks):
            first, second = (group[name] for name in ESTIMATORS)
            yticks.append(key[1].replace("_", " ") +
                          f"\nn={first['actual_observed_count']}; unsupported C/Q="
                          f"{first['unsupported_predictions']}/{second['unsupported_predictions']}")
            for offset, name, color, label in zip((-.18, .18), ESTIMATORS, colors, labels):
                row = group[name]
                ax.barh(index + offset, row["mae_ms"], height=.32, color=color,
                        hatch="//" if scope == "poll_upper_bound" else None,
                        alpha=.8, label=label if index == 0 else None)
        ax.set_yticks(range(len(yticks)), yticks)
        ax.invert_yaxis()
        ax.set_xlim(left=0)
        ax.set_xlabel("Mean absolute prediction error (ms; lower is better)")
        ax.set_title(title, fontsize=10)
        ax.grid(axis="x", alpha=.2)
        ax.set_axisbelow(True)
    handles, legend_labels = axes.flat[0].get_legend_handles_labels()
    fig.legend(handles, legend_labels, loc="upper center", bbox_to_anchor=(.5, .955),
               frameon=False, ncol=1, fontsize=9)
    fig.suptitle("Frozen-profile validation: conditional completed-endpoint errors", y=.99)
    global_censored = sum(group[ESTIMATORS[0]]["censored_count"]
                          for key, group in grouped.items() if key[2] == "poll_upper_bound")
    fig.text(.5, .01, "Six development runs; observations within runs are dependent. "
             "Panels separate measurement scopes and have independent x ranges.\n"
             f"Global visibility: {global_censored} right-censored original excluded from errors; "
             "pooled profile unsupported. All numeric unsupported predictions retained.\n"
             "No confidence intervals, all-offered tail estimate, or post hoc model selection.",
             ha="center", fontsize=8)
    fig.tight_layout(rect=(0, .085, 1, .89))
    for suffix in ("pdf", "png"):
        fig.savefig(output / f"completed_stage_validation_mae.{suffix}", dpi=240)
    plt.close(fig)

    fig, axes = plt.subplots(1, 3, figsize=(10.8, 4.6))
    for ax, component in zip(axes, PHASES):
        values = []
        for split in ("training", "validation"):
            rows = [row for row in observations[split]
                    if row["component"] == component
                    and row["scope"] == "controller_observed_interval"
                    and row.get("event_observed", True)]
            rows.sort(key=lambda row: (row["trace_id"], row["observation_id"]))
            values.append([row["duration_ms"] for row in rows])
        _require(all(values), "missing observed phase: " + component)
        boxes = ax.boxplot(values, positions=(0, 1), widths=.5, patch_artist=True,
                           whis=(0, 100), showfliers=False)
        for index, (block, box, color) in enumerate(zip(values, boxes["boxes"], colors)):
            box.set_facecolor(color)
            box.set_alpha(.2)
            # Deterministic visual offsets only; every completed raw observation is shown.
            offsets = [0 if len(block) == 1 else -.12 + .24 * i / (len(block)-1)
                       for i in range(len(block))]
            ax.scatter([index + offset for offset in offsets], block, color=color,
                       marker="o" if index == 0 else "^", s=22, zorder=3)
        ax.set_xticks((0, 1), [f"Training\nn={len(values[0])}",
                               f"Validation\nn={len(values[1])}"])
        ax.set_title(component.replace("_", " ").upper(), fontsize=10)
        ax.set_ylabel("Controller-observed interval (ms)")
        ax.set_ylim(bottom=0)
        ax.grid(axis="y", alpha=.2)
        ax.set_axisbelow(True)
    fig.suptitle("Actual transition-phase observations: unchanged-membership leader changes")
    fig.text(.5, .01, "Every marker is a completed interval; boxes: median and quartiles; "
             "whiskers: observed minimum/maximum.\n"
             "Independent y ranges. Nine training and six validation phases each; "
             "nested within three/two handover runs. No disjoint-membership transfer or uncertainty bound.",
             ha="center", fontsize=8)
    fig.tight_layout(rect=(0, .12, 1, .92))
    for suffix in ("pdf", "png"):
        fig.savefig(output / f"measured_transition_phase_distributions.{suffix}", dpi=240)
    plt.close(fig)


def build(raw, output, coverage_path, *, plot=True):
    raw = Path(raw).resolve()
    output = Path(output).resolve()
    coverage_path = Path(coverage_path).resolve()
    _require(output != raw and raw not in output.parents,
             "output must be outside the immutable calibration artifact")
    _require(not output.exists(), "output already exists; refusing to overwrite")
    data, grouped, coverage, hashes = _prepare(raw, coverage_path)
    output.mkdir(parents=True, exist_ok=False)
    errors = data["validation_errors.json"]
    _csv(output / "validation_same_construct_errors.csv", errors["comparisons"])
    _csv(output / "training_completed_quantiles.csv", [
        dict(engine=row["engine"], component=row["component"], scope=row["scope"],
             **{name: row["pooled"][name] for name in
                ("count", "complete_count", "censored_count", "q50_ms", "q90_ms",
                 "lower_ms", "upper_ms", "supported", "state_bytes_max")})
        for row in data["frozen_profile.json"]["components"]])
    _csv(output / "original_visibility_observations.csv", [
        dict(split=split, trace_id=row["trace_id"], observation_id=row["observation_id"],
             duration_ms=row["duration_ms"], event_observed=row.get("event_observed", True),
             scope=row["scope"])
        for split in ("training", "validation")
        for row in data[split + "_observations.json"]
        if row["component"] == "full_path_visibility"])
    _csv(output / "coverage_by_run.csv", [
        dict(name=row["name"], split=row["split"], case=row["case"],
             **row["counts"], **{name: row["partial_stage_classes"].get(name, 0)
                                 for name in coverage["partial_stage_classes"]})
        for row in coverage["runs"]])
    _csv(output / "partial_endpoint_reasons.csv", [
        dict(name=row["name"], split=row["split"], case=row["case"], **reason)
        for row in coverage["runs"] for reason in row["partial_stage_reasons"]])
    if plot:
        make_plots(grouped, {split: data[split + "_observations.json"]
                            for split in ("training", "validation")}, output)
    receipt = dict(
        schema="stage5b/calibration-report/v1", raw=str(raw),
        profile_id=data["frozen_profile.json"]["profile_id"],
        frozen_input_sha256=hashes, source_sha256=_hash(Path(__file__)),
        plots_rendered=bool(plot), profile_fitted_or_changed=False,
        runtime_or_controller_changed=False,
        scope="descriptive same-component/scope completed-endpoint validation; not independent confirmation",
        controller_estimator="measured_constant; predeclared independently of this descriptive comparison",
        unsupported_numeric_predictions="retained in every stored error row and plotted MAE",
        censoring="retained separately; censored durations are never treated as completion times",
        partial_endpoints="retained separately; absence of a paired stage duration is not complete coverage",
        quantile_allowance="engineering margin, not confidence/prediction/security/liveness bound",
        output_sha256={str(path.relative_to(output)): _hash(path)
                       for path in sorted(output.iterdir()) if path.is_file()})
    (output / "report_receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")
    return receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw", type=Path,
                        default=PROJECT / "results/stage5b_calibration_001")
    parser.add_argument("--coverage", type=Path,
                        default=PROJECT / "results/stage5b_review_prelim/coverage_audit.json")
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--no-plot", action="store_true")
    args = parser.parse_args()
    receipt = build(args.raw, args.output, args.coverage, plot=not args.no_plot)
    print(json.dumps({"profile_id": receipt["profile_id"],
                      "plots_rendered": receipt["plots_rendered"],
                      "output_files": len(receipt["output_sha256"])}))


if __name__ == "__main__":
    main()
