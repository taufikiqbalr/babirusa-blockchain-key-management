#!/usr/bin/env python3
"""Render clearer figures from an immutable, previously audited Stage 6b pilot.

This command never starts replicas, opens SQLite, imports the current consensus
runtime, recomputes a model, or changes historical tables. Frozen source copies
and archived bytes are checked against their original manifests. Every previous
report output is checked, and its JSON tables must exactly match the retained
extractions. CSV/JSON tables are copied byte for byte into a NEW output folder.
"""
from __future__ import annotations

import argparse
from hashlib import sha256
import json
from pathlib import Path
import shutil
import statistics
import time


ENDPOINTS = {"active_committee_qc": "Active-committee QC observation",
    "fixed_remote_v01_poll": "Fixed remote v01 reader"}
TABLES = ("arm_endpoints", "paired_global_contrasts", "all_original_endpoints",
    "dependency_coverage", "process_resources")


def require(condition, message):
    if not condition:
        raise ValueError("Stage 6b presentation: " + message)


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"),
        ensure_ascii=True, allow_nan=False).encode()


def digest(value):
    return sha256(canonical(value)).hexdigest()


def file_hash(path):
    result = sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            result.update(chunk)
    return result.hexdigest()


def load(path):
    value = json.loads(Path(path).read_text())
    canonical(value)
    return value


def relative_file(base, name):
    relative = Path(name)
    require(not relative.is_absolute() and ".." not in relative.parts,
        "manifest path must stay inside its evidence directory")
    result = base / relative
    require(result.is_file() and result.resolve().is_relative_to(base.resolve()),
        "missing or escaping evidence file: " + name)
    return result


def verify_inputs(pilot):
    """Verify historical evidence and reconstruct the old report's table joins."""
    require(pilot.is_dir(), "pilot directory required")
    phase, plan = load(pilot / "receipt.json"), load(pilot / "plan.json")
    require(phase.get("schema") == "stage6b/review-pilot-receipt/v1"
        and phase.get("completed") is True and phase.get("source_dependencies_unchanged") is True,
        "complete original pilot receipt with unchanged executed source required")
    require(phase.get("optimizer_executed") is False and phase.get("profile_fit_or_refit") is False,
        "prescribed diagnostic pilot required")
    source = load(pilot / "source_manifest.json")
    require(digest(source) == phase["source_manifest_digest"], "source manifest receipt binding")
    for name, expected in source.items():
        require(file_hash(relative_file(pilot / "source", name)) == expected,
            "frozen source copy changed: " + name)
    old = pilot / "report"
    previous = load(old / "receipt.json")
    require(previous.get("schema") == "stage6b/pilot-report/v1", "original report receipt required")
    for name, expected in previous["output_hashes"].items():
        require(file_hash(relative_file(old, name)) == expected, "old report output changed: " + name)
    rows = phase["runs"]
    require(len(rows) == phase["declared_runs"] == plan["run_count"], "all declared arms required")
    expected_tables = {name: [] for name in TABLES}
    case_details, derived_hashes, archive_hashes = [], {}, {}
    for row, declared in zip(rows, plan["runs"]):
        require(all(row[key] == declared[key] for key in ("pair_id", "seed", "arm")),
            "executed arm differs from frozen plan")
        require(row["completed"] and row["prefix_audit_passed"] and row["extraction_passed"]
            and row["error"] is None, "valid archived arm required")
        directory = pilot / row["name"]
        inventory = load(directory / "archive_manifest.json")
        require(digest(inventory) == row["archive"]["sha256"]
            and len(inventory) == row["archive"]["files"]
            and row["archive"]["after_processes_stopped"] is True,
            "closed archive manifest receipt binding")
        for name, expected in inventory.items():
            require(file_hash(relative_file(directory, name)) == expected,
                "archived original changed: " + row["name"] + "/" + name)
        archive_hashes[row["name"]] = digest(inventory)
        case = load(directory / "case.json")
        require(file_hash(directory / "case.json") == row["case_sha256"], "case receipt binding")
        require(case["prespecified_item"] == declared, "raw case frozen-plan binding")
        measured = load(directory / "finality_v2.json")
        for name, expected in measured["source_sha256"].items():
            require(inventory.get(name) == expected, "extraction source differs from archived bytes")
        require(measured["original_journals_and_sidecars_unchanged"] is True,
            "historical extraction journal preservation required")
        transition = load(directory / "transition_audit.json")
        require(transition == row["transition"], "certified transition receipt binding")
        usage = load(directory / "resources.json")
        derived_hashes[row["name"]] = {name: file_hash(directory / name) for name in
            ("finality_v2.json", "transition_audit.json", "resources.json", "prefix_audit.json")}
        common = {key: case[key] for key in ("pair_id", "arm", "seed")}
        expected_tables["all_original_endpoints"] += [dict(**common, **value)
            for value in measured["all_original_endpoints"]]
        expected_tables["dependency_coverage"] += [dict(**common, **value)
            for value in measured["dependency_coverage"]]
        expected_tables["process_resources"] += [dict(**common, **value) for value in usage]
        for endpoint in ENDPOINTS:
            for tier in ("local", "regional", "global"):
                selected = [r for r in measured["original_endpoints"]
                    if r["endpoint"] == endpoint and r["tier"] == tier]
                costs = [r["restricted_cost_ms"] for r in selected]
                expected_tables["arm_endpoints"].append(dict(**common, endpoint=endpoint,
                    tier=tier, offered=len(selected),
                    h8_mean_ms=statistics.fmean(costs) if costs and all(v is not None for v in costs) else None,
                    observed=sum(r["event_observed"] for r in selected),
                    timely=sum(r["event_observed"] and r["duration_ms"] <= r["horizon_ms"] for r in selected),
                    censored=sum(not r["event_observed"] for r in selected),
                    baseline_supported=bool((case.get("baseline_summary") or {}).get("supported")),
                    certified_switch=transition["certified"],
                    total_process_cpu_ms=(sum(r["process_cpu_ms"] for r in usage)
                        if len(usage) == 24 and all(r["complete_process_cpu_interval"] for r in usage) else None)))
        case_details.append(dict(**common, baseline_supported=row["baseline_supported"],
            certified_switch=transition["certified"],
            baseline_reasons=(case.get("baseline_summary") or {}).get("unsupported_reasons", [])))
    summaries = expected_tables["arm_endpoints"]
    for block in plan["blocks"]:
        for endpoint in ENDPOINTS:
            arms = {row["arm"]: row for row in summaries if row["pair_id"] == block["pair_id"]
                and row["endpoint"] == endpoint and row["tier"] == "global"}
            require(set(arms) == {"retain", "switch"}, "complete assigned-arm pair required")
            gain = (arms["retain"]["h8_mean_ms"] - arms["switch"]["h8_mean_ms"]
                if all(row["h8_mean_ms"] is not None for row in arms.values()) else None)
            expected_tables["paired_global_contrasts"].append(dict(pair_id=block["pair_id"],
                seed=block["seed"], endpoint=endpoint, retain_mean_ms=arms["retain"]["h8_mean_ms"],
                switch_mean_ms=arms["switch"]["h8_mean_ms"], gain_ms=gain,
                retain_timely=arms["retain"]["timely"], switch_timely=arms["switch"]["timely"],
                switch_certified=arms["switch"]["certified_switch"],
                retain_baseline_supported=arms["retain"]["baseline_supported"],
                switch_baseline_supported=arms["switch"]["baseline_supported"], retained_all_originals=True))
    for name, expected in expected_tables.items():
        require(load(old / (name + ".json")) == expected,
            "historical report table differs from its retained extraction: " + name)
        for suffix in ("json", "csv"):
            require(name + "." + suffix in previous["output_hashes"], "old report did not bind every copied table")
    return dict(plan=plan, rows=rows, case_details=case_details, tables=expected_tables,
        previous_output_hashes=previous["output_hashes"],
        verification=dict(frozen_source_files=len(source), archived_runs=len(rows),
            archive_manifest_digests=archive_hashes, retained_derived_sha256=derived_hashes,
            phase_receipt_sha256=file_hash(pilot / "receipt.json"),
            plan_sha256=file_hash(pilot / "plan.json"),
            previous_report_receipt_sha256=file_hash(old / "receipt.json"),
            previous_report_outputs_verified=len(previous["output_hashes"]),
            source_manifest_digest=digest(source), current_runtime_compared=False,
            cryptographic_audit_rerun=False, sqlite_opened=False,
            purpose="presentation only; previously completed audits and immutable byte bindings retained"))


def aggregate_counts(summaries, endpoint, arm):
    selected = [r for r in summaries if r["endpoint"] == endpoint and r["tier"] == "global" and r["arm"] == arm]
    return {field: sum(r[field] for r in selected) for field in ("offered", "observed", "timely", "censored")}


def count_line(summary, endpoint):
    lines = []
    for arm, label in (("retain", "Retain"), ("switch", "Assigned switch")):
        counts = aggregate_counts(summary, endpoint, arm)
        lines.append(f"{label}: {counts['observed']}/{counts['offered']} observed; "
            f"{counts['timely']} timely, {counts['observed'] - counts['timely']} late, {counts['censored']} censored")
    return "\n".join(lines)


def render(output, verified):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plt.rcParams.update({"font.size": 9, "pdf.fonttype": 42})
    summaries = verified["tables"]["arm_endpoints"]
    contrasts = verified["tables"]["paired_global_contrasts"]
    cases = verified["case_details"]
    switches = [r for r in cases if r["arm"] == "switch"]
    certified = sum(r["certified_switch"] for r in switches)
    supported = sum(r["baseline_supported"] for r in cases)
    status = f"Certified switches {certified}/{len(switches)}; supported decision snapshots {supported}/{len(cases)}"
    figure, axes = plt.subplots(1, 2, figsize=(12, 6), sharey=True)
    for axis, (endpoint, title) in zip(axes, ENDPOINTS.items()):
        selected = [r for r in contrasts if r["endpoint"] == endpoint]
        for arm, label, color, marker, offset in (("retain", "Retain", "#666666", "o", -.065),
                ("switch", "Assigned switch", "#8644a3", "s", .065)):
            for index, row in enumerate(selected):
                blocked = arm == "switch" and not row["switch_certified"]
                value = row[arm + "_mean_ms"]
                if value is not None:
                    axis.scatter(index + offset, value, marker=marker, s=48,
                        facecolors="none" if blocked else color, edgecolors=color,
                        label=label if index == 0 else None, zorder=3)
        axis.axhline(8000, color="#b04b30", linewidth=.7, linestyle="--", label="H8 cap")
        axis.set(title=title, xticks=range(len(selected)),
            xticklabels=[str(r["seed"]) + ("†" if not r["switch_certified"] else "") for r in selected],
            xlabel="Predeclared paired block", ylim=(0, 8400))
        axis.tick_params(axis="x", rotation=25)
        axis.legend(frameon=False, loc="center right")
        axis.text(.02, .03, count_line(summaries, endpoint), transform=axis.transAxes,
            fontsize=8, va="bottom", bbox=dict(facecolor="white", edgecolor="none", alpha=.9))
    axes[0].set_ylabel("Mean H8-capped latency, nine primary originals per arm (ms)")
    figure.suptitle("Assigned-arm diagnostic comparison\n" + status, fontsize=11)
    figure.text(.5, .015, "Censored outcomes contribute the 8 s cap after mature follow-up; capped ties do not establish equal completion times.\n"
        "Horizontal marker offsets expose overlapping values; † hollow square = assigned switch not certified. Unsigned timing, audited QC content.",
        ha="center", fontsize=8)
    figure.tight_layout(rect=(0, .10, 1, .91))
    for suffix in ("png", "pdf"):
        figure.savefig(output / ("dual_endpoint_comparison." + suffix), dpi=180, bbox_inches="tight")
    plt.close(figure)
    values = [abs(r["gain_ms"]) for r in contrasts if r["gain_ms"] is not None]
    limit = max(1., max(values, default=0.) * 1.15)
    figure, axes = plt.subplots(1, 2, figsize=(12, 6), sharey=True)
    for axis, (endpoint, title) in zip(axes, ENDPOINTS.items()):
        selected = [r for r in contrasts if r["endpoint"] == endpoint]
        axis.axhline(0, color="black", linewidth=.8)
        for index, row in enumerate(selected):
            if row["gain_ms"] is None:
                continue
            certified_arm = row["switch_certified"]
            axis.scatter(index, row["gain_ms"], s=48, marker="o" if certified_arm else "D",
                facecolors="#23755a" if certified_arm else "none", edgecolors="#23755a", zorder=3)
        axis.set(title=title, xticks=range(len(selected)),
            xticklabels=[str(r["seed"]) + ("†" if not r["switch_certified"] else "") for r in selected],
            xlabel="Predeclared paired block", ylim=(-limit, limit))
        axis.ticklabel_format(axis="y", style="plain", useOffset=False)
        axis.tick_params(axis="x", rotation=25)
        axis.text(.02, .03, count_line(summaries, endpoint), transform=axis.transAxes,
            fontsize=8, va="bottom", bbox=dict(facecolor="white", edgecolor="none", alpha=.9))
    axes[0].set_ylabel("Retain − assigned-switch H8 mean (ms); positive favors assigned switch")
    figure.suptitle("Every paired restricted-endpoint contrast\n" + status, fontsize=11)
    figure.text(.5, .015, "Shared symmetric scale, minimum ±1 ms; zero capped differences are not an equivalence test.\n"
        "† Hollow diamond = switch not certified. No optimizer ranking or validated forecast; administrative censoring remains explicit.",
        ha="center", fontsize=8)
    figure.tight_layout(rect=(0, .10, 1, .91))
    for suffix in ("png", "pdf"):
        figure.savefig(output / ("paired_contrasts." + suffix), dpi=180, bbox_inches="tight")
    plt.close(figure)


def report_text(verified):
    summaries, contrasts = (verified["tables"][name] for name in ("arm_endpoints", "paired_global_contrasts"))
    cases = verified["case_details"]
    switches = [r for r in cases if r["arm"] == "switch"]
    blocked = [str(r["seed"]) for r in switches if not r["certified_switch"]]
    lines = ["# Stage 6b diagnostic pilot: clarified endpoint presentation", "",
        "This is a presentation revision of an already completed pilot. Every original CSV and JSON table is copied byte for byte. "
        "No runtime, cohort, model, recorded outcome or original report is changed; no live experiment is rerun.", "",
        f"The pilot retains {len(cases)} assigned arms across {len(verified['plan']['blocks'])} predeclared pairs. "
        f"Certified switches: **{sum(r['certified_switch'] for r in switches)}/{len(switches)}**. "
        f"Supported decision snapshots: **{sum(r['baseline_supported'] for r in cases)}/{len(cases)}**.", "",
        "The primary cohort is nine planned postdecision originals per arm, representing three independently authorized "
        "register–rotate–revoke lifecycles. Three warmup originals per arm remain separately recorded. "
        "Every original has mature eight-second follow-up. Planned offers are independent of actual handover completion.", "",
        "Active-committee QC observation is the earliest retained certificate-linked timestamp from a validator authorized in "
        "that QC's epoch. Fixed-v01 polling separately measures visibility at the same reader, which may retire. "
        "The timestamps are unsigned observations; certificate validity was audited separately.", "",
        "## Primary global endpoint coverage", "",
        "Observed counts include timely and late observations. Censored means no endpoint observation by the administrative "
        "cutoff. After mature follow-up, a censored original contributes the H8 cap; a late observed original also contributes "
        "that cap. An 8,000 ms restricted cost must not be interpreted as an observed 8,000 ms completion.", "",
        "| Endpoint | Assigned arm | Offered | Observed | Within H8 | Observed late | Censored at cutoff |",
        "|---|---|---:|---:|---:|---:|---:|"]
    for endpoint, label in ENDPOINTS.items():
        for arm in ("retain", "switch"):
            r = aggregate_counts(summaries, endpoint, arm)
            lines.append(f"| {label} | {'Retain' if arm == 'retain' else 'Assigned switch'} | {r['offered']} | "
                f"{r['observed']} | {r['timely']} | {r['observed'] - r['timely']} | {r['censored']} |")
    primary_global = [r for r in verified["tables"]["all_original_endpoints"]
        if r["tier"] == "global" and r["cohort"] == "postdecision"]
    saturated = bool(primary_global) and all(r["restricted_cost_ms"] == r["horizon_ms"] for r in primary_global)
    lines += ["", ("**All primary global restricted costs are at the H8 cap.** The resulting zero paired contrasts are "
        "saturated bounded outcomes; they do not establish equal uncapped latency, successful global service, or equivalence."
        if saturated else "Bounded endpoint differences remain specific to this workload and horizon; zero contrasts are not an equivalence test."), ""]
    if blocked:
        lines += ["Assigned-switch seeds **" + ", ".join(blocked) + "** did not complete a certified switch. "
            "Their outcomes remain in the assigned-arm analysis; † marks them in both figures.", ""]
    lines += ["## Every paired global comparison", "",
        "Positive gain favors the assigned-switch arm. Assigned arms are retained irrespective of telemetry support or transition completion.", "",
        "| Seed | Endpoint | Retain H8 mean (ms) | Assigned-switch H8 mean (ms) | Gain (ms) | Certified switch |",
        "|---|---|---:|---:|---:|---|"]
    f = lambda value: "unidentified" if value is None else f"{value:.2f}"
    for row in contrasts:
        lines.append(f"| {row['seed']} | {ENDPOINTS[row['endpoint']]} | {f(row['retain_mean_ms'])} | "
            f"{f(row['switch_mean_ms'])} | {f(row['gain_ms'])} | {row['switch_certified']} |")
    lines += ["", "![Shared endpoint scales with separate assigned-arm markers and explicit observation counts.](dual_endpoint_comparison.png)", "",
        "[Vector PDF](dual_endpoint_comparison.pdf)", "",
        "![Every capped contrast, with symmetric practical scale and uncertified assigned arms marked.](paired_contrasts.png)", "",
        "[Vector PDF](paired_contrasts.pdf)", "", "## Interpretation boundaries", "",
        "The public repeated-probe medians and dispersion measure predecision conditions. They do not identify why an "
        "original later misses its deadline. Local, regional and global coverage remains available for locating missing "
        "dependencies. A complete handover is not evidence of complete hierarchical key-record service. "
        "Observed-only reader gaps cannot be generalized to censored originals or attributed causally to RTT.", "",
        "The previous forecast remains unsupported and unused. This diagnostic pilot fits no model, executes no optimizer, "
        "and establishes no superiority over retention, greedy, local search or other optimizers. A new predeclared study "
        "is required before a learned switching controller is deployed.", "",
        "Process CPU covers the recorded process-start to process-stop interval and excludes recorder initialization and "
        "the final process tail. Checkpoint RPC bytes are a subset of traffic. CPU or full handover durations are not added "
        "again to the latency endpoint.", "",
        "[All original endpoints](all_original_endpoints.csv) · [All tier/arm endpoints](arm_endpoints.csv) · "
        "[Every paired contrast](paired_global_contrasts.csv) · [Dependency coverage](dependency_coverage.csv) · "
        "[Process resources](process_resources.csv)", "",
        "The renderer verified archived bytes, frozen source copies, the previous report's output hashes, and exact joins "
        "from retained derived evidence to the unchanged tables. It did not reopen SQLite, rerun signature audits, "
        "or require historical code to equal the current runtime. [Verification receipt](receipt.json).", ""]
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pilot", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True, help="new presentation directory; must not exist")
    args = parser.parse_args()
    require(not args.output.exists(), "output directory already exists; original evidence is never overwritten")
    script_hash = file_hash(__file__)
    verified = verify_inputs(args.pilot)
    args.output.mkdir(parents=True, exist_ok=False)
    for name in TABLES:
        for suffix in ("json", "csv"):
            source = args.pilot / "report" / (name + "." + suffix)
            shutil.copyfile(source, args.output / source.name)
            require(file_hash(args.output / source.name) == verified["previous_output_hashes"][source.name],
                "copied table bytes differ from verified historical report")
    shutil.copyfile(__file__, args.output / "presentation_source.py")
    shutil.copyfile(args.pilot / "report/receipt.json", args.output / "previous_report_receipt.json")
    render(args.output, verified)
    (args.output / "REPORT.md").write_text(report_text(verified))
    require(file_hash(__file__) == script_hash, "renderer source changed during execution")
    outputs = {p.name: file_hash(p) for p in sorted(args.output.iterdir()) if p.is_file()}
    receipt = dict(schema="stage6b/presentation-receipt/v1", created_at_unix=time.time(),
        pilot=str(args.pilot.resolve()), renderer_sha256=script_hash,
        original_tables_byte_identical=True, data_or_model_changed=False,
        live_experiment_rerun=False, verification=verified["verification"], output_hashes=outputs)
    (args.output / "receipt.json").write_bytes(canonical(receipt) + b"\n")
    print(json.dumps(dict(output=str(args.output), paired_blocks=len(verified["plan"]["blocks"]),
        live_arms=len(verified["case_details"]), original_tables_byte_identical=True)))


if __name__ == "__main__":
    main()
