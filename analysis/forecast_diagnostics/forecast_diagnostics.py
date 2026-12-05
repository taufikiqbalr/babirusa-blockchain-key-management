"""Descriptive analysis of immutable saved predictions and executed outcomes.

No scientific simulator/optimizer imports, parameter fitting or hypothesis tests.
"""
from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import json
import math
import statistics
from pathlib import Path

METHODS = ("coherent_sequential", "matched_local", "greedy", "ga", "memetic_ga")
LABELS = dict(zip(METHODS, ("Babirusa", "Matched local search", "Greedy", "GA", "Guided memetic GA")))
CAP_MS = 8000.0


def require(condition, message):
    if not condition:
        raise ValueError(message)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def close(a, b):
    return math.isclose(float(a), float(b), rel_tol=1e-10, abs_tol=1e-7)


def unique_lookup(items, key):
    answer = {}
    for item in items:
        k = key(item)
        require(k not in answer, f"Duplicate join key {k!r}")
        answer[k] = item
    return answer


def cohort_outcomes(records, start, end):
    chosen = [r for r in records if start <= r["issued_ms"] < end]
    require(bool(chosen), "Empty prediction cohort")
    delays, observed, timely = [], 0, 0
    for r in chosen:
        value = r.get("global_ms")
        if value is None:
            delay = CAP_MS
        else:
            observed += 1
            actual = float(value) - float(r["issued_ms"])
            require(actual >= 0, "Negative record latency")
            timely += actual <= CAP_MS
            delay = min(actual, CAP_MS)
        require(close(delay, r["global_H8_ms"]), "Record cap reconstruction differs")
        delays.append(delay)
    return dict(offered=len(chosen), observed=observed, timely=timely,
                mean_ms=statistics.fmean(delays))


def extract(run):
    assignment, outcome = run["assignment"], run["outcome"]
    episodes = unique_lookup(outcome["transition_episodes"], lambda r: r["decision_index"])
    cohorts = unique_lookup(outcome["prediction_cohorts"], lambda r: (r["epoch"], r["observation_digest"]))
    decisions = outcome["controller_decisions"]
    require(len(decisions) == len(episodes) == len(cohorts) == 4, "Expected four complete decisions")
    rows = []
    for j, dec in enumerate(decisions):
        episode = episodes[j]
        require(episode["epoch"] == dec["epoch"], "Episode epoch mismatch")
        cohort = cohorts[(dec["epoch"], dec["observation_digest"])]
        gate = dec["result"]["native_audit"]["final_gate"]
        require(close(cohort["start_ms"], dec["started_ms"]), "Cohort start mismatch")
        require(close(cohort["end_ms"] - cohort["start_ms"], gate["actual_horizon_ms"]), "Cohort horizon mismatch")
        require(close(episode["selection_wall_ms"], dec["wall_ms"]), "Charged outer clock mismatch")
        actual = cohort_outcomes(outcome["records"], cohort["start_ms"], cohort["end_ms"])
        saved = cohort["tier_summaries"]["global"]
        for key in ("offered", "observed", "timely"):
            require(actual[key] == saved[key], f"Cohort {key} mismatch")
        require(close(actual["mean_ms"], saved["H8_ms"]), "Cohort mean mismatch")
        switch = episode["action"] == "switch"
        require(switch == gate["changed"], "Forecast/executed action mismatch")
        require(bool(episode["drain_completed"]) and bool(episode["installed"]), "Unfinished transition: must retain separately")
        require(gate["objective_calls"] == 0, "Unexpected gate objective calls")
        gap = episode["selection_wall_ms"] - gate["selection_wall_at_gate_ms"]
        require(gap >= -1e-6, "Negative outer-minus-inner elapsed time")
        rows.append(dict(
            run_index=assignment["index"], method=assignment["method"], case=assignment["case"],
            decision_index=j, epoch=dec["epoch"], observation_digest=dec["observation_digest"],
            interval_start_ms=cohort["start_ms"], interval_end_ms=cohort["end_ms"],
            offered=actual["offered"], observed=actual["observed"], timely=actual["timely"],
            uncapped_target_observed=actual["offered"] == actual["observed"] == actual["timely"],
            action=episode["action"], switch=switch,
            forecast_global_ms=gate["forecast_cost_ms"], observed_global_ms=actual["mean_ms"],
            global_error_ms=gate["forecast_cost_ms"] - actual["mean_ms"],
            forecast_drain_ms=gate["predicted_drain_ms"], observed_drain_ms=episode["drain_ms"],
            drain_error_ms=gate["predicted_drain_ms"] - episode["drain_ms"],
            forecast_handover_ms=gate["predicted_handover_ms"], observed_handover_ms=episode["charged_handover_ms"],
            handover_error_ms=gate["predicted_handover_ms"] - episode["charged_handover_ms"],
            gate_internal_elapsed_ms=gate["selection_wall_at_gate_ms"], outer_elapsed_ms=episode["selection_wall_ms"],
            elapsed_difference_ms=gap,
        ))
    return rows


def error_summary(rows, metric):
    errors = [r[f"{metric}_error_ms"] for r in rows]
    return dict(n=len(rows), forecast_mean_ms=statistics.fmean(r[f"forecast_{metric}_ms"] for r in rows),
                observed_mean_ms=statistics.fmean(r[f"observed_{metric}_ms"] for r in rows),
                bias_ms=statistics.fmean(errors), mae_ms=statistics.fmean(abs(x) for x in errors),
                mse_ms2=statistics.fmean(x*x for x in errors))


def summarize(rows):
    cases, summaries = [], []
    for method in METHODS:
        method_rows = [r for r in rows if r["method"] == method]
        ids = sorted(set(r["case"] for r in method_rows))
        require(len(ids) == 48 and len(method_rows) == 192, "Method coverage incomplete")
        for case in ids:
            cr = [r for r in method_rows if r["case"] == case]
            subsets = (("global", "all_decisions", cr),
                       ("drain", "all_switches", [r for r in cr if r["switch"]]),
                       ("drain", "initial_switches", [r for r in cr if r["switch"] and r["decision_index"] == 0]),
                       ("drain", "later_switches", [r for r in cr if r["switch"] and r["decision_index"] > 0]),
                       ("handover", "all_switches", [r for r in cr if r["switch"]]))
            for metric, subset, selected in subsets:
                if selected:
                    cases.append(dict(method=method, case=case, metric=metric, subset=subset, **error_summary(selected, metric)))
        for metric, subset in (("global", "all_decisions"), ("drain", "all_switches"),
                               ("drain", "initial_switches"), ("drain", "later_switches"),
                               ("handover", "all_switches")):
            selected = [r for r in cases if r["method"] == method and r["metric"] == metric and r["subset"] == subset]
            if selected:
                s = dict(method=method, metric=metric, subset=subset, cases=len(selected), observations=sum(r["n"] for r in selected))
                for key in ("forecast_mean_ms", "observed_mean_ms", "bias_ms", "mae_ms", "mse_ms2"):
                    s[key] = statistics.fmean(r[key] for r in selected)
                s["rmse_ms"] = math.sqrt(s["mse_ms2"])
                summaries.append(s)
    clocks = []
    for method in METHODS:
        selected = [r for r in rows if r["method"] == method]
        gaps = [r["elapsed_difference_ms"] for r in selected]
        clocks.append(dict(method=method, cases=48, decisions=len(selected),
                           mean_difference_ms=statistics.fmean(gaps), median_difference_ms=statistics.median(gaps),
                           max_difference_ms=max(gaps),
                           outer_elapsed_mean_ms=statistics.fmean(r["outer_elapsed_ms"] for r in selected),
                           gate_internal_elapsed_mean_ms=statistics.fmean(r["gate_internal_elapsed_ms"] for r in selected)))
    return cases, summaries, clocks


def write_csv(path, rows):
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--campaign", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    require(not args.output.exists(), "Output must be new; preserve previous analyses")
    terminal_bytes = (args.campaign / "terminal.json").read_bytes()
    terminal = json.loads(terminal_bytes)
    require(terminal["scientific_complete"] and terminal["completed"] == 672, "Incomplete source campaign")
    rows, provenance, static = [], [], 0
    for job in terminal["runs"]:
        assignment = job["assignment"]
        if assignment["task"] != "service":
            continue
        if assignment["method"] == "static_initial":
            static += 1
            continue
        require(assignment["method"] in METHODS and assignment["condition"] == "nominal", "Unexpected adaptive assignment")
        path = args.campaign / "runs" / Path(job["path"]).name
        data = path.read_bytes()
        require(digest(data) == job["sha256"], f"Journal hash differs: {path}")
        run = json.loads(gzip.decompress(data))
        require(run["assignment"] == assignment, "Journal assignment differs")
        rows.extend(extract(run))
        provenance.append(dict(path=str(path.resolve()), sha256=digest(data)))
    require(len(provenance) == 240 and len(rows) == 960 and static == 48, "Incomplete campaign coverage")
    cases, summaries, clocks = summarize(rows)
    args.output.mkdir(parents=True)
    artifacts = {}
    for name, data in (("decision_rows.csv", rows), ("case_errors.csv", cases), ("error_summary.csv", summaries), ("elapsed_time_summary.csv", clocks)):
        p = args.output / name
        write_csv(p, data)
        artifacts[name] = digest(p.read_bytes())
    receipt = dict(valid=True, scope="Retrospective descriptive saved-journal analysis; no fitting or new hypothesis tests",
                   terminal_sha256=digest(terminal_bytes), script_sha256=digest(Path(__file__).read_bytes()),
                   plan_sha256=digest((Path(__file__).parent / "ANALYSIS_PLAN.md").read_bytes()),
                   runs=len(provenance), independent_cases=48, methods=len(METHODS), decisions=len(rows),
                   excluded_static_runs=static, snapshot_searches_excluded=384,
                   switched_decisions=sum(r["switch"] for r in rows),
                   retained_decisions=sum(not r["switch"] for r in rows),
                   target_mismatch_decisions=sum(not r["uncapped_target_observed"] for r in rows),
                   journal_hashes=provenance, output_sha256=artifacts)
    (args.output / "RECEIPT.json").write_text(json.dumps(receipt, indent=2) + "\n")
    print(json.dumps({k:v for k,v in receipt.items() if k not in ("journal_hashes", "output_sha256")}, indent=2))


if __name__ == "__main__":
    main()
