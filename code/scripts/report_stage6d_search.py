#!/usr/bin/env python3
"""Report every predeclared optimizer, including ties, losses and empty prefixes."""
from __future__ import annotations

import argparse
from collections import defaultdict
import csv
import hashlib
import importlib.util
import json
import math
from pathlib import Path
import statistics

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("stage6d_search_runner", ROOT / "scripts/run_stage6d_search.py")
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)
from abobft.common import canonical
from abobft.stage5 import benchmarks


def summarize(plan, rows):
    """Close inference if a single planned primary endpoint is unidentified."""
    primary = set(plan["primary_profiles"])
    lookup = {}
    expected = {(c["case_id"], m, b["kind"], b["value"]) for c in plan["cases"]
        for m in plan["methods"] for b in plan["budgets"]}
    for row in rows:
        key = (row["case_id"], row["method"], row["budget_kind"], row["budget_value"])
        if key in lookup or key not in expected:
            raise ValueError("duplicate or unplanned endpoint")
        if row["assessed_endpoint"] != (row["selected_score_ms"] is not None):
            raise ValueError("paid endpoint identification mismatch")
        lookup[key] = row
    if set(lookup) != expected:
        raise ValueError("incomplete planned endpoint matrix")
    groups = defaultdict(list)
    for row in rows:
        groups[(row["budget_kind"], row["budget_value"], row["method"])].append(row)
    ranks, gaps = {}, {}
    for case in plan["cases"]:
        for budget in plan["budgets"]:
            key = lambda m: (case["case_id"], m, budget["kind"], budget["value"])
            paid = [lookup[key(m)] for m in plan["methods"] if lookup[key(m)]["assessed_endpoint"]]
            if paid:
                best = min(r["selected_score_ms"] for r in paid)
                for row, rank in zip(paid, benchmarks._average_ranks([r["selected_score_ms"] for r in paid])):
                    ranks[key(row["method"])] = rank
                    gaps[key(row["method"])] = (row["selected_score_ms"]-best)/max(abs(best), 1e-12)
    summaries = []
    for (kind, value, method), batch in groups.items():
        selected = [r for r in batch if r["profile"] in primary]
        assessed = [r for r in selected if r["assessed_endpoint"]]
        exact = [r for r in batch if r["exact_relative_gap"] is not None]
        summaries.append(dict(budget_kind=kind, budget_value=value, method=method,
            planned_primary_rows=len(selected), assessed_primary_rows=len(assessed),
            missing_primary_rows=len(selected)-len(assessed),
            mean_rank=None if not assessed else statistics.fmean(ranks[(r["case_id"], method, kind, value)] for r in assessed),
            mean_best_observed_gap=None if not assessed else statistics.fmean(gaps[(r["case_id"], method, kind, value)] for r in assessed),
            median_cpu_ms=statistics.median(r["external_cpu_ms"] for r in selected),
            median_evaluations=statistics.median(r["evaluations"] for r in selected),
            cpu_overrun_rows=sum(r["cpu_overrun_ms"] > 0 for r in selected),
            exact_assessed_rows=len(exact), exact_hits=sum(r["exact_relative_gap"] <= 1e-10 for r in exact),
            unique_fraction=statistics.fmean(r["unique_evaluations"]/max(1, r["evaluations"]) for r in selected)))
    pairs = []
    for budget in plan["budgets"]:
        family = []
        kind, value = budget["kind"], budget["value"]
        for other in (m for m in plan["methods"] if m != "babirusa"):
            effects, charged, missing, wins, ties, losses = defaultdict(list), defaultdict(list), 0, 0, 0, 0
            for case in (c for c in plan["cases"] if c["profile"] in primary):
                a, b = lookup[(case["case_id"], "babirusa", kind, value)], lookup[(case["case_id"], other, kind, value)]
                if not a["assessed_endpoint"] or not b["assessed_endpoint"]:
                    missing += 1
                    continue
                difference = (b["selected_score_ms"]-a["selected_score_ms"])/max(abs(b["selected_score_ms"]), 1e-12)
                effects[case["public_seed"]].append(difference)
                charged[case["public_seed"]].append((b["charged_score_ms"]-a["charged_score_ms"])/max(abs(b["charged_score_ms"]), 1e-12))
                if math.isclose(a["selected_score_ms"], b["selected_score_ms"], abs_tol=1e-9, rel_tol=1e-12):
                    ties += 1
                elif difference > 0:
                    wins += 1
                else:
                    losses += 1
            complete = not missing and set(effects) == set(plan["public_seeds"]) and all(len(v) == len(primary) for v in effects.values())
            values = [statistics.fmean(effects[s]) for s in plan["public_seeds"]] if complete else []
            charged_values = [statistics.fmean(charged[s]) for s in plan["public_seeds"]] if complete else []
            item = dict(budget_kind=kind, budget_value=value, baseline=other,
                representation_confounded=other in runner.NATURE,
                complete_primary_pair_matrix=complete, missing_case_pairs=missing,
                seed_blocks=len(values), primary_profiles=len(primary), paired_case_wins=wins,
                paired_case_ties=ties, paired_case_losses=losses,
                mean_relative_improvement=None if not complete else statistics.fmean(values),
                bootstrap_95_interval=None if not complete else benchmarks._bootstrap_mean_interval(values,
                    benchmarks._derived_seed("stage6d_report_bootstrap", kind, value, other)),
                mean_cpu_charged_relative_improvement=None if not complete else statistics.fmean(charged_values),
                seed_block_differences=values, cpu_charged_seed_block_differences=charged_values,
                two_sided_signflip_p=None if not complete else benchmarks._signflip_pvalue(values),
                holm_adjusted_p=None, planned_family_size=len(plan["methods"])-1)
            family.append(item)
        running = 0.
        valid = sorted((r for r in family if r["two_sided_signflip_p"] is not None), key=lambda r: r["two_sided_signflip_p"])
        # Missing comparator slots stay in the declared multiplicity family;
        # they never become zero-cost successes or shrink correction factors.
        for position, row in enumerate(valid):
            running = max(running, min(1., (len(family)-position)*row["two_sided_signflip_p"]))
            row["holm_adjusted_p"] = running
        pairs.extend(family)
    return dict(schema="stage6d/search-summary/v1", split=plan["split"],
        scope="unchanged synthetic PBFT forecast, not measured service or validated deployment prediction",
        summary=summaries, paired_comparisons=pairs,
        primary_profiles=plan["primary_profiles"], supplemental_profiles=plan["supplemental_profiles"],
        inference="all eight primary profiles averaged within seed, exact two-sided sign-flip, Holm over 12 planned comparator slots per budget; CPU-charged effects descriptive only")


def write_csv(path, rows):
    with Path(path).open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader(); writer.writerows(rows)


def charts(output, summary, plan, rows):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import numpy as np
    plt.rcParams.update({"font.size": 9, "svg.fonttype": "none"})
    budgets, methods = plan["budgets"], plan["methods"]
    fig, axes = plt.subplots(1, len(budgets), figsize=(4.0*len(budgets), 4.8), squeeze=False)
    for ax, budget in zip(axes[0], budgets):
        batch = [r for r in summary["paired_comparisons"] if (r["budget_kind"], r["budget_value"]) == (budget["kind"], budget["value"])]
        for index, row in enumerate(batch):
            if row["mean_relative_improvement"] is None:
                ax.text(0, index, "unidentified", color="gray", fontsize=7, ha="center")
                continue
            x, interval = 100*row["mean_relative_improvement"], [100*v for v in row["bootstrap_95_interval"]]
            color = "#c86b17" if row["representation_confounded"] else "#176e9d"
            ax.plot(interval, [index, index], color=color)
            ax.plot(x, index, "o", color=color, ms=4)
            ax.plot(100*row["mean_cpu_charged_relative_improvement"], index, "x", color="black", ms=4)
        ax.axvline(0, color="gray", lw=.8)
        ax.set_yticks(range(len(batch)), [r["baseline"] for r in batch])
        ax.invert_yaxis(); ax.grid(axis="x", alpha=.2)
        ax.set_title(f"{budget['kind']} {budget['value']:g}")
        ax.set_xlabel("Relative improvement of Babirusa (%)\npositive = lower forecast cost")
    fig.suptitle(f"{plan['split'].title()}: all planned comparisons; seed-block intervals", fontsize=12)
    fig.text(.5, .015, "Dots/lines: forecast effect and unadjusted 95% bootstrap interval; ×: CPU-charged descriptive effect.\nOrange: latent representation/initialization differ. Missing paid endpoints remain unidentified. No service inference.", ha="center", fontsize=8)
    fig.tight_layout(rect=(0, .08, 1, .93))
    for suffix in ("png", "pdf"):
        fig.savefig(output / f"paired_comparisons.{suffix}", dpi=180)
    plt.close(fig)
    fig, axes = plt.subplots(1, len(budgets), figsize=(4.0*len(budgets), 4.6), squeeze=False)
    for ax, budget in zip(axes[0], budgets):
        batch = [r for r in summary["summary"] if (r["budget_kind"], r["budget_value"]) == (budget["kind"], budget["value"])]
        for row in batch:
            if row["mean_rank"] is None:
                continue
            color = "#c86b17" if row["method"] in runner.NATURE else "#176e9d"
            ax.scatter(row["median_cpu_ms"], row["mean_rank"], s=22, color=color)
            ax.annotate(row["method"], (row["median_cpu_ms"], row["mean_rank"]), xytext=(3, 3), textcoords="offset points", fontsize=6)
        ax.set_xscale("log"); ax.grid(alpha=.2)
        ax.set_title(f"{budget['kind']} {budget['value']:g}")
        ax.set_xlabel("Median complete invocation CPU (ms; log scale)")
        ax.set_ylabel("Mean rank among assessed endpoints (lower is better)")
    fig.suptitle(f"{plan['split'].title()}: quality and computation; eight primary profiles", fontsize=12)
    fig.text(.5, .015, "Cheap controls stop naturally; no count padding. Ranks omit unassessed endpoints; missing counts are in the report.\nCPU targets are cooperative; actual overruns are retained. Different CPU scales are not delivered-service measurements.", ha="center", fontsize=8)
    fig.tight_layout(rect=(0, .08, 1, .93))
    for suffix in ("png", "pdf"):
        fig.savefig(output / f"quality_cpu.{suffix}", dpi=180)
    plt.close(fig)


def report(input_dir, output):
    input_dir, output = Path(input_dir), Path(output)
    receipt = json.loads((input_dir / "receipt.json").read_text())
    if not receipt.get("completed"):
        raise ValueError("completed source-pinned study required")
    for name, expected in receipt["artifacts"].items():
        if runner.sha(input_dir / name) != expected:
            raise ValueError("input artifact changed: " + name)
    manifest = json.loads((input_dir / "source_manifest.json").read_text())
    for name, expected in manifest.items():
        if runner.sha(input_dir / "source" / name) != expected:
            raise ValueError("executed source copy changed: " + name)
    plan = json.loads((input_dir / "plan.json").read_text())
    runner.validate_plan(plan)
    rows = json.loads((input_dir / "endpoints.json").read_text())
    summary = summarize(plan, rows)
    output.mkdir(parents=True, exist_ok=False)
    runner.write_json(output / "summary.json", summary)
    write_csv(output / "all_methods.csv", summary["summary"])
    write_csv(output / "all_paired_effects.csv", summary["paired_comparisons"])
    charts(output, summary, plan, rows)
    lines = [f"# Stage 6d optimizer {plan['split']}: complete frozen comparisons", "",
        "**These are synthetic engineering-forecast results, not measured global service, calibrated latency predictions or proof of a new consensus protocol.**", "",
        f"All {receipt['invocations']:,} declared invocations completed; {receipt['paid_calls']:,} paid calls and {receipt['missing_paid_endpoints']} empty paid endpoints remain represented. Four development and twelve validation seeds are disjoint. Validation is fresh-seed evidence on frozen synthetic fixtures, rather than external replication.", "",
        "Primary inference averages the same eight original profiles within each public seed. The separately seeded 16-node/1,024-state reference is supplemental and excluded from primary averages. Both exact references were enumerated only after all searches. Every objective call, repeat, setup and report assessment consumes the recorded invocation CPU; no score memoization is used.", "",
        "New Babirusa, its two family controls and multi-start local search share a paid local prefix. Old Babirusa, local search, greedy and generic GA preserve their earlier direct-set adaptations. PSO/GWO/HBA/SSA preserve random-key latent representations and different initialization. Their contrasts assess those implementations and cannot isolate family cooperation. None is a reproduction of a published BFT variant.", ""]
    for budget in plan["budgets"]:
        lines.extend([f"## {budget['kind']} {budget['value']:g}", "",
            "| Method | Assessed/planned primary | Mean rank | Median calls | Median CPU (ms) | CPU overruns | Exact hits/assessed |", "|---|---:|---:|---:|---:|---:|---:|"])
        for row in summary["summary"]:
            if (row["budget_kind"], row["budget_value"]) != (budget["kind"], budget["value"]):
                continue
            rank = "unknown" if row["mean_rank"] is None else f"{row['mean_rank']:.3f}"
            lines.append(f"| {row['method']} | {row['assessed_primary_rows']}/{row['planned_primary_rows']} | {rank} | {row['median_evaluations']:g} | {row['median_cpu_ms']:.3f} | {row['cpu_overrun_rows']} | {row['exact_hits']}/{row['exact_assessed_rows']} |")
        lines.extend(["", "Positive paired percentages favor Babirusa; negative percentages favor the comparator. Intervals are unadjusted descriptive 95% seed-block bootstrap intervals. Holm p corrects all twelve planned comparator slots within this budget, including unavailable slots. CPU-charged effects are descriptive arithmetic forecast adjustments, not measured service.", "",
            "| Comparator | Forecast effect (%) | 95% interval (%) | CPU-charged effect (%) | W/T/L; missing | Holm p |", "|---|---:|---:|---:|---:|---:|"])
        for row in summary["paired_comparisons"]:
            if (row["budget_kind"], row["budget_value"]) != (budget["kind"], budget["value"]):
                continue
            if row["mean_relative_improvement"] is None:
                effect, interval, charged, p = ("unidentified",)*4
            else:
                effect = f"{100*row['mean_relative_improvement']:+.3f}"
                interval = "[" + ", ".join(f"{100*x:+.3f}" for x in row["bootstrap_95_interval"]) + "]"
                charged, p = f"{100*row['mean_cpu_charged_relative_improvement']:+.3f}", f"{row['holm_adjusted_p']:.6f}"
            lines.append(f"| {row['baseline']} | {effect} | {interval} | {charged} | {row['paired_case_wins']}/{row['paired_case_ties']}/{row['paired_case_losses']}; {row['missing_case_pairs']} | {p} |")
        lines.append("")
    lines.extend(["## Interpretation limits", "", "The strong local and multi-start local controls determine whether family cooperation adds value beyond feasible descent or restarts. A lower score against greedy alone cannot establish that attribution. All ties, losses, CPU overruns and empty prefixes remain in the tables. Twelve seed blocks, not individual profiles or paid candidates, are the validation inference unit. Biological labels do not prove novelty, optimizer superiority, BFT safety or global key freshness.", "",
        "![All paired comparisons](paired_comparisons.png)", "", "![Quality and CPU](quality_cpu.png)", ""])
    (output / "REPORT.md").write_text("\n".join(lines))
    final = dict(schema="stage6d/search-report-receipt/v1", input_receipt=str((input_dir / "receipt.json").resolve()),
        input_receipt_sha256=runner.sha(input_dir / "receipt.json"), renderer_sha256=runner.sha(__file__),
        runner_sha256=runner.sha(ROOT / "scripts/run_stage6d_search.py"),
        primary_endpoint_rows=sum(r["profile"] in plan["primary_profiles"] for r in rows),
        supplemental_endpoint_rows=sum(r["profile"] in plan["supplemental_profiles"] for r in rows),
        artifacts={p.name: runner.sha(p) for p in output.iterdir() if p.is_file()})
    runner.write_json(output / "receipt.json", final)
    return final


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(report(args.input, args.output), sort_keys=True))


if __name__ == "__main__":
    main()
