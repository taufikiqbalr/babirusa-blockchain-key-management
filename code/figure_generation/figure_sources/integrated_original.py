"""Case-level analysis of the frozen integrated lifecycle experiment.

This program reads completed experiment tables and never invokes an optimizer.
It refuses to overwrite an output directory and records all input hashes.
"""
from __future__ import annotations

import argparse
from collections import defaultdict
import csv
import hashlib
import json
import math
from pathlib import Path

import numpy as np

METHODS = (
    "coherent_sequential", "matched_local", "greedy", "memetic_ga", "ga",
    "pso", "gwo", "coherent_local_control", "static_initial", "babirusa_once",
)
LABELS = {
    "coherent_sequential": "Babirusa",
    "matched_local": "Matched local search",
    "greedy": "Greedy selection",
    "memetic_ga": "Guided memetic GA",
    "ga": "Genetic algorithm",
    "pso": "Particle swarm optimization",
    "gwo": "Grey wolf optimization",
    "coherent_local_control": "Two-step local search",
    "static_initial": "Unchanged initial architecture",
    "babirusa_once": "Babirusa: optimize once",
}
COLORS = {
    "coherent_sequential": "#0072B2", "matched_local": "#D55E00",
    "greedy": "#009E73", "memetic_ga": "#CC79A7", "ga": "#E69F00",
    "pso": "#56B4E9", "gwo": "#882255", "coherent_local_control": "#332288",
    "static_initial": "#777777", "babirusa_once": "#44AA99",
}
METRICS = (
    "mean_global_latency_ms", "p95_global_latency_ms",
    "mean_revocation_latency_ms", "p95_revocation_latency_ms",
    "completion_fraction", "delivered_throughput_records_s",
    "elapsed_selection_ms", "cpu_selection_ms", "drain_ms", "handover_ms",
    "reference_application_processing_ms", "chain_order_service_ms", "transmitted_bytes",
    "installed_changes", "mean_stale_acceptance_duration_ms",
)
INFERENTIAL = ("mean_global_latency_ms", "mean_revocation_latency_ms")
BOOTSTRAP_DRAWS = 19999
SIGN_FLIPS = 99999
SEED = 2501960100
PLAN_HASH = "19f409edd7e52741914f326725ca640c7b0f61c20a12c076ef24b1a8d13646ab"


def sha(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def number(value):
    if value is None or value == "":
        return None
    v = float(value)
    return v if math.isfinite(v) else None


def read_csv(path):
    with Path(path).open(newline="") as stream:
        return list(csv.DictReader(stream))


def iter_csv(path):
    with Path(path).open(newline="") as stream:
        yield from csv.DictReader(stream)


def write_csv(path, rows):
    keys = list(dict.fromkeys(k for row in rows for k in row))
    with Path(path).open("x", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=keys)
        writer.writeheader()
        writer.writerows(rows)


def write_json(path, value):
    with Path(path).open("x") as stream:
        json.dump(value, stream, indent=2, sort_keys=True, allow_nan=False)
        stream.write("\n")


def stratum(row):
    return (int(row["sites"]), row["scenario"], float(row["load_multiplier"]))


def paired_bootstrap(a, b, strata, *, draws=BOOTSTRAP_DRAWS, seed=SEED):
    """Case-weighted paired estimates with stratum-preserving resampling.

    Positive differences and relative reductions favor a (the focal method).
    """
    a, b = np.asarray(a, dtype=float), np.asarray(b, dtype=float)
    if len(a) != len(b) or len(a) != len(strata) or not len(a):
        raise ValueError("Finite aligned paired observations required")
    if not np.isfinite(a).all() or not np.isfinite(b).all():
        raise ValueError("Nonfinite paired observations")
    groups = defaultdict(list)
    for i, key in enumerate(strata):
        groups[tuple(key)].append(i)
    result = {
        "n": len(a), "focal_mean": float(a.mean()), "comparator_mean": float(b.mean()),
        "difference": float((b-a).mean()),
        "relative_reduction_pct": float(100*(b.mean()-a.mean())/b.mean()) if b.mean() > 0 else None,
        "focal_ci_low": None, "focal_ci_high": None,
        "comparator_ci_low": None, "comparator_ci_high": None,
        "difference_ci_low": None, "difference_ci_high": None,
        "relative_ci_low": None, "relative_ci_high": None,
    }
    if min(map(len, groups.values())) < 2:
        return dict(result, interval_status="fewer_than_two_cases_per_stratum")
    rng = np.random.default_rng(seed)
    av = np.zeros(draws)
    bv = np.zeros(draws)
    for indices in groups.values():
        indices = np.asarray(indices)
        sampled = indices[rng.integers(0, len(indices), size=(draws, len(indices)))]
        av += a[sampled].sum(axis=1)/len(a)
        bv += b[sampled].sum(axis=1)/len(a)
    difference = bv-av
    for prefix, values in (("focal", av), ("comparator", bv), ("difference", difference)):
        lo, hi = np.quantile(values, [.025, .975])
        result[prefix+"_ci_low"], result[prefix+"_ci_high"] = float(lo), float(hi)
    if np.all(bv > 0):
        lo, hi = np.quantile(100*difference/bv, [.025, .975])
        result["relative_ci_low"], result["relative_ci_high"] = float(lo), float(hi)
    return dict(result, interval_status="pointwise_stratified_paired_percentile_bootstrap")


def sign_flip(differences, seed=SEED, draws=SIGN_FLIPS):
    differences = np.asarray(differences, dtype=float)
    if not len(differences) or not np.isfinite(differences).all():
        raise ValueError("Finite nonempty paired differences required")
    observed = abs(float(differences.mean()))
    tolerance = 1e-12 * max(1., observed)
    exact = len(differences) <= 16
    count = (1 << len(differences)) if exact else draws
    rng, extreme = np.random.default_rng(seed), 0
    for start in range(0, count, 4096):
        n = min(4096, count-start)
        if exact:
            values = np.arange(start, start+n, dtype=np.uint64)
            signs = ((values[:, None] >> np.arange(len(differences), dtype=np.uint64)) & 1).astype(float)*2-1
        else:
            signs = rng.integers(0, 2, (n, len(differences)))*2-1
        extreme += int(np.count_nonzero(np.abs((signs*differences).mean(axis=1)) >= observed-tolerance))
    return (extreme/count, "exact_sign_flip") if exact else ((extreme+1)/(count+1), "monte_carlo_sign_flip")


def holm(pvalues):
    pvalues = np.asarray(pvalues, dtype=float)
    if not len(pvalues) or not np.isfinite(pvalues).all() or np.any((pvalues < 0) | (pvalues > 1)):
        raise ValueError("Finite p-values in [0,1] required")
    out, previous = np.zeros(len(pvalues)), 0.
    for rank, index in enumerate(np.argsort(pvalues, kind="stable")):
        previous = max(previous, min(1., (len(pvalues)-rank)*pvalues[index]))
        out[index] = previous
    return out.tolist()


def normalize(rows):
    normalized, seen = [], set()
    for original in rows:
        row = dict(original)
        row.setdefault("condition", "nominal")
        key = (row["condition"], row["case_id"], row["method"])
        if key in seen:
            raise ValueError("Duplicate case/method/condition: "+str(key))
        seen.add(key)
        if row["method"] not in METHODS:
            raise ValueError("Unrecognized method: "+row["method"])
        row["stratum"] = stratum(row)
        offered = number(row.get("offered_records"))
        completed = number(row.get("completed_global_records"))
        if offered is None or completed is None or not offered > 0 or not 0 <= completed <= offered:
            raise ValueError("Invalid offered/completed record count: "+str(key))
        row["completion_fraction"] = completed/offered
        duration = number(row.get("offered_duration_ms"))
        if duration is not None and duration > 0:
            row["delivered_throughput_records_s"] = completed/(duration/1000)
        for metric in METRICS:
            row[metric] = number(row.get(metric))
            if row[metric] is not None and row[metric] < 0:
                raise ValueError("Negative nonnegative metric: "+metric)
        if row["mean_global_latency_ms"] is None:
            raise ValueError("Primary endpoint missing: "+str(key))
        if completed < offered and row.get("latency_policy") != "capped_at_terminal_cutoff":
            raise ValueError("Unfinished records require explicit capped latency policy: "+str(key))
        normalized.append(row)
    return normalized


def analyze(rows, *, cohort="main", expected_cases=48):
    rows = normalize(rows)
    lookup = {(r["condition"], r["case_id"], r["method"]): r for r in rows}
    conditions = sorted({r["condition"] for r in rows})
    cases = {}
    for row in rows:
        cid = row["case_id"]
        if cid in cases and cases[cid] != row["stratum"]:
            raise ValueError("Case stratum changed across methods or conditions")
        cases[cid] = row["stratum"]
    if len(cases) != expected_cases:
        raise ValueError(f"Expected {expected_cases} distinct cases, received {len(cases)}")
    if cohort == "main":
        counts = defaultdict(int)
        for key in cases.values():
            counts[key] += 1
        if len(counts) != 12 or set(counts.values()) != {4}:
            raise ValueError("Main study must contain twelve strata with four cases each")
    summaries, contrasts, accounting = [], [], []
    selected_methods = METHODS if cohort == "main" else ("coherent_sequential", "matched_local", "greedy")
    ordered_cases = sorted(cases)
    for condition in conditions:
        for method in selected_methods:
            missing = [c for c in ordered_cases if (condition, c, method) not in lookup]
            accounting.append(dict(condition=condition, method=method, expected_cases=expected_cases,
                                   observed_cases=expected_cases-len(missing), missing_cases=";".join(missing)))
            for metric_index, metric in enumerate(METRICS):
                complete = [c for c in ordered_cases if lookup.get((condition,c,method),{}).get(metric) is not None]
                values = [lookup[condition,c,method][metric] for c in complete]
                if values:
                    result = paired_bootstrap(values, values, [cases[c] for c in complete], seed=SEED+metric_index)
                    lo, hi = result["focal_ci_low"], result["focal_ci_high"]
                    status = result["interval_status"]
                else:
                    lo = hi = None
                    status = "no_observations"
                summaries.append(dict(condition=condition, method=method, label=LABELS[method], metric=metric,
                    mean=float(np.mean(values)) if values else None, ci_low=lo, ci_high=hi,
                    minimum=min(values) if values else None, maximum=max(values) if values else None,
                    n=len(values), expected_cases=expected_cases, interval_status=status))
        for metric_index, metric in enumerate(INFERENTIAL):
            family = []
            for method_index, comparator in enumerate(selected_methods[1:]):
                complete = [c for c in ordered_cases
                    if lookup.get((condition,c,"coherent_sequential"),{}).get(metric) is not None
                    and lookup.get((condition,c,comparator),{}).get(metric) is not None]
                a = [lookup[condition,c,"coherent_sequential"][metric] for c in complete]
                b = [lookup[condition,c,comparator][metric] for c in complete]
                result = paired_bootstrap(a,b,[cases[c] for c in complete], seed=SEED+metric_index*100+method_index) if complete else {"n":0}
                valid = cohort == "main" and len(complete) == expected_cases
                p, test = sign_flip(np.asarray(b)-np.asarray(a), seed=SEED+1000+metric_index*100+method_index) if valid else (1., "incomplete_or_descriptive")
                family.append(dict(condition=condition, metric=metric, focal="coherent_sequential", comparator=comparator,
                    comparator_label=LABELS[comparator], expected_pairs=expected_cases, **result,
                    p_raw=p if cohort == "main" else None, test=test, confirmatory=valid,
                    missing_pairs=";".join(c for c in ordered_cases if c not in complete)))
            adjusted = holm([r["p_raw"] for r in family]) if cohort == "main" else [None]*len(family)
            for row, p in zip(family, adjusted):
                row["p_holm"] = p
                row["family_size"] = len(family)
                row["statistically_resolved"] = bool(row["confirmatory"] and p < .05)
                row["interval_exceeds_one_percent"] = bool(row.get("relative_ci_low") is not None and row["relative_ci_low"] > 1.)
            contrasts.extend(family)
    return rows, summaries, contrasts, accounting


def configure_plots():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    plt.rcParams.update({"font.family":"DejaVu Sans", "font.size":10, "axes.labelsize":10,
        "axes.titlesize":11, "xtick.labelsize":9, "ytick.labelsize":9,
        "axes.spines.top":False, "axes.spines.right":False, "pdf.fonttype":42,
        "svg.fonttype":"none", "savefig.dpi":300})
    return plt


def save_figure(fig, path):
    for suffix in (".png", ".pdf", ".svg"):
        fig.savefig(path.with_suffix(suffix), bbox_inches="tight")


def summary_lookup(summaries):
    return {(r["condition"],r["method"],r["metric"]):r for r in summaries}


def plot_main(output, summaries, contrasts, condition):
    plt = configure_plots()
    lut = summary_lookup(summaries)
    fig, axes = plt.subplots(2,1, figsize=(7.2,9.4))
    for i, method in enumerate(METHODS):
        row = lut[condition,method,"mean_global_latency_ms"]
        if row["mean"] is None:
            continue
        error = None if row["ci_low"] is None else [[max(0,row["mean"]-row["ci_low"])],[max(0,row["ci_high"]-row["mean"])]]
        axes[0].errorbar(row["mean"], i, xerr=error, fmt="o", color=COLORS[method], capsize=3, markersize=5)
    axes[0].set(yticks=range(len(METHODS)),yticklabels=[LABELS[m] for m in METHODS],xlabel="Mean global visibility delay (ms)",title="(a) Delivered service")
    axes[0].invert_yaxis()
    axes[0].grid(axis="x",alpha=.2)
    selected = [r for r in contrasts if r["condition"]==condition and r["metric"]=="mean_global_latency_ms"]
    for i,row in enumerate(selected):
        val = row.get("relative_reduction_pct")
        if val is None:
            continue
        err = None if row["relative_ci_low"] is None else [[max(0,val-row["relative_ci_low"])],[max(0,row["relative_ci_high"]-val)]]
        axes[1].errorbar(val,i,xerr=err,fmt="o",color=COLORS[row["comparator"]],capsize=3,markersize=5)
        if row["statistically_resolved"]:
            axes[1].annotate("*",(row["relative_ci_high"],i),xytext=(5,0),textcoords="offset points",va="center",fontsize=12)
    axes[1].axvline(0,color="black",lw=.9)
    axes[1].axvline(1,color="#666666",ls="--",lw=.8)
    axes[1].set(yticks=range(len(selected)),yticklabels=[r["comparator_label"] for r in selected],
        xlabel="Latency reduction with Babirusa (%)\nPositive values favor Babirusa", title="(b) Paired comparison with Babirusa")
    axes[1].invert_yaxis()
    axes[1].grid(axis="x",alpha=.2)
    fig.tight_layout(h_pad=2)
    save_figure(fig,output/"integrated_global_comparison")
    plt.close(fig)


def plot_operation(output, operation_rows, condition, case_lookup):
    plt = configure_plots()
    fig,axes = plt.subplots(3,1,figsize=(7.2,9.5))
    for ax, operation in zip(axes,("register","rotate","revoke")):
        for i,method in enumerate(METHODS):
            selected = [r for r in operation_rows if r["condition"]==condition and r["method"]==method and r["operation"]==operation]
            selected = [r for r in selected if number(r.get("p95_global_latency_ms")) is not None]
            if not selected:
                continue
            values = [float(r["p95_global_latency_ms"]) for r in selected]
            estimate = paired_bootstrap(values,values,[case_lookup[r["case_id"]] for r in selected], seed=SEED+2500)
            val=estimate["focal_mean"]
            err=None if estimate["focal_ci_low"] is None else [[max(0,val-estimate["focal_ci_low"])],[max(0,estimate["focal_ci_high"]-val)]]
            ax.errorbar(val,i,xerr=err,fmt="o",color=COLORS[method],capsize=3,markersize=5)
        ax.set(xlabel="Mean case 95th-percentile delay (ms)",title={"register":"(a) Registration","rotate":"(b) Rotation","revoke":"(c) Revocation"}[operation])
        ax.set_yticks(range(len(METHODS)),[LABELS[m] for m in METHODS])
        ax.invert_yaxis()
        ax.grid(axis="x",alpha=.2)
    fig.tight_layout(h_pad=2)
    save_figure(fig,output/"integrated_operation_tail_delay")
    plt.close(fig)


def plot_costs(output,summaries,condition):
    plt=configure_plots()
    lut=summary_lookup(summaries)
    choices=(("elapsed_selection_ms","(a) Elapsed selection time","Time per run (ms)",1),
        ("drain_ms","(b) Queue drainage","Time per run (ms)",1),
        ("handover_ms","(a) State handover","Time per run (ms)",1),
        ("transmitted_bytes","(b) Application payload traffic","Bytes per run (MB, decimal)",1e6))
    for name,group in (("integrated_selection_and_drainage",choices[:2]),
                       ("integrated_handover_and_traffic",choices[2:])):
        fig,axes=plt.subplots(2,1,figsize=(7.2,8.8))
        for ax,(metric,title,xlabel,scale) in zip(axes,group):
            for i,method in enumerate(METHODS):
                row=lut[condition,method,metric]
                if row["mean"] is None:
                    continue
                val=row["mean"]/scale
                err=None if row["ci_low"] is None else [[max(0,val-row["ci_low"]/scale)],[max(0,row["ci_high"]/scale-val)]]
                ax.errorbar(val,i,xerr=err,fmt="o",color=COLORS[method],capsize=3,markersize=5)
            ax.set(yticks=range(len(METHODS)),yticklabels=[LABELS[m] for m in METHODS],xlabel=xlabel,title=title)
            ax.invert_yaxis()
            ax.grid(axis="x",alpha=.2)
        fig.tight_layout(h_pad=2)
        save_figure(fig,output/name)
        plt.close(fig)


def plot_freshness(output,events,condition):
    plt=configure_plots()
    grouped=defaultdict(list)
    incomplete=defaultdict(int)
    for row in events:
        if row["condition"]!=condition:
            continue
        value=number(row.get("local_to_global_delay_ms"))
        if value is None:
            incomplete[row["method"]]+=1
        grouped[row["method"],row["case_id"]].append(value)
    finite=[v for values in grouped.values() for v in values if v is not None]
    if not finite:
        return False
    # A case-weighted empirical completed-event subdistribution. Unfinished
    # events remain in each case denominator and therefore prevent reaching 1.
    grid=np.linspace(0,max(finite),401)
    panels=(METHODS[:4]+(METHODS[7],), (METHODS[0],)+METHODS[4:7]+METHODS[8:])
    fig,axes=plt.subplots(2,1,figsize=(7.2,8.8),sharex=True,sharey=True)
    for index,(ax,methods) in enumerate(zip(axes,panels)):
        for method in methods:
            values=[v for (m,_),v in grouped.items() if m==method]
            if not values:
                continue
            curves=[]
            for sample in values:
                valid=np.sort([v for v in sample if v is not None])
                curves.append(np.searchsorted(valid,grid,side="right")/len(sample))
            ax.plot(grid,np.mean(curves,axis=0),label=LABELS[method],color=COLORS[method],lw=1.7)
        ax.set(xlabel="Local-to-global revocation visibility delay (ms)",title=f"({chr(97+index)}) "+("Adaptive structural controls" if index==0 else "Population and retention controls"),ylim=(0,1.02))
        ax.grid(alpha=.2)
        ax.legend(loc="lower right",fontsize=8,frameon=False)
    axes[0].set_ylabel("Mean within-case fraction globally visible")
    fig.tight_layout()
    save_figure(fig,output/"integrated_revocation_freshness")
    plt.close(fig)
    return True


def plot_sensitivity(output,summaries):
    plt=configure_plots()
    lut=summary_lookup(summaries)
    present={r["condition"] for r in summaries}
    conditions=[c for c in ("nominal","slow_processing","low_bandwidth") if c in present]
    if set(conditions)!=present:
        raise ValueError("Unexpected integrated sensitivity condition")
    condition_labels={"nominal":"Reference costs","slow_processing":"Application processing ×4","low_bandwidth":"Bandwidth ÷10"}
    fig,axes=plt.subplots(2,1,figsize=(7.2,8.4))
    for ax,metric,title in zip(axes,INFERENTIAL,("(a) All key records","(b) Revocation records")):
        for method_index,method in enumerate(METHODS[:3]):
            values=[lut[c,method,metric]["mean"] for c in conditions]
            # Independently varied categorical conditions are not a dose curve.
            positions=np.arange(len(conditions))+(method_index-1)*.13
            ax.plot(positions,values,"o",linestyle="none",label=LABELS[method],color=COLORS[method])
        ax.set(xticks=range(len(conditions)),xticklabels=[condition_labels.get(c,c.replace("_"," ")) for c in conditions],ylabel="Mean global visibility delay (ms)",title=title)
        ax.grid(axis="y",alpha=.2)
        ax.tick_params(axis="x",rotation=15)
    axes[1].legend(frameon=False)
    fig.tight_layout()
    save_figure(fig,output/"integrated_sensitivity")
    plt.close(fig)


def plot_load(output,rows,condition):
    plt=configure_plots()
    fig,axes=plt.subplots(2,1,figsize=(7.2,8.8),sharey=True)
    site_counts=sorted({int(r["sites"]) for r in rows})
    for ax,sites in zip(axes,site_counts):
        for method in METHODS:
            loads=sorted({float(r["load_multiplier"]) for r in rows})
            means=[]
            for load in loads:
                selected=[r for r in rows if r["condition"]==condition and r["method"]==method
                    and int(r["sites"])==sites and float(r["load_multiplier"])==load]
                means.append(float(np.mean([r["mean_global_latency_ms"] for r in selected])))
            ax.plot(loads,means,"o-",label=LABELS[method],color=COLORS[method],lw=1.4,markersize=4)
        ax.set(xticks=loads,xlabel="Offered-load multiplier",title=f"{sites} sites")
        ax.grid(alpha=.2)
    axes[0].set_ylabel("Mean global visibility delay (ms)")
    fig.legend(*axes[1].get_legend_handles_labels(),loc="lower center",ncol=2,frameon=False,
        bbox_to_anchor=(.5,-.01),fontsize=8)
    fig.tight_layout(rect=(0,.14,1,1))
    save_figure(fig,output/"integrated_load_comparison")
    plt.close(fig)


def captions(cohort):
    if cohort=="sensitivity":
        return ("# Figure captions\n\nIntegrated parameter sensitivity. Mean global visibility delay "
            "for all key records (a) and revocations (b), using twelve fresh paired cases under each "
            "cost condition. Application processing is multiplied by four or bandwidth is divided by "
            "ten, separately. Each method receives identical cases and cost assumptions. Results are "
            "descriptive because there is one case per stratum; no confidence bands are implied.\n")
    return """# Figure captions

**Integrated global comparison.** (a) Mean global key-record visibility delay across 48 paired network cases. (b) Relative reduction with Babirusa against each of the nine controls, calculated as 100 × (comparator mean − Babirusa mean) / comparator mean. Positive values favor Babirusa. Horizontal bars are pointwise 95% stratified paired bootstrap intervals using 19,999 draws. The solid vertical line marks no change and the dashed line marks the declared 1% interpretive threshold. Asterisks indicate two-sided sign-flip tests significant after Holm correction within the nine global-delay comparisons; they do not indicate that the 1% threshold is established. Colors identify methods consistently and do not encode favorable outcomes. Completion fractions and unfinished counts accompany the figure in the case tables.

**Delay by operation.** Mean of each case's 95th-percentile global visibility delay for registration (a), rotation (b) and revocation (c), across the same 48 cases. Horizontal intervals describe uncertainty across independent case-level percentiles, not uncertainty across individual records. Unfinished records, if present, contribute their terminal-cutoff delay. These are means of case percentiles, not pooled-record percentiles.

**Revocation visibility.** Mean within-case fraction of revocation records that have become globally visible as a function of local-to-global commitment delay. Each case receives equal weight, and every offered revocation remains in its case denominator. Unfinished records do not silently disappear; they prevent a curve from reaching one. The two panels separate methods for legibility and use identical axes, with Babirusa repeated as a reference. A local-to-global visibility interval differs from exposure of an active stale binding when the original registration has not yet reached the global ledger. Binding-exposure values are reported separately.

**Adaptation cost and application traffic.** Mean accumulated elapsed selection time, queue drainage, modeled handover and application payload bytes per run, with pointwise 95% stratified bootstrap intervals across 48 cases. Application traffic includes ingress, full-record checkpoints and receipts; consensus replica and vote messages are excluded. These quantities use different denominators and may overlap in simulated time. They are not additive components of mean per-record latency.

**Load comparison.** Mean global visibility delay at offered-load multipliers one and two, separately for eight and sixteen sites. Each point averages twelve independent cases (three traffic profiles and four replicates). Lines connect the two tested settings and do not imply interpolation, a saturation curve or a maximum-throughput measurement. Complete case-level outcomes and completion fractions are retained for every method.
"""


def decimal(value, places=2):
    return "—" if value is None else f"{value:.{places}f}"


def report_text(summaries,contrasts,accounting,cohort):
    text=["# Integrated lifecycle service results", "", "The independent unit is the generated case. Numerical estimates below use all declared methods; positive paired reductions favor Babirusa. Intervals are pointwise stratified bootstrap intervals. Historical experiments are not pooled with this cohort.", ""]
    lut=summary_lookup(summaries)
    conditions=sorted({r["condition"] for r in summaries})
    for condition in conditions:
        text += [f"## {condition}","", "| Method | Global mean (ms) | Global revocation mean (ms) | Completion (%) | Elapsed selection per run (ms) |", "|---|---:|---:|---:|---:|"]
        for row in accounting:
            if row["condition"]!=condition:
                continue
            method=row["method"]
            values=[lut[condition,method,m]["mean"] for m in ("mean_global_latency_ms","mean_revocation_latency_ms","completion_fraction","elapsed_selection_ms")]
            values[2]=None if values[2] is None else 100*values[2]
            text.append("| "+LABELS[method]+" | "+" | ".join(decimal(v) for v in values)+" |")
        text += ["", "| Endpoint | Comparator | Reduction (%) | Pointwise 95% interval (%) | Holm-adjusted p |", "|---|---|---:|---|---:|"]
        for row in contrasts:
            if row["condition"]!=condition:
                continue
            text.append("| "+row["metric"]+" | "+row["comparator_label"]+" | "+decimal(row.get("relative_reduction_pct"))+" | ["+decimal(row.get("relative_ci_low"))+", "+decimal(row.get("relative_ci_high"))+"] | "+decimal(row["p_holm"],5)+" |")
    text += ["", "Mean latency includes records capped at the terminal simulation cutoff if unfinished. Completion is reported alongside delay; capped values are lower bounds on eventual delay. Selection, drainage and handover values are per-run accumulated time, not additive components of the mean per-record delay.", "", "The 1% relative-reduction threshold is interpretive. A pointwise interval entirely above 1% supports that magnitude for the specified contrast; Holm-adjusted significance addresses a different question. No conclusion of equivalence follows from an unresolved contrast.", "", "CPU-limited search ran concurrently on the recorded host and CPU affinity assignments. Shared resource interference can affect both timing and search decisions. These measurements do not constitute distributed-search speedup."]
    if cohort=="sensitivity":
        text += ["", "Sensitivity cases have one observation per stratum. Numerical means and paired contrasts are descriptive; no within-stratum confidence intervals or superiority tests are reported."]
    return "\n".join(text)+"\n"


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input",type=Path)
    parser.add_argument("output",type=Path)
    parser.add_argument("--cohort",choices=("main","sensitivity"),default="main")
    parser.add_argument("--expected-cases",type=int)
    args=parser.parse_args()
    if args.output.exists():
        raise SystemExit("Refusing to overwrite existing analysis directory")
    expected=args.expected_cases or (48 if args.cohort=="main" else 12)
    plan=Path(__file__).resolve().parents[1]/"design"/"statistical_plan.md"
    if not plan.exists() or sha(plan)!=PLAN_HASH:
        raise ValueError("Statistical plan identity differs from the frozen analysis declaration")
    paths={"case_metrics":args.input/"case_metrics.csv", "operation_metrics":args.input/"operation_metrics.csv", "revocation_events":args.input/"revocation_events.csv"}
    source={name:{"file":path.name,"sha256":sha(path)} for name,path in paths.items() if path.exists()}
    rows,summaries,contrasts,accounting=analyze(read_csv(paths["case_metrics"]),cohort=args.cohort,expected_cases=expected)
    args.output.mkdir(parents=True)
    write_csv(args.output/"summary.csv",summaries)
    write_csv(args.output/"comparisons.csv",contrasts)
    write_csv(args.output/"case_accounting.csv",accounting)
    write_json(args.output/"analysis_receipt.json",{
        "cohort":args.cohort,"expected_cases":expected,"input_hashes":source,
        "analysis_source_sha256":sha(__file__),"statistical_plan_sha256":PLAN_HASH,
        "bootstrap_draws":BOOTSTRAP_DRAWS,"sign_flip_draws":SIGN_FLIPS,"random_seed":SEED,
        "all_expected_case_method_rows_present":all(not r["missing_cases"] for r in accounting),
        "primary_family_size":9 if args.cohort=="main" else 0,
        "secondary_family_size":9 if args.cohort=="main" else 0,
        "confidence_intervals":"pointwise stratified paired percentile bootstrap",
        "case_rows":len(rows),"significance_threshold":.05,"interpretive_effect_pct":1.})
    (args.output/"RESULTS.md").write_text(report_text(summaries,contrasts,accounting,args.cohort))
    (args.output/"CAPTIONS.md").write_text(captions(args.cohort))
    figures=args.output/"figures"
    figures.mkdir()
    if args.cohort=="main":
        conditions=sorted({r["condition"] for r in rows})
        if len(conditions)!=1:
            raise ValueError("Main experiment requires exactly one cost condition")
        condition=conditions[0]
        plot_main(figures,summaries,contrasts,condition)
        plot_costs(figures,summaries,condition)
        plot_load(figures,rows,condition)
        if paths["operation_metrics"].exists():
            plot_operation(figures,read_csv(paths["operation_metrics"]),condition,{r["case_id"]:r["stratum"] for r in rows})
        if paths["revocation_events"].exists():
            plot_freshness(figures,iter_csv(paths["revocation_events"]),condition)
    else:
        plot_sensitivity(figures,summaries)
    print(json.dumps({"output":str(args.output),"case_rows":len(rows),"all_expected_case_method_rows_present":all(not r["missing_cases"] for r in accounting)}))


if __name__=="__main__":
    main()
