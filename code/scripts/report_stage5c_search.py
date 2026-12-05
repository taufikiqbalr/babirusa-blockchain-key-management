#!/usr/bin/env python3
"""Report the complete frozen search matrix; never filter methods or wins."""
from __future__ import annotations

import argparse
from collections import defaultdict
import csv
import hashlib
import json
import math
from pathlib import Path
import statistics

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
import numpy as np


REGIMES = (("evaluations",40,"B40"),("evaluations",120,"B120"),("cpu",2.0,"CPU target 2 ms"),("cpu",5.0,"CPU target 5 ms"))
METHODS = ("babirusa","no_donation","random_donation","local","greedy","retain","ga",
    "babirusa_v1","ga_v1","pso","gwo","hba","ssa")
LABELS = dict(babirusa="Babirusa revised",no_donation="Without donation",random_donation="Ordinary recombination",
    local="Feasible local search",greedy="Greedy",retain="Retain",ga="GA, shared setup",
    babirusa_v1="Babirusa v1",ga_v1="GA v1",pso="PSO",gwo="GWO",hba="HBA",ssa="SSA")
COLORS = dict(zip(METHODS,("#9b2226","#bb8b00","#277da8","#277b38","#76549c","#777777","#b55380",
    "#e4968d","#9c7c65","#2364aa","#ef7f26","#13a0a0","#3e526b")))


def key(row):
    return row["budget_kind"],float(row["budget_value"]),row["method"]


def write_csv(path,rows):
    if not rows:
        return
    with path.open("w",newline="") as stream:
        writer=csv.DictWriter(stream,fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def load(run):
    plan=json.loads((run/"plan.json").read_text())
    summary=json.loads((run/"summary.json").read_text())
    receipt=json.loads((run/"receipt.json").read_text())
    audit=json.loads((run/"stage5c_structural_audit.json").read_text())
    with (run/"endpoints.csv").open() as stream:
        rows=list(csv.DictReader(stream))
    for row in rows:
        for name in ("public_seed","evaluations","unique_evaluations"):
            row[name]=int(row[name])
        for name in ("budget_value","selected_score_ms","externally_charged_forecast_ms",
                "external_cpu_ms","within_block_rank","best_observed_relative_gap","cpu_overrun_ms"):
            row[name]=float(row[name])
        row["exact_relative_gap"]=None if row["exact_relative_gap"]=="" else float(row["exact_relative_gap"])
    if len(rows)!=plan["invocation_count"] or len(rows)!=4992 or tuple(plan["methods"])!=METHODS:
        raise ValueError("report requires the complete predeclared 4992-invocation matrix")
    if not receipt["completed"] or not audit["valid"]:
        raise ValueError("incomplete or invalid input evidence")
    for filename,expected in receipt["artifacts"].items():
        # The saved receipt already inventories the large immutable raw trace.
        # Avoid another 445 MB scan merely to generate endpoint figures.
        if filename!="traces.jsonl" and hashlib.sha256((run/filename).read_bytes()).hexdigest()!=expected:
            raise ValueError("frozen input changed: "+filename)
    manifest=json.loads((run/"source_manifest.json").read_text())
    for relative,expected in manifest.items():
        if hashlib.sha256((run.parent/"source"/relative).read_bytes()).hexdigest()!=expected:
            raise ValueError("archived executable source snapshot changed: "+relative)
    return plan,summary,receipt,audit,rows


def derive(plan,summary,rows):
    groups=defaultdict(list)
    for row in rows:
        groups[key(row)].append(row)
    summaries={key(r):r for r in summary["summary"]}
    pairs={(r["budget_kind"],float(r["budget_value"]),r["baseline"]):r for r in summary["paired_babirusa_comparisons"]}
    metrics=[]
    for kind,value,_ in REGIMES:
        for method in METHODS:
            batch=groups[kind,value,method]
            source=summaries[kind,value,method]
            exact=[r for r in batch if r["exact_relative_gap"] is not None]
            assessed=[r for r in exact if r["evaluations"]>0]
            metrics.append(dict(budget_kind=kind,budget_value=value,method=method,rows=len(batch),
                mean_policy_endpoint_rank=source["mean_rank"],mean_best_observed_gap_percent=100*source["mean_best_observed_relative_gap"],
                median_paid_calls=source["median_evaluations"],median_cpu_ms=source["median_cpu_ms"],
                mean_unique_percent=100*source["mean_unique_fraction"],zero_paid_fallbacks=source["zero_paid_rows"],
                assessed_exact_reference_rows=len(assessed),exact_optimum_hits=sum(math.isclose(r["exact_relative_gap"],0.,abs_tol=1e-9) for r in assessed),
                cpu_overrun_rows=source["cpu_overrun_rows"],median_cpu_overrun_ms=source["median_cpu_overrun_ms"],
                rank_caveat="policy ranks include ineligible retention fallback; not an unbiased optimizer ranking" if any(r["evaluations"]==0 for r in batch) else "assessed optimizer endpoints; competitor set still includes retention fallback"))
    comparisons=[]
    for kind,value,_ in REGIMES:
        lookup={(r["case_id"],r["method"]):r for r in rows if r["budget_kind"]==kind and r["budget_value"]==value}
        for method in METHODS[1:]:
            source=pairs[kind,value,method]
            per_seed,charged=defaultdict(list),defaultdict(list)
            wins=ties=losses=0
            for (case,arm),row in lookup.items():
                if arm!="babirusa":
                    continue
                other=lookup[case,method]
                per_seed[row["public_seed"]].append((other["selected_score_ms"]-row["selected_score_ms"])/max(abs(other["selected_score_ms"]),1e-12))
                charged[row["public_seed"]].append((other["externally_charged_forecast_ms"]-row["externally_charged_forecast_ms"])/max(abs(other["externally_charged_forecast_ms"]),1e-12))
                if math.isclose(row["selected_score_ms"],other["selected_score_ms"],abs_tol=1e-9,rel_tol=1e-12):
                    ties+=1
                elif row["selected_score_ms"]<other["selected_score_ms"]:
                    wins+=1
                else:
                    losses+=1
            effects=[statistics.fmean(v) for _,v in sorted(per_seed.items())]
            if effects!=source["seed_block_differences"] or not math.isclose(statistics.fmean(effects),source["mean_seed_block_relative_improvement"],rel_tol=1e-12,abs_tol=1e-15):
                raise ValueError("endpoint recomputation differs from frozen paired summary")
            if (wins,ties,losses)!=(source["paired_case_wins"],source["paired_case_ties"],source["paired_case_losses"]):
                raise ValueError("paired win/tie/loss recomputation mismatch")
            comparisons.append(dict(budget_kind=kind,budget_value=value,baseline=method,
                mean_forecast_improvement_percent=100*source["mean_seed_block_relative_improvement"],
                ci_low_percent=100*source["bootstrap_95_interval"][0],ci_high_percent=100*source["bootstrap_95_interval"][1],
                mean_cpu_charged_forecast_improvement_percent=100*statistics.fmean(statistics.fmean(v) for v in charged.values()),
                wins=wins,ties=ties,losses=losses,seed_blocks=len(effects),
                exact_signflip_p=source["two_sided_exact_signflip_p"],holm_adjusted_p=source["holm_adjusted_p_within_budget_family"],
                seed_effects_percent=[100*v for v in effects]))
    return groups,metrics,comparisons


def save(fig,output,name):
    fig.savefig(output/(name+".png"),dpi=180,bbox_inches="tight",facecolor="white")
    fig.savefig(output/(name+".pdf"),bbox_inches="tight",facecolor="white")
    plt.close(fig)


def plot_effects(comparisons,output):
    baselines=[m for m in METHODS if m!="babirusa"]
    fig,axes=plt.subplots(2,2,figsize=(17,12),sharex=True,sharey=True)
    for ax,(kind,value,title) in zip(axes.flat,REGIMES):
        ax.axvline(0,color="black",lw=.8)
        for i,method in enumerate(baselines):
            row=next(r for r in comparisons if (r["budget_kind"],r["budget_value"],r["baseline"])==(kind,value,method))
            ax.scatter(row["seed_effects_percent"],i+np.linspace(-.18,.18,12),s=11,color="#8292a1",alpha=.6,zorder=2)
            mean,lo,hi=[row[k] for k in ("mean_forecast_improvement_percent","ci_low_percent","ci_high_percent")]
            color="#9b2226" if mean>0 and row["holm_adjusted_p"]<.05 else "#5b646b"
            ax.plot([lo,hi],[i,i],color=color,lw=2,zorder=3)
            ax.scatter([mean],[i],s=34,marker="D",color=color,zorder=4)
            ax.text(73,i,f"{row['wins']}/{row['ties']}/{row['losses']}"+(" *" if row["holm_adjusted_p"]<.05 else ""),ha="left",va="center",fontsize=8)
        ax.set_title(title)
        ax.set_xlim(-16,88)
        ax.set_xticks([-10,0,10,20,30,40,50,60,70])
        ax.set_yticks(range(len(baselines)),[LABELS[m] for m in baselines])
        ax.set_ylim(len(baselines)-.4,-.6)
        ax.grid(axis="x",alpha=.18)
        ax.set_xlabel("Forecast improvement of revised Babirusa (%)")
    fig.suptitle("Complete paired search comparisons",fontsize=17,y=.99)
    fig.text(.5,.012,"Dots: all 12 seed-block effects (eight profiles averaged within seed). Diamonds: mean; bars: unadjusted 95% bootstrap interval.\nRight: case W/T/L; * denotes Holm-adjusted p < 0.05 within the 12-contrast budget family. Positive values favour revised Babirusa. Forecasts are not measured service.",ha="center",fontsize=9)
    fig.tight_layout(rect=(0,.06,1,.97))
    save(fig,output,"search_paired_effects")


def plot_quality(groups,output):
    fig,axes=plt.subplots(2,2,figsize=(13,10),sharex=True,sharey=True)
    for ax,(kind,value,title) in zip(axes.flat,REGIMES):
        for method in METHODS:
            seed_groups=defaultdict(list)
            for row in groups[kind,value,method]:
                seed_groups[row["public_seed"]].append(row)
            points=[(statistics.median(r["external_cpu_ms"] for r in batch),statistics.fmean(r["within_block_rank"] for r in batch)) for _,batch in sorted(seed_groups.items())]
            x,y=zip(*points)
            ax.scatter(x,y,s=22,color=COLORS[method],alpha=.5,linewidths=.4,edgecolors="white")
            ax.scatter([statistics.median(x)],[statistics.fmean(y)],s=60,marker="X",color=COLORS[method],edgecolors="black",linewidths=.4,zorder=5)
        ax.set_xscale("log")
        ax.set_xlim(.2,40)
        ax.set_ylim(13.5,.5)
        ax.set_yticks([1,3,5,7,9,11,13])
        ax.set_title(title)
        ax.set_xlabel("Per-seed median measured invocation CPU (ms; log scale)")
        ax.set_ylabel("Mean policy-endpoint rank across eight profiles\n(lower is better)")
        ax.grid(alpha=.18)
    handles=[Line2D([],[],marker="o",color=COLORS[m],linestyle="",label=LABELS[m],markersize=6) for m in METHODS]
    fig.legend(handles=handles,loc="lower center",ncol=5,bbox_to_anchor=(.5,.025),fontsize=9,frameon=False)
    fig.suptitle("Search quality and actual computational cost",fontsize=16,y=.99)
    fig.text(.5,.005,"All 12 seed blocks are shown for every method; X marks their summary. Ranks include 24/96 ineligible-retention fallback endpoints per regime;\nthese are policy comparisons, not an unbiased ranking of assessed optimizers. Nominal CPU targets are cooperative and actual overruns remain visible.",ha="center",fontsize=8.5)
    fig.tight_layout(rect=(0,.14,1,.97))
    save(fig,output,"search_quality_cpu")


def plot_reference(metrics,output):
    matrix=np.array([[next(r for r in metrics if (r["method"],r["budget_kind"],r["budget_value"])==(m,k,v))["exact_optimum_hits"] for k,v,_ in REGIMES] for m in METHODS])
    fig,ax=plt.subplots(figsize=(9,8))
    image=ax.imshow(matrix/12,vmin=0,vmax=1,cmap="Blues",aspect="auto")
    for i in range(len(METHODS)):
        for j in range(len(REGIMES)):
            ax.text(j,i,f"{matrix[i,j]}/12",ha="center",va="center",color="white" if matrix[i,j]>=8 else "black",fontsize=10)
    ax.set_xticks(range(4),[r[2] for r in REGIMES],rotation=12)
    ax.set_yticks(range(len(METHODS)),[LABELS[m] for m in METHODS])
    ax.set_title("Exact-optimum hits on all 12 small reference blocks",pad=16)
    fig.colorbar(image,ax=ax,label="Fraction of assessed reference endpoints at exact optimum",fraction=.045,pad=.04)
    fig.text(.5,.015,"Each reference has 64 feasible committee/leader states, enumerated only after all searches.\nAll reference rows have a paid endpoint; zero-paid fallback rows are excluded from optimum-hit definitions.\nTies among revised Babirusa, its ablations, local search and shared-setup GA show that this small test is not discriminating.",ha="center",fontsize=8.5)
    fig.tight_layout(rect=(0,.095,1,1))
    save(fig,output,"search_exact_reference")


def plot_attribution(comparisons,output):
    controls=("no_donation","random_donation","local")
    selected=[r for r in comparisons if r["baseline"] in controls]
    lower=min(min(r["seed_effects_percent"]+[r["ci_low_percent"]]) for r in selected)
    upper=max(max(r["seed_effects_percent"]+[r["ci_high_percent"]]) for r in selected)
    pad=max(1,(upper-lower)*.1)
    fig,axes=plt.subplots(2,2,figsize=(11,8),sharey=True)
    for ax,(kind,value,title) in zip(axes.flat,REGIMES):
        ax.axhline(0,color="black",lw=.8)
        for i,method in enumerate(controls):
            row=next(r for r in selected if (r["budget_kind"],r["budget_value"],r["baseline"])==(kind,value,method))
            ax.scatter(i+np.linspace(-.14,.14,12),row["seed_effects_percent"],s=22,color=COLORS[method],alpha=.6)
            ax.plot([i,i],[row["ci_low_percent"],row["ci_high_percent"]],color="black",lw=1.6)
            ax.scatter([i],[row["mean_forecast_improvement_percent"]],marker="D",s=40,color="#9b2226",edgecolors="black",linewidths=.5,zorder=4)
            ax.text(i,upper+pad*.35,f"Holm p={row['holm_adjusted_p']:.3f}",ha="center",fontsize=8)
        ax.set_ylim(lower-pad,upper+pad)
        ax.set_xticks(range(3),["Without\ndonation","Ordinary family\nrecombination","Feasible local\nsearch"])
        ax.set_title(title)
        ax.set_ylabel("Revised Babirusa forecast improvement (%)")
        ax.grid(axis="y",alpha=.18)
    fig.suptitle("Family cooperation does not yet have an established incremental benefit",fontsize=14,y=.99)
    fig.text(.5,.015,"All 12 seed-block effects per contrast; diamonds: mean; bars: unadjusted 95% bootstrap intervals.\nThese whole-search ablations develop different later parents and are not matched-parent causal operator effects. No contrast passes the within-budget Holm test.",ha="center",fontsize=8.5)
    fig.tight_layout(rect=(0,.07,1,.96))
    save(fig,output,"search_operator_attribution")


def markdown(run,output,plan,receipt,audit,metrics,comparisons,rows):
    def link(name):
        return str(output/name)
    zero=[r for r in rows if r["evaluations"]==0]
    text=["# Stage 5c: revised Babirusa search comparison, development run 001", "",
        "**The revised search improves the frozen forecast against PSO, GWO, HBA, SSA, the previous Babirusa and greedy, but superiority over feasible local search and an incremental donation benefit remain unestablished.** This is optimization evidence on synthetic observed telemetry, not measured hierarchical BFT service, a new consensus proof, or independent confirmation.","",
        "## Complete design and retained evidence","",
        f"All **{receipt['invocations']:,} predeclared invocations** completed in {receipt['elapsed_seconds']:.3f} s: twelve fresh development public seeds (`2026111501`–`2026111512`), all eight frozen profiles, thirteen methods, and B40/B120/nominal CPU 2 ms/5 ms. Every original profile, method and outcome is retained. The CPU candidate safety ceiling was 10,000. The study assessed **{audit['paid_calls']:,} paid candidates** and structurally replayed all **{audit['revised_structural_audits']:,} revised-search invocations** after the searches.","",
        f"The frozen runner independently recomputed every paid forecast. New structural audits checked paid family ancestry, actual transfer, directed honing and selected endpoints; {audit['actual_donated_gene_calls']:,} revised-arm calls contained donor-exclusive imported members and {audit['duplicate_calls']:,} revised-arm calls repeated previously assessed geometry. The donated-gene count includes both directed and ordinary-recombination arms and does not establish that donation helped.","",
        f"The plan canonical digest is `{receipt['plan_hash']}`; its saved-file SHA-256 is `{hashlib.sha256((run/'plan.json').read_bytes()).hexdigest()}`. Thirteen actual dependency/test files were copied before execution. The report checks their archived hashes and the small frozen input artifacts; it does not repeat the 445 MB raw scan or claim a new independent score-validation run.","",
        f"Evidence: [frozen plan]({run/'plan.json'}), [all raw traces]({run/'traces.jsonl'}), [all 4,992 endpoint rows]({run/'endpoints.csv'}), [complete frozen inference]({run/'summary.json'}), [run receipt]({run/'receipt.json'}), [structural audit]({run/'stage5c_structural_audit.json'}), [copied source contract]({run.parent/'source_contract.json'}).", "",
        "## Interpretation of the comparison","",
        "The new Babirusa, its two ablations, greedy, feasible local search and the new generic GA receive the same paid incumbent/greedy setup and direct-set representation. The retained old Babirusa/GA use their original initialization. PSO/GWO/HBA/SSA retain their shared continuous-key decoder. All share the evaluated sorted committee/leader phenotype, feasibility constraints and unchanged Stage 4 scalar forecast; the mixed initialization and latent representations prevent attributing all mixed-version gains to one operator. These are explicit algorithm adaptations, not reproductions of published BFT protocols.","",
        "Each paired percentage is `100 × (baseline score − revised Babirusa score) / |baseline score|`. Eight profile differences are averaged within each public seed before inference across twelve seed blocks. W/T/L counts the 96 paired cases. Exact two-sided sign-randomization assumes exchangeable paired seed-block signs. Holm correction includes all twelve Babirusa contrasts within each budget; it does not correct across all four budget families. Bootstrap intervals are unadjusted descriptive 95% intervals. An interval excluding zero does not override a non-significant Holm result. This is development analysis, not held-out confirmation.","",
        f"There are **{len(zero)} zero-paid rows**, all from `retain` when the active committee is ineligible: 24 per regime, on `parent_bottleneck_16_n4` and `parent_outage_16_n4`. **None is a CPU-expired research search.** These rows carry a separately assessed retention fallback for benchmark compatibility; they are not optimizer successes. They remain in policy comparisons but are excluded from optimizer exact-hit definitions. Mean ranks and best-observed gaps include the fallback comparator and must not be described as unbiased rankings of assessed optimizers.","",
        "## Complete quality and computation results","",
        "Each table contains all thirteen methods and all 96 case endpoints. `Gap` is mean relative regret to the best observed policy endpoint in each block, not an exact global optimum. `Exact` counts successful paid endpoints matching the post-search exact reference, out of twelve small reference cases. Calls and CPU are medians over cases; unique fraction is the mean across cases. Cheap controls terminate naturally. CPU targets are cooperative and actual overruns are retained.",""]
    for kind,value,title in REGIMES:
        text.extend([f"### {title}","","| Method | Mean policy rank | Gap (%) | Calls | CPU (ms) | Unique (%) | Zero-paid | Exact | CPU overruns |","| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"])
        for row in metrics:
            if (row["budget_kind"],row["budget_value"])!=(kind,value):
                continue
            text.append(f"| {LABELS[row['method']]} | {row['mean_policy_endpoint_rank']:.3f} | {row['mean_best_observed_gap_percent']:.3f} | {row['median_paid_calls']:g} | {row['median_cpu_ms']:.3f} | {row['mean_unique_percent']:.1f} | {row['zero_paid_fallbacks']} | {row['exact_optimum_hits']}/{row['assessed_exact_reference_rows']} | {row['cpu_overrun_rows']}/96 |")
        text.append("")
    text.extend([f"![Search quality and measured CPU]({link('search_quality_cpu.png')})", "",
        "The quality/cost chart shows every seed block, rather than only a mean or selected winning profiles. Its CPU axis is logarithmic. Retain's ineligible cases remain explicit policy fallbacks. Neither a low paid count nor overlapping points by itself establishes optimizer efficiency.","",
        "## All paired comparisons","",
        "`Forecast Δ` is the tested search-quality effect. `CPU-charged Δ` is a separate descriptive effect using the external invocation CPU charged once by the same frozen forecast; it is not measured delivered service and no significance designation is added to it. Positive values favour revised Babirusa. Every positive, negative and null result is retained.",""])
    for kind,value,title in REGIMES:
        text.extend([f"### {title}","","| Baseline | Forecast Δ (%) | Unadjusted 95% interval (%) | CPU-charged Δ (%) | W/T/L | Holm p |","| --- | ---: | ---: | ---: | ---: | ---: |"])
        for row in comparisons:
            if (row["budget_kind"],row["budget_value"])!=(kind,value):
                continue
            text.append(f"| {LABELS[row['baseline']]} | {row['mean_forecast_improvement_percent']:+.3f} | [{row['ci_low_percent']:+.3f}, {row['ci_high_percent']:+.3f}] | {row['mean_cpu_charged_forecast_improvement_percent']:+.3f} | {row['wins']}/{row['ties']}/{row['losses']} | {row['holm_adjusted_p']:.6f} |")
        text.append("")
    text.extend([f"![All paired search comparisons]({link('search_paired_effects.png')})","",
        "The revised search has lower scores than PSO/GWO/HBA/SSA and the previous Babirusa in all four regimes after within-budget Holm correction. At B40 its mean differences are +10.146% versus PSO, +13.635% versus GWO, +12.420% versus HBA, +15.901% versus SSA and +10.814% versus Babirusa v1. At B120 these are +9.964%, +12.013%, +11.475%, +13.598% and +7.629%. These are conditional forecast effects of the implementations and representations tested.","",
        "Against greedy, revised Babirusa has +5.405% and +7.112% mean score improvements at B40/B120, respectively, with Holm p = 0.005859 in each regime. After charging measured invocation CPU, the descriptive effects shrink to +4.253% and +2.822%. Greedy consumes approximately 0.67–0.71 ms and five paid calls at the median, versus Babirusa's 3.842/13.889 ms and 40/120 calls. This is a forecast quality/computation trade-off; it does not prove a better global-service policy.","",
        "The new shared-setup GA is beaten after Holm at B120 (+2.261%) and CPU 2 ms (+2.842%), but its B40 (+1.449%, p = 0.084961) and CPU 5 ms (+1.320%, p = 0.089844) contrasts do not pass the correction. The report therefore does not claim an advantage over this control in every regime.","",
        "## Family contribution and the remaining strong control","",
        "Feasible local search remains the decisive negative comparison. Revised Babirusa's mean score differences are −1.665%, +0.371%, +0.262% and −0.829% at B40, B120, CPU 2 ms and CPU 5 ms; all have Holm p ≥ 0.056641. The corresponding CPU-charged descriptive effects are −1.925%, −3.023%, +0.127% and −1.756%. Superiority over inexpensive local search is not established, and most settings are less favourable once invocation cost is included.","",
        "Neither the removal of donation nor replacement by ordinary family recombination produces a significant Holm contrast in any regime. Against no donation, the full optimizer's effects are −1.405%, +0.076%, +0.483% and −0.253%; against ordinary recombination they are −0.547%, +0.137%, +0.110% and −0.510%. Actual donor-exclusive transfer is implemented and auditable, but its incremental optimization benefit is not established. These whole-search ablations change later centres and random trajectories; they are not matched-parent causal effects.","",
        f"![Complete family and local-control comparisons]({link('search_operator_attribution.png')})","",
        "## Exact-reference results and limits","",
        "All twelve reference blocks were enumerated only after every search trace was frozen: 64 feasible committee/leader states per block, 768 states total. Revised Babirusa, no-donation, ordinary-recombination, feasible local search and the new shared-setup GA all hit the exact optimum in 12/12 blocks in every regime. Greedy hits 11/12 in every regime. The shared tie shows that this small reference is not sufficient to establish a donation advantage or general optimizer superiority. Larger cases have no exact oracle and are reported relative to the best observed endpoint only.","",
        f"![Exact optimum hits on every small reference block]({link('search_exact_reference.png')})","",
        "The supported improvement is a better documented and auditable search composition with useful forecast gains over several retained population adaptations. The study does not isolate donation as necessary, establish dominance over local search, validate transport behaviour, demonstrate improved key revocation freshness or establish a new BFT protocol. The Stage 4 objective remains an uncalibrated mostly separable engineering model; equal candidate counts do not imply equal CPU; cooperative CPU targets overrun; synthetic profiles are not measured IoT mobility; twelve public seeds support development inference only. Family-centre audit replays and post-search oracle enumeration are verification, not independent replications.","",
        f"All numerical exports and figure PDFs: [all methods]({link('all_methods.csv')}), [all paired effects]({link('paired_effects.csv')}), [all profile summaries]({link('profile_summaries.csv')}), [report metrics/definitions]({link('metrics.json')}), [report receipt]({link('report_receipt.json')}). The generator is [report_stage5c_search.py](/home/taufik/abobft_hierarchical/scripts/report_stage5c_search.py).",""])
    return "\n".join(text)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run",type=Path,required=True)
    parser.add_argument("--output",type=Path,required=True)
    parser.add_argument("--markdown",type=Path,required=True)
    args=parser.parse_args()
    plan,summary,receipt,audit,rows=load(args.run)
    groups,metrics,comparisons=derive(plan,summary,rows)
    args.output.mkdir(parents=True,exist_ok=False)
    if args.markdown.exists():
        raise FileExistsError(args.markdown)
    plt.rcParams.update({"font.family":"DejaVu Serif","font.size":10,"axes.spines.top":False,
        "axes.spines.right":False,"pdf.fonttype":42,"ps.fonttype":42,"figure.facecolor":"white"})
    plot_effects(comparisons,args.output)
    plot_quality(groups,args.output)
    plot_reference(metrics,args.output)
    plot_attribution(comparisons,args.output)
    write_csv(args.output/"all_methods.csv",metrics)
    write_csv(args.output/"paired_effects.csv",comparisons)
    write_csv(args.output/"profile_summaries.csv",summary["profile_descriptive_summary"])
    payload=dict(scope="complete frozen synthetic-forecast development study; not measured service or independent confirmation",
        methods=metrics,paired_comparisons=comparisons,source_run=str(args.run),plan_digest=receipt["plan_hash"],
        zero_paid_definition="ineligible retain-only fallback, not paid optimizer success; all96rows retained",
        exact_hit_definition="successful actually paid endpoint with exact_relative_gap <=1e-9; zero-paid fallbacks excluded",
        rank_interpretation="policy comparison including retention fallback; not an unbiased ranking of assessed optimizers",
        inference="frozen exact sign-randomization and within-budget12contrastHolm; no correction across fourbudgetfamilies; bootstrapintervalsunadjusted",
        raw_trace_hash_from_frozen_receipt=receipt["artifacts"]["traces.jsonl"],raw_trace_rehashed_for_report=False)
    (args.output/"metrics.json").write_text(json.dumps(payload,sort_keys=True,indent=2,allow_nan=False)+"\n")
    args.markdown.write_text(markdown(args.run,args.output,plan,receipt,audit,metrics,comparisons,rows))
    report=dict(completed=True,source_run=str(args.run),rows=len(rows),seed_blocks=12,paid_calls=audit["paid_calls"],
        inputs={name:hashlib.sha256((args.run/name).read_bytes()).hexdigest() for name in ("plan.json","endpoints.csv","summary.json","receipt.json","stage5c_structural_audit.json")},
        archived_source_snapshots_verified=13,large_raw_trace_rehashed=False,
        artifacts={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in args.output.iterdir() if p.is_file()},
        markdown=str(args.markdown),markdown_sha256=hashlib.sha256(args.markdown.read_bytes()).hexdigest(),
        generator_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),matplotlib=matplotlib.__version__)
    (args.output/"report_receipt.json").write_text(json.dumps(report,sort_keys=True,indent=2)+"\n")
    print(json.dumps(dict(completed=True,output=str(args.output),markdown=str(args.markdown),figures=4,rows=len(rows)),sort_keys=True))


if __name__=="__main__":
    main()
