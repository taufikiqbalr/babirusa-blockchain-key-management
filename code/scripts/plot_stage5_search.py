#!/usr/bin/env python3
"""Scientific search figures from frozen Stage 5 raw endpoints and traces."""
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
import numpy as np

from abobft.stage5.benchmarks import METHODS


LABELS={"retain":"Retain","greedy":"Greedy","local":"Feasible local search",
    "ga":"Genetic adaptation","pso":"PSO adaptation","gwo":"GWO adaptation",
    "hba":"HBA adaptation","ssa":"SSA adaptation","babirusa":"Babirusa",
    "babirusa_no_family":"Babirusa: no family","babirusa_no_scouts":"Babirusa: no scouts",
    "babirusa_no_tusk":"Babirusa: no tusk","babirusa_no_relocation":"Babirusa: no relocation",
    "babirusa_fixed_schedule":"Babirusa: fixed schedule"}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--study",required=True,type=Path)
    parser.add_argument("--output",required=True,type=Path)
    args=parser.parse_args()
    args.output.mkdir(parents=True,exist_ok=False)
    plan=json.loads((args.study/"plan.json").read_text())
    summary=json.loads((args.study/"summary.json").read_text())
    with (args.study/"endpoints.csv").open(newline="") as stream:
        rows=list(csv.DictReader(stream))
    methods=[method for method in METHODS if method in plan["methods"]]
    budgets=plan["budgets"]
    colors={method:plt.get_cmap("tab20")(i) for i,method in enumerate(methods)}
    colors["babirusa"]="#b51f2e"
    captions={}
    def save(fig,name,caption):
        for suffix in ("png","pdf","svg"):
            fig.savefig(args.output/f"{name}.{suffix}",dpi=180,bbox_inches="tight")
        plt.close(fig)
        captions[name]=caption
    def matching(kind,value):
        return [row for row in rows if row["budget_kind"]==kind and float(row["budget_value"])==value]
    def title(budget):
        return f"{budget['value']:g} paid-call ceiling" if budget["kind"]=="evaluations" else f"{budget['value']:g} ms process-CPU allowance"
    def grids():
        columns=min(2,len(budgets))
        height=math.ceil(len(budgets)/columns)
        fig,axes=plt.subplots(height,columns,figsize=(7.7*columns,7.4*height),squeeze=False)
        return fig,list(axes.flat)

    fig,axes=grids()
    for ax,budget in zip(axes,budgets):
        lookup={row["method"]:row for row in summary["summary"]
                if row["budget_kind"]==budget["kind"] and row["budget_value"]==budget["value"]}
        values=[lookup[method]["mean_rank"] for method in methods]
        ax.barh(range(len(methods)),values,color=[colors[method] for method in methods])
        ax.set_yticks(range(len(methods)),[LABELS[method] for method in methods])
        ax.invert_yaxis()
        ax.set_xlim(0,len(methods)+.4)
        ax.set_xlabel("Mean paired forecast-score rank (1 is best)")
        ax.set_title(title(budget))
        for i,value in enumerate(values):
            ax.text(value+.08,i,f"{value:.2f}",va="center",fontsize=8)
    fig.suptitle("Common snapshots: forecast quality across all methods",fontsize=16)
    fig.tight_layout()
    save(fig,"search_mean_ranks","Mean lower-is-better ranks over the same predeclared public snapshots; tied scores receive average ranks. Equal paid-call ceilings and cooperative process-CPU allowances are separate comparisons. These are model forecast ranks, not measured throughput, finality, or consensus rankings. Every baseline and mechanism removal is included in predeclared order.")

    for metric,stem,label,exact in (("external_cpu_ms","search_cpu_cost","Actual complete invocation process CPU (ms)",False),
                                  ("exact_relative_gap","search_exact_gaps","Forecast score above offline exact optimum (%)",True)):
        fig,axes=grids()
        for ax,budget in zip(axes,budgets):
            batch=matching(budget["kind"],budget["value"])
            data=[]
            for method in methods:
                values=[float(row[metric])*(100 if exact else 1) for row in batch
                        if row["method"]==method and row[metric]!=""]
                data.append(values or [float("nan")])
            artists=ax.boxplot(data,orientation="horizontal",tick_labels=[LABELS[method] for method in methods],
                showfliers=True,patch_artist=True,medianprops=dict(color="black"),
                flierprops=dict(marker=".",markersize=3,alpha=.5))
            for patch,method in zip(artists["boxes"],methods):
                patch.set_facecolor(colors[method]);patch.set_alpha(.75)
            ax.invert_yaxis()
            ax.set_xlabel(label)
            ax.set_title(title(budget))
            if exact:
                ax.set_xscale("symlog",linthresh=.1)
            else:
                ax.set_xscale("log")
                if budget["kind"]=="cpu":
                    ax.axvline(budget["value"],color="gray",linestyle="--",linewidth=1)
        fig.suptitle("Offline reference optimality gaps" if exact else "Measured search computation; early completion retained",fontsize=16)
        fig.tight_layout()
        save(fig,stem,("Exact gap distributions use only the predeclared eight-node reference: all 64 feasible committee/leader states are enumerated offline after every search has completed and never supplied to an optimizer. Horizontal axis uses a labelled symmetric-log scale, linear within 0.1 percentage points of zero."
            if exact else "Measured process CPU includes input copying and complete search/report construction; raw trace validation, oracle enumeration and file writing are outside the measured invocation. Boxes show first/third quartiles with median, 1.5-IQR whiskers and all outliers. Cheap controls end naturally; they are never padded. Log axis is labelled. Dashed lines mark CPU allowances: cooperative objective/step boundaries permit measured overrun, which is retained in endpoints.")+" These development results concern search on synthetic public telemetry, not delivered blockchain service.")

    traces=[]
    with (args.study/"traces.jsonl").open() as stream:
        for line in stream:
            item=json.loads(line)
            if item["profile"]=="reference_degraded_8_n4" and item["budget_kind"]=="evaluations":
                traces.append(item)
    references=json.loads((args.study/"offline_references.json").read_text())
    count_budgets=[budget for budget in budgets if budget["kind"]=="evaluations"]
    if traces:
        fig,axes=plt.subplots(1,len(count_budgets),figsize=(8*len(count_budgets),6),squeeze=False)
        for ax,budget in zip(axes.flat,count_budgets):
            for method in methods:
                batch=[item for item in traces if item["budget_value"]==budget["value"] and item["method"]==method]
                if not batch:
                    continue
                shortest=min(item["result"]["evaluations"] for item in batch)
                longest=max(item["result"]["evaluations"] for item in batch)
                if not shortest:
                    continue
                curves=[]
                for item in batch:
                    optimum=references[item["case_id"]]["optimum"]["score_ms"]
                    best=np.minimum.accumulate([row["score_ms"] for row in item["result"]["evaluation_log"][:shortest]])
                    curves.append(100*(best-optimum)/max(abs(optimum),1e-12))
                matrix=np.array(curves)
                median=np.median(matrix,axis=0)
                ax.plot(range(1,shortest+1),median,label=f"{LABELS[method]} [{shortest}–{longest}]",
                    color=colors[method],linewidth=2.2 if method=="babirusa" else 1,
                    linestyle="--" if method.startswith("babirusa_") else "-")
                if method=="babirusa":
                    low,high=np.quantile(matrix,[.25,.75],axis=0)
                    ax.fill_between(range(1,shortest+1),low,high,color=colors[method],alpha=.15)
            ax.set_xlabel("Actual paid candidate evaluation (duplicates count)")
            ax.set_ylabel("Median best-so-far exact forecast gap (%)")
            ax.set_yscale("symlog",linthresh=.1)
            ax.set_title(title(budget))
            ax.legend(fontsize=7,loc="upper right")
        fig.tight_layout()
        save(fig,"search_reference_convergence","Each line is the median best completed paid forecast score relative to the offline exact optimum over every predeclared reference block. Lines stop at the minimum actual call count completed by all blocks for that method; legend brackets show the full minimum–maximum endpoint call counts. No synthetic paid evaluations or extended flat tails are added for naturally short controls. Babirusa shading is the reference-block interquartile range, not a confidence interval. All repeated calls remain paid. The vertical axis is symmetric-log, linear within 0.1 percentage points of zero. Full unequal-length traces and endpoint comparisons remain in raw data.")

        first_seed=min(item["public_seed"] for item in traces)
        selected_budget=max(budget["value"] for budget in count_budgets)
        reference_trace={item["method"]:item for item in traces
            if item["public_seed"]==first_seed and item["budget_value"]==selected_budget}
        case_id=next(iter(reference_trace.values()))["case_id"]
        optimum=references[case_id]["optimum"]["score_ms"]
        code_lookup={}
        for state in references[case_id]["states"]:
            # Domain d contains node d or d+4. Four binary choices plus leader
            # domain give a categorical bijection onto the 64 reference states.
            mask=sum((int(node[1:])//4)<< (int(node[1:])%4) for node in state["members"])
            code_lookup[(tuple(state["members"]),state["leader"])]=4*mask+int(state["leader"][1:])%4
        zmax=max(100*(row["score_ms"]-optimum)/max(abs(optimum),1e-12)
                 for item in reference_trace.values() for row in item["result"]["evaluation_log"])
        columns=4; height=math.ceil(len(methods)/columns)
        fig=plt.figure(figsize=(5.4*columns,4.5*height))
        for i,method in enumerate(methods):
            ax=fig.add_subplot(height,columns,i+1,projection="3d")
            item=reference_trace[method]
            trace=item["result"]["evaluation_log"]
            codes=[code_lookup[(tuple(row["members"]),row["leader"])] for row in trace]
            xs=np.arange(1,len(trace)+1)
            zs=np.array([100*(row["score_ms"]-optimum)/max(abs(optimum),1e-12) for row in trace])
            ax.scatter(xs,codes,zs,c=xs,cmap="viridis",s=12,vmin=1,vmax=selected_budget,depthshade=False)
            if trace:
                ax.scatter([1],[codes[0]],[zs[0]],marker="^",color="black",s=45,depthshade=False)
                chosen=item["result"]["selected_call_id"]
                ax.scatter([chosen+1],[codes[chosen]],[zs[chosen]],marker="*",color="red",s=80,depthshade=False)
            ax.set_xlim(0,selected_budget+1);ax.set_ylim(0,63);ax.set_zlim(0,max(1,zmax))
            ax.view_init(elev=24,azim=-57)
            unique=len(set(codes))
            ax.set_title(f"{LABELS[method]}\n{len(trace)} paid calls; {unique} unique states",fontsize=9)
            ax.set_xlabel("Paid call",fontsize=8);ax.set_ylabel("Categorical state code",fontsize=8)
            ax.set_zlabel("Exact forecast gap (%)",fontsize=8)
            ax.tick_params(labelsize=7)
        fig.suptitle(f"First predeclared reference seed {first_seed}; all paid calls retained",fontsize=16)
        fig.tight_layout(rect=(0,0,1,.965))
        save(fig,"search_reference_3d",f"Supplementary trajectory reference: first predeclared small reference block (public seed {first_seed}), shown irrespective of outcome, at the largest count ceiling ({selected_budget}). X is actual paid evaluation order; Y is a categorical bijection 4*sum((nodeID//4)*2**(nodeID%4)) + leaderID%4; Z is the paid forecast score gap above the offline exact optimum. Categorical distances have no metric meaning; no interpolating lines are drawn. Repeated states remain separately visible on the call-order axis. Titles report both total paid calls and distinct states, so fewer visible states cannot be mistaken for fewer paid evaluations or greater efficiency. Black triangles show the first actual call; red stars show the selected paid call. All panels share coordinate limits and viewing angle. Cheap controls complete naturally; they are not padded to the ceiling. This is an explicitly supplementary single-block illustration, not statistical performance evidence; all blocks appear in endpoint and convergence figures.")
    inputs={path.name:hashlib.sha256(path.read_bytes()).hexdigest() for path in args.study.iterdir()
            if path.is_file() and path.name in ("plan.json","endpoints.csv","summary.json","traces.jsonl","offline_references.json")}
    (args.output/"captions.json").write_text(json.dumps(captions,indent=2)+"\n")
    receipt=dict(inputs=inputs,matplotlib=matplotlib.__version__,figures=list(captions),
        artifacts={path.name:hashlib.sha256(path.read_bytes()).hexdigest() for path in args.output.iterdir() if path.is_file()})
    (args.output/"receipt.json").write_text(json.dumps(receipt,indent=2)+"\n")
    print(json.dumps(dict(output=str(args.output),figures=list(captions))))


if __name__=="__main__":
    main()
