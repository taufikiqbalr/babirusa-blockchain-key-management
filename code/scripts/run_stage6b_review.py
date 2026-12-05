#!/usr/bin/env python3
"""Freeze and run the complete diagnostic dual-endpoint pilot, never a refit."""
from __future__ import annotations

import argparse
import asyncio
import csv
from hashlib import sha256
import json
import os
from pathlib import Path
import platform
import shutil
import statistics
import time

from abobft.common import canonical,digest
from abobft.stage5.service import archive_closed_case
from abobft.stage5c.audit import audit_prefix
from abobft.stage6.finality_v2 import extract_finality
from abobft.stage6.measurements import _certified_transition
from abobft.stage6.pilot_v2 import pilot_plan,run_pilot_case


ROOT=Path(__file__).resolve().parents[1]


def write_json(path,value):
    Path(path).write_bytes(canonical(value)+b"\n")


def file_hash(path):
    h=sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda:stream.read(1024*1024),b""):
            h.update(chunk)
    return h.hexdigest()


def source_manifest():
    files=list((ROOT/"src/abobft").rglob("*.py"))
    files+=list((ROOT/"tests").glob("test_stage6*.py"))
    files+=[Path(__file__).resolve(),ROOT/"pyproject.toml"]
    return {str(p.relative_to(ROOT)):file_hash(p) for p in sorted(files)}


def resources(directory):
    """Actual disjoint process CPU; relay bytes are explicitly a subset."""
    rows=[]
    for path in sorted(Path(directory).glob("*/observations.jsonl")):
        events=[json.loads(line) for line in path.read_text().splitlines() if line]
        starts=[x for x in events if x["kind"]=="process_start"]
        stops=[x for x in events if x["kind"]=="process_stop"]
        peers=[x for x in events if x["kind"]=="peer_attempt"]
        complete=len(starts)==len(stops)==1
        rows.append(dict(node=events[0]["node"],complete_process_cpu_interval=complete,
            process_cpu_ms=(stops[0]["process_cpu_ms"]-starts[0]["process_cpu_ms"]) if complete else None,
            process_wall_ms=(stops[0]["wall_ms"]-starts[0]["wall_ms"]) if complete else None,
            checkpoint_rpc_attempts=len(peers),
            checkpoint_rpc_json_request_bytes=sum(x["request_bytes"] for x in peers),
            checkpoint_rpc_json_response_bytes=sum(x["response_bytes"] for x in peers),
            scope="recorded process_start-to-process_stop; excludes pre-recorder initialization/final process tail; JSON checkpoint RPC subset, not all wire bytes"))
    return rows


def csv_write(path,rows):
    fields=list(dict.fromkeys(k for row in rows for k in row))
    with Path(path).open("x",newline="") as stream:
        writer=csv.DictWriter(stream,fieldnames=fields)
        writer.writeheader()
        for row in rows:
            writer.writerow({key:json.dumps(value,sort_keys=True) if isinstance(value,(dict,list)) else value
                for key,value in row.items()})


def case_summary(case,extraction,transition,resource_rows):
    result=[]
    for endpoint in ("active_committee_qc","fixed_remote_v01_poll"):
        for tier in ("local","regional","global"):
            rows=[r for r in extraction["original_endpoints"] if r["endpoint"]==endpoint and r["tier"]==tier]
            costs=[r["restricted_cost_ms"] for r in rows]
            result.append(dict(pair_id=case["pair_id"],seed=case["seed"],arm=case["arm"],
                endpoint=endpoint,tier=tier,offered=len(rows),
                h8_mean_ms=statistics.fmean(costs) if rows and all(x is not None for x in costs) else None,
                observed=sum(r["event_observed"] for r in rows),
                timely=sum(r["event_observed"] and r["duration_ms"]<=r["horizon_ms"] for r in rows),
                censored=sum(not r["event_observed"] for r in rows),
                baseline_supported=bool((case.get("baseline_summary") or {}).get("supported")),
                certified_switch=transition["certified"],
                total_process_cpu_ms=(sum(r["process_cpu_ms"] for r in resource_rows)
                    if len(resource_rows)==24 and all(r["complete_process_cpu_interval"] for r in resource_rows) else None)))
    return result


def report(output,plan,runs):
    out=output/"report";out.mkdir(exist_ok=False)
    summaries=[];originals=[];dependencies=[];resource_rows=[]
    for row in runs:
        directory=output/row["name"]
        case=json.loads((directory/"case.json").read_text())
        measured=json.loads((directory/"finality_v2.json").read_text())
        usage=json.loads((directory/"resources.json").read_text())
        transition=json.loads((directory/"transition_audit.json").read_text())
        summaries+=case_summary(case,measured,transition,usage)
        common=dict(pair_id=case["pair_id"],arm=case["arm"],seed=case["seed"])
        originals += [dict(**common,**r) for r in measured["all_original_endpoints"]]
        dependencies += [dict(**common,**r) for r in measured["dependency_coverage"]]
        resource_rows += [dict(**common,**r) for r in usage]
    contrasts=[]
    for block in plan["blocks"]:
        for endpoint in ("active_committee_qc","fixed_remote_v01_poll"):
            arms={r["arm"]:r for r in summaries if r["pair_id"]==block["pair_id"] and r["endpoint"]==endpoint and r["tier"]=="global"}
            gain=(arms["retain"]["h8_mean_ms"]-arms["switch"]["h8_mean_ms"]
                if all(r["h8_mean_ms"] is not None for r in arms.values()) else None)
            contrasts.append(dict(pair_id=block["pair_id"],seed=block["seed"],endpoint=endpoint,
                retain_mean_ms=arms["retain"]["h8_mean_ms"],switch_mean_ms=arms["switch"]["h8_mean_ms"],
                gain_ms=gain,retain_timely=arms["retain"]["timely"],switch_timely=arms["switch"]["timely"],
                switch_certified=arms["switch"]["certified_switch"],
                retain_baseline_supported=arms["retain"]["baseline_supported"],
                switch_baseline_supported=arms["switch"]["baseline_supported"],
                retained_all_originals=True))
    for name,rows in (("arm_endpoints",summaries),("paired_global_contrasts",contrasts),
            ("all_original_endpoints",originals),("dependency_coverage",dependencies),("process_resources",resource_rows)):
        write_json(out/(name+".json"),rows)
        csv_write(out/(name+".csv"),rows)
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    plt.rcParams.update({"font.size":9,"pdf.fonttype":42})
    figure,axes=plt.subplots(1,2,figsize=(11,4.8),sharey=True)
    labels={"active_committee_qc":"Active-committee QC observation", "fixed_remote_v01_poll":"Fixed remote v01 reader"}
    for axis,(endpoint,label) in zip(axes,labels.items()):
        selected=[r for r in contrasts if r["endpoint"]==endpoint]
        for arm,color,marker in (("retain","#666666","o"),("switch","#8644a3","s")):
            axis.plot(range(len(selected)),[r[arm+"_mean_ms"] for r in selected],marker=marker,color=color,label=arm)
        axis.set(title=label,xticks=range(len(selected)),xticklabels=[str(r["seed"]) for r in selected],
            xlabel="Fresh predeclared paired block",ylim=(0,8000))
        axis.tick_params(axis="x",rotation=30)
        axis.legend(frameon=False)
    axes[0].set_ylabel("Mean H8-capped latency, nine planned postdecision originals (ms)")
    figure.suptitle("Diagnostic prescribed switching; unsigned observation clocks, audited QC content")
    figure.tight_layout()
    for suffix in ("png","pdf"):
        figure.savefig(out/("dual_endpoint_comparison."+suffix),dpi=180,bbox_inches="tight")
    plt.close(figure)
    figure,axes=plt.subplots(1,2,figsize=(11,4.7),sharey=True)
    for axis,(endpoint,label) in zip(axes,labels.items()):
        axis.axhline(0,color="black",linewidth=.8)
        selected=[r for r in contrasts if r["endpoint"]==endpoint]
        axis.scatter(range(len(selected)),[r["gain_ms"] for r in selected],color="#23755a",s=40)
        axis.set(title=label,xticks=range(len(selected)),xticklabels=[str(r["seed"]) for r in selected],xlabel="Fresh paired block")
        axis.tick_params(axis="x",rotation=30)
    axes[0].set_ylabel("Measured retain − switch H8 latency (ms); positive favors switch")
    figure.suptitle("All four paired contrasts; no optimizer ranking or validated forecast")
    figure.tight_layout()
    for suffix in ("png","pdf"):
        figure.savefig(out/("paired_contrasts."+suffix),dpi=180,bbox_inches="tight")
    plt.close(figure)
    lines=["# Stage 6b review and dual-endpoint pilot","",
        "This new four-pair diagnostic pilot tests the revised runtime and observations. It fits no model, uses no optimizer, "
        "and is not a held-out test of superiority. Historical Stage 6 negative results remain unchanged.","",
        "Each arm retains 12 originals: three warmup records and nine primary records across three owner lifecycles. "
        "The primary schedule is fixed relative to the planned 4-second decision and independent of actual handover completion. "
        "Every original has mature eight-second follow-up. Timestamps remain unsigned observations.","",
        "Active-committee finality means earliest retained, certificate-linked observation from a validator authorized in that QC's epoch. "
        "It is not exact physical commit time. The QC itself attests the voting quorum; repeated journal copies are not independent trials. "
        "Fixed-v01 first-poll visibility separately includes learner propagation and polling.","",
        f"Certified switches: {sum(r['transition']['certified'] for r in runs if r['arm']=='switch')}/4. "
        f"Supported decision snapshots: {sum(r['baseline_supported'] for r in runs)}/8. "
        "An assigned switch blocked by unsupported telemetry remains in the assigned-arm result and is not a completed handover.","",
        "| Seed | Endpoint | Retain H8 mean (ms) | Switch-arm H8 mean (ms) | Gain (ms) | Timely retain/switch (of 9) | Certified switch |",
        "|---|---|---:|---:|---:|---|---|"]
    for r in contrasts:
        f=lambda x:"unidentified" if x is None else f"{x:.2f}"
        lines.append(f"| {r['seed']} | {labels[r['endpoint']]} | {f(r['retain_mean_ms'])} | {f(r['switch_mean_ms'])} | {f(r['gain_ms'])} | {r['retain_timely']}/{r['switch_timely']} | {r['switch_certified']} |")
    lines += ["","![Dual endpoint comparison](dual_endpoint_comparison.png)","",
        "[Vector PDF](dual_endpoint_comparison.pdf)","","![Every paired contrast](paired_contrasts.png)","",
        "[Vector PDF](paired_contrasts.pdf)","",
        "Repeated probes use median RTT and median absolute deviation, verify current configuration/view/leader and freshness at actual PREPARE. "
        "Both arms perform the same baseline history refresh; independent tier poll loops remove sequential cross-tier waiting. "
        "Cross-arm telemetry remains separate; no second-arm or post-treatment feature is substituted into a fitted predictor.","",
        "[All originals, both cohorts and endpoints](all_original_endpoints.csv) · [All tier/arm endpoints](arm_endpoints.csv) · "
        "[Every paired contrast](paired_global_contrasts.csv) · [Explicit downstream coverage](dependency_coverage.csv) · "
        "[Process CPU and checkpoint-RPC subset](process_resources.csv)","",
        "Recorded process_start-to-process_stop CPU includes observed warmup, drain and shutdown work, but excludes initialization before the recorder "
        "and the final process tail. Checkpoint RPC JSON bytes are a measured subset, "
        "not total network traffic or economic cost. No overlapping nested CPU counters or handover durations are added to latency.","",
        "The previous switching forecast remains unsupported and unused. These four shared-host synthetic pairs cannot establish superiority "
        "over greedy, local search or any optimizer, nor generalize to other hierarchy sizes or fault settings. A new predeclared "
        "fit/calibration/validation campaign is required before using a revised learned switching controller.",""]
    (out/"REPORT.md").write_text("\n".join(lines))
    write_json(out/"receipt.json",dict(schema="stage6b/pilot-report/v1",paired_blocks=4,live_arms=8,
        all_originals_retained=True,old_profile_refitted=False,optimizer_executed=False,
        output_hashes={p.name:file_hash(p) for p in sorted(out.iterdir()) if p.is_file()}))


async def execute(args,plan):
    source=source_manifest()
    args.output.mkdir(parents=True,exist_ok=False)
    args.active.mkdir(parents=True,exist_ok=True)
    write_json(args.output/"plan.json",plan)
    write_json(args.output/"source_manifest.json",source)
    for name in source:
        copy=args.output/"source"/name;copy.parent.mkdir(parents=True,exist_ok=True)
        shutil.copyfile(ROOT/name,copy)
    write_json(args.output/"host_observation.json",dict(started_at_unix=time.time(),python=platform.python_version(),
        logical_cpus=os.cpu_count(),load_average=os.getloadavg(),exclusive_host=False,cpu_pinning=False))
    rows=[];start=time.time()
    for item in plan["runs"]:
        if source_manifest()!=source:
            raise RuntimeError("source changed; stop and preserve previous cases")
        name=f"{item['index']:02d}_{item['seed']}_{item['arm']}"
        print(json.dumps(dict(event="start",name=name,total=len(plan["runs"]))),flush=True)
        active=args.active/name;closed=args.output/name
        case=await run_pilot_case(active,item)
        if not case["all_processes_stopped"]:
            raise RuntimeError("live replicas remain; do not archive")
        archive=archive_closed_case(active,closed)
        error=None;prefix=None;measured=None;transition=None
        try:
            prefix=audit_prefix(case,closed)
            write_json(closed/"prefix_audit.json",prefix)
            transition=_certified_transition(closed,case)
            write_json(closed/"transition_audit.json",transition)
            measured=extract_finality(closed,cohort_filter="postdecision")
            write_json(closed/"finality_v2.json",measured)
            write_json(closed/"resources.json",resources(closed))
        except Exception as exc:
            error=f"{type(exc).__name__}: {exc}"
            write_json(closed/"audit_failure.json",dict(error=error))
        row=dict(name=name,pair_id=item["pair_id"],arm=item["arm"],seed=item["seed"],archive=archive,
            completed=case["completed"],prefix_audit_passed=prefix is not None,
            extraction_passed=measured is not None,error=error,
            baseline_supported=bool((case.get("baseline_summary") or {}).get("supported")),
            transition=transition,case_sha256=file_hash(closed/"case.json"))
        rows.append(row)
        write_json(args.output/"progress.json",dict(runs=rows,total=plan["run_count"]))
        print(json.dumps(dict(event="finished",**row)),flush=True)
        if error is not None or not case["completed"]:
            break
    complete=len(rows)==plan["run_count"] and all(r["completed"] and r["prefix_audit_passed"] and r["extraction_passed"] and r["error"] is None for r in rows)
    receipt=dict(schema="stage6b/review-pilot-receipt/v1",completed=complete,runs=rows,
        declared_runs=plan["run_count"],source_dependencies_unchanged=source_manifest()==source,
        source_manifest_digest=digest(source),elapsed_seconds=time.time()-start,
        optimizer_executed=False,profile_fit_or_refit=False)
    write_json(args.output/"receipt.json",receipt)
    if not complete or not receipt["source_dependencies_unchanged"]:
        raise SystemExit(1)
    report(args.output,plan,rows)
    print(json.dumps({k:v for k,v in receipt.items() if k!="runs"}),flush=True)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan-only",type=Path)
    parser.add_argument("--load-plan",type=Path)
    parser.add_argument("--output",type=Path)
    parser.add_argument("--active",type=Path,default=ROOT/"results/stage6b_active")
    args=parser.parse_args()
    expected=pilot_plan()
    plan=json.loads(args.load_plan.read_text()) if args.load_plan else expected
    if plan!=expected:
        raise ValueError("plan differs from complete frozen diagnostic pilot")
    if args.plan_only:
        with args.plan_only.open("xb") as stream:
            stream.write(canonical(plan)+b"\n")
        print(json.dumps(dict(plan=str(args.plan_only),runs=plan["run_count"])))
    else:
        if args.output is None:
            parser.error("--output required")
        asyncio.run(execute(args,plan))


if __name__=="__main__":
    main()
