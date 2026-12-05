#!/usr/bin/env python3
"""Read-only analysis of the frozen Stage 5 actual-process development screen.

All endpoints retain the complete offered cohort and administrative censoring.
The two transition-admission policies share one PBFT-inspired voting engine.
"""
from __future__ import annotations

import argparse
from collections import Counter,defaultdict
import csv
import hashlib
import json
import math
from pathlib import Path
import sqlite3
import statistics

from abobft.common import canonical
from abobft.continuity import ContinuityLedger
from abobft.stage5.metrics import evaluate_run,paired_seed_summary


METHODS=("retain","greedy","local","babirusa")
POLICIES=("continuity","drain_before_prepare")
TIERS=("local","regional","global")
ARM_LABELS={f"{policy}/{method}":f"{method.title()}\n{'Continuity' if policy=='continuity' else 'Drain reference'}"
            for policy in POLICIES for method in METHODS}


def arm_of(row):
    return f"{row['reference_policy']}/{row['method']}"


def _sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _json(path):
    return json.loads(path.read_text())


def _ro(path):
    return sqlite3.connect(path.resolve().as_uri()+"?mode=ro",uri=True)


def _case_name(item):
    return f"{item['index']:03d}_{item['seed']}_{item['case']}_{item['reference_policy']}_{item['method']}"


def read_controller(directory,case):
    path=directory/"controller"/"controller.sqlite"
    if not path.is_file():
        return dict(present=False,decisions=[],errors=["controller journal absent"])
    summaries=[]
    diagnostic=[]
    global_first={row["operation_id"]:row["observed_at_ms"] for row in case["service_observations"] if row["tier"]=="global"}
    cohort={row["operation_id"]:row for row in case["cohort"]}
    cutoff=case["drain_end_ms"]
    with _ro(path) as db:
        db.execute("BEGIN")
        for identity,chain,snapshot_encoded,search_encoded,acceptance_encoded,status,created in db.execute(
            "SELECT id,chain,snapshot,search,acceptance,status,created_ms FROM stage4_decisions ORDER BY id"):
            snapshot,search,acceptance=map(json.loads,(snapshot_encoded,search_encoded,acceptance_encoded))
            accounting=search.get("native_forecast_accounting",{})
            summaries.append(dict(decision_id=identity,chain=chain,status=status,accepted=bool(acceptance.get("accept")),
                invocation_cpu_ms=search.get("invocation_cpu_ms",search["cpu_ms"]),
                search_inner_cpu_ms=search["cpu_ms"],paid_evaluations=search["evaluations"],
                total_forecast_calls=accounting.get("total_calls",search["evaluations"])+acceptance.get("forecast_evaluations",0),
                family_donation_calls=search.get("operator_counts",{}).get("family_donation",0),
                actual_operator_counts=search.get("operator_counts",{}),created_ms=created))
            ids=snapshot.get("pending_operation_ids",[])
            matched=[identity for identity in ids if identity in cohort]
            remaining=[]
            observed=0
            already_visible=0
            if created<=cutoff:
                for operation_id in matched:
                    event=global_first.get(operation_id)
                    if event is not None:
                        observed+=1
                        already_visible+=event<=created
                    remaining.append(max(0,(cutoff if event is None else event)-created))
            # This recommendation is not an executed counterfactual. Accepted
            # transitions can still abort or remain pending. Local forecasts
            # stop at one parent edge, whereas the observation below is global.
            prediction=acceptance.get("candidate_forecast") if acceptance.get("accept") else acceptance.get("retained_forecast")
            if prediction is None:
                prediction=search.get("forecast") if acceptance.get("accept") else search.get("retain_forecast")
            diagnostic.append(dict(decision_id=identity,chain=chain,accepted=bool(acceptance.get("accept")),status=status,
                created_ms=created,snapshot_pending_originals=snapshot.get("pending_originals"),
                snapshot_pending_known=snapshot.get("pending_originals_known",True),
                snapshot_incoming_known=snapshot.get("incoming_pending_originals_known",True),
                pending_ids_reported=len(ids),pending_cohort_ids_matched=len(matched),
                pending_ids_outside_cohort=len(set(ids)-set(cohort)),
                no_remaining_observation_window=created>cutoff,
                recommendation_visibility_forecast_ms=None if prediction is None else prediction.get("visibility_ms"),
                recommendation_forecast_has_parent=None if prediction is None else prediction.get("has_configured_parent"),
                realized_mean_remaining_global_capped_ms=statistics.fmean(remaining) if remaining else None,
                remaining_global_events_observed=observed,already_global_before_decision=already_visible,
                remaining_global_right_censored=len(matched)-observed if created<=cutoff else None,
                actual_remaining_observation_window_ms=max(0,cutoff-created),
                comparison_scope="descriptive different-construct juxtaposition; not calibration, causal attribution or counterfactual validation"))
        cycles=db.execute("SELECT cpu_ms,wall_ms FROM stage4_cycles ORDER BY id").fetchall()
        tables={row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        admission=[]
        if "stage5_admission_events" in tables:
            for chain,allowed,debt in db.execute("SELECT chain,allowed,debt FROM stage5_admission_events ORDER BY id"):
                admission.append(dict(chain=chain,allowed=bool(allowed),outgoing_original_debt=len(json.loads(debt))))
    return dict(present=True,decisions=summaries,forecast_diagnostics=diagnostic,
        invocation_cpu_ms=sum(row["invocation_cpu_ms"] for row in summaries),
        inclusive_controller_cpu_ms=sum(row[0] for row in cycles),
        inclusive_controller_wall_ms=sum(row[1] for row in cycles),
        paid_evaluations=sum(row["paid_evaluations"] for row in summaries),
        total_forecast_calls=sum(row["total_forecast_calls"] for row in summaries),
        statuses=dict(Counter(row["status"] for row in summaries)),
        decisions_per_chain=dict(Counter(row["chain"] for row in summaries)),
        accepted_decisions=sum(row["accepted"] for row in summaries),
        admission_events=admission,admission_blocked=sum(not row["allowed"] for row in admission),
        cpu_accounting="inclusive controller cycles already contain monitoring, evidence verification and search; never add invocation CPU again",
        controller_sqlite_sha256=_sha(path))


def read_final_debt(directory,audit):
    """One maximal stopped certified replica per chain; no replication sum."""
    public_path=directory/"controller"/"public.config.json"
    if not public_path.exists():
        return []
    public=_json(public_path)
    by_chain=defaultdict(list)
    for node,item in audit.get("replicas",{}).items():
        by_chain[item["chain"]].append((item["sequence"],node))
    summaries=[]
    for chain,entries in sorted(by_chain.items()):
        sequence,node=max(entries)
        path=directory/node.replace("/","_")/"replica.sqlite"
        with _ro(path) as db:
            encoded=db.execute("SELECT value FROM state WHERE id=1").fetchone()[0]
        history=json.loads(encoded)["history"]
        state=public["initial_states"][chain]
        for certificate in reversed(history):
            command=certificate["body"]["command"]
            if command.get("type")=="APPLY":
                state=command["state"]
                break
        parent=public["parents"].get(chain)
        ledger=ContinuityLedger(chain,state)
        summaries.append(dict(chain=chain,selected_node=node,sequence=sequence,
            original_records=len(state["operations"]),pending_exports=len(state["pending_exports"]),
            receipts=len(state["receipts"]),
            unexported_originals=0 if parent is None else len(ledger.unexported_operation_ids(parent)),
            unacknowledged_originals=0 if parent is None else len(ledger.unacknowledged_operation_ids(parent)),
            scope="maximal independently audited stopped replica prefix, possibly after administrative poll cutoff; not an exact-cutoff state"))
    return summaries


def load_study(study):
    plan=_json(study/"plan.json")
    receipt=_json(study/"receipt.json") if (study/"receipt.json").exists() else None
    progress=_json(study/"progress.json") if (study/"progress.json").exists() else dict(runs=[])
    completed_rows=(receipt or progress).get("runs",[])
    indexed={row["index"]:row for row in completed_rows}
    rows=[]
    diagnostics=[]
    missing=[]
    for item in plan["runs"]:
        saved=indexed.get(item["index"])
        directory=study/(saved["name"] if saved else _case_name(item))
        if not (directory/"case.json").exists():
            missing.append(dict(**item,expected_directory=directory.name))
            continue
        case=_json(directory/"case.json")
        if any(case[key]!=item[key] for key in ("seed","case","method","reference_policy")):
            raise ValueError("saved case differs from its predeclared assigned arm")
        audit=_json(directory/"audit.json") if (directory/"audit.json").exists() else {}
        metrics=None
        if case["completed"]:
            metrics=evaluate_run(case["cohort"],case["service_observations"],
                **{key:case[key] for key in ("offered_start_ms","observation_end_ms","drain_end_ms","deadline_ms")})
            if metrics!=case["metrics"] or audit and metrics!=audit.get("metrics"):
                raise ValueError("saved metrics differ from complete-cohort raw observation reconstruction")
        controller=read_controller(directory,case)
        row={key:item[key] for key in ("index","seed","case","method","reference_policy")}
        row.update(arm=arm_of(item),directory=directory.name,completed=case["completed"],
            audit_passed=bool(audit.get("completed")) and (saved is None or saved.get("audit_passed") is True),
            case_hash_matches=saved is None or saved.get("case_sha256")==_sha(directory/"case.json"),
            assigned_receipt_present=saved is not None,metrics=metrics,controller=controller,
            debt=read_final_debt(directory,audit) if audit else [],
            runtime_errors=case.get("runtime_errors",[]),engine=case["engine"],
            protocol_engine_contrast=case["protocol_engine_contrast"])
        for item in controller.get("forecast_diagnostics",[]):
            diagnostics.append(dict(index=row["index"],seed=row["seed"],case=row["case"],arm=row["arm"],**item))
        rows.append(row)
    return plan,receipt,rows,missing,diagnostics


def expansion_gate(plan,receipt,rows,missing):
    declared=plan["expansion_gate"]
    structural=(not missing and len(rows)==plan["run_count"]
        and all(row["completed"] and row["audit_passed"] and row["case_hash_matches"]
                and row.get("assigned_receipt_present",True) for row in rows)
        and receipt is not None and receipt.get("completed_declared_matrix") is True
        and receipt.get("all_windows_complete") is True
        and receipt.get("all_prefix_audits_passed") is True and receipt.get("sources_unchanged") is True)
    results={"all_runs_audited_and_full_windows":structural}
    lookup={(row["seed"],row["case"],row["reference_policy"],row["method"]):row
            for row in rows if row["metrics"] is not None}
    seeds=sorted({item["seed"] for item in plan["runs"]})
    cases=sorted({item["case"] for item in plan["runs"]})
    contrasts=[]
    for comparator in declared["comparators"]:
        differences={}
        drain_differences={}
        for case in cases:
            pairs=[]
            drain=[]
            for seed in seeds:
                bab=lookup.get((seed,case,declared["policy"],"babirusa"))
                base=lookup.get((seed,case,declared["policy"],comparator))
                if bab is None or base is None:
                    continue
                bglobal=bab["metrics"]["tiers"]["global"]
                cglobal=base["metrics"]["tiers"]["global"]
                pairs.append(dict(seed=seed,difference=bglobal["observed_timely_fraction_all_offered"]-cglobal["observed_timely_fraction_all_offered"]))
                drain.append((bglobal["observed"]-cglobal["observed"])/bab["metrics"]["offered_count"])
            differences[case]=pairs
            drain_differences[case]=None if len(drain)!=len(seeds) else statistics.fmean(drain)
        disruption=differences.get("hierarchical_disruption",[])
        stable=differences.get("stable",[])
        mean_disruption=None if len(disruption)!=len(seeds) else statistics.fmean(row["difference"] for row in disruption)
        mean_stable=None if len(stable)!=len(seeds) else statistics.fmean(row["difference"] for row in stable)
        checks=dict(minimum_disruption_mean_fraction_advantage=mean_disruption is not None and mean_disruption>=declared["minimum_disruption_mean_fraction_advantage"],
            positive_in_every_development_seed=len(disruption)==len(seeds) and all(row["difference"]>0 for row in disruption),
            maximum_stable_mean_fraction_loss=mean_stable is not None and -mean_stable<=declared["maximum_stable_mean_fraction_loss"],
            no_lower_mean_global_observation_fraction_at_drain=bool(drain_differences) and all(value is not None and value>=0 for value in drain_differences.values()))
        contrasts.append(dict(comparator=comparator,policy=declared["policy"],
            disruption_seed_differences=disruption,mean_disruption_timely_fraction_advantage=mean_disruption,
            mean_stable_timely_fraction_advantage=mean_stable,
            mean_global_observed_fraction_advantage_by_case=drain_differences,checks=checks,
            passed=all(checks.values())))
    results["comparator_checks"]=contrasts
    return dict(predeclared=declared,passed=structural and all(row["passed"] for row in contrasts),
        results=results,
        interpretation="development expansion gate only; not a statistical or general superiority claim",
        drain_gate_interpretation="require no lower mean drain-cutoff global observed fraction separately in each case and for each declared comparator")


def aggregate(rows):
    groups=defaultdict(list)
    for row in rows:
        if row["metrics"] is not None:
            groups[(row["case"],row["arm"])].append(row)
    result=[]
    for (case,arm),batch in sorted(groups.items()):
        item=dict(case=case,arm=arm,independent_seeds=len(batch),runs=[row["index"] for row in batch],tiers={})
        for tier in TIERS:
            item["tiers"][tier]=dict(mean_timely_fraction=statistics.fmean(row["metrics"]["tiers"][tier]["observed_timely_fraction_all_offered"] for row in batch),
                mean_window_fraction=statistics.fmean(row["metrics"]["tiers"][tier]["observed_during_window"]/row["metrics"]["offered_count"] for row in batch),
                mean_observed_fraction_at_drain=statistics.fmean(row["metrics"]["tiers"][tier]["observed"]/row["metrics"]["offered_count"] for row in batch),
                mean_capped_follow_up_ms=statistics.fmean(row["metrics"]["tiers"][tier]["mean_capped_follow_up_ms_all_offered"] for row in batch))
        for metric in ("invocation_cpu_ms","inclusive_controller_cpu_ms","paid_evaluations","total_forecast_calls","admission_blocked"):
            values=[row["controller"].get(metric) for row in batch if row["controller"].get(metric) is not None]
            item[f"mean_{metric}"]=statistics.fmean(values) if values else None
        item["mean_status_counts"]={status:statistics.fmean(row["controller"].get("statuses",{}).get(status,0) for row in batch)
             for status in sorted({status for row in batch for status in row["controller"].get("statuses",{})})}
        result.append(item)
    return result


def paired(rows):
    usable=[row for row in rows if row["metrics"] is not None]
    expected={(row["seed"],row["case"],row["arm"]) for row in usable}
    if (not usable or len(usable)!=len(rows) or "continuity/babirusa" not in {row["arm"] for row in usable}
            or len(expected)!=len({row["seed"] for row in usable})*len({row["case"] for row in usable})*len({row["arm"] for row in usable})):
        return dict(available=False,reason="complete paired matrix unavailable; no complete-case arm filtering")
    endpoints={"global_timely_fraction":lambda row:row["metrics"]["tiers"]["global"]["observed_timely_fraction_all_offered"],
        "global_capped_follow_up_ms":lambda row:row["metrics"]["tiers"]["global"]["mean_capped_follow_up_ms_all_offered"],
        "global_observed_fraction_at_drain":lambda row:row["metrics"]["tiers"]["global"]["observed"]/row["metrics"]["offered_count"]}
    summaries={}
    for metric,extract in endpoints.items():
        summaries[metric]=paired_seed_summary([dict(seed=row["seed"],case=row["case"],arm=row["arm"],value=extract(row)) for row in usable],
            reference="continuity/babirusa",metric=metric)
    return dict(available=True,results=summaries,
        warning="Only two independent seed blocks; exploratory Student-t intervals are unstable and do not establish superiority. Cases are averaged within seed; individual operations are not independent replicates.")


def write_figures(output,rows,summaries,diagnostics):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import numpy as np
    arms=[f"{policy}/{method}" for policy in POLICIES for method in METHODS]
    cases=sorted({row["case"] for row in rows})
    if not cases:
        return {}
    colors=["#78828b","#4d8ab5","#57a073","#b52332"]*2
    captions={}
    def save(fig,name,caption):
        fig.tight_layout()
        for suffix in ("png","pdf","svg"):
            fig.savefig(output/f"{name}.{suffix}",dpi=180,bbox_inches="tight")
        plt.close(fig)
        captions[name]=caption
    def points(ax,case,extract):
        for i,arm in enumerate(arms):
            batch=[row for row in rows if row["case"]==case and row["arm"]==arm and row["metrics"] is not None]
            values=[extract(row) for row in batch]
            if values:
                ax.bar(i,statistics.fmean(values),color=colors[i],alpha=.55,width=.6,hatch="//" if i>=4 else None)
                for j,value in enumerate(values):
                    ax.plot(i+(.1 if j else -.1),value,"o" if j==0 else "s",color="black",markersize=4)
        ax.set_xticks(range(len(arms)),[ARM_LABELS[arm] for arm in arms],rotation=35,ha="right",fontsize=8)
        ax.axvline(3.5,color="gray",linestyle=":")
    fig,axes=plt.subplots(2,len(cases),figsize=(8.5*len(cases),10),squeeze=False)
    for column,case in enumerate(cases):
        points(axes[0,column],case,lambda row:row["metrics"]["tiers"]["global"]["observed_timely_fraction_all_offered"])
        axes[0,column].set_ylim(0,1.06);axes[0,column].set_ylabel("Globally observed within 2500 ms / all offered")
        points(axes[1,column],case,lambda row:row["metrics"]["tiers"]["global"]["mean_capped_follow_up_ms_all_offered"])
        axes[1,column].set_ylabel("Mean capped global follow-up (ms; lower is better)")
        axes[0,column].set_title(case.replace("_"," "))
    save(fig,"service_primary_comparison","Bars are means across independent seed runs; circle/square markers retain the individual seeds. Every planned original remains in each denominator, including unadmitted or unfinished work. Missing global visibility receives its actual administrative follow-up, not a deleted latency observation. These capped durations mix events and censoring; they are not completed-only latency or an unbiased uncensored mean. Timely visibility uses first successful polls, not exact commit times. Both admission policies use the same PBFT-inspired voting engine. Two seed blocks support an exploratory screen, not general superiority.")

    lookup={(row["case"],row["arm"]):row for row in summaries}
    fig,axes=plt.subplots(3,len(cases),figsize=(8.5*len(cases),13),squeeze=False)
    for column,case in enumerate(cases):
        for r,tier in enumerate(TIERS):
            window=[];drain=[]
            for arm in arms:
                item=lookup.get((case,arm),{}).get("tiers",{}).get(tier,{})
                a=item.get("mean_window_fraction",float("nan"));b=item.get("mean_observed_fraction_at_drain",float("nan"))
                window.append(a);drain.append(b-a)
            ax=axes[r,column]
            ax.bar(range(8),window,label="Observed by offered-window end",color="#4b8ebc")
            ax.bar(range(8),drain,bottom=window,label="Additional during drain",color="#e9a54c")
            ax.set_xticks(range(8),[ARM_LABELS[arm] for arm in arms],rotation=35,ha="right",fontsize=7)
            ax.set_ylim(0,1.06);ax.set_ylabel(f"{tier.title()} observed / all offered")
            if r==0:ax.set_title(case.replace("_"," "));ax.legend(fontsize=7)
    save(fig,"service_tier_visibility","Means across independent seed runs of the all-offered fractions observed at each tier. Blue is visible by the six-second offered-window end; orange is first discovered during the six-second drain. Bar height is the total observed by the fixed administrative cutoff. Empty space to one retains unfinished originals. These are polling observations from one predeclared replica per chain, not exact finalization timestamps or replica-averaged performance.")

    fig,axes=plt.subplots(2,len(cases),figsize=(8.5*len(cases),10),squeeze=False)
    for c,case in enumerate(cases):
        for r,metrics in enumerate((("inclusive_controller_cpu_ms","invocation_cpu_ms"),("paid_evaluations","total_forecast_calls"))):
            ax=axes[r,c];x=np.arange(8)
            for j,metric in enumerate(metrics):
                values=[lookup.get((case,arm),{}).get(f"mean_{metric}",float("nan")) for arm in arms]
                ax.bar(x+(.16 if j else -.16),values,width=.3,label=metric.replace("_"," "))
            ax.set_xticks(x,[ARM_LABELS[arm] for arm in arms],rotation=35,ha="right",fontsize=7)
            ax.set_ylabel("Mean process CPU (ms)" if r==0 else "Mean genuine model evaluations")
            ax.legend(fontsize=7);ax.set_title(case.replace("_"," "))
    save(fig,"service_controller_cost","Inclusive controller-cycle CPU already contains monitoring, public evidence verification and optimizer invocation. Invocation CPU is shown beside that inclusive total as a component; the two are never added. Candidate calls count every actual paid evaluation, including repeated choices. Total forecast calls also include incumbent/report assessments and shared acceptance-rule forecasts. Bars are means across seed runs; overhead is measured and no CPU time is refunded for rejected recommendations.")

    fig,axes=plt.subplots(2,len(cases),figsize=(8.5*len(cases),10),squeeze=False)
    statuses=("retained","activated","aborted","planned","preparing","activating","aborting","superseded","rejected")
    for c,case in enumerate(cases):
        bottom=np.zeros(8)
        for status in statuses:
            values=np.array([lookup.get((case,arm),{}).get("mean_status_counts",{}).get(status,0) for arm in arms])
            if np.any(values):
                axes[0,c].bar(range(8),values,bottom=bottom,label=status)
                bottom+=values
        axes[0,c].set_ylabel("Mean controller decisions by final journal status")
        axes[0,c].legend(fontsize=7)
        for j,tier in enumerate(TIERS):
            values=[]
            for arm in arms:
                batch=[row for row in rows if row["case"]==case and row["arm"]==arm]
                values.append(statistics.fmean(sum(item["unacknowledged_originals"] for item in row["debt"] if item["chain"].startswith(tier+"-")) for row in batch) if batch else float("nan"))
            axes[1,c].bar(np.arange(8)+(j-1)*.23,values,width=.22,label=tier)
        axes[1,c].set_ylabel("Mean unacknowledged outgoing originals per tier")
        axes[1,c].legend(fontsize=7)
        axes[0,c].set_title(case.replace("_"," "))
        for r in (0,1):axes[r,c].set_xticks(range(8),[ARM_LABELS[arm] for arm in arms],rotation=35,ha="right",fontsize=7)
    save(fig,"service_adaptation_and_debt","Journal statuses distinguish rejected/retained recommendations from certified activation, ordered abort and unresolved transitions. Debt uses one maximal independently audited stopped replica prefix per chain, never a sum across replicas. The stopped prefix can extend beyond the administrative polling cutoff, so these debt counts are post-shutdown diagnostics, not exact-cutoff service metrics. Outgoing original debt at different tiers can describe the same original and must not be summed into distinct lost records. Root chains have no outgoing parent debt.")

    usable=[item for item in diagnostics if item["recommendation_visibility_forecast_ms"] is not None
            and item["realized_mean_remaining_global_capped_ms"] is not None]
    if usable:
        fig,ax=plt.subplots(figsize=(10,7))
        for accepted,marker in ((False,"x"),(True,"o")):
            batch=[item for item in usable if item["accepted"] is accepted]
            if batch:
                ax.scatter([item["recommendation_visibility_forecast_ms"] for item in batch],
                    [item["realized_mean_remaining_global_capped_ms"] for item in batch],
                    marker=marker,label=f"{'Accepted' if accepted else 'Retained/rejected'} recommendation (n={len(batch)})",alpha=.7)
        ax.set_xlabel("Recommendation forecast visibility (one chain / at most one parent edge), ms")
        ax.set_ylabel("Mean remaining GLOBAL poll follow-up, administratively capped (ms)")
        ax.set_title("Descriptive diagnostics: different constructs, not forecast calibration")
        ax.legend()
        save(fig,"service_forecast_diagnostics","Each point is one actual controller decision having explicit pending IDs matched to the offered cohort. The horizontal value is the logged recommendation forecast; the vertical value is the observed remaining global polling follow-up for those same IDs, capped at that run's real remaining observation window. Unknown global events remain right censored. These constructs differ: a local forecast includes at most one upstream edge, accepted recommendations can fail to activate, and later traffic/decisions affect realized service. No identity line, calibration statistic, counterfactual improvement or causal conclusion is justified. Empty/unknown snapshots and decisions without matched pending IDs are retained in the diagnostic coverage table, not silently treated as correct predictions.")
    return captions


def write_report(output,plan,receipt,rows,missing,diagnostics):
    groups=aggregate(rows)
    gate=expansion_gate(plan,receipt,rows,missing)
    contrasts=paired(rows)
    coverage=[]
    for chain in sorted({item["chain"] for item in diagnostics}):
        batch=[item for item in diagnostics if item["chain"]==chain]
        coverage.append(dict(chain=chain,decisions=len(batch),accepted=sum(item["accepted"] for item in batch),
            empty_pending_id_lists=sum(item["pending_ids_reported"]==0 for item in batch),
            unknown_pending_snapshots=sum(not item["snapshot_pending_known"] for item in batch),
            unknown_incoming_snapshots=sum(not item["snapshot_incoming_known"] for item in batch),
            without_matched_pending_cohort=sum(item["pending_cohort_ids_matched"]==0 for item in batch),
            usable_remaining_global_diagnostics=sum(item["realized_mean_remaining_global_capped_ms"] is not None for item in batch)))
    captions=write_figures(output,rows,groups,diagnostics)
    summary=dict(schema="stage5/service-report/v1",declared_plan=plan,
        completed_saved_runs=len(rows),assigned_runs=plan["run_count"],missing_assigned_runs=missing,
        full_paired_matrix=len(rows)==plan["run_count"] and not missing,
        source_receipt=receipt,run_endpoints=rows,group_descriptives=groups,
        paired_seed_exploratory=contrasts,expansion_gate=gate,forecast_diagnostic_coverage=coverage,
        forecast_diagnostics=diagnostics,figure_captions=captions,
        scope="actual-process development screen; two seed blocks; same PBFT-inspired voting engine; no general superiority or security proof")
    (output/"summary.json").write_bytes(canonical(summary)+b"\n")
    (output/"captions.json").write_bytes(canonical(captions)+b"\n")
    lines=["# Stage 5 actual-process service development screen","",
        f"Saved assigned runs: **{len(rows)}/{plan['run_count']}**. Independent seed blocks: **{plan['independent_seeds']}**. "
        "All selectors and both transition-admission policies use the same PBFT-inspired voting engine.","",
        f"The predeclared expansion gate **{'passed' if gate['passed'] else 'did not pass'}**. "
        "This is an exploratory development decision, not evidence of general superiority.","",
        "The primary endpoint is the fraction of all three planned signed originals first observed globally within 2500 ms of planned issue. "
        "Unadmitted, unfinished and unobserved originals remain in the denominator. Each run offers work for six seconds and drains for six seconds. "
        "Poll times are upper bounds on visible finalization; they are not signed commit timestamps.","",
        "| Case | Arm | Seeds | Global timely fraction | Globally observed by drain | Capped global follow-up (ms) | Invocation CPU (ms) | Inclusive controller CPU (ms) |", 
        "|---|---|---:|---:|---:|---:|---:|---:|"]
    fmt=lambda value:"unavailable" if value is None else f"{value:.3f}"
    for item in groups:
        global_=item["tiers"]["global"]
        lines.append(f"| {item['case']} | {item['arm']} | {item['independent_seeds']} | {global_['mean_timely_fraction']:.3f} | "
            f"{global_['mean_observed_fraction_at_drain']:.3f} | {global_['mean_capped_follow_up_ms']:.1f} | "
            f"{fmt(item['mean_invocation_cpu_ms'])} | {fmt(item['mean_inclusive_controller_cpu_ms'])} |")
    lines.extend(["","Inclusive controller CPU already contains monitoring, evidence verification and optimizer invocation. "
        "The displayed invocation component must not be added again. Capped follow-up includes both events and administrative censoring; "
        "it is neither completed-only latency nor an estimate of an uncensored population mean.","","## Predeclared expansion gate","",
        "The gate is evaluated against each declared inexpensive control under the continuity policy. "
        "The drain condition is interpreted conservatively in each case, rather than choosing a favourable aggregate after observing outcomes.","",
        "| Comparator | Disruption mean timely advantage | Positive in every seed | Stable mean timely advantage | All comparator conditions |",
        "|---|---:|---|---:|---|"])
    for item in gate["results"]["comparator_checks"]:
        lines.append(f"| {item['comparator']} | {fmt(item['mean_disruption_timely_fraction_advantage'])} | "
            f"{item['checks']['positive_in_every_development_seed']} | {fmt(item['mean_stable_timely_fraction_advantage'])} | {item['passed']} |")
    lines.extend(["",f"All assigned windows and audits valid, hashes matched and executed sources unchanged: **{gate['results']['all_runs_audited_and_full_windows']}**.","",
        "The exact numerical thresholds and every seed difference are retained in `summary.json`. No failed or unfavourable cell is replaced.","",
        "## Paired uncertainty and scientific limits","",
        "Paired contrasts average cases within each independent seed before comparing arms. The provided exploratory Student-t intervals have only two seed blocks "
        "and can be extremely wide; no operation-level pseudoreplication or confirmatory significance claim is made. "
        "Within-run register, rotate and revoke operations are causally dependent and are never counted as three independent replications.","",
        "The continuity/drain contrast changes whether observed outgoing receipt debt blocks PREPARE. "
        "It does not implement HotStuff, SBFT or another published BFT engine. Faults omit replica transport traffic while observer/management RPCs remain external to that treatment. "
        "This short synthetic branch cannot establish scale, sustained capacity, trace-driven mobility, wide-area performance or generalized Byzantine liveness.","",
        "## Forecast diagnostic coverage","",
        "A forecast is compared descriptively with remaining global polling follow-up only when its snapshot lists explicit pending IDs from the offered cohort. "
        "No observation is invented for unknown/empty pending snapshots. Local one-parent forecasts and actual end-to-end global follow-up describe different constructs, "
        "so the diagnostic is not calibration or a counterfactual test. Accepted recommendations are distinguished from actual certified activation in the journal.","",
        "| Chain | Decisions | Accepted | Empty pending IDs | Unknown pending | Unknown incoming | No matched cohort IDs | Usable global diagnostic |",
        "|---|---:|---:|---:|---:|---:|---:|---:|"])
    for item in coverage:
        lines.append("| "+" | ".join(str(item[key]) for key in ("chain","decisions","accepted","empty_pending_id_lists","unknown_pending_snapshots", 
            "unknown_incoming_snapshots","without_matched_pending_cohort","usable_remaining_global_diagnostics"))+" |")
    lines.extend(["","Absent/lagging root demand predictions remain a limitation even when local search improves its model score. "
        "Post-shutdown pending exports, receipts and unacknowledged originals are retained by chain in `summary.json`; those stopped prefixes may extend beyond the polling cutoff.","",
        "## Figures and raw evidence",""])
    for name,caption in captions.items():
        lines.extend([f"![{name}]({name}.png)","",caption,""])
    if missing:
        lines.extend(["## Missing assigned runs","",f"{len(missing)} assigned rows lack a saved case. The full gate is failed and no complete-case superiority result is substituted.",""])
    (output/"REPORT.md").write_text("\n".join(lines)+"\n")
    return summary


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--study",required=True,type=Path)
    parser.add_argument("--output",required=True,type=Path)
    args=parser.parse_args()
    args.output.mkdir(parents=True,exist_ok=False)
    plan,receipt,rows,missing,diagnostics=load_study(args.study)
    summary=write_report(args.output,plan,receipt,rows,missing,diagnostics)
    input_paths=[path for path in args.study.iterdir() if path.is_file() and path.name in ("plan.json","receipt.json","progress.json")]
    artifact=dict(study=str(args.study.resolve()),assigned_runs=plan["run_count"],saved_runs=len(rows),
        expansion_gate_passed=summary["expansion_gate"]["passed"],
        source_script_sha256=_sha(Path(__file__)),inputs={path.name:_sha(path) for path in input_paths},
        artifacts={path.name:_sha(path) for path in args.output.iterdir() if path.is_file()})
    (args.output/"receipt.json").write_bytes(canonical(artifact)+b"\n")
    print(json.dumps(dict(output=str(args.output),saved_runs=len(rows),expansion_gate_passed=summary["expansion_gate"]["passed"])))


if __name__=="__main__":
    main()
