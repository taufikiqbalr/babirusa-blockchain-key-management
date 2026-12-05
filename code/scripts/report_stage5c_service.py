#!/usr/bin/env python3
"""Read-only complete-matrix service analysis; system effects stay separate."""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from contextlib import contextmanager
import csv
from hashlib import sha256
import json
import math
from pathlib import Path, PurePosixPath
import shutil
import sqlite3
from statistics import fmean
import tempfile

from abobft.common import canonical, digest
from abobft.stage5.metrics import evaluate_run
from abobft.stage5b.calibration import _verify_profile
from abobft.stage5c.service import ARMS, service_plan


ORDER=tuple(row[0] for row in ARMS)
LABELS=dict(old_bab_original="Old Bab\noriginal",old_bab_compact="Old Bab\ncompact",
    prepared_bab_original="Prepared Bab\noriginal",guarded_bab_original="Guarded Bab\noriginal",
    guarded_bab_compact="Guarded Bab\ncompact",guarded_greedy_compact="Guarded greedy\ncompact",
    guarded_local_compact="Guarded local\ncompact",retain_compact="Retain\ncompact",retain_original="Retain\noriginal")
COLORS=dict(zip(ORDER,("#737373","#607d9b","#8e69a7","#dc9189","#9b2226","#c79b21","#387c44","#54a0b7","#b4b4b4")))
TIERS=("local","regional","global")


def read_json(path):
    return json.loads(path.read_text())


def file_hash(path):
    return sha256(path.read_bytes()).hexdigest()


def require(condition,message):
    if not condition:
        raise ValueError(message)


@contextmanager
def copied_sqlite(path):
    """Use stopped byte copies: read-only SQLite may otherwise touch WAL marks."""
    require(path.is_file(),"missing retained controller database")
    with tempfile.TemporaryDirectory(prefix="stage5c-report-db-") as temporary:
        target=Path(temporary)/path.name
        for suffix in ("","-wal","-shm"):
            source=Path(str(path)+suffix)
            if source.exists():
                shutil.copyfile(source,Path(str(target)+suffix))
        with sqlite3.connect(target.resolve().as_uri()+"?mode=ro",uri=True) as db:
            db.execute("BEGIN")
            require(db.execute("PRAGMA quick_check").fetchone()==("ok",),"controller SQLite integrity failed")
            yield db


def read_controller(directory,case,audit):
    old=case["controller"]=="old"
    path=directory/"controller"/("calibrated-controller.sqlite" if old else "cooperative-controller.sqlite")
    hashes={str(p.relative_to(directory)):file_hash(p) for p in [path,Path(str(path)+"-wal"),Path(str(path)+"-shm")] if p.exists()}
    with copied_sqlite(path) as db:
        decisions=[]
        for identity,chain,encoded,gate,status in db.execute("SELECT id,chain,search,acceptance,status FROM stage4_decisions ORDER BY id"):
            search,acceptance=json.loads(encoded),json.loads(gate)
            evaluations=search["evaluations"]
            require(type(evaluations) is int and evaluations>=0,"invalid paid-call accounting")
            decisions.append(dict(id=identity,chain=chain,status=status,accepted=acceptance["accept"],
                reason=acceptance.get("reason",""),paid_calls=evaluations,
                invocation_cpu_ms=search.get("invocation_cpu_ms",search["cpu_ms"]),
                operators=search.get("operator_counts",{}),observation_id=search.get("observation_id")))
        cycles=db.execute("SELECT cpu_ms,wall_ms,created_ms FROM stage4_cycles ORDER BY id").fetchall()
        require(all(all(type(v) in (int,float) and math.isfinite(v) and v>=0 for v in (cpu,wall,created)) for cpu,wall,created in cycles),"nonfinite recorded cycle resource")
        observations=[]
        if not old:
            for identity,chain,kind,payload in db.execute("SELECT id,chain,kind,payload FROM stage5c_observations ORDER BY id"):
                value=json.loads(payload)
                observations.append(dict(id=identity,chain=chain,kind=kind,paid_calls=value.get("paid_calls",0),
                    invocation_cpu_ms=value.get("invocation_cpu_ms",0),guard_reason=value.get("guard",{}).get("reason")))
            require(not db.execute("SELECT id FROM stage5c_cycles WHERE finished_ms IS NULL").fetchall(),"gracefully stopped controller retains unfinished new-cycle markers")
            completed={r["id"]:r for r in observations if r["kind"]=="search_completed"}
            require(len(completed)==len(decisions),"search-completed observations do not match saved decisions")
            for row in decisions:
                require(row["observation_id"] in completed,"decision has no observed invocation")
                observed=completed[row["observation_id"]]
                require(observed["paid_calls"]==row["paid_calls"] and observed["invocation_cpu_ms"]==row["invocation_cpu_ms"],"observation/decision paid CPU differs")
    require(all(file_hash(directory/name)==expected for name,expected in hashes.items()),"reading modified original controller evidence")
    paid=sum(r["paid_calls"] for r in decisions)
    accepted=sum(r["accepted"] for r in decisions)
    require(paid==audit["paid_objectives_recomputed"] and len(decisions)==audit["decisions"] and accepted==audit["accepted_decisions"],"controller saved audit counts differ from copied SQLite")
    invocation_cpu=(sum(r["invocation_cpu_ms"] for r in decisions) if old else sum(r["invocation_cpu_ms"] for r in observations))
    require(sum(r[0] for r in cycles)+1e-5>=invocation_cpu,"selection component CPU exceeds its recorded inclusive cycles")
    skips=(None if old else sum(r["kind"]!="search_completed" for r in observations))
    if not old:
        require(len(observations)==audit["observations"] and skips==audit["skipped_assessments"],"new observation/skip audit counts differ")
    partitions={name:0. for name in ("wholly_before_cutoff","straddling_cutoff","wholly_after_cutoff")}
    partition_counts={name:0 for name in partitions}
    for cpu,wall,created in cycles:
        part=("wholly_before_cutoff" if created<=case["drain_end_ms"] else
            "wholly_after_cutoff" if created-wall>=case["drain_end_ms"] else "straddling_cutoff")
        partitions[part]+=cpu
        partition_counts[part]+=1
    require(math.isclose(sum(partitions.values()),sum(r[0] for r in cycles),abs_tol=1e-6,rel_tol=1e-12),"cycle CPU partition lost a completed record")
    return dict(decisions=len(decisions),accepted=accepted,activated=sum(r["status"]=="activated" for r in decisions),
        aborted=sum(r["status"]=="aborted" for r in decisions),paid_calls=paid,
        invocation_cpu_ms=invocation_cpu,recorded_controller_cycle_cpu_ms=sum(r[0] for r in cycles),
        recorded_controller_cycle_wall_ms=sum(r[1] for r in cycles),recorded_cycles=len(cycles),
        recorded_cycles_finished_after_cutoff=sum(created>case["drain_end_ms"] for _,_,created in cycles),
        cycle_cpu_partition_ms=partitions,cycle_partition_counts=partition_counts,
        skipped_assessments=skips,zero_paid_decisions=sum(r["paid_calls"]==0 for r in decisions),
        observation_count=None if old else len(observations),
        observation_kinds=dict(Counter(r["kind"] for r in observations)),
        guard_reasons=dict(Counter(str(r["guard_reason"]) for r in observations if r["kind"]=="guard_declined")),
        acceptance_reasons=dict(Counter(r["reason"] for r in decisions)),
        decision_statuses=dict(Counter(r["status"] for r in decisions)),detail=decisions,
        cpu_scope="Recorded episode-cycle CPU including graceful completion: stage4_cycles includes monitor/evidence/search work within tick; excludes initialization, idle-loop work and final cycle SQL; invocation CPU is a subset and must not be added; this is not a 24-second resource total",
        partition_scope="Full recorded CPU assigned by approximate wall interval [created_ms-wall_ms,created_ms]; timestamp overhead can affect a boundary; CPU of a straddling cycle cannot be exactly split at the cutoff",
        skip_scope="new-controller observation kinds; old arm has no equivalent logged skip table, so None is not zero",
        db_hashes=hashes)


def verify_inventory(directory,item,saved):
    inventory=read_json(directory/"archive_manifest.json")
    require(type(inventory) is dict and digest(inventory)==saved["archive"]["sha256"],"original archive inventory digest differs")
    require(len(inventory)==saved["archive"]["files"] and saved["archive"]["after_processes_stopped"] is True,"archive receipt incomplete")
    for name,expected in inventory.items():
        parts=PurePosixPath(name)
        require(not parts.is_absolute() and ".." not in parts.parts,"archive path escapes case")
        require(file_hash(directory/name)==expected,"archived original evidence changed: "+name)
    return inventory


def load(study):
    plan,receipt=read_json(study/"plan.json"),read_json(study/"receipt.json")
    require(plan==service_plan(plan["profile_id"]),"unexpected or incomplete declared service design")
    require(plan["run_count"]==18 and len(plan["arms"])==9,"requires complete eighteen-run matrix")
    require(plan.get("controller_shutdown_grace_seconds")==30,"report requires the uniformly declared 30-second post-cutoff shutdown grace")
    require(all(receipt.get(k) is True for k in ("completed_declared_matrix","all_runs_valid","source_dependencies_unchanged")),"receipt lacks complete successful source-stable execution")
    require(len(receipt["runs"])==len(plan["runs"])==receipt["declared_runs"] and receipt["profile_id"]==plan["profile_id"],"receipt omitted an assignment or changed profile")
    profile=read_json(study/"frozen_profile.json")
    _verify_profile(profile)
    require(profile["profile_id"]==plan["profile_id"],"top-level frozen calibration profile differs")
    source=read_json(study/"source_manifest.json")
    for name,expected in source.items():
        require(file_hash(study/"source"/name)==expected,"copied executable dependency changed: "+name)
    rows=[]
    for item,saved in zip(plan["runs"],receipt["runs"]):
        require(all(saved[k]==item[k] for k in ("index","seed","arm","controller","method","kernel")),"receipt assignment order differs")
        directory=study/saved["name"]
        inventory=verify_inventory(directory,item,saved)
        case=read_json(directory/"case.json")
        require(case["prespecified_item"]==item and case["profile_id"]==plan["profile_id"],"case workload/profile differs from assignment")
        public=read_json(directory/"controller/public.config.json")
        require(public["stage5b"]["measured_profile"]==profile and public["stage5c"]["measured_profile"]==profile,"case predictor contents differ from the frozen calibration prior")
        require(case["controller"]==item["controller"] and case["kernel"]==item["kernel"] and case["method"]==item["method"] and case["arm"]==item["arm"],"case factors differ")
        require(file_hash(directory/"case.json")==saved["case_sha256"],"case digest differs")
        require(all(case.get(k) is True for k in ("completed","all_processes_stopped","controller_alive_before_shutdown","controller_graceful_shutdown")),"incomplete process window or non-graceful controller")
        require(type(case.get("controller_returncode")) is int and case["controller_returncode"]==0 and not case["runtime_errors"],"controller returned nonzero or case has runtime errors")
        shutdown=case.get("controller_shutdown")
        require(isinstance(shutdown,dict) and shutdown.get("grace_seconds")==30
            and shutdown.get("requested_crash") is False and shutdown.get("forced_kill") is False
            and type(shutdown.get("returncode")) is int and shutdown["returncode"]==0,
            "controller shutdown does not match common 30-second graceful allowance")
        require(shutdown["finished_ms"]>=shutdown["started_ms"]>=case["drain_end_ms"],"shutdown grace must occur after the original service cutoff")
        require(abs(case["observation_end_ms"]-case["offered_start_ms"]-item["offered_window_ms"])<1e-5
            and abs(case["drain_end_ms"]-case["offered_start_ms"]-item["offered_window_ms"]-item["drain_ms"])<1e-5
            and case["deadline_ms"]==item["deadline_ms"]
            and case["administratively_observed_until_ms"]==case["drain_end_ms"],"actual measured windows differ from assigned complete follow-up")
        require(saved["completed"] is True and saved["prefix_audit_passed"] is True and saved["controller_audit_passed"] is True and saved["error"] is None,"receipt lacks passed public audits")
        prefix,controller_audit=read_json(directory/"prefix_audit.json"),read_json(directory/"controller_audit.json")
        require(prefix.get("completed") is True and controller_audit.get("completed") is True,"saved public audit incomplete")
        require(prefix.get("original_journals_unchanged") is True and prefix["replica_journals"]==24 and prefix["chains"]==3,"prefix audit lacks complete original journal coverage")
        require(controller_audit["profile_id"]==plan["profile_id"],"controller audit profile differs")
        require(controller_audit.get("own_private_key_count")==0,"controller audit does not establish zero private signing keys")
        for node,expected in prefix["raw_journal_sha256"].items():
            relative=node.replace("/","_")+"/replica.sqlite"
            require(inventory.get(relative)==expected,"prefix audit raw journal hash differs from original inventory")
        for name,expected in prefix["configuration_sha256"].items():
            require(inventory.get(name)==expected,"prefix audit genesis configuration differs from inventory")
        metrics=evaluate_run(case["cohort"],case["service_observations"],**{k:case[k] for k in ("offered_start_ms","observation_end_ms","drain_end_ms","deadline_ms")})
        require(metrics==case["metrics"] and metrics==prefix["metrics"],"all-offered endpoints differ from independent saved prefix audit")
        require(metrics["offered_count"]==prefix["all_offered_count"]==len(item["issues"]) and metrics["deadlines_not_matured_by_cutoff"]==0,"cohort or deadline maturity differs")
        require(prefix["service_observations_verified"]==len(case["service_observations"]),"public audit omitted a first-poll observation")
        for op,issue in zip(case["cohort"],item["issues"]):
            require(op["kind"]==issue["kind"] and abs(op["issued_ms"]-case["offered_start_ms"]-issue["offset_ms"])<1e-5,"signed original differs from planned relative issue")
        control=read_controller(directory,case,controller_audit)
        original_rows=[]
        for original in metrics["originals"]:
            for tier in TIERS:
                value=original["tiers"][tier]
                original_rows.append(dict(operation_id=original["operation_id"],kind=original["kind"],tier=tier,
                    observed=value["event_observed"],follow_up_ms=value["follow_up_ms"],
                    timely=value["observed_within_deadline"],deadline_matured=original["deadline_matured_by_cutoff"]))
        global_=metrics["tiers"]["global"]
        flat=dict(index=item["index"],seed=item["seed"],arm=item["arm"],controller=item["controller"],method=item["method"],kernel=item["kernel"],
            offered=metrics["offered_count"],timely=global_["observed_timely"],observed=global_["observed"],
            timely_fraction=global_["observed_timely_fraction_all_offered"],observed_fraction=global_["observed"]/metrics["offered_count"],
            capped_global_ms=global_["mean_capped_follow_up_ms_all_offered"],
            rotate_exposure_ms=metrics["key_change_exposure"]["rotate"]["mean_capped_exposure_ms_all_offered"],
            revoke_exposure_ms=metrics["key_change_exposure"]["revoke"]["mean_capped_exposure_ms_all_offered"],
            recorded_controller_cycle_cpu_ms=control["recorded_controller_cycle_cpu_ms"],invocation_cpu_ms=control["invocation_cpu_ms"],
            **{"cpu_"+part+"_ms":value for part,value in control["cycle_cpu_partition_ms"].items()},
            paid_calls=control["paid_calls"],activated=control["activated"],skipped_assessments=control["skipped_assessments"],
            zero_paid_decisions=control["zero_paid_decisions"],final_replica_nonzero_returncodes=sum(rc!=0 for rc in case["replica_returncodes"].values()),
            controller_returncode=case["controller_returncode"],directory=str(directory),tiers=metrics["tiers"],originals=original_rows,controller_detail=control,
            controller_shutdown=shutdown,
            relative_fault_events=[dict(kind=e["kind"],offset_ms=e["wall_ms"]-case["offered_start_ms"]) for e in case["events"] if e["kind"] in ("crash_started","crash_finished","primaries_restored")],
            archived_original_files_verified=len(inventory),signed_prefix_orders=prefix["actual_finalized_orders"],
            materialized_proof_slots=sum(r["materialized_slots"] for r in prefix["materialization"].values()),
            saved_input_sha256={name:file_hash(directory/name) for name in ("case.json","archive_manifest.json","prefix_audit.json","controller_audit.json","controller/public.config.json")})
        rows.append(flat)
    require(len({(r["seed"],r["arm"]) for r in rows})==18,"duplicate or omitted arm/seed cell")
    return plan,receipt,source,rows


def analyze(plan,receipt,source,rows):
    groups=defaultdict(list)
    for row in rows:
        groups[row["arm"]].append(row)
    fields=("timely_fraction","observed_fraction","capped_global_ms","rotate_exposure_ms","revoke_exposure_ms",
        "recorded_controller_cycle_cpu_ms","cpu_wholly_before_cutoff_ms","cpu_straddling_cutoff_ms","cpu_wholly_after_cutoff_ms",
        "invocation_cpu_ms","paid_calls","activated","zero_paid_decisions")
    aggregate=[]
    for arm in ORDER:
        batch=groups[arm]
        require(len(batch)==2,"arm lacks both independent seed blocks")
        aggregate.append(dict(arm=arm,seed_blocks=2,controller=batch[0]["controller"],method=batch[0]["method"],kernel=batch[0]["kernel"],
            **{k:fmean(r[k] for r in batch) for k in fields},
            skipped_assessments=None if batch[0]["skipped_assessments"] is None else fmean(r["skipped_assessments"] for r in batch),
            tiers={tier:dict(timely_fraction=fmean(r["tiers"][tier]["observed_timely_fraction_all_offered"] for r in batch),
                observed_fraction=fmean(r["tiers"][tier]["observed"]/r["offered"] for r in batch),
                capped_ms=fmean(r["tiers"][tier]["mean_capped_follow_up_ms_all_offered"] for r in batch)) for tier in TIERS}))
    lookup={(r["seed"],r["arm"]):r for r in rows}
    seeds=sorted({r["seed"] for r in rows})
    specs=[("main_system",*plan["main_system_contrast"])]+[("kernel",*pair) for pair in plan["kernel_contrasts"]]+[("selector",*pair) for pair in plan["selector_contrasts"]]
    specs.extend([("prepared_controller_composition","prepared_bab_original","old_bab_original"),
        ("invocation_guard","guarded_bab_original","prepared_bab_original")])
    contrasts=[]
    for category,arm,baseline in specs:
        pairs=[]
        for seed in seeds:
            selected,other=lookup[seed,arm],lookup[seed,baseline]
            pairs.append(dict(seed=seed,timely_fraction_difference=selected["timely_fraction"]-other["timely_fraction"],
                observed_fraction_difference=selected["observed_fraction"]-other["observed_fraction"],
                capped_global_ms_difference=selected["capped_global_ms"]-other["capped_global_ms"],
                recorded_cycle_cpu_ms_difference=selected["recorded_controller_cycle_cpu_ms"]-other["recorded_controller_cycle_cpu_ms"],
                revoke_exposure_ms_difference=selected["revoke_exposure_ms"]-other["revoke_exposure_ms"]))
        gate=(all(p["timely_fraction_difference"]>0 and p["observed_fraction_difference"]>=0 for p in pairs)
            and fmean(p["timely_fraction_difference"] for p in pairs)>=plan["scientific_gate"]["minimum_mean_timely_fraction_advantage"])
        contrasts.append(dict(category=category,arm=arm,baseline=baseline,pairs=pairs,
            mean_timely_fraction_difference=fmean(p["timely_fraction_difference"] for p in pairs),
            mean_observed_fraction_difference=fmean(p["observed_fraction_difference"] for p in pairs),
            mean_capped_global_ms_difference=fmean(p["capped_global_ms_difference"] for p in pairs),
            mean_recorded_cycle_cpu_ms_difference=fmean(p["recorded_cycle_cpu_ms_difference"] for p in pairs),
            mean_revoke_exposure_ms_difference=fmean(p["revoke_exposure_ms_difference"] for p in pairs),
            development_screen_gate_passed=gate,
            attribution="combined system/kernel/controller and selector changes; not Babirusa alone" if category=="main_system" else
                "controller composition includes shared public observations, no-work guard and revised search; not preparation alone" if category=="prepared_controller_composition" else
                "same declared kernel/controller selector contrast; seed effects remain descriptive"))
    selector=[c for c in contrasts if c["category"]=="selector"]
    prior=Path(rows[0]["directory"]).parent.parent/"service_001"/"receipt.json"
    previous=None
    if prior.is_file() and prior.parent!=Path(rows[0]["directory"]).parent:
        previous_receipt=read_json(prior)
        previous=dict(path=str(prior),receipt_sha256=file_hash(prior),runs_retained=len(previous_receipt["runs"]),
            completed_declared_matrix=previous_receipt["completed_declared_matrix"],all_runs_valid=previous_receipt["all_runs_valid"],
            interpretation="technical repeat of all eighteen assigned cells using the same workload/seeds; prior incomplete attempt retained; not independent confirmation")
    return dict(schema="stage5c/service-analysis/v1",runs=len(rows),independent_seed_blocks=len(seeds),
        total_offered=sum(r["offered"] for r in rows),total_global_timely=sum(r["timely"] for r in rows),
        total_global_observed=sum(r["observed"] for r in rows),aggregate=aggregate,contrasts=contrasts,
        selector_gate=dict(declared=plan["scientific_gate"],passed=all(c["development_screen_gate_passed"] for c in selector),
            scope="predeclared development screen only, not inferential superiority"),rows=rows,
        source_files_verified=len(source),archived_original_files_verified=sum(r["archived_original_files_verified"] for r in rows),
        original_archive_inventory_verification="every original archived file was rehashed; SQLite reads use stopped temporary byte copies",
        resource_scope="Recorded episode-cycle CPU including graceful completion; no replica CPU or disk-I/O totals reported because SIGKILLed first lifetimes are omitted",
        prior_incomplete_attempt=previous,shutdown_grace_seconds=plan["controller_shutdown_grace_seconds"],
        interpretation="two independent seed blocks; all-offered original denominators; first-poll upper bounds and administrative censoring; no inferential superiority",
        source_receipt_sha256=file_hash(Path(rows[0]["directory"]).parent/"receipt.json"),confirmation=False)


def save(fig,output,name):
    for extension in ("png","pdf"):
        fig.savefig(output/(name+"."+extension),dpi=180,bbox_inches="tight",facecolor="white")
    import matplotlib.pyplot as plt
    plt.close(fig)


def plot(summary,output):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.lines import Line2D
    import numpy as np
    plt.rcParams.update({"font.family":"DejaVu Serif","font.size":9,"pdf.fonttype":42,"ps.fonttype":42,
        "axes.spines.top":False,"axes.spines.right":False})
    seeds=sorted({r["seed"] for r in summary["rows"]})
    bab_rows=sorted((r for r in summary["rows"] if r["arm"]=="guarded_bab_compact"),key=lambda r:r["seed"])
    inactive=(all(r["paid_calls"]==0 and r["activated"]==0 for r in bab_rows))
    attribution_caption=("Guarded compact Babirusa: 0 paid calls and 0 optimized epoch activations in BOTH seeds; shared gains cannot be attributed to its search operators."
        if inactive else "Guarded compact Babirusa invocation/activation counts for each seed are retained in REPORT.md; system and selector effects differ.")
    fig,axes=plt.subplots(2,2,figsize=(15,10))
    fields=("timely_fraction","observed_fraction","capped_global_ms","recorded_controller_cycle_cpu_ms")
    labels=("Timely global visibility within 8 s (%)","Global visibility by 24 s (%)","Capped global follow-up (s)","Recorded episode-cycle CPU including\ngraceful completion (s/run)")
    scales=(100,100,.001,.001)
    for ax,field,label,scale in zip(axes.flat,fields,labels,scales):
        values=[next(r[field] for r in summary["aggregate"] if r["arm"]==a)*scale for a in ORDER]
        ax.bar(range(9),values,color=[COLORS[a] for a in ORDER],alpha=.75,width=.66)
        for i,arm in enumerate(ORDER):
            for j,seed in enumerate(seeds):
                value=next(r[field] for r in summary["rows"] if r["arm"]==arm and r["seed"]==seed)*scale
                ax.scatter(i+(j-.5)*.13,value,s=27,marker=("o","^")[j],color="black",zorder=5)
        ax.set_xticks(range(9),[LABELS[a] for a in ORDER],rotation=28,ha="right")
        ax.set_ylabel(label)
        ax.set_ylim(bottom=0)
        if field.endswith("fraction"):
            ax.set_ylim(0,106)
        ax.grid(axis="y",alpha=.18)
        ax.set_axisbelow(True)
    handles=[Line2D([],[],marker=("o","^")[j],linestyle="",color="black",label=str(seed)) for j,seed in enumerate(seeds)]
    fig.legend(handles=handles,loc="lower center",ncol=2,frameon=False,bbox_to_anchor=(.5,.055))
    fig.suptitle("Complete hierarchical-service development comparison",fontsize=16,y=.99)
    fig.text(.5,.012,"Bars: means of two seed blocks; markers: every run. Three planned signed originals per run; all remain in denominators.\nEpisode-cycle CPU includes graceful completion after cutoff; search is included once. It is neither total process CPU nor a 24-second resource measure.\n"+attribution_caption,ha="center",fontsize=8)
    fig.tight_layout(rect=(0,.115,1,.97))
    save(fig,output,"service_comparison")

    fig,axes=plt.subplots(1,2,figsize=(16,4.7),sharey=True)
    for ax,seed in zip(axes,seeds):
        matrix=np.array([[next(r for r in summary["rows"] if r["arm"]==arm and r["seed"]==seed)["tiers"][tier]["observed_timely_fraction_all_offered"] for arm in ORDER] for tier in TIERS])
        im=ax.imshow(matrix,vmin=0,vmax=1,cmap="Blues",aspect="auto")
        for y,tier in enumerate(TIERS):
            for x,arm in enumerate(ORDER):
                row=next(r for r in summary["rows"] if r["arm"]==arm and r["seed"]==seed)
                t=row["tiers"][tier]
                ax.text(x,y,f"{t['observed_timely']}/{row['offered']}\n({t['observed']}/{row['offered']})",ha="center",va="center",fontsize=8,color="white" if matrix[y,x]>.65 else "black")
        ax.set_xticks(range(9),[LABELS[a] for a in ORDER],rotation=40,ha="right")
        ax.set_yticks(range(3),[t.title() for t in TIERS])
        ax.set_title(f"Seed {seed}")
    fig.suptitle("Three-tier visibility for every original and seed",fontsize=15,y=1.02)
    fig.text(.5,.005,"Cell = timely count / all offered; parentheses = observed by 24 s / all offered. Colour encodes timely fraction only.\nFirst polls are upper bounds on certified visibility; no operation-level independence is assumed.\n"+attribution_caption,ha="center",fontsize=8)
    fig.tight_layout(rect=(0,.14,1,1))
    save(fig,output,"three_tier_visibility")

    fig,axes=plt.subplots(1,2,figsize=(15,5),sharey=True)
    for ax,kind in zip(axes,("rotate","revoke")):
        for i,arm in enumerate(ORDER):
            values=[]
            for j,seed in enumerate(seeds):
                row=next(r for r in summary["rows"] if r["arm"]==arm and r["seed"]==seed)
                original=next(o for o in row["originals"] if o["kind"]==kind and o["tier"]=="global")
                value=original["follow_up_ms"]/1000
                values.append(value)
                ax.scatter(i+(j-.5)*.16,value,s=47,marker=("o","^")[j] if original["observed"] else "x",color=COLORS[arm],linewidths=1.4,zorder=4)
            ax.plot([i-.22,i+.22],[fmean(values),fmean(values)],color="black",lw=1.4)
        ax.set_xticks(range(9),[LABELS[a] for a in ORDER],rotation=35,ha="right")
        ax.set_ylabel("Capped global key-change exposure (s)")
        ax.set_title("Key rotation" if kind=="rotate" else "Key revocation")
        ax.grid(axis="y",alpha=.18)
    # Set the shared range only after both kinds have been drawn. Setting an
    # upper range from rotations first would clip longer revocation exposure.
    upper=max(r["follow_up_ms"]/1000 for row in summary["rows"] for r in row["originals"]
        if r["kind"] in ("rotate","revoke") and r["tier"]=="global")
    axes[0].set_ylim(0,upper*1.08)
    fig.suptitle("Key-state propagation includes unfinished updates",fontsize=15,y=1.01)
    fig.text(.5,.005,"Circle/triangle: observed global first poll for each seed; x: administratively right-censored at its cutoff; horizontal segment: all-offered mean.\nThis measures record visibility, not an independent remote-verifier acceptance or cryptographic freshness test.\n"+attribution_caption,ha="center",fontsize=8)
    fig.tight_layout(rect=(0,.15,1,.98))
    save(fig,output,"key_change_exposure")


def report(summary,study,output):
    aggregate={r["arm"]:r for r in summary["aggregate"]}
    selected,baseline=aggregate["guarded_bab_compact"],aggregate["old_bab_original"]
    bab_counts="; ".join(f"seed {r['seed']}: {r['paid_calls']} paid calls, {r['activated']} optimized epoch activations"
        for r in sorted(summary["rows"],key=lambda r:r["seed"]) if r["arm"]=="guarded_bab_compact")
    lines=[f"# Stage 5c: complete hierarchical-service development comparison ({study.name})","",
        f"All **{summary['runs']} assigned runs** completed, exited with controller status zero and passed saved public-prefix/controller audits. Every original archive inventory file and every copied executable dependency was checked. The selector expansion gate **{'passed' if summary['selector_gate']['passed'] else 'did not pass'}**. With only two independent seed blocks, these are descriptive development results, not inferential superiority.","",
        "## Observed system improvement and contribution boundary","",
        f"The full guarded/compact system delivers {100*selected['timely_fraction']:.1f}% timely global visibility versus {100*baseline['timely_fraction']:.1f}% for the old/original system. All-offered mean global follow-up is {selected['capped_global_ms']/1000:.3f} versus {baseline['capped_global_ms']/1000:.3f} s; recorded episode-cycle CPU including graceful completion is {selected['recorded_controller_cycle_cpu_ms']/1000:.3f} versus {baseline['recorded_controller_cycle_cpu_ms']/1000:.3f} s; and mean global revocation exposure is {selected['revoke_exposure_ms']/1000:.3f} versus {baseline['revoke_exposure_ms']/1000:.3f} s. These are combined system effects, not isolated optimizer effects.","",
        f"The guarded compact Babirusa arm performs **{sum(r['paid_calls'] for r in summary['rows'] if r['arm']=='guarded_bab_compact')} paid candidate evaluations across both seeds**, and all eighteen runs have {sum(r['activated'] for r in summary['rows'])} controller-recorded activated epochs. In this experiment, the full Babirusa arm's family donation/search therefore {'does not execute' if selected['paid_calls']==0 else 'must be assessed through its saved invocation traces'}; global-service improvements cannot be attributed to that nature-inspired operator. The compact old-controller and compact retention controls also improve timely visibility, while compact guarded Babirusa, greedy, local search and retention have identical timely fractions. Small remaining latency differences among these selectors are descriptive scheduling outcomes, not evidence of algorithmic superiority.","",
        f"Explicit guarded compact Babirusa counts for both blocks: **{bab_counts}**.","",
        "## Design and attribution","",
        "Nine declared arms share two fresh seed blocks, one local/regional/global branch, 24 real replica processes, three planned signed originals (registration at 0 s, rotation at 3 s and revocation at 6 s), an 8 s visibility deadline and 24 s observation cutoff. The same physical genesis validator in each chain is crashed at 1 s and restored at 6.5 s; execution jitter is retained. Initial-genesis residence is explicitly waived in the experiment, while newly activated epochs retain the common residence requirement. The fixed earlier measured profile is not refitted after seeing these results.","",
        "The main-system contrast combines kernel archival, cooperative controller execution and the revised selector. A gain in that contrast cannot be attributed to Babirusa alone. Kernel contrasts keep the declared controller/selector fixed. Guarded Babirusa versus guarded greedy/local/retain on the same compact kernel addresses the selector's incremental contribution. The prepared-only controller arm also changes no-work checks, observation sharing and search initialization relative to the old arm; it is a controller-composition contrast, not a pure preparation-cost intervention.","",
        "Atomic completed-slot archival changes the local durable storage layout while retaining signed historical proofs, current/future locks, FULL synchronization and inherited certified transitions. No caching of application key records or candidate fitness, MARL, threshold relaxation or new BFT safety theorem is introduced. The Basic HotStuff implementation remains a separate static-engine study and is not a second fully hierarchical system in this comparison.","",
        "## Complete arm results","",
        "Every aggregate is the mean of the two seed-level runs. All planned originals remain in denominators, including unadmitted or unfinished ones. `Capped` includes administrative follow-up for missing observations; it is not a completed-only latency. `Skips` uses new-controller observation records; the old controller does not log equivalent skip categories, so its field is unavailable rather than zero.","",
        "| Arm | Timely global (%) | Global by 24 s (%) | Capped global (s) | Recorded episode-cycle CPU including graceful completion (s) | Paid calls/run | Skips/run | Activated/run |","| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"]
    for row in summary["aggregate"]:
        skip="n/a" if row["skipped_assessments"] is None else f"{row['skipped_assessments']:.1f}"
        lines.append(f"| {row['arm']} | {100*row['timely_fraction']:.1f} | {100*row['observed_fraction']:.1f} | {row['capped_global_ms']/1000:.3f} | {row['recorded_controller_cycle_cpu_ms']/1000:.3f} | {row['paid_calls']:.1f} | {skip} | {row['activated']:.1f} |")
    lines.extend(["",f"![All service arms]({output/'service_comparison.png'})","",
        "## Paired descriptive contrasts","",
        "Differences are named arm minus baseline, paired by seed. Positive timely/global fractions favour the named arm; negative capped follow-up, CPU and exposure differences favour it. The predeclared screen requires mean timely-fraction gain of at least 0.10, positive timely gain in each seed and no lower global observation fraction. Passing that screen would still be development evidence rather than a statistical superiority result.","",
        "| Category | Named arm versus baseline | Mean timely difference (pp) | Mean final visibility difference (pp) | Capped global difference (s) | Cycle CPU difference (s) | Screen |","| --- | --- | ---: | ---: | ---: | ---: | --- |"])
    for row in summary["contrasts"]:
        lines.append(f"| {row['category']} | {row['arm']} versus {row['baseline']} | {100*row['mean_timely_fraction_difference']:+.1f} | {100*row['mean_observed_fraction_difference']:+.1f} | {row['mean_capped_global_ms_difference']/1000:+.3f} | {row['mean_recorded_cycle_cpu_ms_difference']/1000:+.3f} | {'passes' if row['development_screen_gate_passed'] else 'fails'} |")
    lines.extend(["","All paired seed values remain in `contrasts.csv` and `summary.json`. No seed, original or unsuccessful arm is discarded; operations within a seed are not counted as independent replications.","",
        "## Cross-layer visibility and key-change exposure","",
        f"![Every tier and seed]({output/'three_tier_visibility.png'})","",
        "| Arm | Rotation exposure (s) | Revocation exposure (s) |","| --- | ---: | ---: |"])
    for row in summary["aggregate"]:
        lines.append(f"| {row['arm']} | {row['rotate_exposure_ms']/1000:.3f} | {row['revoke_exposure_ms']/1000:.3f} |")
    lines.extend(["",f"![Censored key-change propagation]({output/'key_change_exposure.png'})","",
        "Key-change exposure is planned issue to first global polling visibility, administratively capped when absent. It characterizes propagation of the signed key-state record. It does not measure a separate remote verifier's rejection decision or independently establish cryptographic freshness. First-poll timestamps are unsigned observer upper bounds; public certificate audits authenticate content/order, not those timestamps.","",
        "## Accounting and limitations","",
        "**Recorded episode-cycle CPU including graceful completion** is the sum of `stage4_cycles.cpu_ms` for both controller implementations. It includes monitoring, public-proof verification, model work and search performed inside recorded ticks, including graceful completion after the fixed service cutoff. It excludes initialization, idle-loop work and the final SQL used to write each cycle record; it is neither total controller-process CPU nor a 24-second resource total. Invocation CPU is already a subset and is never added to recorded cycle CPU. The common shutdown allowance is 30 seconds after cutoff; all eligible controllers must exit with status zero without a forced kill.","",
        "Cycle CPU is also partitioned using the approximate wall interval `[created_ms − wall_ms, created_ms]`. A cycle ending at or before cutoff is wholly before; one starting at or after cutoff is wholly after; otherwise it straddles. The entire recorded CPU of a straddling cycle is retained in that category. These records cannot identify the exact CPU spent on either side of the cutoff; no interpolation or proportional split is performed. Small timestamp/measurement overhead may affect a boundary classification.","",
        "| Arm | Wholly before cutoff CPU (s) | Straddling-cycle CPU (s) | Wholly after cutoff CPU (s) |","| --- | ---: | ---: | ---: |"])
    for row in summary["aggregate"]:
        lines.append(f"| {row['arm']} | {row['cpu_wholly_before_cutoff_ms']/1000:.3f} | {row['cpu_straddling_cutoff_ms']/1000:.3f} | {row['cpu_wholly_after_cutoff_ms']/1000:.3f} |")
    lines.extend(["", "Detailed cycle partition counts, preflight declines, paid searches, skips, decision statuses and final return codes are retained in the machine-readable results.","",
        "Replica CPU and disk-I/O totals are omitted: the resource snapshots omit SIGKILLed first lifetimes and would only be partial lower bounds. Final replica return codes describe the last retained process lifetime, not every deliberately killed lifetime. Runtime and background errors, incomplete windows and non-graceful controllers make the matrix ineligible for this complete-result report rather than being silently replaced by a successful subset.","",
        "The experiment has only two new development seed blocks, three originals per run, one fixed synthetic fault schedule and one small hierarchy. It is not sustained-load capacity evidence, trace-driven mobility validation or a confirmatory significance study. The historical completed-stage profile remains an engineering prior after kernel changes; new-kernel counterfactual calibration and a measured view-recovery coefficient are not established. Shared-host scheduling and polling introduce jitter. Kernel and common-controller gains cannot substitute for a demonstrated incremental family-cooperation or selector advantage.","",
        f"[Frozen plan]({study/'plan.json'}) · [Complete receipt]({study/'receipt.json'}) · [All seed results]({output/'seed_results.csv'}) · [Every original/tier]({output/'original_results.csv'}) · [Every paired contrast]({output/'contrasts.csv'}) · [Analysis]({output/'summary.json'}) · [Report manifest]({output/'report_manifest.json'})",""])
    if summary["prior_incomplete_attempt"] is not None:
        previous=summary["prior_incomplete_attempt"]
        lines.extend(["## Preserved incomplete attempt and technical repeat","",
            f"The first attempt retained {previous['runs_retained']} executed cells and stopped before completing its eighteen-run matrix when an old-controller baseline exceeded the earlier five-second shutdown allowance and was forcibly killed. Its [original receipt]({previous['path']}) and all partial evidence remain preserved. The present attempt uniformly applies a 30-second post-cutoff grace and repeats every assigned arm/seed cell with the same workload; no successful subset from the failed attempt is combined into these results. This is a technical repeat, not independent confirmation. The administrative visibility cutoff remains 24 seconds in both attempts.",""])
    (output/"REPORT.md").write_text("\n".join(lines))


def write_csv(path,rows):
    if rows:
        with path.open("w",newline="") as stream:
            writer=csv.DictWriter(stream,fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--study",type=Path,required=True)
    parser.add_argument("--output",type=Path,required=True)
    parser.add_argument("--validate-only",action="store_true",help="Check complete retained evidence without rendering")
    args=parser.parse_args()
    plan,receipt,source,rows=load(args.study)
    summary=analyze(plan,receipt,source,rows)
    if args.validate_only:
        print(json.dumps(dict(valid=True,runs=len(rows),source_files_verified=len(source),archive_files_verified=summary["archived_original_files_verified"])))
        return
    args.output.mkdir(parents=True,exist_ok=False)
    (args.output/"summary.json").write_bytes(canonical(summary)+b"\n")
    fields=("index","seed","arm","controller","method","kernel","offered","timely","observed","timely_fraction","observed_fraction",
        "capped_global_ms","rotate_exposure_ms","revoke_exposure_ms","recorded_controller_cycle_cpu_ms",
        "cpu_wholly_before_cutoff_ms","cpu_straddling_cutoff_ms","cpu_wholly_after_cutoff_ms","invocation_cpu_ms","paid_calls",
        "skipped_assessments","zero_paid_decisions","activated","controller_returncode","final_replica_nonzero_returncodes")
    write_csv(args.output/"seed_results.csv",[{k:r[k] for k in fields} for r in rows])
    original_rows=[]
    for row in rows:
        for original in row["originals"]:
            original_rows.append(dict(seed=row["seed"],arm=row["arm"],**original))
    write_csv(args.output/"original_results.csv",original_rows)
    contrast_rows=[]
    for contrast in summary["contrasts"]:
        for pair in contrast["pairs"]:
            contrast_rows.append(dict(category=contrast["category"],arm=contrast["arm"],baseline=contrast["baseline"],**pair))
    write_csv(args.output/"contrasts.csv",contrast_rows)
    plot(summary,args.output)
    report(summary,args.study.resolve(),args.output.resolve())
    manifest=dict(renderer_sha256=file_hash(Path(__file__)),source_receipt_sha256=file_hash(args.study/"receipt.json"),
        original_archive_files_verified=summary["archived_original_files_verified"],source_files_verified=len(source),
        files={p.name:file_hash(p) for p in args.output.iterdir() if p.is_file()})
    (args.output/"report_manifest.json").write_bytes(canonical(manifest)+b"\n")
    print(json.dumps(dict(completed=True,runs=summary["runs"],selector_gate=summary["selector_gate"],output=str(args.output))))


if __name__=="__main__":
    main()
