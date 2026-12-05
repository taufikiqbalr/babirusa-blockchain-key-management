"""Versioned diagnostic pilot of repeated telemetry and two visibility endpoints.

No optimizer or learned switching gate runs here. All interventions, owner
lifecycles, observers and diagnostic endpoints are declared before outcomes.
"""
from __future__ import annotations

import asyncio
import json
from pathlib import Path
import random
import shutil
import time

from abobft.common import Certificate, ProtocolRejected, Vote, canonical, digest, verify_certificate
from abobft.keys import KeyOwner
from abobft.stage2.tcp import RPCRejected
from abobft.stage5.controller import Stage5Controller
from abobft.stage5.metrics import evaluate_run
from .calibration_service import (CalibrationDeployment, ENGINE, KERNEL, TARGET,
    candidate_for, close_driver_and_deployment, runtime_identity)
from .telemetry_v2 import collect_snapshot, summarize_snapshot


OBSERVER_REVISION = "stage6b/v3_decision_prefix_refresh"
TEMPORARY_PREFIX_UNAVAILABLE = "no responsive member at the verified controller prefix"


def pilot_plan():
    issues = [dict(owner_slot=0, offset_ms=offset, kind=kind, cohort="warmup")
        for offset, kind in ((0,"register"),(1000,"rotate"),(2000,"revoke"))]
    issues += [dict(owner_slot=slot, offset_ms=offset+1000*(slot-1), kind=kind,
                    cohort="postdecision")
        for slot in (1,2,3)
        for offset,kind in ((4500,"register"),(7500,"rotate"),(10500,"revoke"))]
    issues.sort(key=lambda row:(row["offset_ms"],row["owner_slot"]))
    blocks, runs = [], []
    for seed, delay in zip(range(2026120101,2026120105),(.006,.018,.030,.036)):
        block = dict(seed=seed,pair_id=f"stage6b-pilot-{seed}",old_delay_seconds=delay)
        blocks.append(block)
        arms = ["retain","switch"]
        random.Random(seed+901).shuffle(arms)
        for arm in arms:
            runs.append(dict(**block,index=len(runs),arm=arm,split="diagnostic",
                trace_id=f"{block['pair_id']}-{arm}",case="dual_endpoint_pilot",
                target_chain=TARGET,runtime_id=runtime_identity(),
                candidate_delay_seconds=.001,other_tiers_delay_seconds=.001,
                issues=issues,snapshot_offset_ms=2600,decision_offset_ms=4000,
                offered_window_ms=15000,drain_ms=10000,deadline_ms=8000,
                transition_timeout_ms=18000,observation_period_ms=120,
                probe_rounds=3,probe_round_interval_ms=80,maximum_snapshot_age_ms=5000,
                observer_revision=OBSERVER_REVISION,
                final_status_timeout_seconds=3,
                shutdown_grace_seconds=30,fault_start_ms=None,fault_restore_ms=None))
    return dict(schema="stage6b/dual-endpoint-pilot-plan/v1",blocks=blocks,runs=runs,
        run_count=len(runs),pair_count=len(blocks),engine=ENGINE,kernel=KERNEL,
        runtime_id=runtime_identity(),declared_before_outcomes=True,
        purpose="integration and diagnostic evidence; no model fit, held-out claim or optimizer comparison",
        primary_cohort="nine postdecision originals, three independent owner lifecycles; warmup retained separately",
        endpoints=["fixed original v01 reader first-poll upper bound per tier",
                   "earliest recorded audited QC observation on a member authorized in that QC epoch"],
        polling="three independent tier loops; same fixed readers and 120ms interval in both arms",
        observer_revision=OBSERVER_REVISION,
        intervention="both arms refresh public history before repeated probes and again at the fixed4s decision; original snapshot authority and freshness are rechecked after that common refresh; switch only if coherent",
        temporary_control_failure="only the exact temporary controller-prefix-unavailable rejection records an incomplete control attempt while all fixed offers and observations continue; other validation rejections abort",
        freshness="oldest probe start to actual intervention; no post-treatment feature substitution",
        limitations=["four synthetic shared-host pairs are diagnostic, not superiority or capacity evidence",
            "timestamps unsigned; QC validity and application membership independently audited",
            "all offered originals including missing/censored/late outcomes remain present",
            "postdecision cohort refers to fixed planned4s decision; any actual decision lateness is retained",
            "new timing protocol and workload cannot be pooled into old Stage6 validation",
            "no optimizer, caching mechanism or MARL"])


async def _transition_after_baseline(controller, trace_id, result, *, timeout_ms,
        snapshot, max_age_ms):
    """Baseline refresh is common to both arms; no switch-only initial refresh."""
    history = controller.evidence.histories[TARGET]
    active = history.active
    candidate = candidate_for(active)
    transition = digest(dict(trace=trace_id,chain=TARGET,candidate=candidate.to_dict()))
    prepare_at=time.time()*1000
    action_summary=summarize_snapshot(snapshot,max_age_ms=max_age_ms,at_ms=prepare_at)
    result["snapshot_summary_at_prepare"]=action_summary
    result["snapshot_authority_matches_active"]=(snapshot.get("active_configuration")==active.to_dict())
    if not result["snapshot_authority_matches_active"]:
        result["censor_reason"]="verified active authority changed since snapshot; switch not started"
        return
    if not action_summary["supported"]:
        result["censor_reason"]="snapshot unsupported at actual PREPARE boundary; switch not started"
        return
    result.update(chain=TARGET,transition_id=transition,active=active.to_dict(),
        candidate=candidate.to_dict(),prepare_submitted_ms=prepare_at,completed=False)
    deadline = time.monotonic()+timeout_ms/1000
    await controller._submit_control(history,dict(type="PREPARE",candidate=candidate.to_dict(),transition_id=transition))
    while history.machine.phase == "ACTIVE":
        if time.monotonic()>deadline:
            result["censor_reason"]="PREPARE not observed before timeout"
            return
        await asyncio.sleep(.05)
        await controller.refresh()
    if history.machine.pending_transition["transition_id"] != transition:
        raise ProtocolRejected("unexpected certified transition in diagnostic pilot")
    result["prepare_observed_ms"] = time.time()*1000
    body = history.machine.ready_content()
    while True:
        votes=[]
        for node in candidate.members:
            try:
                response=await controller.call(node,{"op":"ready"})
                if response.get("body")==body and response.get("vote",{}).get("node")==node:
                    votes.append(Vote(**response["vote"]))
            except (OSError,ConnectionError,TimeoutError,RPCRejected):
                pass
        ready=Certificate("READY",canonical(body).decode(),tuple(votes))
        try:
            verify_certificate(ready,candidate,controller.config["registry"],"READY")
            break
        except ProtocolRejected:
            if time.monotonic()>deadline:
                result["censor_reason"]="exact READY not observed before timeout"
                return
            await asyncio.sleep(.05)
            await controller.refresh()
    result.update(ready_observed_ms=time.time()*1000,ready=ready.to_dict(),activate_submitted_ms=time.time()*1000)
    await controller._submit_control(history,dict(type="ACTIVATE",transition_id=transition,ready=ready.to_dict()))
    while history.active.digest != candidate.digest:
        if time.monotonic()>deadline:
            result["censor_reason"]="ACTIVATE not observed before timeout"
            return
        await asyncio.sleep(.05)
        await controller.refresh()
    result.update(activate_observed_ms=time.time()*1000,completed=True,
        scope="unsigned public driver observations; exact certificates audited separately")


async def run_pilot_case(directory,item):
    directory=Path(directory)
    if shutil.disk_usage(directory.parent).free < 1024**3:
        raise RuntimeError("insufficient same-SSD capacity; prior evidence preserved")
    d=CalibrationDeployment(directory,seed=item["seed"],trace_id=item["trace_id"])
    events,observations,errors,statuses,transitions,snapshots=[],[],[],{},[],[]
    cohort,cohort_tags,attempts=[],{},[]
    stop=asyncio.Event()
    tasks=[]
    controller=None
    origin=None
    baseline=None
    feature_at=None
    started=time.monotonic()
    initial_clock=(time.time(),time.monotonic())

    def event(kind,**fields):
        row=dict(kind=kind,wall_ms=time.time()*1000,monotonic_ns=time.monotonic_ns(),**fields)
        events.append(row)
        return row

    async def until(when):
        await asyncio.sleep(max(0,(when-time.time()*1000)/1000))

    async def poll_chain(chain):
        seen=set()
        node=d.nodes[chain][1]
        while not stop.is_set():
            if abs((time.time()-initial_clock[0])-(time.monotonic()-initial_clock[1]))>.1:
                raise RuntimeError("wall clock discontinuity exceeds100ms")
            if shutil.disk_usage(d.directory).free < 384*1024**2:
                raise RuntimeError("active SSD safety cutoff")
            poll_started=time.time()*1000
            try:
                ledger=await d.rpc(node,{"op":"ledger"},timeout=.8)
                ledger_received=time.time()*1000
                # A status RPC is deliberately not on the visibility clock.
                # It supplies the persisted prefix link checked by the stopped
                # signed audit; the timestamp itself remains unsigned.
                status=await d.rpc(node,{"op":"status"},timeout=.8)
                for identity,op in ledger["operations"].items():
                    if identity not in seen:
                        seen.add(identity)
                        observations.append(dict(chain=chain,tier=chain.split("-")[0],operation_id=identity,
                            operation_digest=digest(op),issued_ms=op["issued_ms"],observed_at_ms=ledger_received,
                            poll_started_ms=poll_started,observing_node=node,
                            verified_sequence_upper_bound=status["sequence"],observed_head=status["log_head"],
                            interpretation="fixed reader first-ledger-response upper bound; reader may be retired"))
            except (OSError,ConnectionError,TimeoutError,RPCRejected) as exc:
                event("poll_unavailable",node=node,error=str(exc)[:256])
            await asyncio.sleep(item["observation_period_ms"]/1000)

    async def offer(operation):
        await until(operation["issued_ms"])
        event("dispatch",operation_id=operation["operation_id"],planned_ms=operation["issued_ms"])
        try:
            reply=await d.rpc(d.nodes["local-0"][1],{"op":"key_update","operations":[operation]},timeout=3)
            event("admission_response",operation_id=operation["operation_id"],reply=reply)
        except (OSError,ConnectionError,TimeoutError,RPCRejected) as exc:
            event("admission_failure",operation_id=operation["operation_id"],error=str(exc)[:256])

    async def intervention():
        nonlocal baseline,feature_at
        await until(origin+item["snapshot_offset_ms"])
        event("common_baseline_refresh_started")
        await controller.refresh()
        active=controller.evidence.histories[TARGET].active
        event("common_baseline_refresh_completed",configuration=active.digest)
        snapshot=await collect_snapshot(d,TARGET,active,rounds=item["probe_rounds"],
            round_interval_ms=item["probe_round_interval_ms"])
        snapshots.append(snapshot)
        await until(origin+item["decision_offset_ms"])
        # Probes and the fixed wait can outlive several certified orders. Both
        # assigned arms pay the same refresh here; no switch-only refresh or
        # post-treatment replacement of the probe snapshot is introduced.
        event("common_decision_refresh_started")
        await controller.refresh()
        history=controller.evidence.histories[TARGET]
        active=history.active
        event("common_decision_refresh_completed",configuration=active.digest,
            sequence=history.sequence)
        feature_at=time.time()*1000
        baseline=summarize_snapshot(snapshot,max_age_ms=item["maximum_snapshot_age_ms"],at_ms=feature_at)
        matches_authority=snapshot.get("active_configuration")==active.to_dict()
        baseline["snapshot_authority_matches_active"]=matches_authority
        baseline["decision_active_configuration"]=active.to_dict()
        baseline["decision_active_sequence"]=history.sequence
        if not matches_authority:
            baseline["supported"]=False
            baseline["unsupported_reasons"].append("verified active authority changed since predecision snapshot")
        event("decision",arm=item["arm"],snapshot_digest=digest(snapshot),
            snapshot_supported=baseline["supported"],lateness_ms=feature_at-(origin+item["decision_offset_ms"]))
        if item["arm"]=="switch":
            receipt=dict(trace_id=item["trace_id"],started_ms=time.time()*1000)
            attempts.append(receipt)
            if not baseline["supported"]:
                receipt["censor_reason"]="predecision public snapshot unsupported; prescribed switch not started"
                return
            try:
                await _transition_after_baseline(controller,item["trace_id"],receipt,
                    timeout_ms=item["transition_timeout_ms"],snapshot=snapshot,
                    max_age_ms=item["maximum_snapshot_age_ms"])
            except asyncio.CancelledError:
                receipt["censor_reason"]="transition unfinished at cutoff"
                raise
            except ProtocolRejected as exc:
                if str(exc)!=TEMPORARY_PREFIX_UNAVAILABLE:
                    raise
                # This is an unsuccessful control attempt, not invalid proof
                # acceptance or a reason to erase the remaining offered cohort.
                # Preserve PREPARE/READY context if ACTIVATE was the failed call.
                receipt.update(completed=False,control_error=str(exc),
                    censor_reason="temporary controller prefix unavailable; incomplete transition retained through fixed observation cutoff")
                event("transition_control_prefix_unavailable",error=str(exc),
                    transition_id=receipt.get("transition_id"),
                    continue_fixed_offers_and_observations=True)
            finally:
                if "prepare_submitted_ms" in receipt:
                    feature_at=receipt["prepare_submitted_ms"]
                    transitions.append(receipt)

    try:
        await d.start()
        for chain,nodes in d.nodes.items():
            if chain==TARGET:
                await d.policy(nodes[:4],delay_seconds=item["old_delay_seconds"])
                await d.policy(nodes[4:],delay_seconds=item["candidate_delay_seconds"])
            else:
                await d.policy(nodes,delay_seconds=item["other_tiers_delay_seconds"])
        config=json.loads((d.controller_directory/"public.config.json").read_text())
        controller=Stage5Controller(config,d.controller_directory/"prescribed-driver.sqlite")
        origin=time.time()*1000+400
        owners={slot:KeyOwner(item["seed"],"local-0",slot) for slot in range(4)}
        for entry in item["issues"]:
            identity=f"stage6b-{item['seed']}-owner{entry['owner_slot']}-{entry['kind']}"
            operation=owners[entry["owner_slot"]].operation(identity,origin+entry["offset_ms"],entry["kind"])
            cohort.append(operation)
            cohort_tags[identity]=entry["cohort"]
        tasks=[asyncio.create_task(poll_chain(chain)) for chain in d.chains]
        tasks += [asyncio.create_task(offer(op)) for op in cohort]
        tasks.append(asyncio.create_task(intervention()))
        cutoff=origin+item["offered_window_ms"]+item["drain_ms"]
        while time.time()*1000<cutoff:
            for task in tasks:
                if task.done() and not task.cancelled() and task.exception():
                    raise task.exception()
            await asyncio.sleep(.1)
    except Exception as exc:
        errors.append(dict(type=type(exc).__name__,error=str(exc)[:1024]))
    finally:
        actual_stop=time.time()*1000
        stop.set()
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            outcomes=await asyncio.gather(*tasks,return_exceptions=True)
            for outcome in outcomes:
                if isinstance(outcome,BaseException) and not isinstance(outcome,asyncio.CancelledError):
                    record=dict(type=type(outcome).__name__,error=str(outcome)[:1024])
                    if record not in errors:
                        errors.append(record)
        for node,process in d.processes.items():
            if process.poll() is not None:
                errors.append(dict(type="UnexpectedReplicaExit",error=node))
                continue
            try:
                statuses[node]=await d.rpc(node,{"op":"status"},timeout=item["final_status_timeout_seconds"])
                runtime=statuses[node].get("runtime",{})
                if runtime.get("background_errors") or runtime.get("fatal_error"):
                    errors.append(dict(type="RuntimeBackgroundError",error=node+str(runtime)[:256]))
            except (OSError,ConnectionError,TimeoutError,RPCRejected) as exc:
                errors.append(dict(type="FinalStatusUnavailable",error=node+":"+str(exc)[:256]))
        await close_driver_and_deployment(controller,d,errors)
    cutoff=None if origin is None else origin+item["offered_window_ms"]+item["drain_ms"]
    observed_until=min(actual_stop,cutoff or actual_stop)
    observations=[row for row in observations if row["observed_at_ms"]<=observed_until]
    complete=not errors and cutoff is not None and actual_stop>=cutoff
    result=dict(schema="stage6/paired-calibration-case/v1",observer_version=OBSERVER_REVISION,
        seed=item["seed"],pair_id=item["pair_id"],arm=item["arm"],split=item["split"],case=item["case"],
        trace_id=item["trace_id"],prespecified_item=item,cohort=cohort,cohort_tags=cohort_tags,
        service_observations=observations,offered_start_ms=origin,
        observation_end_ms=None if origin is None else origin+item["offered_window_ms"],drain_end_ms=cutoff,
        deadline_ms=item["deadline_ms"],actual_stop_started_ms=actual_stop,
        administratively_observed_until_ms=observed_until,completed=complete,runtime_errors=errors,
        events=events,prescribed_transitions=transitions,intervention_attempts=attempts,
        public_samples=snapshots,decision_snapshots=snapshots,baseline_summary=baseline,
        decision_feature_at_ms=feature_at,statuses=statuses,public_registry=d.registry,
        engine=ENGINE,kernel=KERNEL,runtime_id=item["runtime_id"],target_chain=TARGET,
        shutdown_receipts=d.shutdown_receipts,all_processes_stopped=all(p.poll() is not None for p in d.processes.values()),
        elapsed_seconds=time.monotonic()-started,
        metrics=None if not complete else evaluate_run(cohort,observations,offered_start_ms=origin,
            observation_end_ms=origin+item["offered_window_ms"],drain_end_ms=cutoff,deadline_ms=item["deadline_ms"]),
        scope="diagnostic prescribed switches with repeated telemetry; no fitted model or optimizer ranking")
    (directory/"case.json").write_bytes(canonical(result)+b"\n")
    return result
