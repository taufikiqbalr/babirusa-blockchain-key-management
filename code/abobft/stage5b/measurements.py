"""Derive auditable timing observations from closed instrumented processes.

This module never creates consensus evidence. The signed-journal audit remains
separate. A first local observation is not an authenticated global commit time.
"""
from __future__ import annotations

from collections import Counter,defaultdict
from hashlib import sha256
import json
from pathlib import Path

from abobft.common import ProtocolRejected,digest


def extract_case(directory,*,observer_suffix="/v01"):
    """One duration per actual command/CP, with explicit missing-stage coverage.

    Normal orders and checkpoint collection use the predeclared v01 observer
    on each chain. Edges use the first source queue observation and the first
    durable parent admission; anchor and receipt completion must be seen by
    the same admitting node. No duration is constructed from stopped state.
    """
    directory=Path(directory)
    case_path=directory/"case.json"
    case=json.loads(case_path.read_text())
    cutoff=case.get("administratively_observed_until_ms",case.get("drain_end_ms"))
    if type(cutoff) not in (int,float):
        raise ProtocolRejected("closed timing case requires an actual administrative cutoff")
    trace=case["trace_id"]
    coverage=Counter()
    inventory={str(case_path.relative_to(directory)):sha256(case_path.read_bytes()).hexdigest()}
    events=[]
    for path in sorted(directory.rglob("observations.jsonl")):
        relative=str(path.relative_to(directory))
        inventory[relative]=sha256(path.read_bytes()).hexdigest()
        for line_number,line in enumerate(path.read_text().splitlines(),1):
            try:row=json.loads(line)
            except json.JSONDecodeError:
                coverage["malformed_observation_lines"]+=1
                continue
            if row.get("trace_id")!=trace:
                raise ProtocolRejected("mixed trace identity in closed timing observations")
            if row.get("wall_ms",cutoff+1)>cutoff:
                coverage["events_after_administrative_cutoff"]+=1
                continue
            row=dict(row,_file=relative,_line=line_number)
            events.append(row)
    if len({row["event_id"] for row in events})!=len(events):
        raise ProtocolRejected("duplicate instrumentation event identity")
    engines={row["engine"] for row in events}
    if len(engines)!=1:
        raise ProtocolRejected("timing extraction requires one actual recorded engine")
    engine=next(iter(engines))
    events.sort(key=lambda row:(row["wall_ms"],row["event_id"]))
    observations=[]
    partial=[]
    used_ids=set()
    public=case.get("public_samples",[])
    genesis={}
    for config_path in directory.glob("*.config.json"):
        config=json.loads(config_path.read_text())
        if "genesis" in config:
            genesis[config["genesis"]["chain"]]=config["genesis"]
    def context(chain,at):
        earlier=[]
        for sample in public:
            timestamp=sample.get("wall_ms",sample.get("observed_at_ms"))
            if sample.get("chain")==chain and type(timestamp) in (int,float) and timestamp<=at:
                earlier.append((timestamp,sample))
        if not earlier:return dict(public_context_available=False)
        sample=max(earlier,key=lambda pair:pair[0])[1]
        snapshot=sample.get("snapshot",sample)
        result=dict(public_context_available=True,public_snapshot_digest=digest(snapshot))
        for key in ("queue_depth","state_bytes"):
            if key in snapshot:result[key]=snapshot[key]
        nodes=[row for row in snapshot.get("nodes",[]) if row.get("available") is True]
        active=snapshot.get("active_configuration") or genesis.get(chain,{})
        for transition in case.get("prescribed_transitions",[]):
            if transition.get("chain")==chain and transition.get("activate_observed_ms",float("inf"))<=at:
                active=transition["candidate"]
        members=active.get("members",[])
        eligible=[row for row in nodes if not members or row.get("node") in members]
        quorum=2*((len(members)-1)//3)+1 if len(members)>=4 else None
        if quorum is not None and len(eligible)>=quorum:
            result["quorum_rtt_ms"]=sorted(row["rtt_ms"] for row in eligible)[quorum-1]
        leader=active.get("leader")
        for row in eligible:
            status=row.get("status") or {}
            if row.get("node")==leader:result["leader_rtt_ms"]=row["rtt_ms"]
            if "view" in status:result["view"]=max(result.get("view",0),status["view"])
        return result
    def add(component,chain,key,duration,at,scope,source_events,*,state_bytes=0,start=None,extra=None):
        if duration<0:
            coverage["negative_or_discontinuous_"+component]+=1
            return
        if at>cutoff:
            coverage["late_completion_"+component]+=1
            return
        identity=f"{trace}:{component}:{key}"
        if identity in used_ids:
            raise ProtocolRejected("duplicate derived timing observation")
        used_ids.add(identity)
        refs=[]
        for row in source_events:
            refs.append(dict(path=row["_file"],sha256=inventory[row["_file"]],line=row["_line"],event_id=row["event_id"]))
        ctx=context(chain,at if start is None else start)
        if extra:ctx.update(extra)
        observations.append(dict(trace_id=trace,chain=chain,component=component,duration_ms=duration,
            state_bytes=state_bytes,observed_at=at,engine=engine,scope=scope,
            observation_id=identity,event_observed=True,context=ctx,
            evidence=dict(case_path=str(case_path),case_sha256=inventory["case.json"],events=refs,
                case_engine_descriptor=case.get("engine"))))
        coverage["complete_"+component]+=1
        return observations[-1]
    def unmatched(component,key,start_event,reason):
        partial.append(dict(component=component,key=key,chain=start_event.get("chain"),
            node=start_event.get("node"),start_observed_ms=start_event.get("wall_ms"),cutoff_ms=cutoff,
            reason=reason,event_id=start_event.get("event_id"),event_file=start_event.get("_file"),
            scope="missing completion retained; no complete duration invented"))
        coverage["partial_"+component]+=1

    proposals={}
    final_by_node=defaultdict(list)
    admissions=[]
    first_export={};first_anchor={};first_receipt={}
    first_export_node={};first_anchor_node={};first_receipt_node={}
    for row in events:
        if row["kind"]=="proposal_observed":
            proposals.setdefault((row["node"],row["command_digest"]),row)
        elif row["kind"]=="intent_admitted":admissions.append(row)
        elif row["kind"]=="order_finalized":
            final_by_node[row["node"]].append(row)
            for field,whole,local in (("export_ids",first_export,first_export_node),
                    ("anchor_ids",first_anchor,first_anchor_node),("receipt_ids",first_receipt,first_receipt_node)):
                for identity in row.get(field,[]):
                    whole.setdefault(identity,row)
                    local.setdefault((row["node"],identity),row)
    for node,finals in sorted(final_by_node.items()):
        if not node.endswith(observer_suffix):continue
        seen_commands=set()
        for row in finals:
            key=row["command_digest"]
            if key in seen_commands:continue
            seen_commands.add(key)
            duration=row.get("proposal_to_final_ms")
            proposal=proposals.get((node,key))
            if duration is None or proposal is None:
                unmatched("order",key,row,"no local first-proposal measurement; certified sync is not timed ordering")
                continue
            add("order",row["chain"],f"{node}:{key}",duration,row["wall_ms"],"monotonic_duration",
                [proposal,row],state_bytes=row.get("state_bytes",0),start=proposal["wall_ms"],
                extra=dict(command_type=row["command_type"],view=row.get("view_before"),leader=row.get("leader_before")))
    for (node,key),proposal in sorted(proposals.items()):
        if node.endswith(observer_suffix) and not any(row["command_digest"]==key for row in final_by_node[node]):
            unmatched("order",key,proposal,"proposal observed but no finality on prescribed observer by cutoff")
    # A key intent can contain several operations. Observe the queue interval
    # once at its first subsequent proposal carrying all its original IDs.
    for admission in admissions:
        if admission.get("intent_kind")!="key_update" or not admission["node"].endswith(observer_suffix):continue
        ids=set(admission.get("operation_ids",[]))
        subsequent=[row for (node,_),row in proposals.items() if node==admission["node"]
                    and row["monotonic_ns"]>=admission["monotonic_ns"] and ids and ids<=set(row.get("operation_ids",[]))]
        if not subsequent:
            unmatched("intent_wait",admission["intent_id"],admission,"no same-node key-record proposal by cutoff")
            continue
        proposal=min(subsequent,key=lambda row:row["monotonic_ns"])
        final=next((row for row in final_by_node[proposal["node"]] if row["command_digest"]==proposal["command_digest"]),None)
        start_ns=proposal.get("first_proposal_ns",proposal["monotonic_ns"])
        add("intent_wait",admission["chain"],admission["intent_id"],(start_ns-admission["monotonic_ns"])/1e6,
            proposal["wall_ms"],"monotonic_duration",[admission,proposal],
            state_bytes=0 if final is None else final.get("state_bytes",0),start=admission["wall_ms"])
    for row in events:
        if row["kind"]=="checkpoint_collection" and row["node"].endswith(observer_suffix):
            digests=row.get("checkpoint_digests",[row["checkpoint_digest"]] if row.get("checkpoint_digest") else [])
            digests=sorted(set(digests))
            if len(digests)!=1:
                unmatched("checkpoint_collect",row["event_id"],row,"instrumentation did not identify collected checkpoint")
                continue
            identity=digests[0]
            # Successful collector events can be retried; identity, not raw
            # event multiplicity, defines one checkpoint construction sample.
            observation_id=f"{trace}:checkpoint_collect:{row['node']}:{identity}"
            if observation_id in used_ids:
                coverage["repeated_checkpoint_collection_events"]+=1
                continue
            add("checkpoint_collect",row["chain"],f"{row['node']}:{identity}",row["elapsed_ms"],row["wall_ms"],
                "monotonic_duration",[row],state_bytes=row.get("state_bytes",0),start=row["wall_ms"]-row["elapsed_ms"])
    accept_by_cp=defaultdict(list);receipt_by_cp=defaultdict(list)
    for row in admissions:
        identity=row.get("checkpoint_digest")
        if not identity:continue
        if row.get("intent_kind")=="accept_checkpoint":accept_by_cp[identity].append(row)
        elif row.get("intent_kind")=="parent_receipt":receipt_by_cp[identity].append(row)
    for identity,source in sorted(first_export.items()):
        accepts=accept_by_cp.get(identity,[])
        if not accepts:
            unmatched("forward_edge",identity,source,"no parent durable checkpoint admission by cutoff")
            continue
        admission=min(accepts,key=lambda row:(row["wall_ms"],row["event_id"]))
        add("forward_edge",source["chain"],identity,admission["wall_ms"]-source["wall_ms"],admission["wall_ms"],
            "same_host_wall_duration",[source,admission],state_bytes=source.get("state_bytes",0),start=source["wall_ms"],
            extra=dict(parent_chain=admission["chain"],parent_node=admission["node"]))
        anchor=first_anchor_node.get((admission["node"],identity))
        if anchor is None:
            unmatched("parent_anchor",identity,admission,"no anchor on same admitting parent node by cutoff")
            continue
        add("parent_anchor",admission["chain"],identity,anchor["wall_ms"]-admission["wall_ms"],anchor["wall_ms"],
            "same_host_wall_duration",[admission,anchor],state_bytes=anchor.get("state_bytes",0),start=admission["wall_ms"])
        receipt_start=first_anchor[identity]
        receipts=receipt_by_cp.get(identity,[])
        if not receipts:
            unmatched("receipt_discovery",identity,receipt_start,"no durable source receipt intent by cutoff")
            continue
        receipt_admission=min(receipts,key=lambda row:(row["wall_ms"],row["event_id"]))
        add("receipt_discovery",source["chain"],identity,receipt_admission["wall_ms"]-receipt_start["wall_ms"],receipt_admission["wall_ms"],
            "same_host_wall_duration",[receipt_start,receipt_admission],state_bytes=source.get("state_bytes",0),start=receipt_start["wall_ms"],
            extra=dict(start_boundary="earliest observed certified parent anchor, which may precede admitting-node anchor observation"))
        receipt=first_receipt_node.get((receipt_admission["node"],identity))
        if receipt is None:
            unmatched("receipt_order",identity,receipt_admission,"no same-node finalized receipt discharge by cutoff")
            continue
        add("receipt_order",source["chain"],identity,receipt["wall_ms"]-receipt_admission["wall_ms"],receipt["wall_ms"],
            "same_host_wall_duration",[receipt_admission,receipt],state_bytes=receipt.get("state_bytes",0),start=receipt_admission["wall_ms"])
    for transition in case.get("prescribed_transitions",[]):
        chain=transition["chain"]
        state=context(chain,transition["prepare_submitted_ms"]).get("state_bytes",0)
        for component,start_key,end_key in (("prepare_order","prepare_submitted_ms","prepare_observed_ms"),
                ("ready_phase","prepare_observed_ms","ready_observed_ms"),
                ("activate_order","activate_submitted_ms","activate_observed_ms")):
            if start_key not in transition or end_key not in transition or transition[end_key]>cutoff:
                coverage["partial_"+component]+=1
                partial.append(dict(component=component,chain=chain,key=transition["transition_id"],reason="prescribed transition boundary unavailable before cutoff"))
                continue
            add(component,chain,transition["transition_id"],transition[end_key]-transition[start_key],transition[end_key],
                "controller_observed_interval",[],state_bytes=state,start=transition[start_key],
                extra=dict(transition_id=transition["transition_id"],includes_controller_polling=True))
    global_events={row["operation_id"]:row for row in case["service_observations"] if row["tier"]=="global" and row["observed_at_ms"]<=cutoff}
    for operation in case["cohort"]:
        if operation["issued_ms"]>cutoff:
            coverage["planned_originals_after_early_cutoff"]+=1
            partial.append(dict(component="full_path_visibility",key=operation["operation_id"],
                chain=operation["source_chain"],reason="planned issue occurs after an early observed stop; no negative follow-up invented"))
            continue
        event=global_events.get(operation["operation_id"])
        at=cutoff if event is None else event["observed_at_ms"]
        measurement=add("full_path_visibility",operation["source_chain"],operation["operation_id"],at-operation["issued_ms"],at,
            "poll_upper_bound",[],state_bytes=context(operation["source_chain"],operation["issued_ms"]).get("state_bytes",0),
            start=operation["issued_ms"],extra=dict(operation_id=operation["operation_id"],poll_observer=None if event is None else event.get("observing_node")))
        if event is None and measurement is not None:
            measurement["event_observed"]=False
            coverage["complete_full_path_visibility"]-=1
            coverage["censored_full_path_visibility"]+=1
    return dict(schema="stage5b/derived-measurements/v1",trace_id=trace,engine=engine,
        cutoff_ms=cutoff,case_completed=case["completed"],observations=observations,partial_stages=partial,
        coverage=dict(coverage),source_sha256=inventory,observer_suffix=observer_suffix,
        limitations=["Instrumentation is unsigned and may be incomplete after a process crash; signed-journal verification is separate",
            "Cross-process intervals assume the common host wall clock, with discontinuity checks in the live driver",
            "First source queue and first parent admission are observational bounds, not exact globally synchronized commit timestamps",
            "Normal-order and checkpoint collection rows use one predeclared observer per chain; replica copies are never added",
            "Missing/late/negative stage pairs remain coverage failures; no completed sample or zero duration is invented",
            "Receipt work can overlap the next forward edge and must not be added to serial global visibility latency"])
