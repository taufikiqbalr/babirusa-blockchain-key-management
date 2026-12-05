"""Measured-component calibration with explicit construct and coverage limits.

No coefficient is fitted to an optimizer's forecast or to an unchosen policy.
Completed stage durations and polling upper bounds are distinct observations.
The additive complete-path predictor is an engineering projection, not a new
consensus rule or an established counterfactual service model.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from copy import deepcopy
import json
import math
from pathlib import Path
import sqlite3
import statistics

from abobft.common import Configuration, ProtocolRejected, canonical, digest


SCOPES=("monotonic_duration","same_host_wall_duration","controller_observed_interval","poll_upper_bound")
COMPONENTS=("order","intent_wait","prepare_order","ready_phase","activate_order",
    "checkpoint_collect","forward_edge","parent_anchor","receipt_discovery","receipt_order",
    "view_recovery","transition_observed","full_path_visibility")


def _require(condition,message):
    if not condition:
        raise ProtocolRejected("measured calibration: "+message)


def _number(value,name,*,minimum=0):
    _require(type(value) in (int,float) and math.isfinite(value) and value>=minimum,name)
    return float(value)


def _quantile(values,p):
    if not values:
        return None
    ordered=sorted(values)
    index=p*(len(ordered)-1)
    lower=math.floor(index);upper=math.ceil(index)
    return ordered[lower]+(ordered[upper]-ordered[lower])*(index-lower)


def _size_bucket(size):
    return str(0 if size==0 else 2**math.ceil(math.log2(size)))


def _stats(rows,min_samples,safety_factor):
    complete=[row for row in rows if row.get("event_observed",True)]
    values=[row["duration_ms"] for row in complete]
    q50,q90=_quantile(values,.5),_quantile(values,.9)
    spread=None if q50 is None else max(q90-q50,.25*max(1,q50))
    queue_rows=[row for row in complete if "queue_depth" in row.get("context",{})]
    queue_units=[row["duration_ms"]/(1+row["context"]["queue_depth"]) for row in queue_rows]
    return dict(count=len(rows),complete_count=len(complete),censored_count=len(rows)-len(complete),
        q50_ms=q50,q90_ms=q90,
        lower_ms=None if q50 is None else max(0,q50-safety_factor*spread),
        upper_ms=None if q50 is None else q90+safety_factor*spread,
        engineering_uncertainty_ms=None if spread is None else safety_factor*spread,
        minimum_complete_samples=min_samples,
        supported=len(complete)>=min_samples and len(complete)==len(rows),
        state_bytes_q50=_quantile([row["state_bytes"] for row in complete],.5),
        state_bytes_max=max((row["state_bytes"] for row in complete),default=None),
        queue_context_count=len(queue_rows),queue_unit_q50_ms=_quantile(queue_units,.5),
        queue_unit_q90_ms=_quantile(queue_units,.9),
        observation_ids=[row["observation_id"] for row in rows],
        scope_note="quantiles describe recorded completed observations; allowance is an engineering margin, not a confidence or safety bound")


def _validate_observation(row):
    _require(isinstance(row,dict),"observation must be an object")
    for key in ("trace_id","chain","component","engine","observation_id"):
        _require(isinstance(row.get(key),str) and bool(row[key]),"nonempty "+key)
    _require(row["scope"] in SCOPES,"unknown measurement scope")
    _require(row["component"] in COMPONENTS,"unknown measured component")
    _number(row["duration_ms"],"finite nonnegative duration")
    _number(row["observed_at"],"finite observation timestamp")
    _require(type(row["state_bytes"]) is int and row["state_bytes"]>=0,"nonnegative integer state bytes")
    _require(type(row.get("event_observed",True)) is bool,"event_observed must be boolean")
    context=row.get("context",{})
    _require(isinstance(context,dict),"measurement context object")
    for key in ("queue_depth","quorum_rtt_ms","leader_rtt_ms","view"):
        if key in context:
            _number(context[key],"finite nonnegative "+key)
    canonical(row)


def fit(observations,training_trace_ids,*,engine=None,min_samples=3,safety_factor=1.25):
    """Fit simple quantiles to actual observations from explicit training traces.

    A censored duration is retained as a lower-bound observation and makes its
    component unsupported for a conservative gate; it is never treated as a
    completed duration. Different scopes and protocol engines are never pooled.
    Size buckets are fixed powers of two, chosen without observing outcomes.
    """
    _require(isinstance(observations,list),"observation list")
    _require(isinstance(training_trace_ids,(list,tuple,set)) and bool(training_trace_ids),"explicit nonempty training traces")
    traces=sorted(set(training_trace_ids))
    _require(all(isinstance(item,str) and item for item in traces),"training trace identities")
    _require(type(min_samples) is int and min_samples>=1,"positive minimum sample count")
    _number(safety_factor,"positive engineering safety factor",minimum=1)
    groups=defaultdict(list)
    seen=set()
    raw=[]
    for original in observations:
        _validate_observation(original)
        row=deepcopy(original)
        _require(row["trace_id"] in traces,"observation outside declared training traces")
        _require(row["observation_id"] not in seen,"duplicate measurement observation identity")
        _require(engine is None or row["engine"]==engine,"measurement engine differs from explicit fit engine")
        seen.add(row["observation_id"])
        groups[(row["engine"],row["component"],row["scope"])].append(row)
        raw.append(row)
    components=[]
    for (name,component,scope),rows in sorted(groups.items()):
        buckets=defaultdict(list)
        for row in rows:
            buckets[_size_bucket(row["state_bytes"])].append(row)
        components.append(dict(engine=name,component=component,scope=scope,
            pooled=_stats(rows,min_samples,safety_factor),
            size_buckets={key:_stats(batch,min_samples,safety_factor) for key,batch in sorted(buckets.items(),key=lambda pair:int(pair[0]))}))
    profile=dict(schema="stage5b/measured-component-profile/v1",training_trace_ids=traces,
        engines=sorted({row["engine"] for row in raw}),observation_count=len(raw),
        min_samples=min_samples,safety_factor=safety_factor,components=components,
        training_observations_digest=digest(sorted(raw,key=lambda row:row["observation_id"])),
        evidence=[dict(observation_id=row["observation_id"],trace_id=row["trace_id"],
            component=row["component"],scope=row["scope"],engine=row["engine"],
            observation_digest=digest(row),evidence=row.get("evidence")) for row in sorted(raw,key=lambda row:row["observation_id"])],
        quantile_method="linear interpolation on completed empirical order statistics",
        uncertainty="q90 plus safety_factor*max(q90-q50,0.25*max(q50,1ms)); engineering allowance, not a statistical safety guarantee",
        predictor_scope="measured stage estimates and explicitly approximate complete-path costs; no unchosen-policy outcome is available",
        frozen=True)
    profile["profile_id"]=digest(profile)
    return profile


def _verify_profile(profile):
    _require(isinstance(profile,dict) and profile.get("schema")=="stage5b/measured-component-profile/v1","measured profile schema")
    unsigned={key:value for key,value in profile.items() if key!="profile_id"}
    _require(profile.get("profile_id")==digest(unsigned),"frozen profile content changed")


def component_prediction(profile,engine,component,*,state_bytes=0,queue_depth=0,estimator="queue",scope=None):
    """Like-construct stage estimate; never borrow another measurement scope."""
    _verify_profile(profile)
    _require(estimator in ("measured_constant","queue"),"unknown component estimator")
    _require(type(state_bytes) is int and state_bytes>=0,"integer state bytes")
    _number(queue_depth,"queue depth")
    candidates=[row for row in profile["components"] if row["engine"]==engine and row["component"]==component
                and (scope is None or row["scope"]==scope)]
    if not candidates:
        return dict(supported=False,available=False,component=component,engine=engine,scope=scope,
                    reason="no actual matching engine/component/scope observations",estimate_ms=None,lower_ms=None,upper_ms=None)
    record=min(candidates,key=lambda row:SCOPES.index(row["scope"]))
    pooled=record["pooled"]
    selected=pooled
    bucket=_size_bucket(state_bytes)
    used_bucket=False
    if estimator=="queue" and record["size_buckets"].get(bucket,{}).get("supported"):
        selected=record["size_buckets"][bucket]
        used_bucket=True
    if selected["q50_ms"] is None:
        return dict(supported=False,available=False,component=component,engine=engine,scope=record["scope"],
            reason="only right-censored matching observations",estimate_ms=None,lower_ms=None,upper_ms=None)
    estimate,lower,upper=selected["q50_ms"],selected["lower_ms"],selected["upper_ms"]
    # Queue normalization applies only to constructs that actually include a
    # queue. A proposal-to-finality order is never multiplied by pending work.
    queue_adjusted=False
    if (estimator=="queue" and component in ("intent_wait","parent_anchor","receipt_order","full_path_visibility")
            and selected["queue_context_count"]>=profile["min_samples"]):
        factor=1+queue_depth
        estimate=selected["queue_unit_q50_ms"]*factor
        spread=max(selected["queue_unit_q90_ms"]-selected["queue_unit_q50_ms"],.25*max(1,selected["queue_unit_q50_ms"]))
        lower=max(0,(selected["queue_unit_q50_ms"]-profile["safety_factor"]*spread)*factor)
        upper=(selected["queue_unit_q90_ms"]+profile["safety_factor"]*spread)*factor
        queue_adjusted=True
    extrapolation=state_bytes>pooled["state_bytes_max"] if pooled["state_bytes_max"] is not None else True
    if extrapolation:
        # Data do not identify a byte-scaling law. Increase uncertainty and
        # close the gain gate rather than inventing a fitted throughput slope.
        upper+=max(estimate,1)
    return dict(supported=bool(selected["supported"]) and not extrapolation,available=True,
        component=component,engine=engine,scope=record["scope"],estimator=estimator,
        estimate_ms=estimate,lower_ms=lower,upper_ms=upper,
        engineering_uncertainty_ms=upper-estimate,sample_count=selected["complete_count"],
        censored_count=selected["censored_count"],state_bucket=bucket,
        size_conditioned=used_bucket,state_extrapolation=extrapolation,queue_adjusted=queue_adjusted,
        reason="matching measured quantiles" if not extrapolation else "state bytes exceed training envelope; gate unsupported")


def evaluate_profile(observations,profile,*,require_disjoint_traces=True):
    """Prediction error for the exact same recorded component and scope only."""
    _verify_profile(profile)
    groups=defaultdict(list)
    censored=Counter()
    for row in observations:
        _validate_observation(row)
        if require_disjoint_traces:
            _require(row["trace_id"] not in profile["training_trace_ids"],"held-out calibration trace leaked into fitting")
        key=(row["engine"],row["component"],row["scope"])
        if not row.get("event_observed",True):
            censored[key]+=1
            continue
        for estimator in ("measured_constant","queue"):
            prediction=component_prediction(profile,*key[:2],state_bytes=row["state_bytes"],
                queue_depth=row.get("context",{}).get("queue_depth",0),estimator=estimator,scope=key[2])
            groups[(*key,estimator)].append(dict(actual_ms=row["duration_ms"],prediction=prediction,
                error_ms=None if prediction["estimate_ms"] is None else prediction["estimate_ms"]-row["duration_ms"]))
    results=[]
    for (engine,component,scope,estimator),rows in sorted(groups.items()):
        errors=[row["error_ms"] for row in rows if row["error_ms"] is not None]
        results.append(dict(engine=engine,component=component,scope=scope,estimator=estimator,
            actual_observed_count=len(rows),predicted_count=len(errors),censored_count=censored[(engine,component,scope)],
            unsupported_predictions=sum(not row["prediction"]["supported"] for row in rows),
            mae_ms=statistics.fmean(abs(value) for value in errors) if errors else None,
            bias_ms=statistics.fmean(errors) if errors else None,
            rmse_ms=math.sqrt(statistics.fmean(value*value for value in errors)) if errors else None))
    return dict(profile_id=profile["profile_id"],comparisons=results,
        censored_only_groups=[dict(engine=engine,component=component,scope=scope,censored_count=count)
            for (engine,component,scope),count in sorted(censored.items()) if not any(key[:3]==(engine,component,scope) for key in groups)],
        construct="same measured engine/component/scope; full_path_visibility is separate from additive projections",
        inference="descriptive calibration error; observational fitting is not causal prediction of unchosen retain or switch")


def _config(value):
    return value if isinstance(value,Configuration) else Configuration.from_dict(value)


def _current_committee(snapshot,configuration,*,proposed=False):
    rows={row["node"]:row for row in snapshot.get("nodes",[])}
    available=[node for node in configuration.members if rows.get(node,{}).get("available") is True]
    leader=configuration.leader
    view=0
    agreement=False
    groups=defaultdict(list)
    if not proposed:
        for node in available:
            status=rows[node].get("status") or {}
            if (status.get("configuration")==configuration.digest and status.get("active") is True
                    and type(status.get("view")) is int and status["view"]>=0
                    and status.get("leader") in configuration.members):
                groups[(status["view"],status["leader"])].append(node)
        consistent=[key for key,nodes in groups.items() if len(nodes)>=configuration.quorum]
        if consistent:
            view,leader=max(consistent)
            agreement=True
    quorum_available=len(available)>=configuration.quorum
    quorum_rtt=sorted(_number(rows[node].get("rtt_ms"),"observed RTT") for node in available)[configuration.quorum-1] if quorum_available else None
    leader_available=leader in available
    return dict(leader=leader,view=view,quorum_observed_current_view=agreement,
        quorum_available=quorum_available,leader_available=leader_available,
        quorum_rtt_ms=quorum_rtt,leader_rtt_ms=rows[leader]["rtt_ms"] if leader_available else None,
        all_members_observed_available=len(available)==len(configuration.members),
        observation_scope="advisory public statuses, not a Byzantine failure detector or a view certificate")


def _path_inputs(complete_path,active,profile):
    _require(isinstance(complete_path,dict),"complete path object")
    snapshots=complete_path.get("snapshots",complete_path.get("snapshot_by_chain"))
    if snapshots is None and active.chain in complete_path:
        snapshots=complete_path
    _require(isinstance(snapshots,dict) and active.chain in snapshots,"snapshots covering target chain")
    parents=complete_path.get("parents",{})
    _require(isinstance(parents,dict),"parent map")
    leaves=set(snapshots)-set(parents.values())
    leaf=complete_path.get("leaf_chain")
    if leaf is None:
        _require(len(leaves)==1,"one explicit leaf required for a complete branch")
        leaf=next(iter(leaves))
    path=[]
    cursor=leaf
    while cursor is not None:
        _require(cursor in snapshots and cursor not in path,"complete acyclic snapshot path")
        path.append(cursor)
        cursor=parents.get(cursor)
    _require(active.chain in path,"target configuration outside complete path")
    engine=complete_path.get("engine")
    if engine is None:
        _require(len(profile["engines"])==1,"explicit protocol engine required")
        engine=profile["engines"][0]
    configs={chain:_config(value) for chain,value in complete_path.get("active_by_chain",{}).items()}
    configs[active.chain]=active
    for chain in path:
        if chain not in configs:
            value=snapshots[chain].get("active_configuration")
            _require(value is not None,"active configuration required for every measured tier")
            configs[chain]=_config(value)
        _require(configs[chain].chain==chain,"active chain identity")
    return snapshots,parents,path,engine,configs


def predict(complete_path,active,candidate,profile,*,estimator="queue",prospective_cpu_ms=0,
            sunk_cpu_ms=0,horizon_ms=5000,min_gain_ms=1):
    """Price one known branch with unique originals and explicit work counts.

    ``observed_operation_ids`` is required per snapshot. ``pending_exports``
    contains actual queued export records, whose operation IDs can overlap.
    Current owed IDs are deduplicated across tiers and cumulative checkpoints.
    No future arrivals or injected future-fault labels are read.
    """
    _verify_profile(profile)
    active=_config(active)
    candidate=active if candidate is None else _config(candidate)
    _require(candidate.chain==active.chain and len(candidate.members)==len(active.members),"same-chain fixed-security candidate")
    changed=candidate.members!=active.members or candidate.leader!=active.leader
    _require(not changed or candidate.epoch==active.epoch+1 and candidate.previous==active.digest,"candidate extends current configuration")
    prospective=_number(prospective_cpu_ms,"prospective CPU")
    sunk=_number(sunk_cpu_ms,"sunk CPU")
    horizon=_number(horizon_ms,"positive horizon",minimum=1)
    threshold=_number(min_gain_ms,"switch gain threshold")
    snapshots,parents,path,engine,configs=_path_inputs(complete_path,active,profile)
    unique=set(complete_path.get("outstanding_operation_ids",[]))
    observed={}
    missing_id_coverage=[]
    for chain in path:
        snapshot=snapshots[chain]
        ids=snapshot.get("pending_operation_ids",[])
        _require(isinstance(ids,list) and all(isinstance(value,str) for value in ids),"explicit pending original IDs")
        unique.update(ids)
        values=snapshot.get("observed_operation_ids",snapshot.get("known_operation_ids"))
        if values is None:
            missing_id_coverage.append(chain)
            values=[]
        _require(isinstance(values,list) and len(set(values))==len(values) and all(isinstance(value,str) for value in values),"unique observed ledger IDs")
        observed[chain]=set(values)
    outstanding=unique-observed[path[-1]]
    batch_size=complete_path.get("checkpoint_batch",16)
    _require(type(batch_size) is int and batch_size>=1,"positive checkpoint batch")
    original_batch=complete_path.get("block_operations",16)
    _require(type(original_batch) is int and original_batch>=1,"positive original batch")
    failures=[]
    base_views={chain:_current_committee(snapshots[chain],configs[chain]) for chain in path}
    def one(use_candidate):
        pieces=[]
        unavailable=[]
        local_configs=dict(configs)
        if use_candidate:
            local_configs[active.chain]=candidate
        views={chain:_current_committee(snapshots[chain],config,proposed=use_candidate and changed and chain==active.chain)
               for chain,config in local_configs.items()}
        def add(chain,component,count,role,*,fallback=None):
            if not count:
                return dict(estimate_ms=0,lower_ms=0,upper_ms=0,supported=True)
            snap=snapshots[chain]
            state_bytes=snap.get("state_bytes",0)
            result=component_prediction(profile,engine,component,state_bytes=state_bytes,
                queue_depth=snap.get("queue_depth",0),estimator=estimator,
                scope=complete_path.get("preferred_scopes",{}).get(component))
            if not result["available"] and fallback is not None:
                fallback_result=component_prediction(profile,engine,fallback,state_bytes=state_bytes,estimator=estimator)
                if fallback_result["available"]:
                    result=dict(fallback_result,requested_component=component,
                        fallback_scope="same-engine genuine BFT order proxy; stage-specific waiting omitted; gate unsupported",supported=False)
            if not result["available"]:
                result=dict(result,estimate_ms=horizon,lower_ms=0,upper_ms=2*horizon,supported=False)
            delta=0.
            if (use_candidate and changed and chain==active.chain and component in ("order","parent_anchor")
                    and views[chain]["quorum_available"] and base_views[chain]["quorum_available"]
                    and views[chain]["leader_available"] and base_views[chain]["leader_available"]):
                delta=3*(views[chain]["quorum_rtt_ms"]-base_views[chain]["quorum_rtt_ms"])
                delta+=.5*(views[chain]["leader_rtt_ms"]-base_views[chain]["leader_rtt_ms"])
            middle=max(0,result["estimate_ms"]+delta)*count
            lower=max(0,result["lower_ms"]+delta)*count
            upper=max(middle,result["upper_ms"]+delta)*count
            piece=dict(chain=chain,component=component,count=count,role=role,estimate_ms=middle,
                lower_ms=lower,upper_ms=upper,supported=result["supported"],measurement=result,
                advisory_management_rtt_projection_ms=delta*count)
            pieces.append(piece)
            return piece
        if outstanding:
            missing_local=outstanding-observed[path[0]]
            count=math.ceil(len(missing_local)/original_batch)
            add(path[0],"intent_wait",count,"forward_visibility")
            add(path[0],"order",count,"forward_visibility")
        edge_work=[]
        for source,parent in zip(path,path[1:]):
            snapshot=snapshots[source]
            exports=snapshot.get("pending_exports",{})
            if isinstance(exports,dict):exports=list(exports.values())
            _require(isinstance(exports,list),"pending export record collection")
            exports=[item for item in exports if item.get("destination_chain",parent)==parent]
            covered=set()
            for item in exports:
                values=item.get("operation_ids",item.get("checkpoint",{}).get("body",{}).get("operation_ids",[]))
                covered.update(values)
            missing_parent=outstanding-observed[parent]
            existing_forward=sum(bool(set(item.get("operation_ids",item.get("checkpoint",{}).get("body",{}).get("operation_ids",[]))) & missing_parent) for item in exports)
            new_ids=missing_parent-covered
            new_batches=math.ceil(len(new_ids)/batch_size)
            forwarding=existing_forward+new_batches
            add(source,"checkpoint_collect",new_batches,"forward_visibility")
            add(source,"order",new_batches,"forward_visibility")
            add(source,"forward_edge",forwarding,"forward_visibility")
            add(parent,"parent_anchor",forwarding,"forward_visibility")
            # One receipt discovery/discharge for each actual existing or
            # projected new export. It is operational work, not another serial
            # step before the same original becomes globally visible.
            receipts=len(exports)+new_batches
            add(source,"receipt_discovery",receipts,"receipt_operational_work")
            add(source,"receipt_order",receipts,"receipt_operational_work")
            edge=complete_path.get("edges",{}).get(f"{source}->{parent}",{})
            if edge.get("available") is False:
                unavailable.append(f"{source}->{parent}")
            edge_work.append(dict(source=source,parent=parent,unique_missing_parent=len(missing_parent),
                existing_queued_exports_forwarded=existing_forward,new_export_batches=new_batches,
                receipt_obligations=receipts))
        for chain in path:
            required=any(piece["chain"]==chain and piece["role"]=="forward_visibility" for piece in pieces)
            if required and not views[chain]["quorum_available"]:
                unavailable.append(chain+":quorum")
            if required and not views[chain]["leader_available"]:
                add(chain,"view_recovery",1,"forward_visibility")
        forward=[piece for piece in pieces if piece["role"]=="forward_visibility"]
        receipt=[piece for piece in pieces if piece["role"]=="receipt_operational_work"]
        values={key:sum(piece[key] for piece in forward) for key in ("estimate_ms","lower_ms","upper_ms")}
        if unavailable and outstanding:
            values=dict(estimate_ms=horizon,lower_ms=0,upper_ms=horizon)
        else:
            values={key:min(horizon,value) for key,value in values.items()}
        receipt_values={key:sum(piece[key] for piece in receipt) for key in ("estimate_ms","lower_ms","upper_ms")}
        return dict(visibility_ms=values["estimate_ms"],visibility_lower_ms=values["lower_ms"],visibility_upper_ms=values["upper_ms"],
            receipt_operational_cost_ms=receipt_values["estimate_ms"],receipt_lower_ms=receipt_values["lower_ms"],receipt_upper_ms=receipt_values["upper_ms"],
            service_cost_ms=values["estimate_ms"]+receipt_values["estimate_ms"],
            service_lower_ms=values["lower_ms"]+receipt_values["lower_ms"],
            service_upper_ms=values["upper_ms"]+receipt_values["upper_ms"],
            components=pieces,views=views,edge_work=edge_work,
            supported=not missing_id_coverage and all(piece["supported"] for piece in pieces),
            available=not unavailable,unavailable_observations=unavailable)
    retained=one(False)
    proposed=one(True)
    switch_pieces=[]
    if changed:
        for component in ("prepare_order","ready_phase","activate_order"):
            result=component_prediction(profile,engine,component,state_bytes=snapshots[active.chain].get("state_bytes",0),estimator=estimator,
                scope=complete_path.get("preferred_scopes",{}).get(component))
            if not result["available"]:
                result=dict(result,estimate_ms=horizon,lower_ms=0,upper_ms=2*horizon,supported=False)
            switch_pieces.append(result)
    switch=sum(item["estimate_ms"] for item in switch_pieces)
    switch_upper=sum(item["upper_ms"] for item in switch_pieces)
    supported=retained["supported"] and proposed["supported"] and all(item["supported"] for item in switch_pieces)
    feasible=not changed or proposed["views"][active.chain]["all_members_observed_available"]
    # Identical upstream/receipt work is the same uncertain quantity in both
    # alternatives; independently taking its lower and upper bounds would
    # manufacture uncertainty twice. Cancel those common components. Retain
    # stage dispersion only for costs whose projection actually changes.
    def component_totals(value):
        totals=defaultdict(lambda:dict(estimate_ms=0.,lower_ms=0.,upper_ms=0.,projection_ms=0.))
        for item in value["components"]:
            key=(item["chain"],item["component"],item["role"])
            for name in ("estimate_ms","lower_ms","upper_ms"):
                totals[key][name]+=item[name]
            totals[key]["projection_ms"]+=item["advisory_management_rtt_projection_ms"]
        return totals
    old_totals,new_totals=component_totals(retained),component_totals(proposed)
    stage_uncertainty=0.
    projection_uncertainty=0.
    common_components=0
    zero=dict(estimate_ms=0.,lower_ms=0.,upper_ms=0.,projection_ms=0.)
    for key in set(old_totals)|set(new_totals):
        old,new=old_totals.get(key,zero),new_totals.get(key,zero)
        if old==new:
            common_components+=1
            continue
        stage_uncertainty+=max(0,old["estimate_ms"]-old["lower_ms"])+max(0,new["upper_ms"]-new["estimate_ms"])
        # No intervention identifies a causal RTT-to-service coefficient yet.
        # Charge the entire absolute projected RTT benefit as uncertainty.
        projection_uncertainty+=abs(new["projection_ms"]-old["projection_ms"])
    central_benefit=retained["service_cost_ms"]-proposed["service_cost_ms"]
    conservative_benefit=central_benefit-stage_uncertainty-projection_uncertainty
    required=switch_upper+prospective+threshold
    accepted=changed and feasible and supported and proposed["available"] and conservative_benefit>required
    reason=("measured conservative gain exceeds transition upper allowance" if accepted else
        "unchanged committee" if not changed else "candidate includes unavailable observed member" if not feasible else
        "measurement or original-ID coverage insufficient" if not supported else
        "observed path unavailable" if not proposed["available"] else "gain does not repay transition and uncertainty")
    return dict(score_ms=proposed["service_cost_ms"]+switch+prospective+sunk,
        visibility_ms=proposed["visibility_ms"],available=proposed["available"] and feasible,supported=supported,
        profile_id=profile["profile_id"],estimator=estimator,engine=engine,
        components=proposed["components"],switch_components=switch_pieces,
        switch_cost_ms=switch,switch_upper_ms=switch_upper,
        uncertainty_ms=proposed["service_upper_ms"]-proposed["service_cost_ms"],
        receipt_operational_cost_ms=proposed["receipt_operational_cost_ms"],
        prospective_cpu_ms=prospective,sunk_cpu_ms=sunk,
        retain=dict(**retained,score_ms=retained["service_cost_ms"]+sunk),candidate=proposed,
        workload=dict(path=path,unique_current_debt_ids=sorted(unique),unique_global_outstanding_ids=sorted(outstanding),
            unique_current_debt_count=len(unique),unique_global_outstanding_count=len(outstanding),
            missing_observed_id_coverage=missing_id_coverage,horizon_ms=horizon,
            scope="same known unique originals; no invented future load; common cumulative-batch completion approximation"),
        gain_gate=dict(accept=accepted,reason=reason,conservative_service_benefit_ms=conservative_benefit,
            required_transition_and_cpu_margin_ms=required,
            central_service_benefit_ms=central_benefit,changed_stage_dispersion_allowance_ms=stage_uncertainty,
            unvalidated_rtt_projection_allowance_ms=projection_uncertainty,
            rtt_projection_uncertainty_fraction=1.,identical_common_components_cancelled=common_components,
            sunk_cpu_cancelled_once=True),
        limitations=["Component sums are a complete-path engineering approximation, not a validated counterfactual service predictor",
            "Receipt work is priced once as horizon operating cost and is not serial global visibility delay",
            "Management RTT adjustments use a declared 3-round-trip plus half-leader-RTT projection; they are not fitted causal effects",
            "Engineering quantile allowances are not security bounds, probabilistic confidence bounds or liveness proofs"])


def extract_stage5_bounds(study_directory):
    """Extract only observation constructs actually present in frozen Stage 5.

    The old journals have no exact proposal-to-finality or cross-edge timing.
    Therefore they cannot produce those calibration rows retrospectively.
    """
    directory=Path(study_directory)
    receipt=json.loads((directory/"receipt.json").read_text())
    observations=[]
    coverage=Counter()
    for item in receipt["runs"]:
        path=directory/item["name"]
        case=json.loads((path/"case.json").read_text())
        trace=f"stage5:{item['name']}"
        engine=case["engine"]
        coverage["saved_runs"]+=1
        coverage["all_offered_originals"]+=len(case["cohort"])
        first={event["operation_id"]:event["observed_at_ms"] for event in case["service_observations"] if event["tier"]=="global"}
        for operation in case["cohort"]:
            event=first.get(operation["operation_id"])
            observed=event is not None
            coverage["global_observed" if observed else "global_right_censored"]+=1
            observations.append(dict(trace_id=trace,chain=operation["source_chain"],component="full_path_visibility",
                duration_ms=(event if observed else case["drain_end_ms"])-operation["issued_ms"],state_bytes=0,
                observed_at=event if observed else case["drain_end_ms"],engine=engine,scope="poll_upper_bound",
                observation_id=f"{trace}:global:{operation['operation_id']}",event_observed=observed,
                context=dict(operation_id=operation["operation_id"],state_bytes_unknown=True),
                evidence=dict(path=str(path/"case.json"),field="service_observations and fixed offered cohort")))
        dbpath=path/"controller"/"controller.sqlite"
        if not dbpath.exists():continue
        with sqlite3.connect(dbpath.resolve().as_uri()+"?mode=ro",uri=True) as db:
            db.execute("BEGIN")
            for identity,chain,status,created,updated,encoded in db.execute("SELECT id,chain,status,created_ms,updated_ms,snapshot FROM stage4_decisions ORDER BY id"):
                coverage["controller_decisions"]+=1
                snapshot=json.loads(encoded)
                if status not in ("activated","aborted"):
                    coverage["unresolved_or_retained_decisions"]+=1
                    continue
                coverage["resolved_transitions"]+=1
                observations.append(dict(trace_id=trace,chain=chain,component="transition_observed",
                    duration_ms=updated-created,state_bytes=snapshot["state_bytes"],observed_at=updated,engine=engine,
                    scope="controller_observed_interval",observation_id=f"{trace}:transition:{identity}",
                    context=dict(outcome=status),evidence=dict(path=str(dbpath),table="stage4_decisions",id=identity)))
    return dict(observations=observations,coverage=dict(coverage),
        unavailable_components=[name for name in COMPONENTS if name not in ("full_path_visibility","transition_observed")],
        limitations=["Global observations are first successful polls, not cryptographically signed commit timestamps",
            "Incomplete global originals remain right censored; completed-only quantiles would be selected",
            "Decision-to-resolution intervals include controller scheduling, preparation, readiness and observation",
            "Old data cannot identify separate order, transfer, edge, anchor or receipt stage durations",
            "Stopped replica state is never interpreted as state at the earlier administrative polling cutoff",
            "These extraction rows are coverage evidence, not an unchosen-retain causal experiment"])
