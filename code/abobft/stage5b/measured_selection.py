"""Frozen native search with an invocation-local measured-path objective.

No frozen module global is patched. Native operator code and RNG draws are
unchanged; only its objective binding differs. The native final legacy stamp
is discarded and the complete measured path, receipt and switching costs are
restored before charging actual invocation CPU once. Paid scores exclude CPU.
"""
from __future__ import annotations

from copy import deepcopy
import hashlib
from pathlib import Path
import time
import types

from abobft.common import Configuration, ProtocolRejected, digest
from abobft.stage4 import selection as native
from .calibration import predict, _verify_profile


NATIVE_SOURCE_SHA256="c0f0f82bc7230460ba1d901e892714bce50d596e3ab299299864d4df7b7f24cd"
COMPATIBILITY=("weighted_visibility_ms","predicted_late_fraction","deadline_loss_ms")


def _prediction(path,snapshot,active,members,leader,policy,profile,*,cpu_ms=0):
    changed=(tuple(members),leader)!=(active.members,active.leader)
    candidate=Configuration(active.chain,active.epoch+1,tuple(members),leader,active.digest) if changed else active
    return predict(path,active,candidate,profile,
        estimator=policy.get("measured_estimator","measured_constant"),
        prospective_cpu_ms=0,sunk_cpu_ms=cpu_ms,
        horizon_ms=policy.get("horizon_ms",5000),min_gain_ms=policy.get("min_gain_ms",1))


def measured_optimize(path,snapshot,active,policy,seed,method,profile):
    """Return Stage-4-compatible search metadata plus measured model provenance."""
    started,wall=time.process_time(),time.perf_counter()
    if hashlib.sha256(Path(native.__file__).read_bytes()).hexdigest()!=NATIVE_SOURCE_SHA256:
        raise ProtocolRejected("native operator source changed before measured selection")
    _verify_profile(profile)
    if path.get("snapshots",{}).get(active.chain)!=snapshot:
        raise ProtocolRejected("measured target snapshot differs from complete path")
    if method not in ("babirusa","greedy","local","retain"):
        raise ProtocolRejected("unknown measured native selector")
    rows,effective=native._inputs(snapshot,active,policy)
    preliminary=_prediction(path,snapshot,active,active.members,active.leader,effective,profile)
    # Never extrapolate beyond actual measured coverage or fabricate future
    # demand to manufacture a model benefit. All selectors share these rules.
    no_work=(preliminary["workload"]["unique_global_outstanding_count"]==0
        and preliminary["receipt_operational_cost_ms"]==0)
    if not preliminary["supported"] or not preliminary["available"] or no_work:
        reason=("no currently observed original or receipt work" if no_work else
            "complete measured path unsupported or unavailable")
        cpu=1000*(time.process_time()-started)
        complete=deepcopy(preliminary)
        complete["score_ms"]+=cpu
        complete["sunk_cpu_ms"]=cpu
        complete["retain"]["score_ms"]+=cpu
        return dict(candidate=None,changed=False,method=method,seed=seed,evaluations=0,
            evaluation_log=[],selected_score=preliminary["score_ms"],baseline_score=preliminary["score_ms"],
            retain_forecast=preliminary,forecast=complete,cpu_ms=cpu,
            wall_ms=1000*(time.perf_counter()-wall),paid_objective_cpu_ms=0.,operator_counts={},
            native_forecast_accounting=dict(paid_candidate_calls=0,retention_assessments=0,
                report_assessments=0,total_calls=0),
            measured_forecast_accounting=dict(preflight_calls=1,native_objective_calls=0,
                total_predict_calls=1,paid_candidate_calls=0),
            predict_source_id=profile["profile_id"],profile_id=profile["profile_id"],
            model="measured_complete_path",reason=reason,installed=False,
            final_accounting="complete path cost including receipt work; sunk CPU once in both alternatives")
    records=[]
    def objective(local_snapshot,configuration,members,leader,local_policy,switching=False,search_cpu_ms=0):
        if local_snapshot!=snapshot or configuration.digest!=active.digest or search_cpu_ms!=0:
            raise ProtocolRejected("unexpected native measured objective context")
        if switching!=((tuple(members),leader)!=(active.members,active.leader)):
            raise ProtocolRejected("native measured switching flag mismatch")
        value=_prediction(path,snapshot,active,members,leader,local_policy,profile)
        records.append(deepcopy(value))
        compatible=dict(value,weighted_visibility_ms=value["visibility_ms"],
            predicted_late_fraction=0.,deadline_loss_ms=0.)
        return compatible
    namespace=dict(native.optimize.__globals__,forecast=objective)
    isolated=types.FunctionType(native.optimize.__code__,namespace,"native_with_measured_objective",
        native.optimize.__defaults__,native.optimize.__closure__)
    result=isolated(snapshot,active,policy,seed,method)
    # Remove temporary compatibility fields from paid values. They are not
    # measured model outputs and must not survive as false report quantities.
    for row in result["evaluation_log"]:
        for key in COMPATIBILITY:
            row["forecast"].pop(key,None)
    report=deepcopy(records[-1])
    cpu=1000*(time.process_time()-started)
    report["score_ms"]+=cpu
    report["sunk_cpu_ms"]=cpu
    report["retain"]["score_ms"]+=cpu
    report["search_cpu_ms"]=cpu
    result.update(forecast=report,retain_forecast=records[0],
        native_internal_cpu_ms=result["cpu_ms"],cpu_ms=cpu,
        wall_ms=1000*(time.perf_counter()-wall),
        predict_source_id=profile["profile_id"],profile_id=profile["profile_id"],
        model="measured_complete_path",frozen_operator_source_sha256=NATIVE_SOURCE_SHA256,
        measured_forecast_accounting=dict(preflight_calls=1,native_objective_calls=len(records),
            total_predict_calls=1+len(records),paid_candidate_calls=result["evaluations"]),
        final_accounting="legacy final stamp discarded; receipt+switch restored; sunk CPU once in both alternatives",
        cpu_measurement_scope="inclusive wrapper validation, native search, measured prediction and report restoration; final stamps excluded")
    return result


def measured_acceptance(path,snapshot,active,result,policy,profile):
    """Conservative common gain rule; no optimizer-specific switching threshold."""
    base=dict(accept=False,reason="invalid or absent measured candidate",forecast_evaluations=0,
        observed_search_cpu_ms=result.get("invocation_cpu_ms",result.get("cpu_ms",0)),
        profile_id=profile["profile_id"],scope="advisory; certified epoch transition remains required")
    candidate_value=result.get("candidate")
    if candidate_value is None:
        base["reason"]=result.get("reason",base["reason"])
        return base
    candidate=Configuration.from_dict(candidate_value)
    if (candidate.chain!=active.chain or candidate.previous!=active.digest or candidate.epoch!=active.epoch+1
            or len(candidate.members)!=len(active.members)):
        return base
    rows,_=native._inputs(snapshot,active,policy)
    if not native._feasible(candidate.members,candidate.leader,rows,len(active.members),policy.get("domain_cap",1)):
        base["reason"]="candidate violates admitted availability or domain capacity"
        return base
    if policy.get("elapsed_since_activation_ms",0)<policy.get("minimum_residence_ms",10000):
        base["reason"]="minimum residence not reached"
        return base
    cpu=base["observed_search_cpu_ms"]
    value=_prediction(path,snapshot,active,candidate.members,candidate.leader,policy,profile,cpu_ms=cpu)
    gate=dict(value["gain_gate"])
    required=max(policy.get("min_gain_ms",1),policy.get("min_relative_gain",.01)*value["retain"]["score_ms"])
    # Predictor already includes the absolute threshold and transition upper
    # allowance. Add only the remaining relative hysteresis, without double CPU.
    extra=max(0,required-policy.get("min_gain_ms",1))
    gate["required_transition_and_cpu_margin_ms"]+=extra
    gate["accept"]=(gate["accept"] and gate["conservative_service_benefit_ms"]>
        gate["required_transition_and_cpu_margin_ms"])
    if not gate["accept"] and value["gain_gate"]["accept"]:
        gate["reason"]="gain does not repay common relative hysteresis"
    base.update(accept=gate["accept"],reason=gate["reason"],forecast_evaluations=1,
        retained_cost=value["retain"]["score_ms"],candidate_cost=value["score_ms"],
        forecast_margin_ms=value["retain"]["score_ms"]-value["score_ms"],
        required_margin_ms=gate["required_transition_and_cpu_margin_ms"],
        measured_gain_gate=gate,measured_prediction=value)
    return base
