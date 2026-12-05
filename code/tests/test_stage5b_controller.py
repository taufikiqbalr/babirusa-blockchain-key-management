"""Measured-policy accounting, public context and fail-closed gain checks."""
import asyncio
from copy import deepcopy
import json
from pathlib import Path
import time

import pytest

from abobft.common import Configuration, ProtocolRejected, digest
from abobft.continuity import ContinuityLedger
from abobft.keys import KeyOwner
from abobft.stage4 import selection as native
from abobft.stage4.deployment import LocalDeployment
from abobft.stage5b.calibration import COMPONENTS, fit
from abobft.stage5b import measured_selection as measured
from abobft.stage5b.adaptive_controller import MeasuredController, audit_measured_controller


def profile(*,recovery_ms=4000):
    observations=[]
    for component in COMPONENTS:
        for i in range(3):
            observations.append(dict(trace_id=f"unit-training-{i}",chain="local-0",component=component,
                duration_ms=recovery_ms if component=="view_recovery" else
                    5 if component in ("prepare_order","ready_phase","activate_order") else 100+i,
                state_bytes=100000,observed_at=1000+i,engine="pbft-inspired-ed25519",
                scope="monotonic_duration",observation_id=f"{component}-{i}",context={}))
    return fit(observations,[f"unit-training-{i}" for i in range(3)])


def inputs():
    configs={c:Configuration(c,0,("n0","n1","n2","n3"),"n0")
        for c in ("local-0","regional-0","global-0")}
    snapshots={}
    for chain,active in configs.items():
        snapshots[chain]=dict(chain=chain,observed_at_ms=10000,state_bytes=4096,
            nodes=[dict(node=f"n{i}",domain=i%4,available=True,rtt_ms=70+i if i<4 else 5+i,
                failure_rate=.01,observations=8,status=dict(configuration=active.digest,
                    active=i<4,view=0,leader="n0")) for i in range(8)],
            parent=dict(chain=None if chain=="global-0" else "parent",available=True,rtt_ms=20,pending_originals=0),
            offered_operations=2,pending_originals=2,pending_operation_ids=["a","b"],
            pending_ages_ms=[0,20],oldest_age_ms=20,pending_originals_known=True,ledger_available=True,
            observed_operation_ids=["a","b"] if chain=="local-0" else [],pending_exports={})
    path=dict(leaf_chain="local-0",snapshots=snapshots,parents={"local-0":"regional-0","regional-0":"global-0"},
        active_by_chain={c:v.to_dict() for c,v in configs.items()},engine="pbft-inspired-ed25519")
    return path,snapshots["local-0"],configs["local-0"]


@pytest.mark.parametrize("method",["babirusa","greedy","local","retain"])
def test_native_operator_trajectory_is_unchanged_when_objective_scores_match(method,monkeypatch):
    path,snapshot,active=inputs()
    policy=dict(budget=40)
    reference=native.optimize(snapshot,active,policy,552,method)
    calls=[]
    def same_scores(complete,old,candidate,calibrated,**kwargs):
        candidate=old if candidate is None else candidate
        calls.append((candidate.members,candidate.leader))
        value=native.forecast(snapshot,old,candidate.members,candidate.leader,policy,
            switching=(candidate.members,candidate.leader)!=(old.members,old.leader))
        value.update(supported=True,available=True,profile_id=calibrated["profile_id"],
            workload=dict(unique_global_outstanding_count=2),receipt_operational_cost_ms=0,
            retain=dict(score_ms=value["score_ms"]),sunk_cpu_ms=0)
        return value
    monkeypatch.setattr(measured,"predict",same_scores)
    result=measured.measured_optimize(path,snapshot,active,policy,552,method,profile())
    fields=("operator","members","leader","score_ms","parent_call_ids","family_id","donor_family_id","donated_nodes")
    assert [{k:r[k] for k in fields} for r in result["evaluation_log"]]==[
        {k:r[k] for k in fields} for r in reference["evaluation_log"]]
    assert result["candidate"]==reference["candidate"]
    assert result["selected_score"]==reference["selected_score"]
    assert len(calls)==result["evaluations"]+3
    assert result["measured_forecast_accounting"]["total_predict_calls"]==len(calls)
    assert native.forecast is not same_scores


def test_measured_final_report_keeps_receipts_switch_and_cpu_exactly_once():
    path,snapshot,active=inputs()
    result=measured.measured_optimize(path,snapshot,active,dict(budget=4),552,"babirusa",profile())
    final=result["forecast"]
    assert final["receipt_operational_cost_ms"]>0
    assert final["score_ms"]==pytest.approx(final["visibility_ms"]+
        final["receipt_operational_cost_ms"]+final["switch_cost_ms"]+result["cpu_ms"])
    assert final["score_ms"]==pytest.approx(result["selected_score"]+result["cpu_ms"])
    assert final["sunk_cpu_ms"]==result["cpu_ms"]
    assert final["retain"]["score_ms"]-final["retain"]["service_cost_ms"]==pytest.approx(result["cpu_ms"])
    assert result["measured_forecast_accounting"]["paid_candidate_calls"]==4


def test_unsupported_envelope_and_no_current_work_decline_without_fake_search():
    path,snapshot,active=inputs()
    snapshot["state_bytes"]=100001
    result=measured.measured_optimize(path,snapshot,active,dict(budget=40),552,"babirusa",profile())
    assert result["candidate"] is None and result["evaluations"]==0
    assert result["measured_forecast_accounting"]["total_predict_calls"]==1
    path,snapshot,active=inputs()
    for current in path["snapshots"].values():
        current.update(pending_originals=0,pending_operation_ids=[],pending_ages_ms=[],
            observed_operation_ids=["a","b"])
    result=measured.measured_optimize(path,snapshot,active,dict(budget=40),552,"greedy",profile())
    assert result["evaluations"]==0 and "no currently observed" in result["reason"]


def test_conservative_gate_rejects_unvalidated_rtt_advantage_and_accepts_measured_recovery():
    path,snapshot,active=inputs()
    candidate=Configuration(active.chain,1,("n4","n5","n6","n7"),"n4",active.digest)
    policy=dict(elapsed_since_activation_ms=20000,minimum_residence_ms=10000,horizon_ms=20000)
    result=dict(candidate=candidate.to_dict(),cpu_ms=7,invocation_cpu_ms=9)
    refused=measured.measured_acceptance(path,snapshot,active,result,policy,profile())
    assert not refused["accept"]
    assert refused["measured_gain_gate"]["unvalidated_rtt_projection_allowance_ms"]>0
    for row in snapshot["nodes"]:
        row["rtt_ms"]=10
        if row["node"]=="n0":row["available"]=False
    accepted=measured.measured_acceptance(path,snapshot,active,result,policy,profile())
    assert accepted["accept"]
    assert accepted["measured_gain_gate"]["unvalidated_rtt_projection_allowance_ms"]==0
    assert accepted["measured_prediction"]["sunk_cpu_ms"]==9
    assert accepted["measured_prediction"]["prospective_cpu_ms"]==0
    for row in snapshot["nodes"]:
        row["status"].update(view=1,leader="n1")
    recovered=measured.measured_acceptance(path,snapshot,active,result,policy,profile())
    assert not recovered["accept"]
    assert recovered["measured_prediction"]["retain"]["views"]["local-0"]["leader"]=="n1"


def controller_fixture(tmp_path,mode,method="retain"):
    deployment=LocalDeployment(tmp_path/"case",seed=221,method=method)
    config_path=deployment.controller_directory/"public.config.json"
    config=json.loads(config_path.read_text())
    config["stage5b"]=dict(policy_model=mode,measured_profile=profile(),
        engine="pbft-inspired-ed25519",max_runtime_seconds=60)
    operation=KeyOwner(100,"local-0",0).operation("unit-register",1000,"register")
    ledgers={chain:ContinuityLedger(chain).snapshot() for chain in deployment.chains}
    ledgers["local-0"]=ContinuityLedger("local-0").candidate_operations([operation])
    async def rpc(node,request):
        chain=node.split('/')[0]
        if request["op"]=="ledger":return deepcopy(ledgers[chain])
        if request["op"]=="evidence":return dict(records=[],cursor=request.get("after",0),total=0)
        if request["op"] in ("probe","status"):
            active=deployment.genesis[chain]
            return dict(node=node,chain=chain,sequence=0,epoch=0,configuration=active.digest,
                active=node in active.members,leader=active.leader,phase="ACTIVE",application_height=0,
                pending=False,prepared=False,view=3,
                runtime=dict(research_network_policy={"future_fault_secret":"excluded"}))
        raise AssertionError("unit fixture does not authorize real transition submission")
    config_path.write_text(json.dumps(config))
    controller=MeasuredController(config,deployment.controller_directory/"calibrated-controller.sqlite",rpc=rpc)
    return deployment,config,controller


@pytest.mark.parametrize("mode",["legacy","measured"])
def test_controller_and_public_audit_bind_profiles_complete_path_and_actual_paid_context(tmp_path,mode):
    deployment,config,controller=controller_fixture(tmp_path,mode)
    assert controller.policy["max_decisions"]==128
    assert controller.policy["minimum_residence_ms"]==10000
    assert controller.policy["decision_interval_ms"]==2500
    asyncio.run(controller._decide_chain("local-0",time.time()*1000))
    row=controller.connection.execute("SELECT snapshot,search FROM stage4_decisions").fetchone()
    snapshot,search=map(json.loads,row)
    assert set(snapshot["complete_path"]["snapshots"])==set(deployment.chains)
    assert search["method"]=="retain"
    assert search["evaluations"]==1
    assert snapshot["observed_operation_ids"]==["unit-register"]
    assert snapshot["nodes"][0]["status"]["view"]==3
    assert "future_fault_secret" not in row[0]
    controller.close()
    audited=audit_measured_controller(deployment.directory)
    assert audited["completed"] and audited["decisions"]==1
    assert audited["paid_objectives_recomputed"]==1
    assert audited["policy_model"]==mode and audited["own_private_key_count"]==0
    assert not (deployment.controller_directory/"controller.sqlite").exists()


@pytest.mark.parametrize("tamper",["score","ancestry","profile","context"])
def test_public_audit_rejects_tampered_objective_ancestry_profile_or_certified_context(tmp_path,tamper):
    deployment,config,controller=controller_fixture(tmp_path,"measured")
    asyncio.run(controller._decide_chain("local-0",time.time()*1000))
    identity,encoded=controller.connection.execute("SELECT id,search FROM stage4_decisions").fetchone()
    result=json.loads(encoded)
    if tamper=="score":result["evaluation_log"][0]["score_ms"]+=1
    if tamper=="ancestry":result["evaluation_log"][0]["parent_call_ids"]=[0]
    if tamper=="profile":result["measured_profile_id"]="changed"
    if tamper=="context":result["certified_context"]["sequence"]=1
    with controller.connection:
        controller.connection.execute("UPDATE stage4_decisions SET search=? WHERE id=?",(json.dumps(result),identity))
    controller.close()
    with pytest.raises(ProtocolRejected):audit_measured_controller(deployment.directory)


@pytest.mark.parametrize("tamper",["recipient_family","donor_family","credit_before","credit_after",
    "normalized_improvement","centre_identity","centre_replaced","missing_credit","final_credit",
    "scout_parent","duplicate_donation_parent","transition_identity","selected_call_type"])
def test_public_audit_rejects_native_genealogy_credit_and_transition_tampering(tmp_path,tamper):
    deployment,config,controller=controller_fixture(tmp_path,"legacy",method="babirusa")
    asyncio.run(controller._decide_chain("local-0",time.time()*1000))
    identity,encoded=controller.connection.execute("SELECT id,search FROM stage4_decisions").fetchone()
    result=json.loads(encoded)
    trace=result["evaluation_log"]
    donation=next(row for row in trace if row["operator"]=="family_donation")
    credited=next(row for row in trace if "operator_credit_before" in row)
    if tamper=="recipient_family":
        donation["family_id"]=next(f for f in range(3) if f not in (donation["family_id"],donation["donor_family_id"]))
    if tamper=="donor_family":
        donation["donor_family_id"]=next(f for f in range(3) if f not in (donation["family_id"],donation["donor_family_id"]))
    if tamper=="credit_before":credited["operator_credit_before"]+=1
    if tamper=="credit_after":credited["operator_credit_after"]+=1
    if tamper=="normalized_improvement":credited["normalized_parent_improvement"]+=1
    if tamper=="centre_identity":
        credited["family_center_call_id"]=(credited["family_center_call_id"]+1)%credited["call_id"]
    if tamper=="centre_replaced":credited["family_center_replaced"]=not credited["family_center_replaced"]
    if tamper=="missing_credit":credited.pop("operator_credit_before")
    if tamper=="final_credit":result["operator_credits"]["scout"]+=1
    if tamper=="scout_parent":next(row for row in trace if row["operator"]=="scout")["parent_call_ids"]=[0]
    if tamper=="duplicate_donation_parent":donation["parent_call_ids"][1]=donation["parent_call_ids"][0]
    if tamper=="selected_call_type":result["selected_call_id"]=0.0
    with controller.connection:
        controller.connection.execute("UPDATE stage4_decisions SET search=? WHERE id=?",(json.dumps(result),identity))
        if tamper=="transition_identity":
            controller.connection.execute("UPDATE stage4_decisions SET transition_id='unbound-id' WHERE id=?",(identity,))
    controller.close()
    with pytest.raises(ProtocolRejected):audit_measured_controller(deployment.directory)


@pytest.mark.parametrize("mode",["legacy","measured"])
def test_untampered_native_babirusa_family_credit_trace_passes_public_audit(tmp_path,mode):
    deployment,config,controller=controller_fixture(tmp_path,mode,method="babirusa")
    asyncio.run(controller._decide_chain("local-0",time.time()*1000))
    result=json.loads(controller.connection.execute("SELECT search FROM stage4_decisions").fetchone()[0])
    assert result["operator_counts"].get("family_donation",0)>0
    assert result["operator_counts"].get("tusk_refinement",0)>0
    assert result["operator_counts"].get("island_hop",0)>0
    controller.close()
    audit=audit_measured_controller(deployment.directory)
    assert audit["completed"] and audit["paid_objectives_recomputed"]==40
