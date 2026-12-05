"""Invocation evidence and a model-specific rejection theorem, not speed claims."""
from copy import deepcopy
from itertools import combinations

import pytest

from abobft.common import Configuration
from abobft.stage5b.calibration import COMPONENTS, fit, predict
from abobft.stage5c.lifecycle import invocation_guard


def inputs():
    configurations = {chain: Configuration(chain,0,tuple(f"n{i}" for i in range(4)),"n0")
        for chain in ("local", "regional", "global")}
    snapshots = {}
    for chain, active in configurations.items():
        snapshots[chain] = dict(chain=chain, ledger_available=True, state_bytes=1000,
            pending_operation_ids=["rotation"], observed_operation_ids=["rotation"] if chain=="local" else [],
            pending_exports={}, nodes=[dict(node=f"n{i}",available=True,rtt_ms=10+i*13,
                status=dict(configuration=active.digest,active=i<4,view=3,leader="n1")) for i in range(6)])
    path = dict(leaf_chain="local", snapshots=snapshots,
        parents=dict(local="regional",regional="global"),
        active_by_chain={c:a.to_dict() for c,a in configurations.items()}, engine="pbft")
    return path, configurations


def profile():
    observations = [dict(trace_id=f"training-{i}",chain="local",component=component,
        duration_ms=1000+i*10 if component=="view_recovery" else 10+i,
        state_bytes=10000,observed_at=100+i,engine="pbft",scope="monotonic_duration",
        observation_id=f"{component}-{i}",context={}) for component in COMPONENTS for i in range(3)]
    return fit(observations,[f"training-{i}" for i in range(3)])


def test_healthy_recovered_view_skips_only_the_named_frozen_objective():
    path, configurations = inputs()
    before = deepcopy(path)
    for chain, active in configurations.items():
        result = invocation_guard(path, active)
        assert not result["invoke"]
        assert result["reason"]=="frozen_model_has_no_positive_healthy_view_gain"
        assert result["current_view"]["leader"]=="n1"  # Recovered view, not genesis primary.
        assert result["current_view"]["view"]==3
        assert result["global_outstanding_ids"]==["rotation"]
        assert invocation_guard(path,active,objective_model="future_causal_model")["invoke"]
    assert path==before


@pytest.mark.parametrize("change",["unknown_ledger","unknown_ids","wrong_context","cycle","wrong_export_tier"])
def test_incomplete_or_inconsistent_public_observations_never_trigger_search(change):
    path, configurations = inputs()
    if change=="unknown_ledger":path["snapshots"]["global"]["ledger_available"]=False
    elif change=="unknown_ids":path["snapshots"]["regional"]["observed_operation_ids"]=None
    elif change=="wrong_context":path["active_by_chain"]["local"]["leader"]="n2"
    elif change=="cycle":path["parents"]["global"]="local"
    else:path["snapshots"]["local"]["pending_exports"]={"cp":dict(destination_chain="global")}
    assert not invocation_guard(path,configurations["local"])["invoke"]


def test_no_work_and_receipt_work_are_separate_and_fresh_each_call():
    path, configurations = inputs()
    for snap in path["snapshots"].values():
        snap.update(pending_operation_ids=[],observed_operation_ids=["rotation"])
    assert invocation_guard(path,configurations["local"])["reason"]=="no_observed_forward_or_receipt_work"
    path["snapshots"]["local"]["pending_exports"]={"cp":dict(destination_chain="regional")}
    result=invocation_guard(path,configurations["local"],objective_model="other")
    assert result["invoke"] and result["pending_export_count"]==1
    path["snapshots"]["local"].update(pending_exports={},observed_operation_ids=["rotation","new-revocation"])
    result=invocation_guard(path,configurations["local"],objective_model="other")
    assert result["invoke"] and result["global_outstanding_ids"]==["new-revocation"]


def test_unsettled_or_missing_current_leader_does_not_apply_healthy_view_bound():
    path, configurations=inputs()
    snapshot=path["snapshots"]["local"]
    snapshot["nodes"][1]["available"]=False
    assert invocation_guard(path,configurations["local"])["invoke"]
    snapshot["nodes"][1]["available"]=True
    for i,row in enumerate(snapshot["nodes"]):row["status"].update(view=i,leader=f"n{i%4}")
    assert invocation_guard(path,configurations["local"])["invoke"]


@pytest.mark.parametrize("malformed", ["status-string", "row-string", "nodes-map"])
def test_malformed_public_node_status_fails_closed(malformed):
    path, configurations = inputs()
    target = path["snapshots"]["local"]
    if malformed == "status-string":target["nodes"][0]["status"] = "malformed"
    elif malformed == "row-string":target["nodes"][0] = "malformed"
    else:target["nodes"] = {"n0": {}}
    result = invocation_guard(path, configurations["local"])
    assert not result["invoke"]
    assert result["reason"] == "invalid_public_current_view"


@pytest.mark.parametrize("target",["local","regional","global"])
@pytest.mark.parametrize("horizon",[25,8000])
def test_original_predictor_rejects_all_healthy_candidates_including_horizon_clipping(target,horizon):
    path, configurations=inputs()
    active=configurations[target]
    assert not invocation_guard(path,active)["invoke"]
    measured=profile()
    for members in combinations((f"n{i}" for i in range(6)),4):
        for leader in members:
            candidate=active if (members,leader)==(active.members,active.leader) else Configuration(
                target,1,members,leader,active.digest)
            result=predict(path,active,candidate,measured,estimator="measured_constant",horizon_ms=horizon)
            assert not result["gain_gate"]["accept"]
            assert result["gain_gate"]["conservative_service_benefit_ms"]<=1e-10
