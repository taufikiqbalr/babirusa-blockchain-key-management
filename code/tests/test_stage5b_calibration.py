"""Model accounting and construct checks, never assertions of superiority."""
from copy import deepcopy

import pytest

from abobft.common import Configuration,ProtocolRejected
from abobft.stage5b.calibration import (COMPONENTS,component_prediction,evaluate_profile,fit,predict)


def rows():
    values=[]
    for component in COMPONENTS:
        for i in range(3):
            values.append(dict(trace_id=f"training-{i}",chain="local-0",component=component,
                duration_ms=100+i*10 if component not in ("prepare_order","ready_phase","activate_order") else 500+i*50,
                state_bytes=100000,observed_at=1000+i,engine="pbft",scope="monotonic_duration",
                observation_id=f"{component}-{i}",context=dict(queue_depth=i)))
    return values


def profile():
    return fit(rows(),["training-0","training-1","training-2"])


def path():
    configs={chain:Configuration(chain,0,("n0","n1","n2","n3"),"n0")
             for chain in ("local-0","regional-0","global-0")}
    snapshots={}
    for chain,config in configs.items():
        snapshots[chain]=dict(chain=chain,state_bytes=1000,pending_operation_ids=["a","b"],
            observed_operation_ids=["a","b"] if chain=="local-0" else [],pending_exports={},
            nodes=[dict(node=f"n{i}",available=True,rtt_ms=10 if i<4 else 2,
                status=dict(configuration=config.digest,active=i<4,view=0,leader="n0")) for i in range(8)])
    return dict(leaf_chain="local-0",snapshots=snapshots,parents={"local-0":"regional-0","regional-0":"global-0"},
                active_by_chain={chain:config.to_dict() for chain,config in configs.items()},engine="pbft"),configs


def test_fit_actual_rows_only_frozen_engines_scopes_and_quantiles():
    value=profile()
    result=component_prediction(value,"pbft","order",state_bytes=1000)
    assert result["estimate_ms"]==110
    assert result["supported"] is True
    assert result["scope"]=="monotonic_duration"
    assert result["upper_ms"]>result["estimate_ms"]
    assert not component_prediction(value,"hotstuff","order",state_bytes=1000)["available"]
    assert not component_prediction(value,"pbft","order",state_bytes=1000,scope="poll_upper_bound")["available"]
    altered=deepcopy(value)
    altered["components"][0]["pooled"]["q50_ms"]=1
    with pytest.raises(ProtocolRejected,match="frozen"):
        component_prediction(altered,"pbft","order")


def test_no_training_leak_duplicate_identity_or_censored_completion():
    data=rows()
    with pytest.raises(ProtocolRejected,match="outside"):
        fit(data,["held-out-1"])
    with pytest.raises(ProtocolRejected,match="duplicate"):
        fit(data+[data[0]],["training-0","training-1","training-2"])
    partial=deepcopy(data[:3])
    partial[0]["event_observed"]=False
    value=fit(partial,["training-0","training-1","training-2"],min_samples=2)
    result=component_prediction(value,"pbft",partial[0]["component"],state_bytes=1000)
    assert result["censored_count"]==1
    assert result["estimate_ms"]==115
    assert not result["supported"]


def test_state_extrapolation_is_not_an_invented_fitted_bytes_law():
    result=component_prediction(profile(),"pbft","ready_phase",state_bytes=200000)
    assert result["state_extrapolation"]
    assert not result["supported"]


def test_error_comparison_matches_component_scope_and_disjoint_traces():
    value=profile()
    test=deepcopy(rows()[:1])
    with pytest.raises(ProtocolRejected,match="leaked"):
        evaluate_profile(test,value)
    test[0].update(trace_id="unseen",observation_id="unseen-order",duration_ms=120)
    result=evaluate_profile(test,value)
    assert len(result["comparisons"])==2
    constant=next(row for row in result["comparisons"] if row["estimator"]=="measured_constant")
    assert constant["mae_ms"]==10
    assert constant["bias_ms"]==-10
    test[0]["scope"]="poll_upper_bound"
    result=evaluate_profile(test,value)
    assert all(row["predicted_count"]==0 for row in result["comparisons"])


def test_complete_path_two_edges_anchor_and_receipt_each_once():
    complete,configs=path()
    result=predict(complete,configs["local-0"],None,profile())
    assert result["workload"]["unique_global_outstanding_count"]==2
    assert result["workload"]["unique_current_debt_count"]==2
    pieces=result["components"]
    assert sum(row["count"] for row in pieces if row["component"]=="forward_edge")==2
    assert sum(row["count"] for row in pieces if row["component"]=="parent_anchor")==2
    assert sum(row["count"] for row in pieces if row["component"]=="receipt_order")==2
    # One queue-export ORDER on each source; parent anchors already include
    # their own BFT order and are never charged another generic parent order.
    assert sum(row["count"] for row in pieces if row["component"]=="order")==2
    assert result["visibility_ms"]==sum(row["estimate_ms"] for row in pieces if row["role"]=="forward_visibility")
    assert result["score_ms"]==result["visibility_ms"]+result["receipt_operational_cost_ms"]
    assert result["supported"]


def test_existing_overlapping_exports_deduplicate_originals_and_skip_requeue():
    complete,configs=path()
    complete["snapshots"]["local-0"]["pending_exports"]={"cp1":dict(destination_chain="regional-0",operation_ids=["a","b"])}
    result=predict(complete,configs["local-0"],None,profile())
    local=[row for row in result["components"] if row["chain"]=="local-0"]
    assert not any(row["component"]=="checkpoint_collect" for row in local)
    assert not any(row["component"]=="order" for row in local)
    assert result["workload"]["unique_current_debt_count"]==2
    assert sum(row["count"] for row in local if row["component"]=="receipt_order")==1


def test_current_quorum_reported_recovered_view_leader_avoids_fake_failure():
    complete,configs=path()
    active=configs["local-0"]
    for row in complete["snapshots"]["local-0"]["nodes"]:
        if row["node"]=="n0":row["available"]=False
        row["status"].update(view=1,leader="n1")
    result=predict(complete,active,None,profile())
    view=result["retain"]["views"]["local-0"]
    assert view["leader"]=="n1"
    assert view["quorum_observed_current_view"]
    assert not any(row["component"]=="view_recovery" for row in result["components"])


def test_single_reporter_cannot_claim_recovered_view_for_all():
    complete,configs=path()
    complete["snapshots"]["local-0"]["nodes"][1]["status"].update(view=500,leader="n1")
    result=predict(complete,configs["local-0"],None,profile())
    assert result["retain"]["views"]["local-0"]["leader"]=="n0"
    assert result["retain"]["views"]["local-0"]["view"]==0


def test_sunk_cpu_once_in_both_choices_prospective_only_in_optimization():
    complete,configs=path()
    active=configs["local-0"]
    candidate=Configuration(active.chain,1,("n4","n5","n6","n7"),"n4",active.digest)
    first=predict(complete,active,candidate,profile())
    charged=predict(complete,active,candidate,profile(),sunk_cpu_ms=7,prospective_cpu_ms=3)
    assert charged["score_ms"]-first["score_ms"]==pytest.approx(10)
    assert charged["retain"]["score_ms"]-first["retain"]["score_ms"]==pytest.approx(7)
    assert charged["gain_gate"]["required_transition_and_cpu_margin_ms"]-first["gain_gate"]["required_transition_and_cpu_margin_ms"]==3
    assert not charged["gain_gate"]["accept"]
    assert sum(row["estimate_ms"] for row in charged["switch_components"])==charged["switch_cost_ms"]


def test_missing_measurements_or_original_ids_close_gate():
    complete,configs=path()
    active=configs["local-0"]
    candidate=Configuration(active.chain,1,("n4","n5","n6","n7"),"n4",active.digest)
    del complete["snapshots"]["regional-0"]["observed_operation_ids"]
    result=predict(complete,active,candidate,profile())
    assert not result["supported"] and not result["gain_gate"]["accept"]
    assert result["workload"]["missing_observed_id_coverage"]==["regional-0"]


def test_current_edge_outage_is_horizon_capped_without_future_healing_labels():
    complete,configs=path()
    complete["edges"]={"regional-0->global-0":dict(available=False)}
    result=predict(complete,configs["local-0"],None,profile(),horizon_ms=1000)
    assert result["visibility_ms"]==1000
    assert not result["available"]


def test_receipt_debt_after_global_observation_has_no_forward_visibility_delay():
    complete,configs=path()
    complete["snapshots"]["global-0"]["observed_operation_ids"]=["a","b"]
    complete["snapshots"]["local-0"]["pending_exports"]={"cp":dict(operation_ids=["a","b"],destination_chain="regional-0")}
    result=predict(complete,configs["local-0"],None,profile())
    assert result["visibility_ms"]==0
    assert result["receipt_operational_cost_ms"]>0
    assert result["workload"]["unique_global_outstanding_count"]==0


def test_gate_can_accept_measured_recovery_reduction_without_rtt_reward():
    data=rows()
    for row in data:
        if row["component"]=="view_recovery":row["duration_ms"]+=4000
        if row["component"] in ("prepare_order","ready_phase","activate_order"):row["duration_ms"]=5
    calibrated=fit(data,["training-0","training-1","training-2"])
    complete,configs=path()
    active=configs["local-0"]
    for row in complete["snapshots"]["local-0"]["nodes"]:
        if row["node"]=="n0":row["available"]=False
        # Same RTT for every available identity; the positive gain must come
        # from the genuinely measured view-recovery construct, not a reward.
        row["rtt_ms"]=10
    candidate=Configuration(active.chain,1,("n4","n5","n6","n7"),"n4",active.digest)
    result=predict(complete,active,candidate,calibrated,horizon_ms=20000)
    assert result["gain_gate"]["accept"]
    assert result["gain_gate"]["unvalidated_rtt_projection_allowance_ms"]==0
    assert result["gain_gate"]["identical_common_components_cancelled"]>0


def test_unvalidated_rtt_gain_is_fully_charged_as_uncertainty():
    complete,configs=path()
    active=configs["local-0"]
    candidate=Configuration(active.chain,1,("n4","n5","n6","n7"),"n4",active.digest)
    result=predict(complete,active,candidate,profile())
    assert result["gain_gate"]["rtt_projection_uncertainty_fraction"]==1
    assert result["gain_gate"]["unvalidated_rtt_projection_allowance_ms"]>0
    assert not result["gain_gate"]["accept"]
