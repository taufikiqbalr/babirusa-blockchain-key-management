"""Accounting and fidelity checks, not evidence of comparative superiority."""
from collections import Counter
from copy import deepcopy
import hashlib
from pathlib import Path

import pytest

from abobft.common import Configuration, ProtocolRejected, canonical
from abobft.stage4 import selection as native
from abobft.stage5 import search


def inputs():
    active = Configuration("local-0", 0, ("n0", "n1", "n2", "n3"), "n0")
    snapshot = dict(chain=active.chain, observed_at_ms=10000,
        nodes=[dict(node=f"n{i}", domain=i % 4, available=True,
            rtt_ms=(70 if i < 4 else 8)+i, failure_rate=0.03) for i in range(8)],
        parent=dict(chain="regional-0", available=True, rtt_ms=30, pending_originals=20),
        pending_originals=20, offered_operations=30, oldest_age_ms=40, state_bytes=4096)
    return snapshot, active


@pytest.mark.parametrize("method", search.METHODS)
def test_paid_candidates_share_constraints_objective_and_real_ancestors(method):
    snapshot, active = inputs()
    unchanged_snapshot, unchanged_policy = deepcopy(snapshot), dict(budget=40)
    result = search.run_search(snapshot, active, unchanged_policy, 552, method)
    assert snapshot == unchanged_snapshot and unchanged_policy == {"budget":40}
    assert result["evaluations"] <= 40
    trace = result["evaluation_log"]
    assert result["evaluations"] == len(trace)
    assert result["operator_counts"] == dict(Counter(row["operator"] for row in trace))
    effective = dict(unchanged_policy, **search.ABLATIONS.get(method, {}))
    rows = {row["node"]:row for row in snapshot["nodes"]}
    for index, row in enumerate(trace):
        assert row["call_id"] == index
        assert len(row["members"]) == len(active.members)
        assert row["members"] == sorted(set(row["members"]))
        assert row["leader"] in row["members"]
        assert all(rows[node]["available"] for node in row["members"])
        assert max(Counter(rows[node]["domain"] for node in row["members"]).values()) == 1
        assert all(parent < index for parent in row["parent_call_ids"])
        changed = (tuple(row["members"]),row["leader"]) != (active.members,active.leader)
        assert row["forecast"] == native.forecast(snapshot, active, row["members"], row["leader"], effective,
            switching=changed)
        assert row["score_ms"] == row["forecast"]["score_ms"]
    best = min(trace, key=lambda row:(row["score_ms"],row["call_id"]))
    assert result["selected_call_id"] == best["call_id"]
    assert result["candidate"]["members"] == best["members"]
    assert result["candidate"]["leader"] == best["leader"]
    assert result["selected_score"] == best["score_ms"]
    assert result["forecast"]["search_cpu_ms"] == result["external_cpu_ms"]
    assert result["external_cpu_ms"] >= result["paid_objective_cpu_ms"] > 0
    assert result["native_forecast_accounting"]["total_calls"] == len(trace)+2
    assert result["nonsearch_forecast_calls"] == 2
    assert result["installed"] is False
    canonical(result)


@pytest.mark.parametrize("method", ["babirusa", "greedy", "local", "retain", *search.ABLATIONS])
def test_native_delegation_and_cpu_instrumentation_preserve_all_search_choices(method):
    snapshot, active = inputs()
    policy = dict(budget=80)
    effective = dict(policy, **search.ABLATIONS.get(method, {}))
    native_method = "babirusa" if method in search.ABLATIONS else method
    reference = native.optimize(snapshot, active, effective, 552, native_method)
    regular = search.run_search(snapshot, active, policy, 552, method)
    guarded = search.run_search(snapshot, active, policy, 552, method,
        budget_kind="cpu", cpu_limit_ms=100000)
    assert regular["evaluation_log"] == guarded["evaluation_log"] == reference["evaluation_log"]
    assert regular["candidate"] == guarded["candidate"] == reference["candidate"]
    assert regular["selected_score"] == guarded["selected_score"] == reference["selected_score"]
    assert guarded["cpu_boundary_stop"] is False
    assert guarded["frozen_stage4_selection_sha256"] == hashlib.sha256(Path(native.__file__).read_bytes()).hexdigest()


@pytest.mark.parametrize("method", search.METHODS)
def test_fixed_seed_reproduces_paid_sequence_without_falsifying_cpu(method):
    snapshot, active = inputs()
    first = search.run_search(snapshot, active, dict(budget=60), 27, method)
    second = search.run_search(snapshot, active, dict(budget=60), 27, method)
    assert first["evaluation_log"] == second["evaluation_log"]
    assert first["candidate"] == second["candidate"]
    assert first["cpu_ms"] > 0 and second["cpu_ms"] > 0


@pytest.mark.parametrize("method", ["babirusa", "ga", "pso", "gwo", "hba", "ssa"])
def test_real_cpu_deadline_stops_at_boundary_and_keeps_best_completed(method):
    snapshot, active = inputs()
    result = search.run_search(snapshot, active, dict(budget=100000), 27, method,
        budget_kind="cpu", cpu_limit_ms=2.0)
    assert result["cpu_boundary_stop"] is True
    assert result["evaluation_ceiling_reached"] is False
    assert result["cpu_ms"] >= 2.0
    assert result["cpu_overshoot_ms"] == pytest.approx(result["cpu_ms"]-2.0)
    trace = result["evaluation_log"]
    if trace:
        assert result["selected_score"] == min(row["score_ms"] for row in trace)
        assert len(trace) < 100000
    else:
        assert result["candidate"] is None
    assert result["nonsearch_forecast_calls"] == (2 if trace else 1)


@pytest.mark.parametrize("method", ["babirusa", "ga", "pso", "gwo", "hba", "ssa"])
def test_tiny_cpu_cap_never_inserts_a_free_or_mandatory_initial_evaluation(method):
    snapshot, active = inputs()
    result = search.run_search(snapshot, active, dict(budget=100000), 27, method,
        budget_kind="cpu", cpu_limit_ms=1e-12)
    assert result["candidate"] is None
    assert result["evaluations"] == 0
    assert result["evaluation_log"] == []
    assert result["cpu_boundary_stop"] is True
    assert result["native_forecast_accounting"] == dict(paid_candidate_calls=0,
        retention_assessments=1, report_assessments=0, total_calls=1)


def test_shared_decoder_never_uses_objective_or_hidden_telemetry_ranking():
    snapshot, active = inputs()
    rows = {row["node"]:row for row in snapshot["nodes"]}
    nodes = sorted(rows)
    vector = [i/10 for i in range(8)]+[.1,.2,.9,.4,.5,.6,.7,.8]
    selected, skipped = search._decode_keys(vector,nodes,rows,4,1)
    changed_rows = deepcopy(rows)
    for row in changed_rows.values():
        row["rtt_ms"] = 1e10
        row["failure_rate"] = 1
    assert search._decode_keys(vector,nodes,changed_rows,4,1) == (selected,skipped)
    assert selected == (("n4","n5","n6","n7"), "n7")
    assert search._decode_keys(search._encode_warm((active.members,active.leader),nodes),
        nodes,rows,4,1)[0] == (active.members,active.leader)


@pytest.mark.parametrize("method", search.METHODS)
def test_unavailable_nodes_are_excluded_and_impossible_caps_return_no_candidate(method):
    snapshot, active = inputs()
    snapshot["nodes"][0]["available"] = False
    snapshot["nodes"] = [row for row in snapshot["nodes"] if row["node"] != "n1"]
    result = search.run_search(snapshot, active, dict(budget=40), 27, method)
    assert all(not {"n0","n1"} & set(row["members"]) for row in result["evaluation_log"])
    assert result["retain_forecast"]["unavailable_members"] == 2
    for row in snapshot["nodes"]:
        row["domain"] = 0
    impossible = search.run_search(snapshot, active, dict(budget=40), 27, method)
    assert impossible["candidate"] is None and impossible["evaluations"] == 0
    canonical(impossible)


@pytest.mark.parametrize("method", ["babirusa", "ga", "pso", "gwo", "hba", "ssa"])
def test_duplicates_are_actual_paid_calls_not_pruned_or_reused(method):
    snapshot, active = inputs()
    # Only the current four nodes remain. Four possible leaders cannot supply
    # forty unique candidates; every repeated candidate is still paid/logged.
    snapshot["nodes"] = snapshot["nodes"][:4]
    result = search.run_search(snapshot, active, dict(budget=40), 27, method)
    assert result["evaluations"] == 40
    assert len({(tuple(row["members"]),row["leader"]) for row in result["evaluation_log"]}) <= 4
    assert result["native_forecast_accounting"]["paid_candidate_calls"] == 40


def test_ablation_flags_remove_only_the_named_search_mechanism():
    snapshot, active = inputs()
    expected = {"babirusa_no_family":"family_donation", "babirusa_no_scouts":"scout",
        "babirusa_no_tusk":"tusk_refinement", "babirusa_no_relocation":"island_hop"}
    for method, removed in expected.items():
        result = search.run_search(snapshot,active,dict(budget=120),552,method)
        assert not result["operator_counts"].get(removed)
        assert result["evaluations"] == 120
    fixed = search.run_search(snapshot,active,dict(budget=120),552,"babirusa_fixed_schedule")
    assert fixed["effective_operator_flags"]["adaptive_schedule"] is False
    assert all(not row["adaptive_schedule"] for row in fixed["evaluation_log"] if "adaptive_schedule" in row)


def test_representation_limits_and_adaptation_scope_are_machine_readable():
    snapshot, active = inputs()
    for method in ("ga","pso","gwo","hba","ssa"):
        result = search.run_search(snapshot,active,dict(budget=12),552,method)
        assert "not reproduction" in result["algorithm_adaptation"]
        if method == "ga":
            assert result["latent_representation"] == "direct set-and-leader"
        else:
            assert "continuous" in result["latent_representation"]
            assert result["repair_accounting"]["objective_calls_in_repair"] == 0


def test_ssa_food_guide_is_the_best_previously_paid_candidate():
    snapshot, active = inputs()
    trace = search.run_search(snapshot,active,dict(budget=120),552,"ssa")["evaluation_log"]
    leaders = [row for row in trace if row["operator"] == "ssa_leader"]
    assert leaders
    for row in leaders:
        best_so_far = min(trace[:row["call_id"]], key=lambda old:(old["score_ms"],old["call_id"]))
        assert best_so_far["call_id"] in row["parent_call_ids"]


@pytest.mark.parametrize("kwargs", [dict(method="fake"),dict(method="ga",budget_kind="wall"),
    dict(method="ga",budget_kind="cpu",cpu_limit_ms=0),
    dict(method="ga",budget_kind="cpu",cpu_limit_ms=float("nan")),
    dict(method="ga",cpu_limit_ms=2)])
def test_invalid_budgets_and_methods_fail_before_search(kwargs):
    snapshot, active = inputs()
    with pytest.raises(ProtocolRejected):
        search.run_search(snapshot,active,dict(budget=12),552,**kwargs)
