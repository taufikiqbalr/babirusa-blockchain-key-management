"""Mechanism and accounting tests, not benchmark or superiority evidence."""
from copy import deepcopy
import json
import math
import os
import subprocess
import sys

import pytest

from abobft.common import Configuration, ProtocolRejected, canonical
from abobft.stage4.selection import DEFAULT_POLICY, forecast, optimize


def inputs():
    active = Configuration("local-0", 0, ("n0", "n1", "n2", "n3"), "n0")
    snapshot = dict(chain="local-0", observed_at_ms=10000,
        nodes=[dict(node=f"n{i}", domain=i % 4, available=True,
                    rtt_ms=(70 if i < 4 else 8) + i, failure_rate=0.03)
               for i in range(8)],
        parent=dict(available=True, rtt_ms=30, pending_originals=20),
        pending_originals=20, offered_operations=30, oldest_age_ms=40, state_bytes=4096)
    return snapshot, active


def test_paid_budget_duplicate_calls_and_incumbent_bound():
    snapshot, active = inputs()
    result = optimize(snapshot, active, dict(budget=40), 552)
    assert result["evaluations"] == 40
    assert [row["call_id"] for row in result["evaluation_log"]] == list(range(40))
    assert sum(result["operator_counts"].values()) == 40
    assert result["selected_score"] <= result["evaluation_log"][0]["score_ms"]
    assert result["candidate"]["epoch"] == 1
    assert result["candidate"]["previous"] == active.digest
    assert result["installed"] is False
    assert result["cpu_ms"] >= result["paid_objective_cpu_ms"] >= 0
    assert result["wall_ms"] > 0
    assert result["forecast"]["search_cpu_ms"] == result["cpu_ms"]
    assert result["forecast"]["score_ms"] >= result["selected_score"]
    canonical(result)


def test_family_donation_has_prior_paid_distinct_family_parents_and_real_transfer():
    snapshot, active = inputs()
    result = optimize(snapshot, active, dict(budget=80), 552)
    trace = result["evaluation_log"]
    donations = [row for row in trace if row["operator"] == "family_donation"]
    assert donations
    assert any(row["donated_nodes"] for row in donations)
    for row in donations:
        assert len(row["parent_call_ids"]) == 2
        recipient_id, donor_id = row["parent_call_ids"]
        assert recipient_id != donor_id
        assert max(recipient_id, donor_id) < row["call_id"]
        assert row["family_id"] != row["donor_family_id"]
        recipient, donor = trace[recipient_id], trace[donor_id]
        assert recipient["family_id"] == row["family_id"]
        assert donor["family_id"] == row["donor_family_id"]
        assert row["donated_nodes"] == sorted((set(row["members"]) & set(donor["members"]))-set(recipient["members"]))


def test_scouts_have_no_paid_parent_and_tusk_changes_one_coordinate():
    snapshot, active = inputs()
    trace = optimize(snapshot, active, dict(budget=80), 552)["evaluation_log"]
    assert any(row["operator"] == "scout" for row in trace)
    assert any(row["operator"] == "tusk_refinement" for row in trace)
    for row in trace:
        if row["operator"] == "scout":
            assert row["parent_call_ids"] == []
        if row["operator"] == "tusk_refinement":
            parent = trace[row["parent_call_ids"][0]]
            changed_members = len(set(row["members"])-set(parent["members"]))
            assert changed_members <= 1
            if changed_members == 0:
                assert row["leader"] != parent["leader"]


def test_stagnation_relocation_and_duplicates_remain_paid():
    snapshot, active = inputs()
    for row in snapshot["nodes"]:
        row["rtt_ms"] = 10
    # No state cost, so all unchanged-member leader candidates tie. Search still
    # pays all forty calls and records relocation instead of memoizing repeats.
    result = optimize(snapshot, active, dict(budget=80, switch_base_ms=0,
        replacement_ms=0, state_transfer_byte_ms=0), 104)
    assert result["operator_counts"].get("island_hop", 0) > 0
    trace = result["evaluation_log"]
    assert len({(tuple(row["members"]), row["leader"]) for row in trace}) < len(trace)
    assert result["evaluations"] == 80


@pytest.mark.parametrize("method", ["babirusa", "greedy", "local", "retain"])
def test_all_baselines_share_representation_and_forecast(method):
    snapshot, active = inputs()
    result = optimize(snapshot, active, dict(budget=40), 9, method)
    for row in result["evaluation_log"]:
        changed = tuple(row["members"]) != active.members or row["leader"] != active.leader
        model = forecast(snapshot, active, row["members"], row["leader"], dict(budget=40), switching=changed)
        assert model == row["forecast"]
        assert row["score_ms"] == model["score_ms"]
        assert len(row["members"]) == len(active.members)
        assert len({snapshot["nodes"][int(node[1:])]["domain"] for node in row["members"]}) == 4
    assert result["evaluations"] <= 40
    if method in ("retain", "greedy"):
        assert result["evaluations"] < 40


def test_unavailable_and_missing_members_never_proposed_but_retention_is_finite():
    snapshot, active = inputs()
    snapshot["nodes"][0]["available"] = False
    snapshot["nodes"] = [row for row in snapshot["nodes"] if row["node"] != "n1"]
    for method in ("babirusa", "greedy", "local"):
        result = optimize(snapshot, active, dict(budget=40), 9, method)
        assert math.isfinite(result["baseline_score"])
        assert result["retain_forecast"]["unavailable_members"] == 2
        for row in result["evaluation_log"]:
            assert not {"n0", "n1"} & set(row["members"])
    retained = optimize(snapshot, active, {}, 9, "retain")
    assert retained["candidate"] is None and retained["evaluations"] == 0


def test_no_feasible_committee_does_not_fabricate_search_or_infinite_results():
    snapshot, active = inputs()
    for row in snapshot["nodes"]:
        row["domain"] = 0
    result = optimize(snapshot, active, {}, 9)
    assert result["candidate"] is None
    assert result["evaluations"] == 0
    assert result["reason"] == "no_feasible_available_committee"
    canonical(result)


def test_failure_probability_hand_computation_and_stable_order_accounting():
    snapshot, active = inputs()
    for row in snapshot["nodes"]:
        row["failure_rate"] = 0.1
        row["rtt_ms"] = 10
    model = forecast(snapshot, active, active.members, active.leader, {})
    # Leader must be present and at least two of the other three nodes respond.
    expected_probability = 0.9 * (3*0.9**2*0.1 + 0.9**3)
    assert model["quorum_success_probability"] == pytest.approx(expected_probability)
    assert model["stable_order_round_trips"] == 3
    assert model["attempt_ms"] == pytest.approx(3*10 + 0.5*10 + 0.25 + 4096*0.000002 + 0.015*(2*4*3+3*3))
    assert model["local_work_orders"] == math.ceil(20/16) + 2*math.ceil(20/16)
    assert model["scope"] == "telemetry_forecast_not_measured_service_or_byzantine_probability"


def test_forecast_charges_cpu_handover_parent_backlog_and_deadlines():
    snapshot, active = inputs()
    base = forecast(snapshot, active, active.members, active.leader, {})
    switched = forecast(snapshot, active, ("n4", "n5", "n6", "n7"), "n4", {}, switching=True, search_cpu_ms=10)
    assert switched["switching_ms"] == pytest.approx(1+4*2+4096*0.000003)
    assert switched["search_cpu_ms"] == 10
    heavier = deepcopy(snapshot)
    heavier["parent"]["pending_originals"] += 500
    heavier["oldest_age_ms"] += 1000
    higher = forecast(heavier, active, active.members, active.leader, {})
    assert higher["parent_ms"] > base["parent_ms"]
    assert higher["deadline_loss_ms"] > base["deadline_loss_ms"]
    disconnected = deepcopy(snapshot)
    disconnected["parent"]["available"] = False
    offline = forecast(disconnected, active, active.members, active.leader, {})
    assert offline["score_ms"] > base["score_ms"]
    assert math.isfinite(offline["score_ms"])


def test_seed_reproduces_search_without_falsifying_cpu_measurements():
    snapshot, active = inputs()
    left = optimize(snapshot, active, dict(budget=40), 111)
    right = optimize(snapshot, active, dict(budget=40), 111)
    assert left["evaluation_log"] == right["evaluation_log"]
    assert left["candidate"] == right["candidate"]
    assert left["selected_score"] == right["selected_score"]
    assert left["cpu_ms"] > 0 and right["cpu_ms"] > 0


def test_saved_input_and_seed_reproduce_across_process_hash_seeds():
    snapshot, active = inputs()
    script = """
import json,sys
from abobft.common import Configuration,canonical
from abobft.stage4.selection import optimize
payload=json.load(sys.stdin)
result=optimize(payload['snapshot'],Configuration.from_dict(payload['active']),{'budget':80},552)
sys.stdout.buffer.write(canonical(result['evaluation_log']))
"""
    payload = canonical(dict(snapshot=snapshot, active=active.to_dict()))
    outputs = []
    for hash_seed in ("1", "2548"):
        env = dict(os.environ, PYTHONHASHSEED=hash_seed, PYTHONDONTWRITEBYTECODE="1")
        run = subprocess.run([sys.executable, "-c", script], input=payload,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env, check=True, timeout=10)
        outputs.append(run.stdout)
    assert outputs[0] == outputs[1]
    assert len(json.loads(outputs[0])) == 80


def test_cumulative_observed_history_is_not_future_work_or_double_counted():
    snapshot, active = inputs()
    base = forecast(snapshot, active, active.members, active.leader, {})
    snapshot["offered_operations"] = 100000
    larger_history = forecast(snapshot, active, active.members, active.leader, {})
    assert larger_history["score_ms"] == base["score_ms"]
    assert larger_history["original_records"] == snapshot["pending_originals"]
    assert larger_history["observed_cumulative_originals"] == 100000
    snapshot["pending_originals"] = 0
    empty = forecast(snapshot, active, active.members, active.leader, {})
    assert empty["original_records"] == empty["local_work_orders"] == 0
    assert empty["reference_capacity_orders"] == empty["total_assessed_orders"] == 1


def test_root_forecast_has_real_local_order_cost_and_no_phantom_parent():
    snapshot, active = inputs()
    snapshot["parent"].update(chain=None, available=False, rtt_ms=100000, pending_originals=10000)
    snapshot["pending_originals"] = 0
    model = forecast(snapshot, active, active.members, active.leader, {})
    assert model["has_configured_parent"] is False
    assert model["parent_ms"] == 0
    assert model["original_records"] == model["local_work_orders"] == 0
    assert model["reference_capacity_orders"] == model["total_assessed_orders"] == 1
    assert model["visibility_ms"] == model["local_order_ms"]
    assert model["score_ms"] == model["local_order_ms"]
    faster = forecast(snapshot, active, ("n4", "n5", "n6", "n7"), "n4", {}, switching=True)
    assert faster["score_ms"] < model["score_ms"]
    explicit_idle_off = forecast(snapshot, active, active.members, active.leader, dict(idle_probe_orders=0))
    assert explicit_idle_off["total_assessed_orders"] == 0
    assert explicit_idle_off["score_ms"] == 0
    snapshot["pending_originals_known"] = False
    unknown = forecast(snapshot, active, active.members, active.leader, {})
    assert unknown["outstanding_originals_known"] is False
    assert unknown["reference_capacity_reason"] == "unknown_backlog_capacity_reference"
    assert unknown["original_records"] == 0


def test_root_observed_work_does_not_charge_nonexistent_export_receipt_orders():
    snapshot, active = inputs()
    snapshot["parent"]["chain"] = None
    model = forecast(snapshot, active, active.members, active.leader, {})
    assert model["local_work_orders"] == math.ceil(snapshot["pending_originals"]/16)
    assert model["reference_capacity_orders"] == 0
    assert model["total_assessed_orders"] == model["local_work_orders"]


def test_original_deadline_loss_averages_individual_ages_without_double_weight():
    snapshot, active = inputs()
    snapshot["pending_originals"] = 2
    snapshot["pending_ages_ms"] = [0, 1000]
    snapshot["oldest_age_ms"] = 1000
    model = forecast(snapshot, active, active.members, active.leader, {})
    visibility = model["visibility_ms"]
    fractions = [min(1, max(0, (age+visibility-1000)/5000)) for age in [0, 1000]]
    assert fractions[0] != fractions[1]
    assert model["predicted_late_fraction"] == pytest.approx(sum(fractions)/2)
    assert model["deadline_loss_ms"] == pytest.approx(5000*sum(fractions)/2)
    assert model["weighted_visibility_ms"] == visibility
    assert model["score_ms"] == pytest.approx(visibility + model["deadline_loss_ms"])
    assert model["deadline_age_scope"] == "one_observed_age_per_original_common_batch_completion"
    assert model["observed_original_age_count"] == 2


def test_legacy_deadline_fallback_and_final_cpu_stamp_use_same_formula():
    snapshot, active = inputs()
    fallback = forecast(snapshot, active, active.members, active.leader, {})
    assert fallback["deadline_age_scope"] == "legacy_oldest_age_repeated_for_all_originals"
    snapshot["pending_ages_ms"] = [snapshot["oldest_age_ms"]]*snapshot["pending_originals"]
    explicit = forecast(snapshot, active, active.members, active.leader, {})
    assert explicit["score_ms"] == fallback["score_ms"]
    snapshot["pending_ages_ms"] = list(range(snapshot["pending_originals"]))
    result = optimize(snapshot, active, dict(budget=40), 55)
    candidate = result["candidate"]
    independent_reforecast = forecast(snapshot, active, candidate["members"], candidate["leader"],
        dict(budget=40), switching=result["changed"], search_cpu_ms=result["cpu_ms"])
    assert result["forecast"] == independent_reforecast


@pytest.mark.parametrize("ages", [[0], [0, 0, 0], [0, float("nan")], [0, -1], "0,0"])
def test_original_age_provenance_requires_one_finite_age_per_original(ages):
    snapshot, active = inputs()
    snapshot["pending_originals"] = 2
    snapshot["pending_ages_ms"] = ages
    with pytest.raises(ProtocolRejected):
        optimize(snapshot, active, {}, 9)


def test_equal_ages_for_distinct_originals_are_valid():
    snapshot, active = inputs()
    snapshot["pending_originals"] = 2
    snapshot["pending_ages_ms"] = [0, 0]
    model = forecast(snapshot, active, active.members, active.leader, {})
    assert model["observed_original_age_count"] == 2


def test_family_and_adaptive_schedule_ablation_flags_change_real_trace():
    snapshot, active = inputs()
    no_family = optimize(snapshot, active, dict(budget=80, enable_family=False), 552)
    assert "family_donation" not in no_family["operator_counts"]
    fixed = optimize(snapshot, active, dict(budget=40, adaptive_schedule=False, enable_relocation=False), 552)
    after_seeds = [row["operator"] for row in fixed["evaluation_log"] if row["operator"] not in ("incumbent", "family_seed")]
    assert after_seeds[:6] == ["scout", "family_donation", "tusk_refinement"]*2


def test_improvement_credit_is_measured_from_actual_paid_parent():
    snapshot, active = inputs()
    result = optimize(snapshot, active, dict(budget=80), 552)
    trace = result["evaluation_log"]
    credits = dict(scout=1.0, family_donation=1.0, tusk_refinement=1.0, island_hop=1.0)
    # Independent scouts have no inherited solution, but their improvement is
    # credited against the family centre they can replace. The explicit before
    # and after values retain the actual scheduler's evidence.
    for row in trace:
        if "operator_credit_before" not in row:
            continue
        operator = row["operator"]
        assert row["operator_credit_before"] == credits[operator]
        credits[operator] = 0.8*credits[operator] + row["normalized_parent_improvement"]
        assert row["operator_credit_after"] == credits[operator]
        parent = trace[row["family_center_call_id"]]
        assert parent["family_id"] == row["family_id"]
        expected = max(0, parent["score_ms"]-row["score_ms"])/max(1, abs(parent["score_ms"]))
        assert row["normalized_parent_improvement"] == expected
    assert result["operator_credits"] == credits


def test_seven_member_configuration_keeps_fixed_fault_bound_and_domain_feasibility():
    snapshot, _ = inputs()
    snapshot["nodes"] = [dict(node=f"n{i:02}", domain=i % 7,
        available=True, rtt_ms=10+i, failure_rate=0.02) for i in range(14)]
    active = Configuration("local-0", 0, tuple(f"n{i:02}" for i in range(7)), "n00")
    result = optimize(snapshot, active, dict(budget=40), 42)
    candidate = Configuration.from_dict(result["candidate"])
    assert len(candidate.members) == 7 and candidate.fault_bound == 2 and candidate.quorum == 5
    for row in result["evaluation_log"]:
        assert len({int(node[1:]) % 7 for node in row["members"]}) == 7


@pytest.mark.parametrize("mutation", [
    lambda s: s.update(observed_at_ms=float("nan")),
    lambda s: s["nodes"][0].update(rtt_ms=float("inf")),
    lambda s: s["nodes"][0].update(failure_rate=1.1),
    lambda s: s["nodes"][0].update(available=1),
    lambda s: s["nodes"].append(dict(s["nodes"][0])),
    lambda s: s.update(pending_originals=-1),
    lambda s: s["parent"].update(pending_originals=True),
    lambda s: s.update(chain="wrong"),
])
def test_invalid_or_nonfinite_public_telemetry_is_rejected(mutation):
    snapshot, active = inputs()
    mutation(snapshot)
    with pytest.raises(ProtocolRejected):
        optimize(snapshot, active, {}, 7)


@pytest.mark.parametrize("policy", [dict(budget=0), dict(budget=True), dict(domain_cap=0),
    dict(horizon_ms=0), dict(switch_base_ms=float("nan")), dict(enable_family=1)])
def test_invalid_policy_is_rejected(policy):
    snapshot, active = inputs()
    with pytest.raises(ProtocolRejected):
        optimize(snapshot, active, policy, 7)


def test_original_inputs_are_unchanged():
    snapshot, active = inputs()
    policy = dict(budget=40)
    original_snapshot, original_policy = deepcopy(snapshot), deepcopy(policy)
    optimize(snapshot, active, policy, 8)
    assert snapshot == original_snapshot
    assert policy == original_policy
