"""Paid accounting, genuine mechanism differences and adversarial trace tests."""
from copy import deepcopy
import math

import pytest

from abobft.common import Configuration, ProtocolRejected, canonical
from abobft.stage5c import search


def fixture():
    active = Configuration("local-0", 0, ("n00", "n01", "n02", "n03"), "n00")
    rows = {f"n{i:02}": dict(node=f"n{i:02}", domain=i%4, available=True,
        rtt_ms=10+i, failure_rate=.005*(i%3)) for i in range(16)}
    return active, rows


@pytest.mark.parametrize("method", search.METHODS)
@pytest.mark.parametrize("budget", [1, 40, 120])
def test_all_methods_pay_every_call_use_same_feasible_representation_and_select_best(method, budget):
    active, rows = fixture()
    before = deepcopy(rows)
    calls = []
    def objective(members, leader):
        calls.append((members, leader))
        return sum(int(n[1:]) for n in members) + .1*int(leader[1:])
    result = search.optimize(objective, rows, active, budget=budget, seed=193, method=method)
    assert rows == before and active.epoch == 0
    assert len(calls) == result["evaluations"] <= budget
    assert calls == [(tuple(r["members"]), r["leader"]) for r in result["evaluation_log"]]
    assert result["selected_score"] == min(r["score"] for r in result["evaluation_log"])
    assert result["cpu_ms"] >= result["objective_cpu_ms"] >= 0
    assert search.audit_trace(result, rows, active)["valid"]
    assert all(r["score"] == objective(tuple(r["members"]), r["leader"]) for r in result["evaluation_log"])
    canonical(result)
    if method in ("babirusa", "no_donation", "random_donation", "ga"):
        assert result["evaluations"] == budget


def test_all_search_methods_share_paid_incumbent_and_greedy_setup_including_duplicates():
    active, rows = fixture()
    for row in rows.values():
        row["failure_rate"] = 0.
    runs = [search.optimize(lambda m,l: 100., rows, active, budget=40, seed=123, method=m)
        for m in search.METHODS if m != "retain"]
    setup = [(r["members"], r["leader"], r["score"], r["operator"])
        for r in runs[0]["evaluation_log"]]
    assert len(setup) == 5
    for run in runs:
        assert [(r["members"], r["leader"], r["score"], r["operator"])
            for r in run["evaluation_log"][:5]] == setup
    assert runs[0]["duplicates"] == 1  # incumbent == one greedy leader, still paid
    assert runs[0]["evaluations"] < 40


def test_donation_copies_real_donor_exclusive_block_with_paid_family_provenance():
    active, rows = fixture()
    result = search.optimize(lambda m,l: 100., rows, active, budget=120, seed=817)
    trace = result["evaluation_log"]
    donor_calls = [r for r in trace if r["operator"] == "family_block_relink"]
    assert donor_calls and any(len(r["donated_nodes"]) == 2 for r in donor_calls)
    assert any(r["operator"] == "swim_relocation" for r in trace)
    for row in donor_calls:
        parent, donor = [trace[i] for i in row["parent_call_ids"]]
        assert parent["family_id"] == row["family_id"]
        assert donor["family_id"] == row["donor_family_id"] != row["family_id"]
        assert row["donated_nodes"] == sorted((set(row["members"]) & set(donor["members"])) - set(parent["members"]))
    assert search.audit_trace(result, rows, active)["valid"]


def test_no_donation_removes_donor_information_but_retains_real_directed_honing():
    active, rows = fixture()
    result = search.optimize(lambda m,l: 100., rows, active, budget=80, seed=817, method="no_donation")
    assert result["operator_counts"].get("recipient_only_control", 0) > 0
    assert result["operator_counts"].get("directed_honing", 0) > 0
    assert not any(r["donor_family_id"] is not None or r["donated_nodes"] for r in result["evaluation_log"])
    assert search.audit_trace(result, rows, active)["valid"]


def test_honing_is_ordered_paid_first_improvement_rather_than_uniform_neighbour_sampling():
    active, rows = fixture()
    def objective(members, leader):
        # Deliberately oppose the public ranking.  Exact paid comparisons must
        # drive adoption; telemetry cannot be treated as the objective.
        return 1000-sum(int(n[1:]) for n in members)-.01*int(leader[1:])
    result = search.optimize(objective, rows, active, budget=120, seed=17, method="local")
    changes = [r for r in result["evaluation_log"] if r["operator"] == "local_first_improvement"]
    assert changes and any(r["family_center_replaced"] for r in changes)
    for row in changes:
        parent = result["evaluation_log"][row["parent_call_ids"][0]]
        assert row["family_center_replaced"] == (row["score"] < parent["score"])
        options = search.neighbors((tuple(parent["members"]), parent["leader"]), rows, 1)
        assert (tuple(row["members"]), row["leader"]) == options[row["neighbor_index"]]
    assert result["selected_score"] < result["evaluation_log"][0]["score"]
    assert search.audit_trace(result, rows, active)["valid"]


def test_domain_respecting_block_can_cross_two_change_barrier_unreachable_by_one_step_descent():
    active, rows = fixture()
    donor = (("n04", "n05", "n06", "n07"), "n04")
    recipient = (active.members, active.leader)
    block = search._transfer(recipient, donor, rows, 1, 2)
    assert len(set(block[0])-set(recipient[0])) == 2
    assert block not in search.neighbors(recipient, rows, 1)
    assert search.feasible(*block, rows, 4, 1)
    # This is a reachability test, not a reported research performance result.
    target = set(block[0])
    objective = lambda m,l: 0. if set(m) == target else 10. if m == active.members else 20.
    assert all(objective(*n) >= objective(*recipient) for n in search.neighbors(recipient, rows, 1))
    assert objective(*block) < objective(*recipient)


def test_objective_exceptions_and_nonfinite_returns_remain_paid_and_never_selected():
    active, rows = fixture()
    calls = []
    def objective(members, leader):
        calls.append(True)
        if len(calls)%3 == 1:
            raise RuntimeError("deliberate test failure")
        return float("nan") if len(calls)%3 == 2 else 10.
    result = search.optimize(objective, rows, active, budget=40, seed=48)
    assert len(calls) == 40 and result["failed_objective_calls"] == 27
    assert result["selected_call_id"] == 2
    assert all(r["score"] is None for r in result["evaluation_log"] if not r["objective_ok"])
    assert search.audit_trace(result, rows, active)["valid"]
    failed = search.optimize(lambda m,l: float("inf"), rows, active, budget=40, seed=48)
    assert failed["selected"] is None and failed["candidate"] is None
    assert failed["failed_objective_calls"] == 40
    assert search.audit_trace(failed, rows, active)["valid"]


def test_duplicate_fitness_is_not_memoized():
    active, rows = fixture()
    calls = []
    def changing(members, leader):
        calls.append((members, leader))
        return float(len(calls))
    result = search.optimize(changing, rows, active, budget=40, seed=38)
    assert len(calls) == 40 and result["duplicates"] > 0
    assert [r["score"] for r in result["evaluation_log"]] == list(range(1,41))
    assert result["selected_call_id"] == 0
    assert search.audit_trace(result, rows, active)["valid"]


@pytest.mark.parametrize("method", search.METHODS)
def test_empty_cpu_prefix_does_not_invent_unpaid_warm_score(method):
    active, rows = fixture()
    calls = []
    result = search.optimize(lambda m,l: calls.append(True) or 1., rows, active,
        budget=40, seed=37, method=method, cpu_limit_ms=1e-12)
    assert calls == [] and result["evaluations"] == 0
    assert result["selected"] is None and result["cpu_boundary_stop"]
    assert result["cpu_overshoot_ms"] > 0
    assert search.audit_trace(result, rows, active)["valid"]


def test_retain_cannot_propose_unavailable_incumbent_and_repair_is_paid_for_other_methods():
    active, rows = fixture()
    rows["n00"]["available"] = False
    retained = search.optimize(lambda m,l: 1., rows, active, budget=40, seed=3, method="retain")
    assert retained["evaluations"] == 0 and retained["reason"] == "retention_ineligible"
    repaired = search.optimize(lambda m,l: 1., rows, active, budget=40, seed=3, method="greedy")
    assert repaired["evaluation_log"][0]["operator"] == "feasible_repair"
    assert repaired["candidate"] is not None
    assert Configuration.from_dict(repaired["candidate"]).previous == active.digest
    assert search.audit_trace(repaired, rows, active)["valid"]
    for row in rows.values():
        row["available"] = False
    unavailable = search.optimize(lambda m,l: 1., rows, active, budget=40, seed=3)
    assert unavailable["evaluations"] == 0 and unavailable["reason"] == "no_feasible_available_committee"


def test_algorithm_trace_is_deterministic_except_timing_fields():
    active, rows = fixture()
    objective = lambda m,l: sum(int(n[1:]) for n in m)
    first = search.optimize(objective, rows, active, budget=120, seed=77)
    second = search.optimize(objective, rows, active, budget=120, seed=77)
    for run in (first, second):
        for key in ("cpu_ms", "wall_ms", "objective_cpu_ms"):
            run.pop(key)
        for row in run["evaluation_log"]:
            row.pop("objective_cpu_ms")
    assert first == second


@pytest.mark.parametrize("tamper", ["donor_family", "recipient_family", "donated_nodes", "duplicate", "best", "family_update", "honing"])
def test_independent_structural_audit_rejects_false_attribution_and_endpoint(tamper):
    active, rows = fixture()
    result = search.optimize(lambda m,l: 100., rows, active, budget=120, seed=817)
    donor = next(r for r in result["evaluation_log"] if r["operator"] == "family_block_relink" and r["donated_nodes"])
    if tamper == "donor_family":
        donor["donor_family_id"] = 99
    elif tamper == "recipient_family":
        donor["family_id"] = 99
    elif tamper == "donated_nodes":
        donor["donated_nodes"] = ["fictional"]
    elif tamper == "duplicate":
        donor["duplicate_of_call_id"] = 0
    elif tamper == "best":
        result["selected_call_id"] = 7
    elif tamper == "family_update":
        donor["family_center_replaced"] = True
        donor["family_update_reason"] = "strict_objective_improvement"
    else:
        row = next(r for r in result["evaluation_log"] if r["operator"] == "directed_honing")
        row["neighbor_index"] = row["neighborhood_size"]
    with pytest.raises(ProtocolRejected):
        search.audit_trace(result, rows, active)


@pytest.mark.parametrize("kwargs", [dict(budget=True), dict(seed=True), dict(domain_cap=0), dict(family_count=-1),
    dict(method="imaginary"), dict(cpu_limit_ms=float("nan"))])
def test_invalid_controls_are_rejected_before_objective(kwargs):
    active, rows = fixture()
    controls = dict(budget=40, seed=1, **{k:v for k,v in kwargs.items() if k not in ("budget", "seed")})
    controls.update({k:v for k,v in kwargs.items() if k in ("budget", "seed")})
    with pytest.raises(ProtocolRejected):
        search.optimize(lambda m,l: pytest.fail("must not call objective"), rows, active, **controls)
