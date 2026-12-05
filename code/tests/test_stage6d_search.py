"""Mechanism and paid-accounting contracts, not performance benchmarks."""
from copy import deepcopy
import math

import pytest

from abobft.common import Configuration, ProtocolRejected
from abobft.stage5c import search as old
from abobft.stage6d import search


def context():
    rows = [dict(node=f"v{i}", domain=i % 4, available=True,
        rtt_ms=float(i + 1), failure_rate=0.0) for i in range(8)]
    active = Configuration("local", 0, ("v0", "v1", "v2", "v3"), "v0", "")
    return rows, active


def geometry(result):
    return [(r["members"], r["leader"], r["score"], r["operator"])
        for r in result["evaluation_log"]]


@pytest.mark.parametrize("kind", ["constant", "nonlinear", "failed", "descending"])
@pytest.mark.parametrize("budget", [1, 5, 17, 80])
def test_new_arms_preserve_exact_local_paid_prefix(kind, budget):
    rows, active = context()
    def make_objective():
        calls = []
        def objective(members, leader):
            calls.append((members, leader))
            if kind == "failed" and leader == "v0":
                raise ValueError("explicit failed objective")
            if kind == "constant":
                return 1.0
            if kind == "descending":
                return -float(len(calls))
            return sum(int(n[1:]) ** 2 for n in members) + (int(leader[1:]) - 3) ** 2
        return objective, calls
    baseline_objective, baseline_calls = make_objective()
    baseline = old.optimize(baseline_objective, rows, active, budget=budget, seed=11,
        method="local")
    for method in search.NEW_METHODS:
        objective, calls = make_objective()
        result = search.optimize(objective, rows, active, budget=budget, seed=11, method=method)
        assert geometry(result)[:len(baseline_calls)] == geometry(baseline)
        assert calls[:len(baseline_calls)] == baseline_calls
        assert len(calls) == result["evaluations"] <= budget
        assert search.audit_trace(result, rows, active)["valid"]


@pytest.mark.parametrize("method", search.METHODS)
def test_all_controls_are_passive_feasible_and_count_every_call(method):
    rows, active = context()
    calls = []
    def objective(members, leader):
        calls.append((members, leader))
        return sum(int(n[1:]) for n in members) + int(leader[1:])
    result = search.optimize(objective, rows, active, budget=180, seed=7, method=method)
    assert result["evaluations"] == len(calls)
    assert result["installed"] is False
    assert active.epoch == 0
    assert search.audit_trace(result, rows, active)["valid"]
    assert all(search.feasible(members, leader, {r["node"]: r for r in rows}, 4, 1)
        for members, leader in calls)
    if method not in ("retain", "greedy", "local"):
        assert len(calls) == 180
    if method in ("no_donation", "multi_start_local"):
        assert all(r["donor_family_id"] is None for r in result["evaluation_log"])


def test_simultaneous_family_donation_crosses_a_constructed_two_change_valley():
    rows, active = context()
    public = {r["node"]: r for r in rows}
    recipient = (active.members, "v2")
    donor = (("v4", "v5", "v6", "v7"), "v6")
    target = (("v2", "v3", "v4", "v5"), "v2")
    def objective(choice):
        return -1.0 if choice == target else 0.0 if choice == recipient else 1.0
    assert all(objective(c) >= objective(recipient) for c in search.neighbors(recipient, public, 1))
    options = search.cooperative_candidates(recipient, donor, public, 1)
    assert target in options
    assert min(map(objective, options)) < objective(recipient)
    assert all(c not in (recipient, donor) for c in options)
    # A mechanism fixture establishes a possible move, not empirical superiority.
    for members, leader in options:
        imported = set(members)-set(recipient[0])
        assert imported and imported <= set(donor[0])
        assert len(imported) + (leader != recipient[1]) >= 2


def test_member_and_leader_are_coordinated_when_only_one_donor_member_differs():
    rows, active = context()
    public = {r["node"]: r for r in rows}
    recipient = (active.members, "v0")
    donor = (("v1", "v2", "v3", "v4"), "v4")
    # Full donor endpoints are not reassessed as supposedly novel offspring.
    assert search.cooperative_candidates(recipient, donor, public, 1) == []
    donor = (("v1", "v2", "v3", "v4"), "v2")
    assert search.cooperative_candidates(recipient, donor, public, 1) == []
    donor = (("v2", "v3", "v4", "v5"), "v2")
    options = search.cooperative_candidates(recipient, donor, public, 1)
    assert (("v1", "v2", "v3", "v4"), "v2") in options


def test_family_donation_trace_and_corruption_are_independently_checked():
    rows, active = context()
    result = search.optimize(lambda members, leader: 0.0, rows, active,
        budget=220, seed=7)
    rows_with_donation = [r for r in result["evaluation_log"]
        if r["operator"] == "complementary_family_donation"]
    assert rows_with_donation
    assert search.audit_trace(result, rows, active)["complementary_donation_calls"] == len(rows_with_donation)
    for field, value in (("proposal_index", 999), ("proposal_count", 0),
            ("donated_nodes", ["invented"]), ("donor_family_id", 999),
            ("selection_rule", "free_hidden_lookahead"), ("variation_uses_donor", False)):
        forged = deepcopy(result)
        forged["evaluation_log"][rows_with_donation[0]["call_id"]][field] = value
        with pytest.raises(ProtocolRejected):
            search.audit_trace(forged, rows, active)
    forged = deepcopy(result)
    row = forged["evaluation_log"][rows_with_donation[0]["call_id"]]
    row["operator"] = "invented"
    forged["operator_counts"]["complementary_family_donation"] -= 1
    forged["operator_counts"]["invented"] = 1
    with pytest.raises(ProtocolRejected):
        search.audit_trace(forged, rows, active)


def test_failed_nonfinite_and_repeated_calls_remain_paid():
    rows, active = context()
    calls = 0
    def objective(members, leader):
        nonlocal calls
        calls += 1
        if calls % 3 == 1:
            raise RuntimeError("test failure")
        return math.nan if calls % 3 == 2 else 1.0
    result = search.optimize(objective, rows, active, budget=100, seed=7)
    assert result["evaluations"] == calls == 100
    assert result["failed_objective_calls"] == 67
    assert result["duplicates"] > 0
    assert search.audit_trace(result, rows, active)["valid"]


def test_cpu_expired_before_first_call_has_no_unpaid_endpoint(monkeypatch):
    rows, active = context()
    ticks = iter([0.0] + [1.0]*100)
    monkeypatch.setattr(search, "process_time", lambda: next(ticks))
    calls = []
    result = search.optimize(lambda *args: calls.append(args) or 1.0, rows, active,
        budget=100, seed=7, cpu_limit_ms=.01)
    assert not calls
    assert result["selected"] is None
    assert result["evaluations"] == 0
    assert result["cpu_boundary_stop"] is True
    assert search.audit_trace(result, rows, active)["valid"]


def test_multistart_uses_paid_restarts_instead_of_stopping_after_first_basin():
    rows, active = context()
    result = search.optimize(lambda *args: 1.0, rows, active, budget=200,
        seed=7, method="multi_start_local")
    assert result["evaluations"] == 200
    restarts = [r for r in result["evaluation_log"] if r.get("restart")]
    assert restarts
    assert all(r["operator"] == "independent_scout" and not r["parent_call_ids"] for r in restarts)
    assert all(r["donor_family_id"] is None for r in result["evaluation_log"])
    assert search.audit_trace(result, rows, active)["valid"]


@pytest.mark.parametrize("parameter,value", [("budget", True), ("budget", 0),
    ("domain_cap", 0), ("family_count", 0), ("cpu_limit_ms", float("inf")),
    ("seed", True), ("method", "invented")])
def test_invalid_controls_rejected(parameter, value):
    rows, active = context()
    arguments = dict(budget=40, seed=7)
    arguments[parameter] = value
    with pytest.raises(ProtocolRejected):
        search.optimize(lambda *args: 1.0, rows, active, **arguments)
