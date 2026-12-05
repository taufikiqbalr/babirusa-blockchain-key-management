"""Closed-form and input contracts for a synthetic proxy, not BFT evidence."""
from copy import deepcopy
import itertools
import math
import random

import pytest

from abobft.common import Configuration, ProtocolRejected
from abobft.stage6t import model


def small_case(matrix=None, failures=(0., 0., 0., 0.)):
    nodes = ["a", "b", "c", "d"]
    rows = [dict(node=node, domain=i, available=True, rtt_ms=10.,
        failure_rate=failures[i]) for i, node in enumerate(nodes)]
    matrix = matrix or {source: {target: 0. if source == target else 5.
        for target in nodes} for source in nodes}
    return dict(rows=rows, snapshot=dict(nodes=deepcopy(rows), latency_ms=deepcopy(matrix)),
        active=Configuration("manual", 0, tuple(nodes), "a", "").to_dict(),
        policy=dict(domain_cap=1), model=deepcopy(model._MODEL))


def set_failures(case, failures):
    for rows in (case["rows"], case["snapshot"]["nodes"]):
        for row, failure in zip(rows, failures):
            row["failure_rate"] = failure


def test_uniform_network_has_four_one_way_delays_to_quorum_visibility():
    case = small_case()
    report = model.evaluate(case, ("a", "b", "c", "d"), "a")
    assert report["all_up_timeline"] == dict(
        proposal_arrival_ms=dict(a=0., b=5., c=5., d=5.),
        prepared_ms=dict(a=10., b=10., c=10., d=10.),
        committed_ms=dict(a=15., b=15., c=15., d=15.),
        stable_order_ms=dict(a=20., b=20., c=20., d=20.),
        quorum_visibility_ms=20.)
    assert report["quorum"] == 3
    assert report["quorum_success_probability"] == 1.
    assert report["successful_subsets"] == 1
    assert report["amortized_handover_ms"] == 0.
    assert model.score(case, ("a", "b", "c", "d"), "a") == 20.


def test_manual_directed_network_uses_source_to_destination_delays():
    matrix = dict(a=dict(a=0., b=1., c=2., d=3.),
                  b=dict(a=4., b=0., c=5., d=6.),
                  c=dict(a=7., b=8., c=0., d=9.),
                  d=dict(a=10., b=11., c=12., d=0.))
    case = small_case(matrix)
    report = model.evaluate(case, ("a", "b", "c", "d"), "a")
    trace = report["all_up_timeline"]
    assert trace["prepared_ms"] == dict(a=9., b=10., c=6., d=7.)
    assert trace["committed_ms"] == dict(a=14., b=14., c=15., d=15.)
    assert trace["stable_order_ms"] == dict(a=22., b=23., c=19., d=20.)
    assert trace["quorum_visibility_ms"] == 22.
    # Leader changes affect the actual quorum path, beyond the common 5/8 cost.
    assert model.score(case, ("a", "b", "c", "d"), "b") == 25. + 5. / 8.


def test_failure_probability_matches_manual_binomial_and_retry_expression():
    failure = .25
    case = small_case(failures=(failure,) * 4)
    probability = (1. - failure) ** 3 * (1. + 2. * failure)
    report = model.evaluate(case, ("a", "b", "c", "d"), "a")
    assert probability == .6328125
    assert report["quorum_success_probability"] == probability
    assert report["successful_subsets"] == 4
    assert report["positive_leader_up_subsets"] == 8
    assert report["conditional_success_visibility_ms"] == 20.
    assert report["score_ms"] == pytest.approx(20. + (1. - probability) * 100. / probability)


@pytest.mark.parametrize("failures,leader,q", [
    ((.1, .2, .3, .4), 0, 3), ((0., 1., .5, .25), 2, 2),
    ((1., 0., 0., 0.), 0, 3), ((.1, .2, .3, .4), 3, 4)])
def test_poisson_binomial_matches_independent_direct_subset_sum(failures, leader, q):
    expected = 0.
    for bits in itertools.product((False, True), repeat=len(failures)):
        if not bits[leader] or sum(bits) < q:
            continue
        weight = math.prod((1. - failure) if alive else failure
                           for alive, failure in zip(bits, failures))
        expected += weight
    assert model.quorum_success_probability(failures, leader, q) == pytest.approx(expected)


@pytest.mark.parametrize("failures", [(1., 0., 0., 0.), (0., 1., 1., 0.)])
def test_unavailable_model_quorum_gets_explicit_finite_cap_not_progress(failures):
    report = model.evaluate(small_case(failures=failures), ("a", "b", "c", "d"), "a")
    assert report["quorum_success_probability"] == 0.
    assert report["successful_subsets"] == 0
    assert report["conditional_success_visibility_ms"] is None
    assert report["success_floor_applied"] is True
    assert report["score_ms"] == 100. / 1e-6
    assert "not measured service" in report["scope"]


def test_one_failed_nonleader_retains_model_quorum_three():
    report = model.evaluate(small_case(failures=(0., 1., 0., 0.)),
        ("a", "b", "c", "d"), "a")
    assert report["quorum_success_probability"] == 1.
    assert report["score_ms"] == 20.
    assert report["quorum"] == 3


@pytest.mark.parametrize("profile", model.PROFILES)
def test_profile_is_deterministic_fresh_public_and_has_exactly_1024_states(profile):
    state = random.getstate()
    first = model.make_case(profile, 2026142001)
    assert random.getstate() == state
    second = model.make_case(profile, 2026142001)
    assert first == second and first is not second
    assert first["snapshot"] is not second["snapshot"]
    assert first["snapshot"]["nodes"] is not first["rows"]
    assert first["reference_state_count"] == 1024
    active = Configuration.from_dict(first["active"])
    assert len(active.members) == 4 and active.quorum == 3
    domains = [[row["node"] for row in first["rows"] if row["domain"] == domain]
               for domain in range(4)]
    assert all(len(group) == 4 for group in domains)
    assert sum(len(members) for members in itertools.product(*domains)) == 1024
    assert math.isfinite(model.score(first, active.members, active.leader))
    assert first["scope"] == model.SCOPE


@pytest.mark.parametrize("profile", ["geometric", "clustered"])
def test_symmetric_profile_is_symmetric(profile):
    case = model.make_case(profile, 12)
    matrix = case["snapshot"]["latency_ms"]
    assert all(matrix[a][b] == matrix[b][a] for a in matrix for b in matrix)


def test_directed_profile_retains_asymmetry_and_member_leader_interaction():
    case = model.make_case("directed", 2026142001)
    matrix = case["snapshot"]["latency_ms"]
    assert any(matrix[a][b] != matrix[b][a] for a in matrix for b in matrix)
    first = ("v00", "v04", "v08", "v12")
    second = ("v00", "v04", "v09", "v13")
    effect_a = model.score(case, first, "v00") - model.score(case, first, "v04")
    effect_b = model.score(case, second, "v00") - model.score(case, second, "v04")
    assert not math.isclose(effect_a, effect_b, abs_tol=1e-8)


def test_replacement_penalty_is_symmetric_and_amortized():
    case = model.make_case("uniform", 7)
    candidate = ("v01", "v04", "v08", "v12")
    forward = model.evaluate(case, candidate, "v01")
    reverse_case = deepcopy(case)
    reverse_case["active"] = Configuration("topology", 0, candidate, "v01", "").to_dict()
    reverse = model.evaluate(reverse_case, ("v00", "v04", "v08", "v12"), "v00")
    assert forward["replacement_count"] == reverse["replacement_count"] == 1
    assert forward["amortized_handover_ms"] == reverse["amortized_handover_ms"] == 7. / 8.
    assert forward["score_ms"] == reverse["score_ms"] == 20. + 7. / 8.


def test_scoring_does_not_mutate_or_store_results_in_public_case():
    case = model.make_case("clustered", 99)
    before = deepcopy(case)
    one = model.score(case, ("v00", "v04", "v08", "v12"), "v00")
    model.score(case, ("v01", "v05", "v09", "v13"), "v09")
    assert model.score(case, ("v00", "v04", "v08", "v12"), "v00") == one
    assert case == before
    assert not any("cache" in key or "score" in key for key in case)


def test_historical_case_is_rejected_without_mutation_or_forecast_replacement():
    from abobft.stage5.benchmarks import make_case
    old = make_case("reference_degraded_8_n4", 17)
    before = deepcopy(old)
    active = Configuration.from_dict(old["active"])
    with pytest.raises(ProtocolRejected):
        model.score(old, active.members, active.leader)
    assert old == before


@pytest.mark.parametrize("members,leader", [
    (("a", "b", "c"), "a"), (("a", "a", "c", "d"), "a"),
    (("b", "a", "c", "d"), "a"), (("a", "b", "c", "z"), "a"),
    (("a", "b", "c", "d"), "z")])
def test_infeasible_or_noncanonical_choices_rejected(members, leader):
    with pytest.raises(ProtocolRejected):
        model.score(small_case(), members, leader)


@pytest.mark.parametrize("mutation", ["domain", "unavailable", "nan", "missing_link",
    "self_delay", "zero_peer", "failure", "row_mismatch", "bad_floor", "bad_schema"])
def test_malformed_public_context_rejected(mutation):
    case = small_case()
    if mutation == "domain":
        case["rows"][1]["domain"] = case["snapshot"]["nodes"][1]["domain"] = 0
    elif mutation == "unavailable":
        case["rows"][1]["available"] = case["snapshot"]["nodes"][1]["available"] = False
    elif mutation == "nan":
        case["snapshot"]["latency_ms"]["a"]["b"] = float("nan")
    elif mutation == "missing_link":
        del case["snapshot"]["latency_ms"]["a"]["b"]
    elif mutation == "self_delay":
        case["snapshot"]["latency_ms"]["a"]["a"] = 1.
    elif mutation == "zero_peer":
        case["snapshot"]["latency_ms"]["a"]["b"] = 0.
    elif mutation == "failure":
        set_failures(case, (0., 1.1, 0., 0.))
    elif mutation == "row_mismatch":
        case["rows"][0]["rtt_ms"] = 20.
    elif mutation == "bad_floor":
        case["model"]["success_floor"] = 0.
    else:
        case["model"]["schema"] = "other"
    before = deepcopy(case)
    with pytest.raises(ProtocolRejected):
        model.score(case, ("a", "b", "c", "d"), "a")
    if mutation != "nan":
        assert case == before


@pytest.mark.parametrize("profile,seed", [("unknown", 1), ("uniform", True), ("directed", 1.2)])
def test_bad_generators_rejected(profile, seed):
    with pytest.raises(ProtocolRejected):
        model.make_case(profile, seed)


@pytest.mark.parametrize("value", [True, float("inf"), 10 ** 10000],
    ids=["boolean", "infinite", "unrepresentable_integer"])
def test_invalid_numeric_types_and_unrepresentable_values_rejected(value):
    case = small_case()
    case["snapshot"]["latency_ms"]["a"]["b"] = value
    with pytest.raises(ProtocolRejected):
        model.score(case, ("a", "b", "c", "d"), "a")


def test_round_model_metadata_cannot_claim_different_timing_semantics():
    case = small_case()
    case["model"]["quorum_rounds"] = "single_round"
    with pytest.raises(ProtocolRejected):
        model.score(case, ("a", "b", "c", "d"), "a")


def test_generated_profiles_share_predeclared_objective_constants():
    constants = [model.make_case(profile, 7)["model"] for profile in model.PROFILES]
    assert all(value == constants[0] for value in constants)
