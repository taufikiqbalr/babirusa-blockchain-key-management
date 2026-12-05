"""Feasible geometry and lazy proposal contracts; no performance benchmark."""
from copy import deepcopy
from itertools import combinations
import types

import pytest

from abobft.common import ProtocolRejected
from abobft.stage5c.search import feasible, neighbors
from abobft.stage6d.search import cooperative_candidates as old_donation
from abobft.stage6t import operators


def public_rows(size=8, domains=4):
    return {f"v{index:03d}": dict(node=f"v{index:03d}", domain=index % domains,
        available=True, rtt_ms=float(index + 1), failure_rate=0.0)
        for index in range(size)}


def reference(recipient, rows, cap, donor=None):
    """Enumerate the complete tiny feasible space independently of generators."""
    own = set(recipient[0])
    local = set(neighbors(recipient, rows, cap))
    result = set()
    for members in combinations(sorted(rows), len(recipient[0])):
        added, removed = set(members) - own, own - set(members)
        if not 1 <= len(added) <= 2 or len(removed) != len(added):
            continue
        if donor is not None and (not added <= set(donor[0]) - own
                                  or not removed <= own - set(donor[0])):
            continue
        for leader in members:
            choice = members, leader
            if (choice not in (recipient, donor) and choice not in local
                    and feasible(*choice, rows, len(recipient[0]), cap)):
                result.add(choice)
    return result


@pytest.mark.parametrize("leader", ["v000", "v001", "v002"])
def test_exact_local_predicate_matches_shared_neighborhood(leader):
    rows = public_rows(6, domains=2)
    recipient = (("v000", "v001", "v002"), leader)
    expected = set(neighbors(recipient, rows, 3))
    for members in combinations(sorted(rows), 3):
        for next_leader in members:
            candidate = members, next_leader
            assert operators.is_local_neighbor(recipient, candidate) == (candidate in expected)


@pytest.mark.parametrize("candidate,expected", [
    ((("a", "b", "c"), "a"), False),
    ((("a", "b", "c"), "c"), True),
    ((("a", "b", "d"), "a"), True),
    ((("b", "c", "d"), "d"), True),
    ((("b", "c", "d"), "b"), False),
    ((("a", "b", "d"), "b"), False),
    ((("a", "d", "e"), "a"), False),
    ((("c", "b", "a"), "a"), False),
    ((("a", "a", "b"), "a"), False),
    ((("a", "b"), "a"), False),
    ((("a", "b", "c"), "missing"), False),
    (None, False)])
def test_local_predicate_handles_forced_leader_and_malformed_choices(candidate, expected):
    assert operators.is_local_neighbor((("a", "b", "c"), "a"), candidate) is expected
    assert not operators.is_local_neighbor(None, candidate)


def test_old_donation_redundancy_fixture_and_new_leader_alternatives():
    rows = {node:dict(node=node, domain=node[0], available=True, rtt_ms=float(i), failure_rate=0.0)
            for i, node in enumerate(("a0", "a1", "b0", "b1", "c0", "d0"))}
    recipient = (("a0", "b0", "c0", "d0"), "a0")
    donor = (("a1", "b1", "c0", "d0"), "a1")
    redundant = (("a1", "b0", "c0", "d0"), "a1")
    old = old_donation(recipient, donor, rows, 1)
    assert redundant in old and redundant in neighbors(recipient, rows, 1)
    assert old and all(operators.is_local_neighbor(recipient, candidate) for candidate in old)
    new = list(operators.cooperative_candidates(recipient, donor, rows, 1))
    assert redundant not in new
    assert (("a1", "b0", "c0", "d0"), "b0") in new
    assert (("a1", "b1", "c0", "d0"), "c0") in new
    assert donor not in new
    assert set(new) == reference(recipient, rows, 1, donor)


@pytest.mark.parametrize("size,domains,members,donor_members,cap", [
    (8, 4, (0,1,2,3), (4,5,6,7), 1),
    (7, 2, (0,1,2), (3,4,5), 2),
    (6, 1, (0,1), (2,3), 2),
    (5, 5, (0,1,2), (1,2,3), 1)])
def test_complete_small_space_coverage_constraints_and_uniqueness(size, domains, members, donor_members, cap):
    rows = public_rows(size, domains)
    recipient = tuple(f"v{i:03d}" for i in members), f"v{members[0]:03d}"
    donor = tuple(f"v{i:03d}" for i in donor_members), f"v{donor_members[0]:03d}"
    donated = list(operators.cooperative_candidates(recipient, donor, rows, cap))
    generic = list(operators.generic_coupled_candidates(recipient, rows, cap))
    assert len(donated) == len(set(donated))
    assert len(generic) == len(set(generic))
    assert set(donated) == reference(recipient, rows, cap, donor)
    assert set(generic) == reference(recipient, rows, cap)
    assert set(donated) <= set(generic)
    for candidate in donated:
        assert feasible(*candidate, rows, len(members), cap)
        assert not operators.is_local_neighbor(recipient, candidate)
        assert set(candidate[0]) - set(recipient[0]) <= set(donor[0]) - set(recipient[0])


def test_availability_is_shared_with_generic_control():
    rows = public_rows(7, domains=2)
    rows["v006"]["available"] = False
    recipient = (("v000", "v001", "v002"), "v000")
    actual = list(operators.generic_coupled_candidates(recipient, rows, 2))
    assert actual and all("v006" not in choice[0] for choice in actual)
    assert set(actual) == reference(recipient, rows, 2)


def test_transparent_public_rank_order_and_canonical_ties():
    rows = public_rows(8, domains=1)
    recipient = (("v000", "v001", "v002"), "v000")
    donor = (("v003", "v004", "v005"), "v003")
    rows["v003"]["failure_rate"] = 1.0  # rank, not node name, orders incoming genes.
    actual = list(operators.cooperative_candidates(recipient, donor, rows, 3))
    assert actual[0] == (("v000", "v001", "v004"), "v001")
    assert actual[1] == (("v000", "v001", "v004"), "v004")
    # Neither source map order nor list/mapping input representation matters.
    reversed_rows = dict(reversed(list(rows.items())))
    assert actual == list(operators.cooperative_candidates(recipient, donor, reversed_rows, 3))
    assert actual == list(operators.cooperative_candidates(recipient, donor, list(rows.values()), 3))


@pytest.mark.parametrize("generic", [False, True])
def test_parent_and_public_rows_unchanged_through_lazy_and_complete_iteration(generic):
    rows = public_rows(8)
    recipient = [["v000", "v001", "v002", "v003"], "v000"]
    donor = [["v004", "v005", "v006", "v007"], "v004"]
    before = deepcopy((recipient, donor, rows))
    stream = (operators.generic_coupled_candidates(recipient, rows, 1) if generic
              else operators.cooperative_candidates(recipient, donor, rows, 1))
    assert isinstance(stream, types.GeneratorType) and iter(stream) is stream
    next(stream)
    assert (recipient, donor, rows) == before
    list(stream)
    assert (recipient, donor, rows) == before


@pytest.mark.parametrize("generic", [False, True])
def test_large_space_first_proposal_does_not_enumerate_combinatorial_pool(monkeypatch, generic):
    rows = public_rows(2000, domains=1)
    recipient = (tuple(f"v{i:03d}" for i in range(8)), "v000")
    donor = (tuple(f"v{i:03d}" for i in range(8,16)), "v008")
    calls = []
    ordinary = operators.feasible
    def bounded(*args):
        calls.append(args[:2])
        assert len(calls) <= 32, "eager full-pool generation before the first yield"
        return ordinary(*args)
    monkeypatch.setattr(operators, "feasible", bounded)
    stream = (operators.generic_coupled_candidates(recipient, rows, 8) if generic
              else operators.cooperative_candidates(recipient, donor, rows, 8))
    assert calls == []  # Even public context setup waits for iterator advancement.
    first = next(stream)
    assert not operators.is_local_neighbor(recipient, first)
    assert len(calls) <= 4
    stream.close()


def test_no_objective_or_score_access():
    class ForbiddenScore:
        def __call__(self, *_args):
            raise AssertionError("objective accessed")
        def __lt__(self, _other):
            raise AssertionError("fitness compared")
        def __float__(self):
            raise AssertionError("fitness converted")
    rows = public_rows(8)
    for row in rows.values():
        row["score"] = ForbiddenScore()
        row["objective"] = ForbiddenScore()
    recipient = (("v000", "v001", "v002", "v003"), "v000")
    donor = (("v004", "v005", "v006", "v007"), "v004")
    assert list(operators.cooperative_candidates(recipient, donor, rows, 1))
    assert list(operators.generic_coupled_candidates(recipient, rows, 1))


@pytest.mark.parametrize("generic", [False, True])
@pytest.mark.parametrize("cap", [0, -1, True, 1.0, None])
def test_invalid_caps_reject_before_any_proposal(generic, cap):
    rows = public_rows(8)
    recipient = (("v000", "v001", "v002", "v003"), "v000")
    donor = (("v004", "v005", "v006", "v007"), "v004")
    with pytest.raises(ProtocolRejected, match="domain cap"):
        list(operators.generic_coupled_candidates(recipient, rows, cap) if generic
             else operators.cooperative_candidates(recipient, donor, rows, cap))


@pytest.mark.parametrize("mutation", ["unsorted", "duplicate", "leader", "unavailable", "size"])
def test_noncanonical_or_infeasible_parents_reject(mutation):
    rows = public_rows(8)
    recipient = (("v000", "v001", "v002", "v003"), "v000")
    donor = (("v004", "v005", "v006", "v007"), "v004")
    if mutation == "unsorted":
        donor = (("v005", "v004", "v006", "v007"), "v004")
    elif mutation == "duplicate":
        donor = (("v004", "v004", "v006", "v007"), "v004")
    elif mutation == "leader":
        donor = (donor[0], "v000")
    elif mutation == "unavailable":
        rows["v004"]["available"] = False
    else:
        donor = (("v004", "v005", "v006"), "v004")
    with pytest.raises(ProtocolRejected):
        list(operators.cooperative_candidates(recipient, donor, rows, 1))


def test_empty_legal_spaces_terminate_without_resampling():
    rows = public_rows(2, domains=1)
    recipient = (("v000",), "v000")
    donor = (("v001",), "v001")
    assert list(operators.cooperative_candidates(recipient, donor, rows, 1)) == []
    assert list(operators.generic_coupled_candidates(recipient, rows, 1)) == []
    rows = public_rows(4)
    recipient = (tuple(sorted(rows)), "v000")
    assert list(operators.cooperative_candidates(recipient, recipient, rows, 1)) == []
    assert list(operators.generic_coupled_candidates(recipient, rows, 1)) == []


def test_missing_donor_cannot_turn_cooperation_into_generic_search():
    rows = public_rows(8)
    recipient = (("v000", "v001", "v002", "v003"), "v000")
    with pytest.raises(ProtocolRejected, match="donor parent"):
        list(operators.cooperative_candidates(recipient, None, rows, 1))
