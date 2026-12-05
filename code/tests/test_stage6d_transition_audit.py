"""Paid arbitrary feasible committees still need genuine epoch certificates."""
from copy import deepcopy
import json
from pathlib import Path
import sqlite3

import pytest

from abobft.common import (Configuration, ProtocolRejected, fixture_certificate,
                           fixture_keys, public_registry)
from abobft.epoch import EpochMachine
from abobft.stage6.measurements import _certified_transition
from abobft.stage6d.assessment import assess_snapshot
from abobft.stage6d.transition_audit import audit_transition
from test_stage6_measurements import _case, _signed_transition
from test_stage6d_service import context


def selector_transition(directory, *, damage=None):
    case = _case(directory, "switch")
    active, snapshot = context()
    fastest = {0: 1.3, 2: 1.2, 5: 1.1, 7: 1.0}
    for round_ in snapshot["rounds"]:
        for row in round_["nodes"]:
            row["rtt_ms"] = fastest.get(int(row["node"][-2:]), 1000.0)
    assessment = assess_snapshot(snapshot, active, method="greedy", budget=40,
                                 seed=2026124801, at_ms=1700, max_age_ms=1000)
    candidate = Configuration.from_dict(assessment["candidate"])
    assert candidate.members == tuple(f"global-0/v{i:02}" for i in (0, 2, 5, 7))
    assert candidate.leader == "global-0/v07"
    case.update(arm="greedy", selector_assessments=[assessment], public_samples=[snapshot],
                decision_feature_at_ms=1700)
    case["prespecified_item"].update(scenario="selector_diagnostic", arm="greedy",
        selector_method="greedy", selector_budget=40, selector_seed=2026124801)
    keys = fixture_keys(tuple(f"global-0/v{i:02}" for i in range(8)), 2026124802)
    registry = public_registry(keys)
    machine = EpochMachine(active, registry, {})
    identity = "7" * 64
    actual_candidate = candidate
    if damage == "foreign_paid_choice":
        actual_candidate = Configuration(active.chain, 1,
            tuple(f"global-0/v{i:02}" for i in (0, 1, 6, 7)), "global-0/v06", active.digest)
    prepare = fixture_certificate("ORDER", machine.order_content(dict(type="PREPARE",
        candidate=actual_candidate.to_dict(), transition_id=identity)), active, keys)
    machine.apply_order(prepare)
    body = machine.ready_content()
    if damage == "wrong_ready_transition":
        body["transition_id"] = "8" * 64
    elif damage == "wrong_ready_prepare":
        body["prepare"] = "9" * 64
    ready = fixture_certificate("READY", body, actual_candidate, keys).to_dict()
    if damage == "forged_ready":
        ready["signatures"][0]["signature"] = "00" * 64
    authority = actual_candidate if damage == "wrong_outer_authority" else active
    activation_body = dict(sequence=2, previous=prepare.digest,
        command=dict(type="ACTIVATE", transition_id=identity, ready=ready))
    if damage == "sequence_gap":
        activation_body["sequence"] = 3
    elif damage == "wrong_previous":
        activation_body["previous"] = "a" * 64
    activate = fixture_certificate("ORDER", activation_body, authority, keys)
    history = [prepare.to_dict(), activate.to_dict()]
    if damage == "unsigned_prepare":
        history[0]["signatures"] = []
    elif damage == "unsigned_activate":
        history[1]["signatures"] = []
    elif damage == "missing_prepare":
        history = history[1:]
    case["prescribed_transitions"] = [dict(active=active.to_dict(),
        candidate=actual_candidate.to_dict(), transition_id=identity, started_ms=103100,
        prepare_submitted_ms=103100, activate_observed_ms=104000)]
    case["public_registry"] = registry
    node = directory / "global-0_v01"
    node.mkdir()
    with sqlite3.connect(node / "replica.sqlite") as db:
        db.execute("CREATE TABLE state(id INTEGER PRIMARY KEY,value TEXT)")
        db.execute("INSERT INTO state VALUES(1,?)", (json.dumps(dict(history=history)),))
    return case


def test_mixed_paid_committee_and_nonprescribed_leader_have_authentic_epoch_authority(tmp_path):
    case = selector_transition(tmp_path / "mixed")
    before = {str(p): p.read_bytes() for p in (tmp_path / "mixed").rglob("*") if p.is_file()}
    assert audit_transition(tmp_path / "mixed", case) == dict(
        attempted=True, certified=True, duration_ms=900, event_observed=True)
    assert {str(p): p.read_bytes() for p in (tmp_path / "mixed").rglob("*") if p.is_file()} == before
    with pytest.raises(ProtocolRejected, match="candidate must extend exact prescribed"):
        _certified_transition(tmp_path / "mixed", case)


@pytest.mark.parametrize("damage", ["foreign_paid_choice", "forged_ready", "wrong_outer_authority",
    "wrong_ready_transition", "wrong_ready_prepare", "sequence_gap", "wrong_previous",
    "unsigned_prepare", "unsigned_activate", "missing_prepare"])
def test_paid_selection_does_not_replace_any_epoch_proof_check(tmp_path, damage):
    directory = tmp_path / damage
    case = selector_transition(directory, damage=damage)
    with pytest.raises(ProtocolRejected):
        audit_transition(directory, case)


@pytest.mark.parametrize("damage", ["candidate", "method", "budget", "seed", "snapshot", "decision",
    "domain", "availability", "native_trace", "paid_count", "active", "extra_assessment"])
def test_selection_and_public_context_are_exactly_bound(tmp_path, damage):
    directory = tmp_path / damage
    case = selector_transition(directory)
    assessment = case["selector_assessments"][0]
    if damage == "candidate":
        assessment["candidate"]["leader"] = "global-0/v05"
    elif damage in ("method", "budget", "seed"):
        case["prespecified_item"]["selector_" + damage] = "local" if damage == "method" else 41
    elif damage == "snapshot":
        case["public_samples"][0]["ledger_metadata"]["state_bytes"] += 1
    elif damage == "decision":
        case["decision_feature_at_ms"] += 1
    elif damage == "domain":
        assessment["model_snapshot"]["nodes"][0]["domain"] = 3
    elif damage == "availability":
        assessment["model_snapshot"]["nodes"][0]["available"] = False
    elif damage == "native_trace":
        assessment["result"]["selected_call_id"] = 999
    elif damage == "paid_count":
        assessment["paid_calls"] += 1
    elif damage == "active":
        assessment["active"]["leader"] = "global-0/v01"
    else:
        case["selector_assessments"].append(deepcopy(assessment))
    with pytest.raises(ProtocolRejected):
        audit_transition(directory, case)


def test_signed_activation_first_observed_after_cutoff_remains_unsupported(tmp_path):
    directory = tmp_path / "late"
    case = selector_transition(directory)
    case["prescribed_transitions"][0]["activate_observed_ms"] = case["administratively_observed_until_ms"] + 1
    assert audit_transition(directory, case) == dict(
        attempted=True, certified=False, duration_ms=None, event_observed=False)


def test_paid_candidate_without_submitted_prepare_is_retained_as_unfinished_attempt(tmp_path):
    directory = tmp_path / "unfinished"
    case = selector_transition(directory)
    case["prescribed_transitions"] = []
    case["intervention_attempts"] = [dict(started_ms=103100)]
    assert audit_transition(directory, case) == dict(
        attempted=True, certified=False, duration_ms=None, event_observed=False)


@pytest.mark.parametrize("unsupported", [False, True])
def test_retention_or_uninvoked_selection_never_manufactures_a_transition(tmp_path, unsupported):
    directory = tmp_path / "retain"
    case = selector_transition(directory)
    active, snapshot = context()
    if unsupported:
        assessment = dict(method="retain", invoked=False, reason="unsupported public telemetry")
    else:
        assessment = assess_snapshot(snapshot, active, method="retain", budget=40,
                                     seed=2026124801, at_ms=1700, max_age_ms=1000)
    case.update(arm="retain", public_samples=[snapshot], selector_assessments=[assessment],
                prescribed_transitions=[], intervention_attempts=[])
    case["prespecified_item"].update(arm="retain", selector_method="retain")
    assert audit_transition(directory, case) == dict(
        attempted=False, certified=False, duration_ms=None, event_observed=False)
    case["intervention_attempts"] = [dict(started_ms=103100)]
    with pytest.raises(ProtocolRejected):
        audit_transition(directory, case)


def test_historical_nonselector_contract_delegates_without_relaxation(tmp_path):
    directory = tmp_path / "historical"
    case = _signed_transition(directory)
    assert audit_transition(directory, case) == _certified_transition(directory, case)
    case["prescribed_transitions"][0]["candidate"]["leader"] = "global-0/v05"
    with pytest.raises(ProtocolRejected):
        audit_transition(directory, case)
