from copy import deepcopy

import pytest

from abobft.audit import replay_case
from abobft.common import ProtocolRejected
from abobft.studies import exercise_hierarchy


def test_saved_case_replays_from_pinned_fixture_genesis():
    result=exercise_hierarchy(2026102901)
    receipt=replay_case(result)
    assert receipt["replay_passed"]
    assert receipt["verified_orders"] == result["finalized_orders"]


@pytest.mark.parametrize("attack",["endpoint","signature","event","prefix","genesis","registry"])
def test_saved_result_mutations_are_detected(attack):
    result=exercise_hierarchy(2026102901)
    if attack == "endpoint": result["global_operations"]+=1
    elif attack == "signature": result["trace"]["orders"][0]["certificate"]["signatures"][0]["signature"]="00"*64
    elif attack == "event": result["trace"]["orders"][0]["event"]["application_height"]+=1
    elif attack == "prefix": result["trace"]["histories"]["local-0"]["orders"].pop()
    elif attack == "genesis": result["trace"]["genesis"]["local-0"]["leader"]="fake"
    else: result["trace"]["registry"][next(iter(result["trace"]["registry"]))]="00"*32
    with pytest.raises(ProtocolRejected): replay_case(result)


@pytest.mark.parametrize("attack",["missing_trace","unknown_chain","malformed_row","unknown_selector","wrong_scope","non_case"])
def test_malformed_saved_results_are_explicit_rejections(attack):
    result=exercise_hierarchy(2026102901)
    if attack == "missing_trace": del result["trace"]
    elif attack == "unknown_chain": result["trace"]["orders"][0]["chain"]="not-admitted"
    elif attack == "malformed_row": result["trace"]["orders"][0]=None
    elif attack == "unknown_selector": result["selector"]="invented-selector"
    elif attack == "wrong_scope": result["scope"]="performance"
    else: result=None
    with pytest.raises(ProtocolRejected): replay_case(result)


@pytest.mark.parametrize("attack",["label","calls","proposal","paid_digest"])
def test_search_labels_and_proposals_are_bound_to_saved_certified_trace(attack):
    pytest.importorskip("li_bft.deadline_search")
    result=exercise_hierarchy(2026102901,"family")
    if attack == "label": result["selector"]="local"
    elif attack == "calls": result["selector_proposal"]["evaluations"]+=1
    elif attack == "proposal": result["selector_proposal"]["candidate"]["leader"]="fake"
    else: result["selector_proposal"]["optimizer_audit_sha256"]="00"*32
    with pytest.raises(ProtocolRejected): replay_case(result)
