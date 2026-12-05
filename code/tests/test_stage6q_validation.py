"""Differential validity and actual eliminated work, not performance tests."""
from collections import Counter
from copy import deepcopy
import sys

import pytest

from abobft import continuity, keys
from abobft.common import Certificate, ProtocolRejected, canonical, fixture_certificate
from abobft.continuity import ContinuityLedger
from abobft.harness import FixtureHierarchy
from abobft.keys import KeyOwner
from abobft.stage6g.receipts import candidate_compact_parent_receipt
from abobft.stage6k.batches import candidate_batch
from abobft.stage6q.validation import AnchorTrialLedgerValidator
from abobft.validation import LedgerValidator


def transition(kind="accept", seed=2026139701):
    fixture = FixtureHierarchy(seed=seed)
    owner = KeyOwner(seed, "local-0", 0)
    operation = owner.operation("register", 0)
    if kind in {"key", "noop", "witness", "carried_witness"}:
        chain = "local-0"
        before = fixture.ledger(chain).snapshot()
        if kind == "noop":
            return fixture, chain, before, deepcopy(before)
        if kind in {"witness", "carried_witness"}:
            other = KeyOwner(seed, chain, 1).operation("other", 1)
            state = candidate_batch(fixture.ledger(chain), [
                {"kind": "key_update", "operations": [operation]},
                {"kind": "key_update", "operations": [other]}],
                fixture.histories, fixture.parents)
            if kind == "carried_witness":
                fixture.apply(chain, state)
                before = fixture.ledger(chain).snapshot()
                state = fixture.ledger(chain).candidate_operations([owner.operation("rotate", 2)])
            return fixture, chain, before, state
        return fixture, chain, before, fixture.ledger(chain).candidate_operations([operation])
    local = fixture.append_operations("local-0", [operation])
    checkpoint = fixture.checkpoint("local-0", local)
    if kind == "queue":
        before = fixture.ledger("local-0").snapshot()
        return fixture, "local-0", before, fixture.ledger("local-0").candidate_queue_export(
            checkpoint, fixture.histories["local-0"])
    fixture.queue(checkpoint)
    if kind == "accept":
        before = fixture.ledger("regional-0").snapshot()
        return fixture, "regional-0", before, fixture.ledger("regional-0").candidate_accept_checkpoint(
            checkpoint, fixture.histories["local-0"])
    parent = fixture.deliver(checkpoint)
    before = fixture.ledger("local-0").snapshot()
    if kind == "compact_receipt":
        state = candidate_compact_parent_receipt(fixture.ledger("local-0"), parent,
            fixture.histories["regional-0"], checkpoint.digest)
    else:
        state = fixture.ledger("local-0").candidate_parent_receipt(parent,
            fixture.histories["regional-0"], checkpoint.digest)
    return fixture, "local-0", before, state


def validators(fixture, chain):
    return (LedgerValidator(chain, fixture.histories, fixture.parents),
        AnchorTrialLedgerValidator(chain, fixture.histories, fixture.parents))


def outcomes(fixture, chain, before, state):
    result = []
    unchanged = canonical([before, state])
    histories = canonical({name: history.to_dict() for name, history in fixture.histories.items()})
    for validator in validators(fixture, chain):
        try:
            result.append(("accepted", validator(before, state)))
        except ProtocolRejected:
            result.append(("rejected", None))
        assert canonical([before, state]) == unchanged
        assert canonical({name: history.to_dict() for name, history in fixture.histories.items()}) == histories
    assert result[0] == result[1]
    return result[0]


@pytest.mark.parametrize("kind", ["key", "noop", "queue", "accept", "full_receipt",
    "compact_receipt", "witness", "carried_witness"])
def test_all_primitive_witness_and_noop_states_match_old_validity_without_mutation(kind):
    fixture, chain, before, state = transition(kind)
    assert outcomes(fixture, chain, before, state) == ("accepted", True)


@pytest.mark.parametrize("attack", ["chain", "extra_schema", "missing_schema", "map_list",
    "map_bool", "map_none", "operation_not_object", "operation_signature", "operation_removed",
    "key_record_removed", "anchor_removed", "anchor_renamed", "checkpoint_signature",
    "checkpoint_subquorum", "wrong_hierarchy", "source_height_bool", "source_height_float",
    "source_head", "hidden_export", "hidden_receipt", "changed_previous_anchor"])
def test_malformed_and_unauthorized_states_reject_with_old_new_parity(attack):
    fixture, chain, before, state = transition()
    identity = next(iter(state["anchors"]))
    if attack == "chain": state["chain"] = "global-0"
    elif attack == "extra_schema": state["unrecognized"] = {}
    elif attack == "missing_schema": del state["export_heads"]
    elif attack == "map_list": state["receipts"] = []
    elif attack == "map_bool": state["anchors"] = True
    elif attack == "map_none": state["source_heads"] = None
    elif attack == "operation_not_object": state["operations"]["register"] = "signed"
    elif attack == "operation_signature": state["operations"]["register"]["signature"] = "00"
    elif attack == "operation_removed": state["operations"].clear()
    elif attack == "key_record_removed": state["key_records"].clear()
    elif attack == "anchor_removed": state["anchors"].clear()
    elif attack == "anchor_renamed": state["anchors"]["0" * 64] = state["anchors"].pop(identity)
    elif attack == "checkpoint_signature": state["anchors"][identity]["signatures"][0]["signature"] = "00" * 64
    elif attack == "checkpoint_subquorum": state["anchors"][identity]["signatures"] = state["anchors"][identity]["signatures"][:1]
    elif attack == "wrong_hierarchy": fixture.parents["local-0"] = "global-0"
    elif attack == "source_height_bool": state["source_heights"]["local-0"] = True
    elif attack == "source_height_float": state["source_heights"]["local-0"] = 1.0
    elif attack == "source_head": state["source_heads"]["local-0"] = "0" * 64
    elif attack == "hidden_export": state["pending_exports"]["hidden"] = {}
    elif attack == "hidden_receipt": state["receipts"]["hidden"] = {}
    else:
        before["anchors"]["old"] = {"signed": 1}
        state["anchors"]["old"] = {"signed": True}
    assert outcomes(fixture, chain, before, state)[0] == "rejected"


@pytest.mark.parametrize("state", [None, [], "state", 1, True])
def test_nonobject_proposals_keep_original_rejection(state):
    fixture, chain, before, _ = transition()
    assert outcomes(fixture, chain, before, state)[0] == "rejected"


@pytest.mark.parametrize("value", [True, 1.0])
def test_canonical_noop_does_not_admit_python_numeric_equality(value):
    fixture, chain, before, _ = transition("noop")
    before["source_heads"] = {"local-0": "0" * 64}
    before["source_heights"] = {"local-0": 1}
    state = deepcopy(before)
    state["source_heights"]["local-0"] = value
    assert state == before and canonical(state) != canonical(before)
    assert outcomes(fixture, chain, before, state)[0] == "rejected"


def test_integer_and_string_object_keys_keep_existing_canonical_accepted_domain():
    fixture, chain, before, _ = transition("key")
    before["anchors"] = {"1": {"opaque": 0}}
    operation = KeyOwner(2026139701, chain, 7).operation("numeric-key", 2)
    state = ContinuityLedger(chain, before).candidate_operations([operation])
    state["anchors"] = {1: {"opaque": 0}}
    assert set(state["anchors"]) != set(before["anchors"])
    assert canonical(state["anchors"]) == canonical(before["anchors"])
    assert outcomes(fixture, chain, before, state) == ("accepted", True)


def call_counts(validator, before, state):
    codes = {ContinuityLedger.candidate_operations.__code__: "key_builder",
        keys.verify_operation.__code__: "original_signature",
        continuity.EpochHistory.verify_checkpoint.__code__: "checkpoint_verifier"}
    counts = Counter()
    previous = sys.getprofile()
    def profile(frame, event, arg):
        if event == "call" and frame.f_code in codes:
            counts[codes[frame.f_code]] += 1
    sys.setprofile(profile)
    try:
        assert validator(before, state)
    finally:
        sys.setprofile(previous)
    return counts


def test_only_impossible_key_builder_and_its_wrong_chain_signature_work_disappear():
    fixture, chain, before, state = transition()
    old, new = validators(fixture, chain)
    assert call_counts(old, before, state) == dict(key_builder=1, original_signature=2, checkpoint_verifier=1)
    assert call_counts(new, before, state) == dict(original_signature=1, checkpoint_verifier=1)
    assert new.anchor_trial_counters["key_trials_avoided"] == 1
    assert call_counts(new, before, state) == dict(original_signature=1, checkpoint_verifier=1)
    assert new.anchor_trial_counters["key_trials_avoided"] == 2


def test_ordinary_key_candidate_still_executes_and_freshly_authenticates():
    fixture, chain, before, state = transition("key")
    new = validators(fixture, chain)[1]
    assert call_counts(new, before, state) == dict(key_builder=1, original_signature=1)
    assert new.anchor_trial_counters["ordinary_key_trials"] == 1
    assert not new.anchor_trial_counters["key_trials_avoided"]
    state["operations"]["register"]["signature"] = "00"
    with pytest.raises(ProtocolRejected): new(before, state)


def test_matching_content_does_not_reuse_previous_checkpoint_signer_verification(monkeypatch):
    fixture, chain, before, state = transition()
    new = validators(fixture, chain)[1]
    calls, original = [], continuity.verify_certificate
    def counted(*args, **kwargs):
        calls.append(args[0].to_dict())
        return original(*args, **kwargs)
    monkeypatch.setattr(continuity, "verify_certificate", counted)
    assert new(before, state) and new(before, state)
    assert len(calls) == 2
    assert new.anchor_trial_counters["key_trials_avoided"] == 2
    identity = next(iter(state["anchors"]))
    state["anchors"][identity]["signatures"][0]["signature"] = "00" * 64
    with pytest.raises(ProtocolRejected): new(before, state)
    assert len(calls) == 3


def test_alternate_valid_historical_signer_subset_remains_freshly_accepted():
    fixture, chain, before, state = transition()
    identity = next(iter(state["anchors"]))
    certificate = Certificate.from_dict(state["anchors"][identity])
    config = fixture.histories["local-0"].genesis
    alternate = fixture_certificate("CHECKPOINT", certificate.body, config,
        fixture.keys, signers=config.members[1:])
    assert alternate.digest == certificate.digest and alternate.to_dict() != certificate.to_dict()
    state["anchors"][identity] = alternate.to_dict()
    assert outcomes(fixture, chain, before, state) == ("accepted", True)


def test_missing_predecessor_and_changed_source_payload_are_not_repaired():
    fixture, chain, before, state = transition()
    first = Certificate.from_dict(next(iter(state["anchors"].values())))
    fixture.deliver(first)
    owner = KeyOwner(2026139701, "local-0", 0)
    owner.operation("register", 0)
    source = fixture.append_operations("local-0", [owner.operation("rotate", 1)])
    second = fixture.checkpoint("local-0", source)
    fixture.queue(second)
    later = fixture.ledger(chain).candidate_accept_checkpoint(second, fixture.histories["local-0"])
    missing_predecessor = deepcopy(later)
    del missing_predecessor["anchors"][first.digest]
    assert outcomes(fixture, chain, before, missing_predecessor)[0] == "rejected"
    prior = fixture.ledger(chain).snapshot()
    later["operations"]["register"]["signature"] = "00"
    assert outcomes(fixture, chain, prior, later)[0] == "rejected"


@pytest.mark.parametrize("hook", ["ledger_method", "key_builder", "key_verifier", "copy", "key_canonical"])
def test_changed_kernel_hooks_keep_the_complete_original_trial_path(monkeypatch, hook):
    fixture, chain, before, state = transition()
    if hook == "ledger_method": module, name = ContinuityLedger, "candidate_operations"
    elif hook == "key_builder": module, name = keys, "apply_operations"
    elif hook == "key_verifier": module, name = keys, "verify_operation"
    elif hook == "copy": module, name = continuity, "_copy"
    else: module, name = keys, "canonical"
    original = getattr(module, name)
    def changed(*args, **kwargs): return original(*args, **kwargs)
    monkeypatch.setattr(module, name, changed)
    new = validators(fixture, chain)[1]
    assert new(before, state)
    assert new.anchor_trial_counters["kernel_fallback_calls"] == 1
    assert not new.anchor_trial_counters["key_trials_avoided"]


def test_validator_subclass_instance_hook_and_custom_anchor_container_fall_back():
    fixture, chain, before, state = transition()
    class CustomValidator(AnchorTrialLedgerValidator): pass
    custom = CustomValidator(chain, fixture.histories, fixture.parents)
    assert custom(before, state)
    assert custom.anchor_trial_counters["kernel_fallback_calls"] == 1
    new = validators(fixture, chain)[1]
    new.extra_hook = object()
    assert new(before, state) and new.anchor_trial_counters["kernel_fallback_calls"] == 1
    class CustomMap(dict): pass
    state["anchors"] = CustomMap(state["anchors"])
    new = validators(fixture, chain)[1]
    assert new(before, state)
    assert new.anchor_trial_counters["ordinary_key_trials"] == 1
    assert not new.anchor_trial_counters["key_trials_avoided"]


def test_shared_counter_is_diagnostic_and_never_grants_validity():
    fixture, chain, before, state = transition()
    counters = Counter(key_trials_avoided=9999)
    validator = AnchorTrialLedgerValidator(chain, fixture.histories, fixture.parents, counters=counters)
    state["source_heads"]["local-0"] = "0" * 64
    with pytest.raises(ProtocolRejected): validator(before, state)
    assert validator.anchor_trial_counters is counters and counters["key_trials_avoided"] == 10000
    with pytest.raises(ProtocolRejected):
        AnchorTrialLedgerValidator(chain, fixture.histories, fixture.parents, counters={})


def test_custom_operation_container_keeps_the_original_candidate_evaluation_path():
    fixture, chain, before, state = transition()
    class CustomOperation(dict): pass
    state["operations"]["register"] = CustomOperation(state["operations"]["register"])
    old, new = validators(fixture, chain)
    assert old(before, state) and new(before, state)
    assert new.anchor_trial_counters["ordinary_key_trials"] == 1
    assert not new.anchor_trial_counters["key_trials_avoided"]
