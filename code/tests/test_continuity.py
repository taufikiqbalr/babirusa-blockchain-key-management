"""Adversarial deterministic tests; fixture QCs are not consensus execution."""

from copy import deepcopy

import pytest

from abobft.common import (
    Certificate, Configuration, ProtocolRejected, digest, fixture_certificate,
    fixture_keys, public_registry,
)
from abobft.continuity import (
    CheckpointUnavailable, ContinuityLedger, EpochHistory, checkpoint_content,
)
from abobft.keys import KeyOwner


class Chain:
    def __init__(self, name="local", registry=None, keys=None):
        members = tuple(f"{name}-{i}" for i in range(8))
        self.keys = keys or fixture_keys(members)
        self.registry = registry or public_registry(self.keys)
        self.genesis = Configuration(name, 0, members[:4], members[0])
        self.initial = ContinuityLedger(name).snapshot()
        self.history = EpochHistory(
            self.genesis, self.registry, application_state=self.initial,
        )
        self.last_apply = None

    @property
    def state(self):
        return self.history.machine.application_state

    @property
    def ledger(self):
        return ContinuityLedger(self.genesis.chain, self.state)

    def order(self, command):
        certificate = fixture_certificate(
            "ORDER", self.history.machine.order_content(command),
            self.history.active, self.keys,
        )
        self.history.apply_order(certificate)
        if command["type"] == "APPLY":
            self.last_apply = certificate
        return certificate

    def apply(self, state):
        return self.order({"type": "APPLY", "state": state})

    def operations(self, operations):
        return self.apply(self.ledger.candidate_operations(operations))

    def checkpoint(self, destination="regional", order=None, previous="", **changes):
        order = order or self.last_apply
        body = checkpoint_content(self.history, order, destination, previous)
        body.update(changes)
        configuration = self.history.configuration_for(body["epoch"])
        return fixture_certificate("CHECKPOINT", body, configuration, self.keys)

    def queue(self, checkpoint):
        return self.apply(self.ledger.candidate_queue_export(checkpoint, self.history))

    def accept(self, checkpoint, source):
        return self.apply(self.ledger.candidate_accept_checkpoint(checkpoint, source.history))

    def activate(self, transition_id="transition-1"):
        active = self.history.active
        other = tuple(f"{active.chain}-{i}" for i in range(4, 8))
        candidate = Configuration(
            active.chain, active.epoch + 1, other, other[0], active.digest,
        )
        self.order({"type": "PREPARE", "candidate": candidate.to_dict(),
                    "transition_id": transition_id})
        ready = fixture_certificate(
            "READY", self.history.machine.ready_content(), candidate, self.keys,
        )
        activation = self.order({"type": "ACTIVATE", "transition_id": transition_id,
                                 "ready": ready.to_dict()})
        return candidate, activation


def populated(name="local"):
    source = Chain(name)
    owner = KeyOwner(49001, name, 0)
    operation = owner.operation("op-1", 1.0)
    order = source.operations([operation])
    return source, owner, operation, order


def test_source_checkpoint_is_bound_to_finalized_apply_and_original_payload():
    source, _, operation, order = populated()
    checkpoint = source.checkpoint(order=order)
    body = source.history.verify_checkpoint(checkpoint)
    assert body["source_order"] == order.digest
    assert body["operation_ids"] == [operation["operation_id"]]
    assert body["payload_root"] == digest({operation["operation_id"]: operation})
    assert source.history.apply_record(order.digest)["state"] == source.state


@pytest.mark.parametrize("change", [
    {"payload_root": "0" * 64},
    {"operation_ids": ["not-an-original"]},
    {"application_height": 2},
    {"application_height": True},
    {"source_order": "0" * 64},
    {"previous_checkpoint": "not-a-digest"},
    {"extra": "unagreed-boundary"},
])
def test_checkpoint_fields_cannot_relabel_finalized_state(change):
    source, _, _, _ = populated()
    certificate = source.checkpoint(**change)
    before = source.history.to_dict()
    with pytest.raises(ProtocolRejected):
        source.history.verify_checkpoint(certificate)
    assert source.history.to_dict() == before


def test_empty_source_snapshot_cannot_be_exported():
    source = Chain()
    source.apply(source.ledger.snapshot())
    with pytest.raises(ProtocolRejected, match="no original operations"):
        source.checkpoint()


def test_history_requires_contiguous_authenticated_orders_and_pinned_genesis():
    source, _, _, _ = populated()
    checkpoint = source.checkpoint()
    source.queue(checkpoint)
    saved = source.history.to_dict()
    restored = EpochHistory.from_dict(
        saved, source.registry, expected_genesis=source.genesis,
        expected_initial_state=source.initial, expected_log_head=source.history.log_head,
    )
    assert restored.verify_checkpoint(checkpoint) == checkpoint.body
    assert restored.to_dict() == saved
    missing = deepcopy(saved)
    missing["orders"].pop(0)
    with pytest.raises(ProtocolRejected):
        EpochHistory.from_dict(missing, source.registry,
            expected_genesis=source.genesis, expected_initial_state=source.initial)
    substituted = deepcopy(saved)
    substituted["genesis"]["leader"] = substituted["genesis"]["members"][1]
    with pytest.raises(ProtocolRejected, match="trust anchors"):
        EpochHistory.from_dict(substituted, source.registry,
            expected_genesis=source.genesis, expected_initial_state=source.initial)
    altered_initial = deepcopy(saved)
    altered_initial["initial_state"]["operations"] = {"injected": {}}
    with pytest.raises(ProtocolRejected, match="trust anchors"):
        EpochHistory.from_dict(altered_initial, source.registry,
            expected_genesis=source.genesis, expected_initial_state=source.initial)
    truncated = deepcopy(saved)
    truncated["orders"].pop()
    with pytest.raises(ProtocolRejected, match="pinned log head"):
        EpochHistory.from_dict(truncated, source.registry,
            expected_genesis=source.genesis, expected_initial_state=source.initial,
            expected_log_head=source.history.log_head)


def test_duplicate_order_replay_is_rejected_atomically():
    source, _, _, order = populated()
    before = source.history.to_dict()
    with pytest.raises(ProtocolRejected):
        source.history.apply_order(order)
    assert source.history.to_dict() == before


def test_standalone_unknown_epoch_checkpoint_does_not_authorize_membership():
    source, _, _, _ = populated()
    candidate = Configuration(
        "local", 1, tuple(f"local-{i}" for i in range(4, 8)), "local-4",
        source.genesis.digest,
    )
    body = source.checkpoint().body
    body.update(epoch=1, configuration=candidate.digest)
    certificate = fixture_certificate("CHECKPOINT", body, candidate, source.keys)
    with pytest.raises(CheckpointUnavailable, match="activation"):
        source.history.verify_checkpoint(certificate)


def test_delayed_old_epoch_checkpoint_survives_disjoint_committee_activation():
    source, owner, first, first_order = populated()
    parent = Chain("regional")
    delayed = source.checkpoint(order=first_order)
    source.queue(delayed)
    frozen_state = source.state
    installed, _ = source.activate()
    assert not set(installed.members) & set(source.genesis.members)
    assert source.state == frozen_state
    assert delayed.digest in source.state["pending_exports"]
    assert source.history.height_range(0)["last"] == 2
    assert source.history.height_range(1)["first"] == 3
    parent.accept(delayed, source)
    assert parent.state["operations"] == {first["operation_id"]: first}
    second = owner.operation("op-2", 3.0)
    second_order = source.operations([second])
    following = source.checkpoint(order=second_order, previous=delayed.digest)
    parent.accept(following, source)
    assert parent.state["key_records"][owner.owner_id]["version"] == 2
    assert len(parent.state["operations"]) == 2


def test_old_epoch_cannot_certify_new_epoch_apply_height():
    source, owner, _, _ = populated()
    source.activate()
    latest = source.operations([owner.operation("op-2", 3.0)])
    body = source.checkpoint(order=latest).body
    body.update(epoch=0, configuration=source.genesis.digest)
    forged = fixture_certificate("CHECKPOINT", body, source.genesis, source.keys)
    with pytest.raises(ProtocolRejected, match="height range"):
        source.history.verify_checkpoint(forged)


def test_new_epoch_cannot_claim_old_epoch_source_apply():
    source, _, _, old_order = populated()
    installed, _ = source.activate()
    body = source.checkpoint(order=old_order).body
    body.update(epoch=installed.epoch, configuration=installed.digest)
    forged = fixture_certificate("CHECKPOINT", body, installed, source.keys)
    with pytest.raises(ProtocolRejected, match="height range"):
        source.history.verify_checkpoint(forged)


def test_pending_export_survives_parent_stall_and_local_transition():
    source, _, _, _ = populated()
    checkpoint = source.checkpoint()
    candidate = source.ledger.candidate_queue_export(checkpoint, source.history)
    # A proposed export is not durable before APPLY.
    assert checkpoint.digest not in source.state["pending_exports"]
    source.apply(candidate)
    source.activate()
    restored = EpochHistory.from_dict(source.history.to_dict(), source.registry,
        expected_genesis=source.genesis, expected_initial_state=source.initial,
        expected_log_head=source.history.log_head)
    state = restored.machine.application_state
    assert checkpoint.digest in state["pending_exports"]
    assert not state["receipts"]
    assert state["export_heads"]["regional"] == checkpoint.digest


def test_original_obligations_are_visible_before_export_and_until_receipt():
    source, _, operation, _ = populated()
    parent = Chain("regional")
    oid = operation["operation_id"]
    assert not source.state["pending_exports"]
    assert source.ledger.unexported_operation_ids("regional") == [oid]
    assert source.ledger.unacknowledged_operation_ids("regional") == [oid]
    checkpoint = source.checkpoint()
    source.queue(checkpoint)
    assert source.ledger.unexported_operation_ids("regional") == []
    assert source.ledger.unacknowledged_operation_ids("regional") == [oid]
    parent_order = parent.accept(checkpoint, source)
    source.apply(source.ledger.candidate_parent_receipt(
        parent_order, parent.history, checkpoint.digest))
    assert source.ledger.unexported_operation_ids("regional") == []
    assert source.ledger.unacknowledged_operation_ids("regional") == []
    assert source.ledger.unexported_operation_ids("another-destination") == [oid]


def test_acceptance_is_a_pure_candidate_until_parent_apply():
    source, _, operation, _ = populated()
    parent = Chain("regional")
    checkpoint = source.checkpoint()
    before = parent.state
    candidate = parent.ledger.candidate_accept_checkpoint(checkpoint, source.history)
    assert parent.state == before
    assert parent.ledger.snapshot() == before
    assert candidate["operations"][operation["operation_id"]] == operation
    assert checkpoint.digest in candidate["anchors"]
    parent.apply(candidate)
    assert checkpoint.digest in parent.state["anchors"]


def test_exact_checkpoint_replay_is_idempotent_but_still_checks_signatures():
    source, _, _, _ = populated()
    parent = Chain("regional")
    checkpoint = source.checkpoint()
    parent.accept(checkpoint, source)
    assert parent.ledger.candidate_accept_checkpoint(checkpoint, source.history) == parent.state
    undersigned = fixture_certificate("CHECKPOINT", checkpoint.body,
        source.genesis, source.keys, signers=source.genesis.members[:1])
    assert undersigned.digest == checkpoint.digest
    with pytest.raises(ProtocolRejected):
        parent.ledger.candidate_accept_checkpoint(undersigned, source.history)


def test_missing_checkpoint_predecessor_is_retriable_without_state_mutation():
    source, _, _, _ = populated()
    parent = Chain("regional")
    first = source.checkpoint()
    source.queue(first)
    following = source.checkpoint(previous=first.digest)
    before = parent.state
    with pytest.raises(CheckpointUnavailable, match="predecessor"):
        parent.ledger.candidate_accept_checkpoint(following, source.history)
    assert parent.state == before
    parent.accept(first, source)
    parent.accept(following, source)
    assert parent.state["source_heads"]["local"] == following.digest


def test_checkpoint_fork_and_nonincreasing_height_are_rejected():
    source, _, _, _ = populated()
    parent = Chain("regional")
    first = source.checkpoint()
    source.queue(first)
    second = source.checkpoint(previous=first.digest)
    source.queue(second)
    parent.accept(first, source)
    parent.accept(second, source)
    third_fork = source.checkpoint(previous=first.digest)
    before = parent.state
    with pytest.raises(ProtocolRejected, match="forks"):
        parent.ledger.candidate_accept_checkpoint(third_fork, source.history)
    same_height_fork = source.checkpoint(
        order=second.body["source_order"], previous="0" * 64,
    )
    with pytest.raises(ProtocolRejected, match="height"):
        parent.ledger.candidate_accept_checkpoint(same_height_fork, source.history)
    assert parent.state == before


def test_wrong_destination_is_rejected():
    source, _, _, _ = populated()
    parent = Chain("regional")
    checkpoint = source.checkpoint(destination="another-parent")
    with pytest.raises(ProtocolRejected, match="another parent"):
        parent.ledger.candidate_accept_checkpoint(checkpoint, source.history)


def test_source_checkpoint_may_not_drop_previously_anchored_originals():
    source, _, first, _ = populated()
    parent = Chain("regional")
    checkpoint = source.checkpoint()
    parent.accept(checkpoint, source)
    other_owner = KeyOwner(49001, "local", 1)
    newer = other_owner.operation("another-op", 4.0)
    # The generic epoch kernel permits JSON; a real adapter must supply an
    # application validator.  Even here the parent rejects a nonmonotone export.
    invalid_state = source.state
    invalid_state["operations"] = {newer["operation_id"]: newer}
    source.apply(invalid_state)
    removed = source.checkpoint(previous=checkpoint.digest)
    with pytest.raises(ProtocolRejected, match="removes or changes"):
        parent.ledger.candidate_accept_checkpoint(removed, source.history)
    assert first["operation_id"] in parent.state["operations"]


def test_checkpoint_operation_identity_must_match_its_full_signed_payload():
    source, _, operation, _ = populated()
    invalid_state = source.state
    invalid_state["operations"] = {"renamed-original": operation}
    source.apply(invalid_state)
    checkpoint = source.checkpoint()
    with pytest.raises(ProtocolRejected, match="identities"):
        source.history.verify_checkpoint(checkpoint)


def test_finalized_parent_inclusion_is_required_before_export_discharge():
    source, _, _, _ = populated()
    parent = Chain("regional")
    checkpoint = source.checkpoint()
    source.queue(checkpoint)
    parent_order = parent.accept(checkpoint, source)
    before = source.state
    candidate = source.ledger.candidate_parent_receipt(
        parent_order, parent.history, checkpoint.digest,
    )
    assert source.state == before
    assert checkpoint.digest in before["pending_exports"]
    assert checkpoint.digest not in candidate["pending_exports"]
    assert candidate["receipts"][checkpoint.digest]["parent_order"] == parent_order.digest
    source.apply(candidate)
    source.activate()
    assert checkpoint.digest in source.state["receipts"]
    assert checkpoint.digest not in source.state["pending_exports"]
    # A delayed export retransmission cannot reopen a discharged obligation.
    assert source.ledger.candidate_queue_export(checkpoint, source.history) == source.state


def test_unsigned_ack_or_checkpoint_is_not_a_finalized_parent_receipt():
    source, _, _, _ = populated()
    parent = Chain("regional")
    checkpoint = source.checkpoint()
    source.queue(checkpoint)
    with pytest.raises(ProtocolRejected, match="finalized parent ORDER"):
        source.ledger.candidate_parent_receipt(checkpoint, parent.history, checkpoint.digest)
    with pytest.raises(ProtocolRejected, match="finalized parent ORDER"):
        source.ledger.candidate_parent_receipt({"ack": checkpoint.digest},
            parent.history, checkpoint.digest)
    assert checkpoint.digest in source.state["pending_exports"]


def test_parent_order_without_exact_anchor_cannot_discharge_obligation():
    source, _, _, _ = populated()
    parent = Chain("regional")
    checkpoint = source.checkpoint()
    source.queue(checkpoint)
    unrelated_parent_order = parent.apply(parent.state)
    before = source.state
    with pytest.raises(ProtocolRejected, match="checkpoint anchor"):
        source.ledger.candidate_parent_receipt(unrelated_parent_order,
            parent.history, checkpoint.digest)
    assert source.state == before


def test_idempotent_receipt_still_requires_actual_parent_inclusion():
    source, _, _, _ = populated()
    parent = Chain("regional")
    checkpoint = source.checkpoint()
    source.queue(checkpoint)
    unrelated_parent_order = parent.apply(parent.state)
    valid_parent_order = parent.accept(checkpoint, source)
    source.apply(source.ledger.candidate_parent_receipt(
        valid_parent_order, parent.history, checkpoint.digest))
    before = source.state
    assert source.ledger.candidate_parent_receipt(
        valid_parent_order, parent.history, checkpoint.digest) == before
    with pytest.raises(ProtocolRejected, match="checkpoint anchor"):
        source.ledger.candidate_parent_receipt(unrelated_parent_order,
            parent.history, checkpoint.digest)
    assert source.state == before


def test_receipt_same_content_with_bad_signature_is_rejected():
    source, _, _, _ = populated()
    parent = Chain("regional")
    checkpoint = source.checkpoint()
    source.queue(checkpoint)
    parent_order = parent.accept(checkpoint, source)
    bad = fixture_certificate("ORDER", parent_order.body, parent.genesis,
        parent.keys, signers=parent.genesis.members[:1])
    assert bad.digest == parent_order.digest
    with pytest.raises(ProtocolRejected):
        source.ledger.candidate_parent_receipt(bad, parent.history, checkpoint.digest)


def test_wrong_parent_cannot_acknowledge_another_destinations_export():
    source, _, _, _ = populated()
    checkpoint = source.checkpoint()
    source.queue(checkpoint)
    wrong = Chain("wrong-parent")
    wrong_state = wrong.state
    wrong_state["anchors"][checkpoint.digest] = checkpoint.to_dict()
    wrong_state["operations"] = source.state["operations"]
    wrong_order = wrong.apply(wrong_state)
    with pytest.raises(ProtocolRejected, match="another parent"):
        source.ledger.candidate_parent_receipt(wrong_order, wrong.history, checkpoint.digest)


def test_parent_anchor_without_original_payloads_is_not_a_receipt():
    source, _, _, _ = populated()
    parent = Chain("regional")
    checkpoint = source.checkpoint()
    source.queue(checkpoint)
    invalid = parent.state
    invalid["anchors"][checkpoint.digest] = checkpoint.to_dict()
    invalid_order = parent.apply(invalid)
    with pytest.raises(ProtocolRejected, match="all original operation payloads"):
        source.ledger.candidate_parent_receipt(invalid_order, parent.history, checkpoint.digest)


def test_three_tier_rotation_and_revocation_preserve_all_original_identities():
    source = Chain("local")
    regional = Chain("regional")
    global_chain = Chain("global")
    owner = KeyOwner(49002, "local", 0)
    operations = [owner.operation("register", 1.0),
                  owner.operation("rotate", 2.0),
                  owner.operation("revoke", 3.0, kind="revoke")]
    source_order = source.operations(operations)
    local_checkpoint = source.checkpoint(order=source_order)
    source.queue(local_checkpoint)
    regional_order = regional.accept(local_checkpoint, source)
    regional_checkpoint = regional.checkpoint(destination="global", order=regional_order)
    regional.queue(regional_checkpoint)
    global_order = global_chain.accept(regional_checkpoint, regional)
    source.apply(source.ledger.candidate_parent_receipt(
        regional_order, regional.history, local_checkpoint.digest))
    regional.apply(regional.ledger.candidate_parent_receipt(
        global_order, global_chain.history, regional_checkpoint.digest))
    expected = {operation["operation_id"]: operation for operation in operations}
    for chain in [source, regional, global_chain]:
        assert chain.state["operations"] == expected
        assert chain.state["key_records"][owner.owner_id]["kind"] == "revoke"
        assert chain.state["key_records"][owner.owner_id]["communication_public"] is None
    assert not source.state["pending_exports"]
    assert not regional.state["pending_exports"]


def test_ledger_copies_inputs_and_never_mutates_after_rejected_candidates():
    source, _, _, _ = populated()
    state = source.state
    ledger = ContinuityLedger("local", state)
    state["operations"].clear()
    assert ledger.snapshot()["operations"]
    output = ledger.snapshot()
    output["pending_exports"]["made-up"] = {}
    assert "made-up" not in ledger.snapshot()["pending_exports"]
    checkpoint = source.checkpoint(destination="wrong-parent")
    parent = Chain("regional")
    before = parent.state
    with pytest.raises(ProtocolRejected):
        parent.ledger.candidate_accept_checkpoint(checkpoint, source.history)
    assert parent.state == before


def test_application_validator_is_replayed_for_every_source_apply():
    calls = []
    initial = ContinuityLedger("validated").snapshot()
    keys = fixture_keys([f"validated-{i}" for i in range(4)])
    registry = public_registry(keys)
    genesis = Configuration("validated", 0, tuple(keys), "validated-0")

    def validator(old, new):
        calls.append((old, new))
        if not set(old["operations"]) <= set(new["operations"]):
            raise ProtocolRejected("original operation removal")

    history = EpochHistory(genesis, registry, application_state=initial,
                           application_validator=validator)
    owner = KeyOwner(49003, "validated", 0)
    state = ContinuityLedger("validated", initial).candidate_operations(
        [owner.operation("validated-op", 1)])
    certificate = fixture_certificate("ORDER", history.machine.order_content(
        {"type": "APPLY", "state": state}), genesis, keys)
    history.apply_order(certificate)
    EpochHistory.from_dict(history.to_dict(), registry, expected_genesis=genesis,
        expected_initial_state=initial, application_validator=validator)
    assert len(calls) == 2
    invalid = fixture_certificate("ORDER", history.machine.order_content(
        {"type": "APPLY", "state": initial}), genesis, keys)
    before = history.to_dict()
    with pytest.raises(ProtocolRejected, match="removal"):
        history.apply_order(invalid)
    assert history.to_dict() == before
