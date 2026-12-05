"""Adversarial tests for the conditional ordered-log epoch state machine."""

from copy import deepcopy

import pytest

from abobft.common import (
    Certificate,
    Configuration,
    ProtocolRejected,
    fixture_certificate,
    fixture_keys,
    public_registry,
)
from abobft.epoch import EpochMachine


@pytest.fixture
def system():
    nodes = tuple(f"node-{i:02}" for i in range(14))
    keys = fixture_keys(nodes)
    registry = public_registry(keys)
    genesis = Configuration("local-0", 0, nodes[:4], nodes[0])
    candidate = Configuration("local-0", 1, nodes[4:8], nodes[4], genesis.digest)
    machine = EpochMachine(genesis, registry, {"pending": ["key-1"], "keys": {"device": 1}})
    return machine, candidate, keys, registry


def order(machine, keys, command):
    return fixture_certificate("ORDER", machine.order_content(command), machine.active, keys)


def prepare(machine, candidate, keys, transition_id="transition-1"):
    cert = order(machine, keys, {
        "type": "PREPARE", "candidate": candidate.to_dict(), "transition_id": transition_id,
    })
    machine.apply_order(cert)
    return cert


def ready(machine, candidate, keys, content=None):
    return fixture_certificate("READY", machine.ready_content() if content is None else content,
                               candidate, keys)


def assert_rejected_without_mutation(machine, cert):
    before = machine.export_state()
    exposed = (machine.active, machine.sequence, machine.log_head, machine.phase,
               machine.application_height, machine.application_state,
               machine.pending_transition, machine.transition_history)
    with pytest.raises(ProtocolRejected):
        machine.apply_order(cert)
    assert machine.export_state() == before
    assert (machine.active, machine.sequence, machine.log_head, machine.phase,
            machine.application_height, machine.application_state,
            machine.pending_transition, machine.transition_history) == exposed


def test_apply_is_ordered_and_input_and_output_are_copied(system):
    machine, _, keys, _ = system
    state = {"pending": ["key-2"], "keys": {"device": 2}}
    cert = order(machine, keys, {"type": "APPLY", "state": state})
    state["pending"].append("mutated")
    machine.apply_order(cert)
    assert machine.application_height == 1
    assert machine.sequence == 1
    assert machine.log_head == cert.digest
    output = machine.application_state
    output["pending"].clear()
    assert machine.application_state["pending"] == ["key-2"]


def test_disjoint_committee_activation_preserves_exact_application_state(system):
    machine, candidate, keys, registry = system
    original = machine.application_state
    assert set(candidate.members).isdisjoint(machine.active.members)
    prepare(machine, candidate, keys)
    assert machine.phase == "PREPARING"
    prepared = machine.snapshot()
    assert prepared["application_state"] == original
    qc = ready(machine, candidate, keys)
    # Possessing READY has no side effect; activation still needs the old log.
    assert machine.active.epoch == 0
    event = machine.apply_order(order(machine, keys, {
        "type": "ACTIVATE", "transition_id": "transition-1", "ready": qc.to_dict(),
    }))
    assert event["type"] == "ACTIVATE"
    assert machine.active == candidate
    assert machine.application_state == original
    assert machine.application_height == 0
    assert machine.transition_history["transition-1"]["status"] == "ACTIVATED"
    restored = EpochMachine.from_state(machine.export_state(), registry,
                                      expected_genesis=machine._genesis,
                                      expected_initial_state=original,
                                      expected_log_head=machine.log_head)
    assert restored.export_state() == machine.export_state()


@pytest.mark.parametrize("command", [
    {"type": "APPLY", "state": {"pending": []}},
    {"type": "PREPARE", "candidate": {}, "transition_id": "another"},
])
def test_prepare_freezes_all_application_and_competing_prepare_changes(system, command):
    machine, candidate, keys, _ = system
    prepare(machine, candidate, keys)
    assert_rejected_without_mutation(machine, order(machine, keys, command))


def test_snapshot_and_pending_return_values_cannot_mutate_preparation(system):
    machine, candidate, keys, _ = system
    prepare(machine, candidate, keys)
    expected = machine.ready_content()
    snapshot = machine.snapshot()
    snapshot["application_state"]["pending"].clear()
    pending = machine.pending_transition
    pending["snapshot"]["application_state"]["pending"].clear()
    assert machine.ready_content() == expected
    assert machine.snapshot()["application_state"]["pending"] == ["key-1"]


@pytest.mark.parametrize("field,wrong", [
    ("transition_id", "different-transition"),
    ("previous_configuration", "0" * 64),
    ("prepare", "0" * 64),
    ("snapshot", "0" * 64),
])
def test_ready_must_bind_every_exact_preparation_field(system, field, wrong):
    machine, candidate, keys, _ = system
    prepare(machine, candidate, keys)
    content = machine.ready_content()
    content[field] = wrong
    qc = ready(machine, candidate, keys, content)
    cert = order(machine, keys, {
        "type": "ACTIVATE", "transition_id": "transition-1", "ready": qc.to_dict(),
    })
    assert_rejected_without_mutation(machine, cert)


def test_extra_ready_fields_are_rejected(system):
    machine, candidate, keys, _ = system
    prepare(machine, candidate, keys)
    content = machine.ready_content()
    content["unbound_claim"] = "surprise"
    qc = ready(machine, candidate, keys, content)
    assert_rejected_without_mutation(machine, order(machine, keys, {
        "type": "ACTIVATE", "transition_id": "transition-1", "ready": qc.to_dict(),
    }))


def test_ready_wrong_purpose_and_insufficient_new_quorum_are_rejected(system):
    machine, candidate, keys, _ = system
    prepare(machine, candidate, keys)
    for purpose, signers in (("ORDER", candidate.members[:3]),
                             ("READY", candidate.members[:2])):
        qc = fixture_certificate(purpose, machine.ready_content(), candidate, keys, signers)
        assert_rejected_without_mutation(machine, order(machine, keys, {
            "type": "ACTIVATE", "transition_id": "transition-1", "ready": qc.to_dict(),
        }))


def test_abort_retires_ready_and_transition_identifier(system):
    machine, candidate, keys, _ = system
    original = machine.application_state
    prepare(machine, candidate, keys)
    qc = ready(machine, candidate, keys)
    machine.apply_order(order(machine, keys, {
        "type": "ABORT", "transition_id": "transition-1",
    }))
    assert machine.phase == "ACTIVE"
    assert machine.active.epoch == 0
    assert machine.application_state == original
    assert machine.transition_history["transition-1"]["status"] == "ABORTED"
    for command in (
        {"type": "ACTIVATE", "transition_id": "transition-1", "ready": qc.to_dict()},
        {"type": "PREPARE", "candidate": candidate.to_dict(), "transition_id": "transition-1"},
    ):
        assert_rejected_without_mutation(machine, order(machine, keys, command))
    machine.apply_order(order(machine, keys, {"type": "APPLY", "state": {"pending": []}}))
    assert machine.application_height == 1


def test_old_ready_cannot_activate_a_new_preparation(system):
    machine, candidate, keys, _ = system
    prepare(machine, candidate, keys)
    stale = ready(machine, candidate, keys)
    machine.apply_order(order(machine, keys, {"type": "ABORT", "transition_id": "transition-1"}))
    prepare(machine, candidate, keys, "transition-2")
    assert_rejected_without_mutation(machine, order(machine, keys, {
        "type": "ACTIVATE", "transition_id": "transition-2", "ready": stale.to_dict(),
    }))


def test_activation_requires_old_configuration_order_and_disables_old_orders(system):
    machine, candidate, keys, _ = system
    old = machine.active
    prepare(machine, candidate, keys)
    qc = ready(machine, candidate, keys)
    command = {"type": "ACTIVATE", "transition_id": "transition-1", "ready": qc.to_dict()}
    body = machine.order_content(command)
    body.update(chain=candidate.chain, epoch=candidate.epoch, configuration=candidate.digest)
    premature = fixture_certificate("ORDER", body, candidate, keys)
    assert_rejected_without_mutation(machine, premature)
    activate = order(machine, keys, command)
    machine.apply_order(activate)
    stale = fixture_certificate("ORDER", {
        "sequence": machine.sequence + 1, "previous": machine.log_head,
        "command": {"type": "APPLY", "state": {}},
    }, old, keys)
    assert_rejected_without_mutation(machine, stale)
    machine.apply_order(order(machine, keys, {"type": "APPLY", "state": {"new_epoch": True}}))
    assert machine.application_height == 1


@pytest.mark.parametrize("mutation", ["replay", "gap", "predecessor", "extra"])
def test_replay_gap_wrong_predecessor_and_ambiguous_order_rejected(system, mutation):
    machine, _, keys, _ = system
    cert = order(machine, keys, {"type": "APPLY", "state": {"counter": 1}})
    machine.apply_order(cert)
    if mutation == "replay":
        wrong = cert
    else:
        body = machine.order_content({"type": "APPLY", "state": {}})
        if mutation == "gap":
            body["sequence"] += 1
        elif mutation == "predecessor":
            body["previous"] = "0" * 64
        else:
            body["extra"] = 1
        wrong = fixture_certificate("ORDER", body, machine.active, keys)
    assert_rejected_without_mutation(machine, wrong)


@pytest.mark.parametrize("candidate_kind", ["chain", "predecessor", "size", "unadmitted"])
def test_candidate_link_and_security_constraints(system, candidate_kind):
    machine, candidate, keys, _ = system
    if candidate_kind == "chain":
        candidate = Configuration("other-chain", 1, candidate.members, candidate.leader, machine.active.digest)
    elif candidate_kind == "predecessor":
        candidate = Configuration(candidate.chain, 1, candidate.members, candidate.leader, "0" * 64)
    elif candidate_kind == "size":
        members = tuple(f"node-{i:02}" for i in range(7))
        candidate = Configuration(candidate.chain, 1, members, members[0], machine.active.digest)
    else:
        members = ("unknown-0", "unknown-1", "unknown-2", "unknown-3")
        candidate = Configuration(candidate.chain, 1, members, members[0], machine.active.digest)
    assert_rejected_without_mutation(machine, order(machine, keys, {
        "type": "PREPARE", "candidate": candidate.to_dict(), "transition_id": "transition-1",
    }))


@pytest.mark.parametrize("command", [
    {"type": []}, {"type": "UNKNOWN"}, {"type": "APPLY", "state": []},
    {"type": "APPLY", "state": {}, "extra": 1},
    {"type": "ABORT", "transition_id": "unknown"},
])
def test_malformed_or_out_of_phase_commands_are_atomic(system, command):
    machine, _, keys, _ = system
    assert_rejected_without_mutation(machine, order(machine, keys, command))


def test_restore_checks_every_order_and_external_genesis_and_state(system):
    machine, candidate, keys, registry = system
    initial = machine.application_state
    genesis = machine.active
    prepare(machine, candidate, keys)
    machine.apply_order(order(machine, keys, {"type": "ABORT", "transition_id": "transition-1"}))
    exported = machine.export_state()
    restored = EpochMachine.from_state(exported, registry, expected_genesis=genesis,
                                      expected_initial_state=initial, expected_log_head=machine.log_head)
    assert restored.sequence == 2
    corrupted = deepcopy(exported)
    corrupted["orders"][0]["body"]["command"]["transition_id"] = "tampered"
    with pytest.raises(ProtocolRejected):
        EpochMachine.from_state(corrupted, registry, expected_genesis=genesis)
    truncated = deepcopy(exported)
    truncated["orders"].pop()
    with pytest.raises(ProtocolRejected):
        EpochMachine.from_state(truncated, registry, expected_log_head=machine.log_head)
    with pytest.raises(ProtocolRejected):
        EpochMachine.from_state(exported, registry, expected_initial_state={})
    other = Configuration("wrong-root", 0, genesis.members, genesis.leader)
    with pytest.raises(ProtocolRejected):
        EpochMachine.from_state(exported, registry, expected_genesis=other)


def test_replicas_replay_same_ordered_prefix_to_identical_state(system):
    machine, candidate, keys, registry = system
    twin = EpochMachine(machine.active, registry, machine.application_state)
    stream = []
    first = order(machine, keys, {"type": "APPLY", "state": {"pending": ["revocation-4"]}})
    stream.append(first)
    machine.apply_order(first)
    stream.append(prepare(machine, candidate, keys))
    qc = ready(machine, candidate, keys)
    activate = order(machine, keys, {
        "type": "ACTIVATE", "transition_id": "transition-1", "ready": qc.to_dict(),
    })
    stream.append(activate)
    machine.apply_order(activate)
    for cert in stream:
        twin.apply_order(Certificate.from_dict(cert.to_dict()))
    assert twin.export_state() == machine.export_state()
    assert twin.snapshot() == machine.snapshot()


def test_registry_is_pinned_against_external_key_replacement_and_admission(system):
    machine, _, keys, registry = system
    original_config = machine.active
    # A caller replacing a key after construction cannot redirect trust.
    registry[original_config.members[0]] = registry["node-13"]
    machine.apply_order(order(machine, keys, {"type": "APPLY", "state": {"accepted": True}}))
    assert machine.application_height == 1
    # Nor can externally extending that dictionary admit a new identity.
    extra_keys = fixture_keys(("extra-0", "extra-1", "extra-2", "extra-3"))
    registry.update(public_registry(extra_keys))
    candidate = Configuration(original_config.chain, 1, tuple(sorted(extra_keys)),
                              "extra-0", original_config.digest)
    assert_rejected_without_mutation(machine, order(machine, keys, {
        "type": "PREPARE", "candidate": candidate.to_dict(), "transition_id": "unadmitted",
    }))


def test_duplicate_key_identity_registry_is_rejected_at_construction(system):
    machine, _, _, registry = system
    registry["node-01"] = registry["node-00"]
    with pytest.raises(ProtocolRejected):
        EpochMachine(machine.active, registry)


def test_application_validator_rejects_atomically_and_receives_owned_copies(system):
    original, _, keys, registry = system

    def monotonic(previous, proposed):
        old_counter = previous["counter"]
        proposed_counter = proposed.get("counter", -1)
        previous["counter"] = -100  # Mutating callback arguments cannot alter state.
        proposed["counter"] = -200
        if proposed_counter <= old_counter:
            raise ProtocolRejected("counter must increase")

    machine = EpochMachine(original.active, registry, {"counter": 1}, monotonic)
    assert_rejected_without_mutation(machine, order(machine, keys, {
        "type": "APPLY", "state": {"counter": 0},
    }))
    machine.apply_order(order(machine, keys, {"type": "APPLY", "state": {"counter": 2}}))
    assert machine.application_state == {"counter": 2}
    assert machine.application_height == 1
    restored = EpochMachine.from_state(machine.export_state(), registry,
                                      application_validator=monotonic,
                                      expected_genesis=original.active,
                                      expected_initial_state={"counter": 1})
    assert restored.application_state == {"counter": 2}


def test_false_validator_result_and_replayed_invalid_history_are_rejected(system):
    original, _, keys, registry = system
    validate = lambda previous, proposed: proposed.get("counter", -1) > previous["counter"]
    strict = EpochMachine(original.active, registry, {"counter": 1}, validate)
    assert_rejected_without_mutation(strict, order(strict, keys, {
        "type": "APPLY", "state": {"counter": 0},
    }))
    permissive = EpochMachine(original.active, registry, {"counter": 1})
    permissive.apply_order(order(permissive, keys, {"type": "APPLY", "state": {"counter": 0}}))
    with pytest.raises(ProtocolRejected):
        EpochMachine.from_state(permissive.export_state(), registry,
                                application_validator=validate,
                                expected_genesis=original.active,
                                expected_initial_state={"counter": 1})
