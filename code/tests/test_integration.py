from copy import deepcopy

import pytest

from abobft.common import Certificate, Configuration, ProtocolRejected, fixture_certificate
from abobft.continuity import ContinuityLedger, EpochHistory
from abobft.harness import FixtureHierarchy
from abobft.keys import KeyOwner


def setup_pending():
    system = FixtureHierarchy()
    owner = KeyOwner(100,"local-0",0)
    first = owner.operation("register-1",0)
    order = system.append_operations("local-0",[first])
    checkpoint = system.checkpoint("local-0",order)
    system.queue(checkpoint)
    return system,owner,checkpoint


def test_delayed_old_epoch_checkpoint_survives_disjoint_activation_and_three_tier_relay():
    system,owner,checkpoint=setup_pending()
    initial = system.ledger("local-0").snapshot()
    system.prepare("local-0")
    assert system.histories["local-0"].machine.snapshot()["application_state"] == initial
    system.activate("local-0",system.ready("local-0"))
    assert system.histories["local-0"].active.epoch == 1
    assert system.ledger("local-0").snapshot()["pending_exports"] == initial["pending_exports"]
    # No parent response was needed for local activation. The epoch-zero
    # checkpoint is delivered only now, after the new local epoch is active.
    parent_order=system.deliver(checkpoint)
    system.acknowledge(checkpoint,parent_order)
    assert not system.ledger("local-0").snapshot()["pending_exports"]
    regional_cp=system.checkpoint("regional-0",parent_order)
    system.queue(regional_cp)
    global_order=system.deliver(regional_cp)
    system.acknowledge(regional_cp,global_order)
    assert set(system.ledger("global-0").snapshot()["operations"]) == {"register-1"}
    assert system.ledger("global-0").snapshot()["key_records"][owner.owner_id]["kind"] == "register"


def test_rotation_and_revocation_continue_in_new_epoch_and_remote_state_cannot_roll_back():
    system,owner,checkpoint=setup_pending()
    first_parent=system.deliver(checkpoint)
    system.acknowledge(checkpoint,first_parent)
    regional1=system.checkpoint("regional-0",first_parent)
    system.queue(regional1)
    global1=system.deliver(regional1)
    system.acknowledge(regional1,global1)
    system.prepare("local-0")
    system.activate("local-0",system.ready("local-0"))
    operations=[owner.operation("rotate-2",1),owner.operation("revoke-3",2,"revoke")]
    final_local=system.append_operations("local-0",operations)
    cp2=system.checkpoint("local-0",final_local)
    system.queue(cp2)
    # A remote chain still has the prior version until actual parent commits.
    assert system.ledger("global-0").snapshot()["key_records"][owner.owner_id]["version"] == 1
    parent2=system.deliver(cp2)
    system.acknowledge(cp2,parent2)
    regional2=system.checkpoint("regional-0",parent2)
    system.queue(regional2)
    global2=system.deliver(regional2)
    system.acknowledge(regional2,global2)
    final=system.ledger("global-0").snapshot()
    assert len(final["operations"]) == 3
    assert final["key_records"][owner.owner_id]["kind"] == "revoke"
    # Duplicate network delivery is an idempotent ledger candidate.
    assert system.ledger("regional-0").candidate_accept_checkpoint(cp2,system.histories["local-0"]) == system.ledger("regional-0").snapshot()


@pytest.mark.parametrize("mutation",["drop_pending","drop_original","change_key","fake_receipt","change_parent","extra_field"])
def test_even_quorum_signed_arbitrary_state_mutations_fail_external_validity(mutation):
    system,owner,checkpoint=setup_pending()
    history=system.histories["local-0"]
    before=history.to_dict()
    bad=system.ledger("local-0").snapshot()
    if mutation == "drop_pending": bad["pending_exports"].clear()
    elif mutation == "drop_original": bad["operations"].clear()
    elif mutation == "change_key": bad["key_records"][owner.owner_id]["kind"]="revoke"
    elif mutation == "fake_receipt":
        bad["receipts"][checkpoint.digest]={"parent_chain":"regional-0","parent_certificate":{}}
        bad["pending_exports"].clear()
    elif mutation == "change_parent": bad["pending_exports"][checkpoint.digest]["destination_chain"]="global-0"
    else: bad["new_unvalidated_field"]={}
    with pytest.raises(ProtocolRejected): system.apply("local-0",bad)
    assert history.to_dict() == before


def test_bare_network_receipt_does_not_discharge_finalized_obligation():
    system,_,checkpoint=setup_pending()
    before=system.ledger("local-0").snapshot()
    network_ack=fixture_certificate("READY",{"received":checkpoint.digest},system.histories["regional-0"].active,system.keys)
    with pytest.raises(ProtocolRejected): system.acknowledge(checkpoint,network_ack)
    assert system.ledger("local-0").snapshot() == before


def test_aborted_ready_cannot_activate_after_application_resumes():
    system,_,checkpoint=setup_pending()
    system.prepare("local-0",transition_id="aborted")
    ready=system.ready("local-0")
    system.abort("local-0")
    before=system.histories["local-0"].to_dict()
    with pytest.raises(ProtocolRejected):
        system.order("local-0",dict(type="ACTIVATE",transition_id="aborted",ready=ready.to_dict()))
    assert system.histories["local-0"].to_dict() == before
    assert checkpoint.digest in system.ledger("local-0").snapshot()["pending_exports"]


def test_wrong_hierarchy_edge_is_rejected_even_with_valid_source_certificates():
    system,_,checkpoint=setup_pending()
    original_order=Certificate.from_dict(system.orders[0]["certificate"])
    bypass=system.checkpoint("local-0",original_order,destination="global-0")
    with pytest.raises(ProtocolRejected): system.queue(bypass)
    # Directly proposing a correctly signed checkpoint at an unauthorized
    # destination also fails the integrated consensus application validator.
    state=system.ledger("global-0").candidate_accept_checkpoint(bypass,system.histories["local-0"])
    with pytest.raises(ProtocolRejected): system.apply("global-0",state)


def test_authenticated_history_restore_pins_expected_head_and_rechecks_state_validity():
    system,_,checkpoint=setup_pending()
    history=system.histories["local-0"]
    serialized=history.to_dict()
    restored=EpochHistory.from_dict(serialized,system.registry,
        expected_genesis=system.genesis["local-0"],
        expected_initial_state=ContinuityLedger("local-0").snapshot(),
        expected_log_head=history.log_head,
        application_validator=history.machine._application_validator)
    assert restored.to_dict() == serialized
    truncated=deepcopy(serialized)
    truncated["orders"].pop()
    with pytest.raises(ProtocolRejected):
        EpochHistory.from_dict(truncated,system.registry,
            expected_genesis=system.genesis["local-0"],
            expected_initial_state=ContinuityLedger("local-0").snapshot(),expected_log_head=history.log_head)
