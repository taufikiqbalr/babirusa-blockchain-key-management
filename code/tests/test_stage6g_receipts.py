"""Receipt encoding correctness; fixture signatures do not execute consensus."""
from copy import deepcopy

import pytest

from abobft.common import Certificate, ProtocolRejected, canonical, fixture_certificate
from abobft.continuity import ContinuityLedger, EpochHistory
from abobft.harness import FixtureHierarchy
from abobft.keys import KeyOwner
from abobft.stage6g import receipts
from abobft.stage6g.receipts import (
    RECEIPT_SCHEMA, REFERENCE_FIELDS, candidate_compact_parent_receipt,
    candidate_from_receipt_reference, is_receipt_reference,
)
from abobft.validation import LedgerValidator


def pending():
    system = FixtureHierarchy(seed=2026103007)
    owner = KeyOwner(703, "local-0", 0)
    operation = owner.operation("register-1", 0)
    order = system.append_operations("local-0", [operation])
    checkpoint = system.checkpoint("local-0", order)
    system.queue(checkpoint)
    parent = system.deliver(checkpoint)
    return system, owner, checkpoint, parent


def compact(system, checkpoint, parent):
    return candidate_compact_parent_receipt(system.ledger("local-0"), parent,
        system.histories["regional-0"], checkpoint.digest)


def validate(system, state):
    return LedgerValidator("local-0", system.histories, system.parents)(
        system.ledger("local-0").snapshot(), state)


def test_reference_preserves_exact_checks_and_requires_source_apply_for_durability():
    system, owner, checkpoint, parent = pending()
    before = system.ledger("local-0").snapshot()
    full = system.ledger("local-0").candidate_parent_receipt(
        parent, system.histories["regional-0"], checkpoint.digest)
    candidate = compact(system, checkpoint, parent)
    entry = candidate["receipts"][checkpoint.digest]
    assert set(entry) == REFERENCE_FIELDS
    assert entry["schema"] == RECEIPT_SCHEMA
    assert entry["parent_order"] == parent.digest
    assert entry["parent_sequence"] == parent.body["sequence"]
    assert entry["parent_configuration"] == parent.body["configuration"]
    assert entry["checkpoint"] == checkpoint.to_dict()
    assert "parent_certificate" not in entry
    assert len(canonical(entry)) < len(canonical(full["receipts"][checkpoint.digest]))
    assert candidate["operations"] == full["operations"] == before["operations"]
    assert candidate["key_records"] == full["key_records"] == before["key_records"]
    assert validate(system, candidate)
    assert system.ledger("local-0").snapshot() == before
    system.apply("local-0", candidate)
    assert not system.ledger("local-0").snapshot()["pending_exports"]
    assert system.ledger("local-0").snapshot()["key_records"][owner.owner_id]["version"] == 1


@pytest.mark.parametrize("value", [None, {}, [], "v2", {"schema": "unknown"}])
def test_marker_is_not_implicit_or_an_authorization_claim(value):
    assert not is_receipt_reference(value)
    assert is_receipt_reference({"schema": RECEIPT_SCHEMA})


@pytest.mark.parametrize("field,value", [
    ("schema", "abobft-parent-receipt/v3"),
    ("schema", True),
    ("parent_chain", "global-0"),
    ("parent_chain", None),
    ("parent_order", "0" * 64),
    ("parent_order", "g" * 64),
    ("parent_configuration", "0" * 64),
    ("parent_configuration", "not-a-digest"),
    ("parent_sequence", True),
    ("parent_sequence", 1.0),
    ("parent_sequence", 0),
    ("parent_sequence", 999),
    ("parent_epoch", True),
    ("parent_epoch", 0.0),
    ("parent_epoch", -1),
    ("parent_epoch", 1),
    ("application_height", True),
    ("application_height", 1.0),
    ("application_height", 0),
    ("application_height", 999),
    ("checkpoint", {}),
    ("checkpoint", []),
])
def test_metadata_substitution_is_rejected_without_source_mutation(field, value):
    system, _, checkpoint, parent = pending()
    before = system.histories["local-0"].to_dict()
    candidate = compact(system, checkpoint, parent)
    candidate["receipts"][checkpoint.digest][field] = value
    with pytest.raises(ProtocolRejected):
        validate(system, candidate)
    assert system.histories["local-0"].to_dict() == before


@pytest.mark.parametrize("mutation", ["extra", "missing", "full_and_reference", "bad_checkpoint_signers"])
def test_reference_schema_and_exact_queued_certificate_are_binding(mutation):
    system, _, checkpoint, parent = pending()
    candidate = compact(system, checkpoint, parent)
    entry = candidate["receipts"][checkpoint.digest]
    if mutation == "extra":
        entry["unexpected"] = 1
    elif mutation == "missing":
        del entry["parent_epoch"]
    elif mutation == "full_and_reference":
        entry["parent_certificate"] = parent.to_dict()
    else:
        entry["checkpoint"]["signatures"][0]["signature"] = "00" * 64
    with pytest.raises(ProtocolRejected):
        validate(system, candidate)


@pytest.mark.parametrize("forgery", ["bad_signature", "undersized", "unauthorized"])
def test_known_content_digest_does_not_bypass_supplied_signer_verification(forgery):
    system, _, checkpoint, parent = pending()
    if forgery == "unauthorized":
        invalid = fixture_certificate("ORDER", parent.body,
            system.histories["regional-0"].genesis, system.keys,
            signers=system.nodes["regional-0"][4:7])
    else:
        raw = parent.to_dict()
        if forgery == "bad_signature":
            raw["signatures"][0]["signature"] = "00" * 64
        else:
            raw["signatures"] = raw["signatures"][:2]
        invalid = Certificate.from_dict(raw)
    assert invalid.digest == parent.digest
    before = system.ledger("local-0").snapshot()
    with pytest.raises(ProtocolRejected):
        compact(system, checkpoint, invalid)
    assert system.ledger("local-0").snapshot() == before


def test_alternate_valid_parent_signer_subset_has_same_reference_and_preserves_authentication():
    system, _, checkpoint, parent = pending()
    config = system.histories["regional-0"].genesis
    alternate = fixture_certificate("ORDER", parent.body, config, system.keys,
        signers=config.members[1:])
    assert alternate.to_dict() != parent.to_dict() and alternate.digest == parent.digest
    assert canonical(compact(system, checkpoint, alternate)) == canonical(compact(system, checkpoint, parent))


def test_builder_and_each_resolver_call_freshly_verify_the_parent_quorum(monkeypatch):
    system, _, checkpoint, parent = pending()
    original = receipts.verify_certificate
    calls = []

    def counted(*args, **kwargs):
        calls.append(args[0].to_dict())
        return original(*args, **kwargs)

    monkeypatch.setattr(receipts, "verify_certificate", counted)
    candidate = compact(system, checkpoint, parent)
    entry = candidate["receipts"][checkpoint.digest]
    for _ in range(2):
        resolved = candidate_from_receipt_reference(system.ledger("local-0"), entry,
            system.histories["regional-0"], checkpoint.digest)
        assert canonical(resolved) == canonical(candidate)
    assert len(calls) == 3


def test_resolver_rejects_forged_quorum_even_when_historical_content_digest_matches(monkeypatch):
    system, _, checkpoint, parent = pending()
    candidate = compact(system, checkpoint, parent)
    entry = candidate["receipts"][checkpoint.digest]
    forged = parent.to_dict()
    forged["signatures"][0]["signature"] = "00" * 64
    history = system.histories["regional-0"]
    monkeypatch.setattr(history, "order_record", lambda sequence: deepcopy(forged))
    with pytest.raises(ProtocolRejected, match="signature"):
        candidate_from_receipt_reference(system.ledger("local-0"), entry, history, checkpoint.digest)


def test_parent_prefix_is_required_even_with_genuine_standalone_order_quorum():
    system, _, checkpoint, parent = pending()
    real = system.histories["regional-0"]
    empty = EpochHistory(real.genesis, system.registry,
        application_state=ContinuityLedger("regional-0").snapshot())
    with pytest.raises(ProtocolRejected):
        candidate_compact_parent_receipt(system.ledger("local-0"), parent, empty, checkpoint.digest)


def test_non_apply_order_and_bare_checkpoint_cannot_make_receipt_reference():
    system, _, checkpoint, parent = pending()
    prepare = system.prepare("regional-0")
    for certificate in (prepare, checkpoint):
        with pytest.raises(ProtocolRejected):
            compact(system, checkpoint, certificate)


def test_valid_parent_order_without_exact_anchor_cannot_discharge_pending_export():
    system, owner, checkpoint, _ = pending()
    new_order = system.append_operations("local-0", [owner.operation("rotate-2", 1)])
    following = system.checkpoint("local-0", new_order)
    system.queue(following)
    no_anchor = Certificate.from_dict(system.histories["regional-0"].order_record(1))
    with pytest.raises(ProtocolRejected, match="anchor"):
        compact(system, following, no_anchor)
    candidate = compact(system, checkpoint, no_anchor)
    assert following.digest in candidate["pending_exports"]


def test_mixed_receipts_preserve_legacy_record_and_another_pending_obligation():
    system, owner, checkpoint, parent = pending()
    system.acknowledge(checkpoint, parent)
    old = system.ledger("local-0").snapshot()["receipts"][checkpoint.digest]
    assert "parent_certificate" in old
    order2 = system.append_operations("local-0", [owner.operation("rotate-2", 1)])
    cp2 = system.checkpoint("local-0", order2)
    system.queue(cp2)
    parent2 = system.deliver(cp2)
    order3 = system.append_operations("local-0", [owner.operation("revoke-3", 2, "revoke")])
    cp3 = system.checkpoint("local-0", order3)
    system.queue(cp3)
    before = system.ledger("local-0").snapshot()
    candidate = compact(system, cp2, parent2)
    assert canonical(candidate["receipts"][checkpoint.digest]) == canonical(old)
    assert candidate["pending_exports"][cp3.digest] == before["pending_exports"][cp3.digest]
    system.apply("local-0", candidate)
    assert is_receipt_reference(system.ledger("local-0").snapshot()["receipts"][cp2.digest])


@pytest.mark.parametrize("legacy", [False, True])
def test_duplicate_receipt_does_not_rewrite_either_existing_representation(legacy):
    system, _, checkpoint, parent = pending()
    if legacy:
        system.acknowledge(checkpoint, parent)
    else:
        system.apply("local-0", compact(system, checkpoint, parent))
    before = system.ledger("local-0").snapshot()
    assert canonical(compact(system, checkpoint, parent)) == canonical(before)
    assert validate(system, deepcopy(before))


@pytest.mark.parametrize("mutation", ["delete_original", "delete_second_debt", "change_key", "second_receipt"])
def test_compact_receipt_does_not_authorize_other_state_changes(mutation):
    system, owner, checkpoint, parent = pending()
    next_order = system.append_operations("local-0", [owner.operation("rotate-2", 1)])
    following = system.checkpoint("local-0", next_order)
    system.queue(following)
    candidate = compact(system, checkpoint, parent)
    if mutation == "delete_original":
        candidate["operations"].clear()
    elif mutation == "delete_second_debt":
        del candidate["pending_exports"][following.digest]
    elif mutation == "change_key":
        candidate["key_records"][owner.owner_id]["kind"] = "revoke"
    else:
        candidate["receipts"][following.digest] = deepcopy(candidate["receipts"][checkpoint.digest])
    with pytest.raises(ProtocolRejected):
        validate(system, candidate)


@pytest.mark.parametrize("value", [True, 1.0])
@pytest.mark.parametrize("legacy", [False, True])
def test_noop_cannot_mutate_existing_receipt_integer_metadata(value, legacy):
    system, _, checkpoint, parent = pending()
    if legacy:
        system.acknowledge(checkpoint, parent)
    else:
        system.apply("local-0", compact(system, checkpoint, parent))
    before = system.ledger("local-0").snapshot()
    changed = deepcopy(before)
    changed["receipts"][checkpoint.digest]["application_height"] = value
    assert changed == before  # The protocol must not use Python's scalar equality.
    assert canonical(changed) != canonical(before)
    with pytest.raises(ProtocolRejected):
        validate(system, changed)


@pytest.mark.parametrize("value", [True, 1.0])
def test_candidate_equality_rejects_python_equal_changes_outside_new_receipt(value):
    system, owner, checkpoint, parent = pending()
    candidate = compact(system, checkpoint, parent)
    candidate["key_records"][owner.owner_id]["version"] = value
    with pytest.raises(ProtocolRejected):
        validate(system, candidate)


def test_old_epoch_parent_receipt_remains_valid_after_disjoint_parent_activation():
    system, _, checkpoint, parent = pending()
    old_members = set(system.histories["regional-0"].active.members)
    system.prepare("regional-0")
    system.activate("regional-0", system.ready("regional-0"))
    assert not old_members & set(system.histories["regional-0"].active.members)
    candidate = compact(system, checkpoint, parent)
    assert candidate["receipts"][checkpoint.digest]["parent_epoch"] == 0
    system.apply("local-0", candidate)
    assert not system.ledger("local-0").snapshot()["pending_exports"]
