"""Historical proof imports authenticate input without copying unrelated state.

Fixture certificates express assumed ordered logs; these are validity,
rollback and local-work checks, not distributed consensus measurements.
"""
from copy import deepcopy

import pytest

from abobft.common import Certificate, Configuration, ProtocolRejected, fixture_certificate
from abobft.continuity import ContinuityLedger
from abobft.harness import FixtureHierarchy
from abobft.keys import KeyOwner
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.node import ProofJournal
from abobft.stage2.voting import Replica
from abobft.stage3.evidence import EvidenceBook


def record(chain, certificate):
    return dict(chain=chain, certificate=certificate.to_dict())


def setup_source():
    fixture = FixtureHierarchy(seed=2026120301)
    roots = {chain: config.to_dict() for chain, config in fixture.genesis.items()}
    initial = {chain: ContinuityLedger(chain).snapshot() for chain in fixture.chains}
    adapter = Stage2Adapter(fixture.genesis["global-0"], fixture.registry,
        initial["global-0"], ledger=True, parents=fixture.parents)
    owner = KeyOwner(2026120301, "local-0", 0)
    local = fixture.append_operations("local-0", [owner.operation("register", 0)])
    regional = fixture.apply("regional-0", fixture.ledger("regional-0").snapshot())
    return fixture, roots, initial, adapter, owner, local, regional


def state(adapter):
    return {chain: history.to_dict() for chain, history in adapter.proofs.items()}


def test_historical_batch_keeps_identities_and_avoids_rollback_copy(monkeypatch):
    _, roots, initial, adapter, _, local, regional = setup_source()
    records = [record("local-0", local), record("regional-0", regional)]
    adapter.install_proof_orders(records, roots, initial)
    identities = dict(adapter.proofs)
    before = state(adapter)

    def forbidden_copy(*args, **kwargs):
        raise AssertionError("historical imports must not clone the proof graph")

    monkeypatch.setattr("abobft.stage2.application.deepcopy", forbidden_copy)
    adapter.install_proof_orders(records * 3, roots, initial)
    assert state(adapter) == before
    assert all(adapter.proofs[chain] is history for chain, history in identities.items())


@pytest.mark.parametrize("attack", ["signature", "conflict", "configuration", "quorum", "duplicate_signer", "chain"])
def test_historical_fast_path_still_authenticates_every_incoming_record(attack):
    _, roots, initial, adapter, _, local, _ = setup_source()
    good = record("local-0", local)
    adapter.install_proof_orders([good], roots, initial)
    before = state(adapter)
    own = adapter.history
    bad = deepcopy(good)
    if attack == "signature":
        bad["certificate"]["signatures"][0]["signature"] = "00" * 64
    elif attack == "conflict":
        bad["certificate"]["body"]["command"]["state"]["operations"] = {}
    elif attack == "configuration":
        bad["certificate"]["body"]["configuration"] = "00" * 32
    elif attack == "quorum":
        bad["certificate"]["signatures"] = bad["certificate"]["signatures"][:2]
    elif attack == "duplicate_signer":
        bad["certificate"]["signatures"][1] = deepcopy(bad["certificate"]["signatures"][0])
    else:
        bad["chain"] = "regional-0"
    with pytest.raises(ProtocolRejected):
        adapter.install_proof_orders([good, bad], roots, initial)
    assert state(adapter) == before and adapter.history is own


def test_alternative_valid_signer_quorum_is_verified_and_not_installed_as_conflict():
    fixture, roots, initial, adapter, _, local, _ = setup_source()
    adapter.install_proof_orders([record("local-0", local)], roots, initial)
    alternate = fixture_certificate("ORDER", local.body, fixture.genesis["local-0"],
        fixture.keys, signers=fixture.nodes["local-0"][1:4])
    assert alternate.digest == local.digest and alternate.to_dict() != local.to_dict()
    before = state(adapter)
    adapter.install_proof_orders([record("local-0", alternate)], roots, initial)
    assert state(adapter) == before


def test_cross_epoch_duplicate_uses_the_historical_configuration():
    fixture, roots, initial, adapter, _, local, _ = setup_source()
    fixture.prepare("local-0")
    fixture.activate("local-0", fixture.ready("local-0"))
    current = fixture.apply("local-0", fixture.ledger("local-0").snapshot())
    records = [dict(chain="local-0", certificate=row)
        for row in fixture.histories["local-0"].to_dict()["orders"]]
    adapter.install_proof_orders(records, roots, initial)
    adapter.install_proof_orders([record("local-0", local), record("local-0", current)], roots, initial)
    assert adapter.proofs["local-0"].active.epoch == 1
    bad = local.to_dict()
    bad["signatures"] = current.to_dict()["signatures"]
    before = state(adapter)
    with pytest.raises(ProtocolRejected):
        adapter.install_proof_orders([dict(chain="local-0", certificate=bad)], roots, initial)
    assert state(adapter) == before


def test_mixed_advancing_batch_retains_complete_cross_chain_rollback(monkeypatch):
    fixture, roots, initial, adapter, owner, local, regional = setup_source()
    adapter.install_proof_orders([record("local-0", local), record("regional-0", regional)], roots, initial)
    next_local = fixture.append_operations("local-0", [owner.operation("rotate", 1)])
    next_regional = fixture.apply("regional-0", fixture.ledger("regional-0").snapshot())
    before = state(adapter)
    own = adapter.history
    calls = []
    original = deepcopy

    def counted(value, *args, **kwargs):
        calls.append(value is adapter.proofs)
        return original(value, *args, **kwargs)

    monkeypatch.setattr("abobft.stage2.application.deepcopy", counted)
    with pytest.raises(ProtocolRejected):
        adapter.install_proof_orders([record("local-0", local), record("local-0", next_local),
            record("regional-0", next_regional), {"bad": True}], roots, initial)
    assert calls == [True]
    assert state(adapter) == before and adapter.history is own
    for history in adapter.proofs.values():
        assert history.machine._application_validator.histories is adapter.proofs
    adapter.install_proof_orders([record("local-0", next_local), record("regional-0", next_regional)], roots, initial)
    assert adapter.proofs["local-0"].sequence == adapter.proofs["regional-0"].sequence == 2


def test_new_chain_and_all_prior_advances_roll_back_on_invalid_tail():
    fixture, roots, initial, adapter, owner, local, regional = setup_source()
    next_local = fixture.append_operations("local-0", [owner.operation("rotate", 1)])
    before = state(adapter)
    with pytest.raises(ProtocolRejected):
        adapter.install_proof_orders([record("local-0", local), record("local-0", next_local),
            record("regional-0", regional), {"bad": True}], roots, initial)
    assert state(adapter) == before and set(adapter.proofs) == {"global-0"}


@pytest.mark.parametrize("attack", ["missing_root", "wrong_genesis", "wrong_initial"])
def test_new_history_remains_pinned_to_caller_roots(attack):
    _, roots, initial, adapter, _, local, _ = setup_source()
    before = state(adapter)
    if attack == "missing_root":
        del roots["local-0"]
    elif attack == "wrong_genesis":
        roots["local-0"] = roots["regional-0"]
    else:
        initial["local-0"]["operations"]["untrusted"] = {}
    with pytest.raises(ProtocolRejected):
        adapter.install_proof_orders([record("local-0", local)], roots, initial)
    assert state(adapter) == before


@pytest.mark.parametrize("malformed", [None, {}, [], [{"chain": []}], [{"chain": "local-0", "certificate": {"body": {"sequence": True}}}]])
def test_classifier_never_turns_malformed_batches_into_mutating_unbacked_work(malformed):
    _, roots, initial, adapter, _, _, _ = setup_source()
    before = state(adapter)
    if malformed == []:
        adapter.install_proof_orders(malformed, roots, initial)
    else:
        with pytest.raises(ProtocolRejected):
            adapter.install_proof_orders(malformed, roots, initial)
    assert state(adapter) == before


def test_direct_historical_lookup_is_isolated_and_checks_position():
    fixture, _, _, _, _, local, _ = setup_source()
    history = fixture.histories["local-0"]
    found = history.order_record(1)
    assert found == local.to_dict()
    found["body"]["command"]["state"]["operations"].clear()
    assert history.order_record(1) == local.to_dict()
    for sequence in [False, True, 0, -1, 1.0, "1", 2]:
        with pytest.raises(ProtocolRejected):
            history.order_record(sequence)


def test_own_historical_import_does_not_advance_consensus_or_skip_signature_checks(monkeypatch):
    fixture, roots, initial, adapter, _, _, _ = setup_source()
    own_order = fixture.apply("global-0", fixture.ledger("global-0").snapshot())
    adapter.apply_order(own_order)
    own = adapter.history
    before = state(adapter)

    def forbidden_copy(*args, **kwargs):
        raise AssertionError("own historical import must not clone the proof graph")

    monkeypatch.setattr("abobft.stage2.application.deepcopy", forbidden_copy)
    adapter.install_proof_orders([record("global-0", own_order)], roots, initial)
    bad = own_order.to_dict()
    bad["signatures"][0]["signature"] = "00" * 64
    with pytest.raises(ProtocolRejected):
        adapter.install_proof_orders([dict(chain="global-0", certificate=bad)], roots, initial)
    assert adapter.history is own and adapter.sequence == 1 and state(adapter) == before


def test_evidence_book_prefix_durability_and_restart_remain_unchanged(tmp_path):
    fixture, roots, initial, _, _, local, _ = setup_source()
    path = tmp_path / "replica.sqlite"

    def open_book():
        chain = "regional-0"
        nodes = fixture.nodes[chain]
        adapter = Stage2Adapter(fixture.genesis[chain], fixture.registry, initial[chain],
            ledger=True, parents=fixture.parents, admitted_nodes=nodes)
        journal = ProofJournal(path, roots, initial)
        replica = Replica(nodes[0], fixture.keys[nodes[0]], fixture.registry, adapter, path,
            before_replay=journal.before_replay, participants=nodes)
        journal.finish_replay()
        return EvidenceBook(adapter, replica, journal, roots, initial)

    book = open_book()
    good = record("local-0", local)
    try:
        with pytest.raises(ProtocolRejected):
            book.install([good, {"bad": True}])
        assert book.adapter.proofs["local-0"].sequence == 1 and book.get_cursor("peer") == 0
        assert book.export() == [good]
    finally:
        book.replica.close()
        book.journal.close()
    recovered = open_book()
    try:
        recovered.install([good])
        assert recovered.export() == [good]
        assert recovered.journal.connection.execute("SELECT COUNT(*) FROM stage2_proof_events").fetchone()[0] == 1
        assert recovered.get_cursor("peer") == 0
    finally:
        recovered.replica.close()
        recovered.journal.close()
