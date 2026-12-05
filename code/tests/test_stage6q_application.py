"""Every validator site, authenticated replay and real local BFT integration."""
from collections import deque
from copy import deepcopy

import pytest

from abobft.common import Certificate, ProtocolRejected, canonical
from abobft.continuity import ContinuityLedger
from abobft.harness import FixtureHierarchy
from abobft.keys import KeyOwner
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.node import ProofJournal
from abobft.stage2.voting import Replica
from abobft.stage3.evidence import EvidenceBook
from abobft.stage6i.application import AtomicProofAdapter
from abobft.stage6k.batches import candidate_batch
from abobft.stage6o.audit import audit_digest_commit_proof
from abobft.stage6o.voting import DigestVoteReplica
from abobft.stage6q.application import AnchorTrialAdapter, _bound
from abobft.stage6q.validation import AnchorTrialLedgerValidator
from abobft.validation import LedgerValidator
from test_stage6g_replay import assumed_cycle


def setup(fixture, chain="regional-0", *, guard=True, atomic=False, base=False):
    roots = {name: genesis.to_dict() for name, genesis in fixture.genesis.items()}
    initial = {name: ContinuityLedger(name).snapshot() for name in fixture.chains}
    cls = Stage2Adapter if base else AnchorTrialAdapter
    kwargs = {} if base else {"anchor_trial_guard": guard, "atomic_proof_import": atomic}
    adapter = cls(fixture.genesis[chain], fixture.registry, initial[chain], ledger=True,
        parents=fixture.parents, admitted_nodes=fixture.nodes[chain], **kwargs)
    return adapter, roots, initial


def row(chain, cert):
    return {"chain": chain, "certificate": cert.to_dict()}


def feed(adapter, records, roots, initial):
    for record in records:
        if record["chain"] == adapter.genesis.chain:
            adapter.apply_order(record["certificate"])
        else:
            adapter.install_proof_orders([record], roots, initial)


def public(adapter):
    return canonical({chain: history.to_dict() for chain, history in adapter.proofs.items()})


def assert_validators(adapter, guard):
    expected = AnchorTrialLedgerValidator if guard else LedgerValidator
    for chain, history in adapter.proofs.items():
        validator = history.machine._application_validator
        assert type(validator) is expected
        assert validator.chain == chain and validator.histories is adapter.proofs
        assert validator.parent_by_chain == adapter.parents
        if guard:
            assert validator.anchor_trial_counters is adapter.anchor_trial_counters


@pytest.mark.parametrize("flag", [None, 0, 1, 1.0, "true", [], {}])
@pytest.mark.parametrize("name", ["anchor_trial_guard", "atomic_proof_import"])
def test_both_adapter_flags_require_exact_booleans(name, flag):
    fixture = FixtureHierarchy(seed=2026139702)
    with pytest.raises(ProtocolRejected, match="boolean"):
        AnchorTrialAdapter(fixture.genesis["regional-0"], fixture.registry, **{name: flag})


@pytest.mark.parametrize("guard", [False, True])
@pytest.mark.parametrize("atomic", [False, True])
def test_own_foreign_prevote_and_rollback_sites_share_the_assigned_validator(guard, atomic):
    fixture = FixtureHierarchy(seed=2026139703)
    local = fixture.append_operations("local-0", [KeyOwner(2026139703, "local-0", 0).operation("register", 0)])
    checkpoint = fixture.checkpoint("local-0", local)
    queued = fixture.queue(checkpoint)
    parent = fixture.deliver(checkpoint)
    adapter, roots, initial = setup(fixture, guard=guard, atomic=atomic)
    assert_validators(adapter, guard)
    adapter.install_proof_orders([row("local-0", local), row("local-0", queued)], roots, initial)
    assert_validators(adapter, guard)
    before = public(adapter)
    counters = adapter.anchor_trial_counters
    adapter.validate_order(parent.body)
    assert public(adapter) == before
    assert counters["key_trials_avoided"] == (1 if guard else 0)
    # Force rollback after an advancing foreign prefix; rollback must rebind
    # every callback to the live map and the same diagnostic Counter.
    later = fixture.apply("local-0", fixture.ledger("local-0").snapshot())
    with pytest.raises(ProtocolRejected):
        adapter.install_proof_orders([row("local-0", later), {"invalid": True}], roots, initial)
    assert public(adapter) == before
    assert_validators(adapter, guard)
    assert adapter.anchor_trial_counters is counters
    adapter.apply_order(parent)
    assert adapter.sequence == 1 and adapter.log_head == parent.digest
    assert_validators(adapter, guard)
    assert not adapter.atomic_import_counters["committed"]
    assert adapter.atomic_import_counters["fallback"] >= 2
    assert (counters["key_trials_avoided"] >= 3) is guard


@pytest.mark.parametrize("guard", [False, True])
@pytest.mark.parametrize("chain", ["local-0", "regional-0", "global-0"])
def test_three_lifecycles_mixed_receipts_disjoint_epochs_abort_and_witness_replay_match_base(guard, chain):
    fixture = FixtureHierarchy(seed=2026139704)
    owner = KeyOwner(2026139704, "local-0", 0)
    assumed_cycle(fixture, owner.operation("register", 0), compact=False)
    for tier in fixture.chains:
        old = fixture.histories[tier].active
        candidate = fixture.candidate(tier)
        assert not set(old.members) & set(candidate.members)
        fixture.prepare(tier, candidate)
        fixture.activate(tier, fixture.ready(tier))
    assumed_cycle(fixture, owner.operation("rotate", 1), compact=True)
    fixture.prepare("local-0", fixture.candidate("local-0", offset=8))
    fixture.abort("local-0")
    assumed_cycle(fixture, owner.operation("revoke", 2, "revoke"), compact=True)
    # A changed witness and an ordinary continuation are replayed through the
    # very same original batch-validity branch.
    others = [KeyOwner(2026139704, "local-0", i).operation("other-" + str(i), 3)
        for i in (1, 2)]
    batched = candidate_batch(fixture.ledger("local-0"), [
        {"kind": "key_update", "operations": [op]} for op in others], fixture.histories, fixture.parents)
    fixture.apply("local-0", batched)
    last = KeyOwner(2026139704, "local-0", 3).operation("carried", 4)
    fixture.append_operations("local-0", [last])
    adapter, roots, initial = setup(fixture, chain, guard=guard)
    baseline, _, _ = setup(fixture, chain, base=True)
    for record in fixture.orders:
        item = {name: record[name] for name in ("chain", "certificate")}
        feed(adapter, [item], roots, initial)
        feed(baseline, [item], roots, initial)
        assert public(adapter) == public(baseline)
        assert_validators(adapter, guard)
    assert adapter.machine.application_state["key_records"][owner.owner_id]["kind"] == "revoke"
    assert bool(adapter.anchor_trial_counters["key_trials_avoided"]) is guard


def make_book(path, fixture, chain, guard):
    adapter, roots, initial = setup(fixture, chain, guard=guard)
    nodes = fixture.nodes[chain]
    journal = ProofJournal(path, roots, initial)
    replica = Replica(nodes[0], fixture.keys[nodes[0]], fixture.registry, adapter, path,
        before_replay=journal.before_replay, participants=nodes)
    journal.finish_replay()
    return EvidenceBook(adapter, replica, journal, roots, initial)


def close(book):
    book.replica.close()
    book.journal.close()


@pytest.mark.parametrize("original_guard,recovered_guard", [(False, False), (False, True), (True, False), (True, True)])
def test_real_proof_journal_cold_restart_and_semantics_preserving_mode_change(tmp_path, original_guard, recovered_guard):
    fixture = FixtureHierarchy(seed=2026139705)
    owner = KeyOwner(2026139705, "local-0", 0)
    assumed_cycle(fixture, owner.operation("register", 0), compact=False)
    for tier in ("local-0", "regional-0"):
        fixture.prepare(tier)
        fixture.activate(tier, fixture.ready(tier))
    assumed_cycle(fixture, owner.operation("rotate", 1), compact=True)
    assumed_cycle(fixture, owner.operation("revoke", 2, "revoke"), compact=True)
    path = tmp_path / "replay.sqlite"
    book = make_book(path, fixture, "regional-0", original_guard)
    try:
        for record in fixture.orders:
            book.install([{name: record[name] for name in ("chain", "certificate")}])
        expected, exported = public(book.adapter), book.export()
        assert_validators(book.adapter, original_guard)
    finally:
        close(book)
    recovered = make_book(path, fixture, "regional-0", recovered_guard)
    try:
        assert public(recovered.adapter) == expected
        assert recovered.export() == exported
        assert_validators(recovered.adapter, recovered_guard)
        assert bool(recovered.adapter.anchor_trial_counters["key_trials_avoided"]) is recovered_guard
    finally:
        close(recovered)


def test_compact_receipt_missing_parent_dependency_still_rejects_and_keeps_debt():
    fixture = FixtureHierarchy(seed=2026139706)
    owner = KeyOwner(2026139706, "local-0", 0)
    assumed_cycle(fixture, owner.operation("register", 0), compact=True)
    records = [{key: record[key] for key in ("chain", "certificate")} for record in fixture.orders]
    adapter, roots, initial = setup(fixture, "local-0", guard=True)
    feed(adapter, records[:2], roots, initial)
    before = public(adapter)
    with pytest.raises(ProtocolRejected):
        adapter.apply_order(records[3]["certificate"])
    assert public(adapter) == before
    assert adapter.machine.application_state["pending_exports"]
    feed(adapter, records[2:4], roots, initial)
    assert not adapter.machine.application_state["pending_exports"]


def test_bound_clone_preserves_positional_and_keyword_defaults():
    def sample(a=3, *, b=7): return a + b
    clone = _bound(sample, LedgerValidator)
    assert clone() == sample() == 10
    assert clone.__defaults__ == sample.__defaults__
    assert clone.__kwdefaults__ == sample.__kwdefaults__


def test_real_four_validator_digest_agreement_preserves_saved_proofs_and_cold_state(tmp_path):
    fixture = FixtureHierarchy(seed=2026139707)
    local = fixture.append_operations("local-0", [KeyOwner(2026139707, "local-0", 0).operation("register", 0)])
    checkpoint = fixture.checkpoint("local-0", local)
    queued = fixture.queue(checkpoint)
    candidate = fixture.ledger("regional-0").candidate_accept_checkpoint(checkpoint, fixture.histories["local-0"])
    names = fixture.genesis["regional-0"].members
    replicas, journals = {}, {}
    saved = None
    try:
        for node in names:
            adapter, roots, initial = setup(fixture, guard=True)
            adapter.install_proof_orders([row("local-0", local), row("local-0", queued)], roots, initial)
            path = tmp_path / node.replace("/", "_") / "replica.sqlite"
            journal = journals[node] = ProofJournal(path, roots, initial)
            # The prerequisite dependency is durably ordered at own prefix 0.
            journal.append(0, [row("local-0", local), row("local-0", queued)])
            replicas[node] = DigestVoteReplica(node, fixture.keys[node], fixture.registry,
                adapter, path, digest_votes=True, participants=fixture.nodes["regional-0"],
                before_replay=journal.before_replay)
            journal.finish_replay()
        pending = deque(replicas[names[0]].propose({"type": "APPLY", "state": candidate}))
        delivered = 0
        while pending:
            recipient, message = pending.popleft()
            # Only active members are part of this bounded correctness network.
            if recipient not in replicas: continue
            pending.extend(replicas[recipient].receive(deepcopy(message)))
            delivered += 1
            assert delivered < 20000
        assert {replica.adapter.sequence for replica in replicas.values()} == {1}
        for replica in replicas.values():
            assert canonical(replica.adapter.machine.application_state) == canonical(candidate)
            assert replica.adapter.anchor_trial_counters["key_trials_avoided"] > 0
            qc_message = next(message for _, message in replica.store.outbound() if message["kind"] == "ORDER_VOTE")
            body = qc_message["body"]
            checked = audit_digest_commit_proof(body["commit_qc"], fixture.genesis["regional-0"],
                fixture.registry, body["order"])
            assert checked["prepare_signers"] >= 3 and checked["commit_signers"] >= 3
        saved = public(replicas[names[0]].adapter)
    finally:
        for replica in replicas.values(): replica.close()
        for journal in journals.values(): journal.close()
    node = names[0]
    adapter, roots, initial = setup(fixture, guard=True)
    path = tmp_path / node.replace("/", "_") / "replica.sqlite"
    journal = ProofJournal(path, roots, initial)
    replica = None
    try:
        replica = DigestVoteReplica(node, fixture.keys[node], fixture.registry, adapter, path,
            digest_votes=True, participants=fixture.nodes["regional-0"], before_replay=journal.before_replay)
        journal.finish_replay()
        assert public(adapter) == saved
        assert adapter.anchor_trial_counters["key_trials_avoided"] > 0
        assert_validators(adapter, True)
    finally:
        if replica is not None: replica.close()
        journal.close()
