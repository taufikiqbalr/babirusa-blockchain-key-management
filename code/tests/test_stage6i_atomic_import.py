"""Differential proof authentication and rollback ownership, not performance tests."""
from copy import deepcopy
from types import MethodType

import pytest

from abobft.common import (Certificate, ProtocolRejected, canonical,
    fixture_certificate)
from abobft.continuity import ContinuityLedger, EpochHistory
from abobft.harness import FixtureHierarchy
from abobft.keys import KeyOwner
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.node import ProofJournal
from abobft.stage2.voting import Replica
from abobft.stage3.evidence import EvidenceBook
from abobft.stage6i.application import AtomicProofAdapter
from test_stage6g_replay import assumed_cycle


def setup(seed=2026139701, *, atomic=True, own="global-0", base=False):
    fixture = FixtureHierarchy(seed=seed)
    roots = {c: g.to_dict() for c, g in fixture.genesis.items()}
    initial = {c: ContinuityLedger(c).snapshot() for c in fixture.chains}
    cls = Stage2Adapter if base else AtomicProofAdapter
    kwargs = {} if base else {"atomic_proof_import": atomic}
    adapter = cls(fixture.genesis[own], fixture.registry, initial[own], ledger=True,
        parents=fixture.parents, admitted_nodes=fixture.nodes[own], **kwargs)
    return fixture, adapter, roots, initial


def row(chain, cert):
    return {"chain": chain, "certificate": cert.to_dict()}


def public_state(adapter):
    return canonical({c: h.to_dict() for c, h in adapter.proofs.items()})


def feed(adapter, records, roots, initial):
    for record in records:
        if record["chain"] == adapter.genesis.chain:
            adapter.apply_order(record["certificate"])
        else:
            adapter.install_proof_orders([record], roots, initial)


def two_orders():
    fixture, adapter, roots, initial = setup()
    first = fixture.apply("local-0", fixture.ledger("local-0").snapshot())
    adapter.install_proof_orders([row("local-0", first)], roots, initial)
    second = fixture.apply("local-0", fixture.ledger("local-0").snapshot())
    return fixture, adapter, roots, initial, row("local-0", second)


@pytest.mark.parametrize("value", [None, 0, 1, "true", [], {}])
def test_flag_requires_exact_boolean(value):
    fixture, _, _, initial = setup()
    with pytest.raises(ProtocolRejected, match="boolean"):
        AtomicProofAdapter(fixture.genesis["global-0"], fixture.registry,
            initial["global-0"], atomic_proof_import=value)


@pytest.mark.parametrize("atomic", [False, True])
def test_all_lifecycles_mixed_receipts_and_disjoint_epochs_match_base(atomic):
    fixture, adapter, roots, initial = setup(atomic=atomic)
    _, baseline, _, _ = setup(base=True)
    owner = KeyOwner(2026139701, "local-0", 0)
    assumed_cycle(fixture, owner.operation("register", 0), compact=False)
    for chain in fixture.chains:
        fixture.prepare(chain)
        fixture.activate(chain, fixture.ready(chain))
    assumed_cycle(fixture, owner.operation("rotate", 1), compact=True)
    fixture.prepare("local-0", candidate=fixture.candidate("local-0", offset=8))
    fixture.abort("local-0")
    assumed_cycle(fixture, owner.operation("revoke", 2, "revoke"), compact=True)
    for order in fixture.orders:
        record = {k: order[k] for k in ("chain", "certificate")}
        feed(adapter, [record], roots, initial)
        feed(baseline, [record], roots, initial)
        assert public_state(adapter) == public_state(baseline)
    assert adapter.machine.application_state["key_records"][owner.owner_id]["kind"] == "revoke"
    assert bool(adapter.atomic_import_counters["committed"]) is atomic


@pytest.mark.parametrize("operation", ["APPLY", "PREPARE", "ACTIVATE", "ABORT"])
def test_success_preserves_live_public_aliases(operation):
    fixture, adapter, roots, initial, second = two_orders()
    history = adapter.proofs["local-0"]
    if operation in {"ACTIVATE", "ABORT"}:
        prepare = fixture.prepare("local-0")
        adapter.install_proof_orders([second, row("local-0", prepare)], roots, initial)
    if operation == "PREPARE":
        second = row("local-0", fixture.prepare("local-0"))
        # The no-op second ORDER remains a prerequisite.
        adapter.install_proof_orders([row("local-0", Certificate.from_dict(fixture.orders[1]["certificate"]))], roots, initial)
    elif operation == "ACTIVATE":
        second = row("local-0", fixture.activate("local-0", fixture.ready("local-0")))
    elif operation == "ABORT":
        second = row("local-0", fixture.abort("local-0"))
    history = adapter.proofs["local-0"]
    machine = history.machine
    held = (adapter.proofs, history, machine, machine._application_validator,
        history.genesis, history.registry, history._initial_state,
        machine._genesis, machine._registry, machine._initial_application_state)
    before_commits = adapter.atomic_import_counters["committed"]
    adapter.install_proof_orders([second], roots, initial)
    after = (adapter.proofs, adapter.proofs["local-0"], history.machine,
        machine._application_validator, history.genesis, history.registry,
        history._initial_state, machine._genesis, machine._registry,
        machine._initial_application_state)
    assert all(a is b for a, b in zip(held, after))
    assert machine._application_validator.histories is adapter.proofs
    assert adapter.atomic_import_counters["committed"] == before_commits + 1
    assert canonical(history.to_dict()) == canonical(fixture.histories["local-0"].to_dict())
    assert history.height_range(0) == fixture.histories["local-0"].height_range(0)


@pytest.mark.parametrize("operation", ["APPLY", "PREPARE", "ACTIVATE", "ABORT"])
def test_failure_after_machine_mutation_leaves_live_history_and_all_aliases_untouched(monkeypatch, operation):
    import abobft.continuity as continuity
    fixture, adapter, roots, initial, second = two_orders()
    if operation != "APPLY":
        adapter.install_proof_orders([second], roots, initial)
        prepared = row("local-0", fixture.prepare("local-0"))
        second = prepared
        if operation in {"ACTIVATE", "ABORT"}:
            adapter.install_proof_orders([prepared], roots, initial)
            cert = fixture.activate("local-0", fixture.ready("local-0")) if operation == "ACTIVATE" else fixture.abort("local-0")
            second = row("local-0", cert)
    before = public_state(adapter)
    history = adapter.proofs["local-0"]
    held = (adapter.proofs, history, history.machine, history.machine._application_validator,
        history._orders, history._applies, history.machine._orders, history.machine._application_state)
    original = continuity._copy
    reached = []
    def fail_at_event(value):
        if isinstance(value, dict) and set(value) == {
                "type", "sequence", "application_height", "configuration", "phase", "transition_id"}:
            reached.append(value["sequence"])
            raise ValueError("injected final event serialization failure")
        return original(value)
    monkeypatch.setattr(continuity, "_copy", fail_at_event)
    with pytest.raises(ProtocolRejected, match="malformed"):
        adapter.install_proof_orders([second], roots, initial)
    assert reached == [second["certificate"]["body"]["sequence"]]
    assert public_state(adapter) == before
    now = (adapter.proofs, adapter.proofs["local-0"], history.machine,
        history.machine._application_validator, history._orders, history._applies,
        history.machine._orders, history.machine._application_state)
    assert all(a is b for a, b in zip(held, now))
    assert adapter.atomic_import_counters["rejected"] == 1


@pytest.mark.parametrize("attack", ["signature", "quorum", "previous", "invalid_ledger", "wrong_epoch"])
def test_eligible_forged_next_proof_is_fully_verified_without_live_mutation(attack):
    fixture, adapter, roots, initial, record = two_orders()
    forged = deepcopy(record)
    if attack == "signature":
        forged["certificate"]["signatures"][0]["signature"] = "00" * 64
    elif attack == "quorum":
        forged["certificate"]["signatures"] = forged["certificate"]["signatures"][:1]
    else:
        body = forged["certificate"]["body"]
        if attack == "previous":
            body["previous"] = "0" * 64
        elif attack == "invalid_ledger":
            body["command"]["state"]["invented"] = {}
        else:
            body["epoch"] = 1
        config = fixture.genesis["local-0"] if attack != "wrong_epoch" else fixture.candidate("local-0")
        body["configuration"] = config.digest
        forged["certificate"] = fixture_certificate("ORDER", body, config, fixture.keys).to_dict()
    before = public_state(adapter)
    held = adapter.proofs["local-0"]
    with pytest.raises(ProtocolRejected):
        adapter.install_proof_orders([forged], roots, initial)
    assert adapter.proofs["local-0"] is held
    assert public_state(adapter) == before
    assert adapter.atomic_import_counters["rejected"] == 1


def test_historical_different_signer_subset_is_freshly_verified(monkeypatch):
    fixture, adapter, roots, initial, record = two_orders()
    adapter.install_proof_orders([record], roots, initial)
    cert = fixture_certificate("ORDER", record["certificate"]["body"],
        fixture.genesis["local-0"], fixture.keys, signers=fixture.nodes["local-0"][:4])
    # The historical importer imports verify_certificate from common afresh.
    import abobft.common as common
    original, verified = common.verify_certificate, []
    def tracking(certificate, *args, **kwargs):
        verified.append(certificate.to_dict())
        return original(certificate, *args, **kwargs)
    monkeypatch.setattr(common, "verify_certificate", tracking)
    before = public_state(adapter)
    adapter.install_proof_orders([row("local-0", cert)], roots, initial)
    assert verified == [cert.to_dict()]
    assert public_state(adapter) == before
    bad = row("local-0", cert)
    bad["certificate"]["signatures"][0]["signature"] = "00" * 64
    with pytest.raises(ProtocolRejected):
        adapter.install_proof_orders([bad], roots, initial)
    assert public_state(adapter) == before


@pytest.mark.parametrize("case", ["multi", "new", "own", "malformed", "future"])
def test_unsupported_batch_shapes_keep_ordinary_atomic_fallback(case):
    fixture, adapter, roots, initial, record = two_orders()
    if case == "multi":
        records = [record, {"invalid": True}]
    elif case == "new":
        cert = fixture.apply("regional-0", fixture.ledger("regional-0").snapshot())
        records = [row("regional-0", cert), {"invalid": True}]
    elif case == "own":
        records = [row("global-0", fixture.apply("global-0", fixture.ledger("global-0").snapshot()))]
    elif case == "malformed":
        records = [{"chain": "local-0", "certificate": {"body": []}}]
    else:
        third = fixture.apply("local-0", fixture.ledger("local-0").snapshot())
        records = [row("local-0", third)]
    before, attempts = public_state(adapter), adapter.atomic_import_counters["attempted"]
    with pytest.raises(ProtocolRejected):
        adapter.install_proof_orders(records, roots, initial)
    assert public_state(adapter) == before
    assert adapter.atomic_import_counters["attempted"] == attempts


@pytest.mark.parametrize("extension", ["callback", "subclass", "instance_hook", "class_hook", "alias"])
def test_extension_hooks_and_aliased_maps_fall_back(monkeypatch, extension):
    fixture, adapter, roots, initial, record = two_orders()
    history = adapter.proofs["local-0"]
    if extension == "callback":
        ordinary = history.machine._application_validator
        history.machine._application_validator = lambda previous, proposed: ordinary(previous, proposed)
    elif extension == "subclass":
        class CustomHistory(EpochHistory):
            pass
        history.__class__ = CustomHistory
    elif extension == "instance_hook":
        history.verify_checkpoint = lambda certificate: None
    elif extension == "class_hook":
        original = EpochHistory.apply_order
        monkeypatch.setattr(EpochHistory, "apply_order", lambda self, certificate: original(self, certificate))
    else:
        adapter.proofs["alias"] = history
    before = adapter.atomic_import_counters["attempted"]
    adapter.install_proof_orders([record], roots, initial)
    assert adapter.atomic_import_counters["attempted"] == before
    assert adapter.proofs["local-0"].sequence == 2


@pytest.mark.parametrize("extension", ["subclass", "instance_hook", "class_hook"])
def test_adapter_import_extensions_use_ordinary_hook_instead_of_sandbox(monkeypatch, extension):
    fixture, adapter, roots, initial, record = two_orders()
    calls = []
    def custom(self, records, roots, initial):
        calls.append(records)
        return Stage2Adapter._install_proof_orders(self, records, roots, initial)
    if extension == "subclass":
        class CustomAdapter(AtomicProofAdapter):
            _install_proof_orders = custom
        adapter.__class__ = CustomAdapter
    elif extension == "instance_hook":
        adapter._install_proof_orders = MethodType(custom, adapter)
    else:
        monkeypatch.setattr(AtomicProofAdapter, "_install_proof_orders", custom, raising=False)
    adapter.install_proof_orders([record], roots, initial)
    assert calls == [[record]]
    assert adapter.atomic_import_counters["attempted"] == 0
    assert adapter.proofs["local-0"].sequence == 2


def test_distinct_histories_sharing_one_machine_classify_to_fallback():
    fixture, adapter, roots, initial, record = two_orders()
    other = fixture.apply("regional-0", fixture.ledger("regional-0").snapshot())
    adapter.install_proof_orders([row("regional-0", other)], roots, initial)
    adapter.proofs["regional-0"].machine = adapter.proofs["local-0"].machine
    assert adapter._scoped_target([record], roots) is None


def test_scoped_copy_does_not_traverse_other_histories_and_public_views_remain_isolated(monkeypatch):
    import abobft.stage6i.application as module
    fixture, adapter, roots, initial, record = two_orders()
    target, other = adapter.proofs["local-0"], adapter.history
    original, observed = module.deepcopy, []
    def tracking(value, memo=None):
        observed.append((value, memo))
        return original(value, memo)
    monkeypatch.setattr(module, "deepcopy", tracking)
    adapter.install_proof_orders([record], roots, initial)
    assert len(observed) == 1 and observed[0][0] is target
    assert observed[0][1][id(other)] is other
    assert adapter.history is other
    view = target.order_record(2)
    view["body"]["command"]["state"]["operations"]["fake"] = {}
    applied = target.apply_record(Certificate.from_dict(record["certificate"]).digest)
    applied["state"]["operations"]["fake"] = {}
    assert "fake" not in target.machine.application_state["operations"]
    assert "fake" not in target.order_record(2)["body"]["command"]["state"]["operations"]


def test_preparing_epoch_rejects_apply_without_progress():
    fixture, adapter, roots, initial, record = two_orders()
    adapter.install_proof_orders([record], roots, initial)
    prepare = fixture.prepare("local-0")
    adapter.install_proof_orders([row("local-0", prepare)], roots, initial)
    history = fixture.histories["local-0"]
    cert = fixture_certificate("ORDER", history.machine.order_content(
        {"type": "APPLY", "state": fixture.ledger("local-0").snapshot()}), history.active, fixture.keys)
    before = public_state(adapter)
    with pytest.raises(ProtocolRejected):
        adapter.install_proof_orders([row("local-0", cert)], roots, initial)
    assert public_state(adapter) == before


def test_absent_parent_dependency_cannot_discharge_certified_debt():
    fixture, adapter, roots, initial = setup()
    owner = KeyOwner(2026139701, "local-0", 0)
    checkpoint, _ = assumed_cycle(fixture, owner.operation("register", 0), compact=True)
    local = [{k: record[k] for k in ("chain", "certificate")}
        for record in fixture.orders if record["chain"] == "local-0"]
    feed(adapter, local[:2], roots, initial)
    before = public_state(adapter)
    held = adapter.proofs["local-0"]
    with pytest.raises(ProtocolRejected):
        feed(adapter, local[2:], roots, initial)
    assert public_state(adapter) == before
    assert adapter.proofs["local-0"] is held
    assert adapter.atomic_import_counters["rejected"] == 1
    assert checkpoint.digest in held.machine.application_state["pending_exports"]
    assert not held.machine.application_state["receipts"]


def test_real_evidence_journal_cold_replay_preserves_mixed_receipts_and_revocation(tmp_path):
    fixture, _, roots, initial = setup(own="regional-0")
    owner = KeyOwner(2026139701, "local-0", 0)
    assumed_cycle(fixture, owner.operation("register", 0), compact=False)
    assumed_cycle(fixture, owner.operation("rotate", 1), compact=True)
    assumed_cycle(fixture, owner.operation("revoke", 2, "revoke"), compact=True)
    path = tmp_path / "journal.sqlite"
    def make():
        adapter = AtomicProofAdapter(fixture.genesis["regional-0"], fixture.registry,
            initial["regional-0"], ledger=True, parents=fixture.parents,
            admitted_nodes=fixture.nodes["regional-0"], atomic_proof_import=True)
        journal = ProofJournal(path, roots, initial)
        node = fixture.nodes["regional-0"][0]
        replica = Replica(node, fixture.keys[node], fixture.registry, adapter, path,
            before_replay=journal.before_replay, participants=fixture.nodes["regional-0"])
        journal.finish_replay()
        return EvidenceBook(adapter, replica, journal, roots, initial)
    book = make()
    try:
        for order in fixture.orders:
            book.install([{k: order[k] for k in ("chain", "certificate")}])
        expected, exported = public_state(book.adapter), book.export()
        assert book.adapter.atomic_import_counters["committed"] > 0
    finally:
        book.replica.close()
        book.journal.close()
    recovered = make()
    try:
        assert public_state(recovered.adapter) == expected
        assert recovered.export() == exported
        state = recovered.adapter.machine.application_state
        assert state["key_records"][owner.owner_id]["kind"] == "revoke"
        assert not state["pending_exports"]
    finally:
        recovered.replica.close()
        recovered.journal.close()
