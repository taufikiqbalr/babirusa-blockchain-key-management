"""Compact-receipt causal replay, independent proof imports and voting audits.

Most fixtures explicitly assume a certified ORDER log. The final integration
runs individual PBFT voters and the unchanged independent saved-journal auditor;
none of these correctness checks measures service or optimizer performance.
"""
from collections import deque
from copy import deepcopy
import json
import sqlite3

import pytest

from abobft.common import (Certificate, Configuration, ProtocolRejected, Vote,
    canonical, fixture_certificate, fixture_keys, public_registry)
from abobft.continuity import ContinuityLedger, checkpoint_content
from abobft.harness import FixtureHierarchy
from abobft.keys import KeyOwner
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.node import ProofJournal
from abobft.stage2.voting import Replica
from abobft.stage3.audit import audit_case
from abobft.stage3.evidence import EvidenceBook
from abobft.stage6g.receipts import candidate_compact_parent_receipt
from test_stage3_evidence import close_book, make_book


def public_records(fixture):
    return [{"chain": row["chain"], "certificate": row["certificate"]}
            for row in fixture.orders]


def assumed_cycle(fixture, operation, *, compact):
    local = fixture.append_operations("local-0", [operation])
    checkpoint = fixture.checkpoint("local-0", local)
    fixture.queue(checkpoint)
    regional = fixture.deliver(checkpoint)
    if compact:
        fixture.apply("local-0", candidate_compact_parent_receipt(
            fixture.ledger("local-0"), regional, fixture.histories["regional-0"], checkpoint.digest))
    else:
        fixture.acknowledge(checkpoint, regional)
    upper = fixture.checkpoint("regional-0", regional)
    fixture.queue(upper)
    global_order = fixture.deliver(upper)
    if compact:
        fixture.apply("regional-0", candidate_compact_parent_receipt(
            fixture.ledger("regional-0"), global_order, fixture.histories["global-0"], upper.digest))
    else:
        fixture.acknowledge(upper, global_order)
    return checkpoint, upper


@pytest.mark.parametrize("chain", ["local-0", "regional-0"])
def test_mixed_receipts_survive_three_lifecycles_disjoint_epochs_and_cold_replay(tmp_path, chain):
    fixture = FixtureHierarchy(seed=2026138101)
    owner = KeyOwner(2026138101, "local-0", 0)
    legacy = assumed_cycle(fixture, owner.operation("register", 0), compact=False)
    for tier in ("local-0", "regional-0"):
        previous = fixture.histories[tier].active
        candidate = fixture.candidate(tier)
        assert not set(previous.members) & set(candidate.members)
        fixture.prepare(tier, candidate)
        fixture.activate(tier, fixture.ready(tier))
    modern = assumed_cycle(fixture, owner.operation("rotate", 1), compact=True)
    revoked = assumed_cycle(fixture, owner.operation("revoke", 2, "revoke"), compact=True)
    expected = fixture.ledger(chain).snapshot()
    assert fixture.ledger("global-0").snapshot()["key_records"][owner.owner_id]["kind"] == "revoke"
    position = 0 if chain == "local-0" else 1
    assert "parent_certificate" in expected["receipts"][legacy[position].digest]
    assert expected["receipts"][modern[position].digest]["schema"] == "abobft-parent-receipt/v2"
    assert expected["receipts"][revoked[position].digest]["schema"] == "abobft-parent-receipt/v2"
    path = tmp_path / "replayed.sqlite"
    book = make_book(path, fixture, chain=chain)
    try:
        for record in public_records(fixture):
            book.install([record])
        assert book.adapter.machine.application_state == expected
        exported = book.export()
    finally:
        close_book(book)
    recovered = make_book(path, fixture, chain=chain)
    try:
        assert recovered.adapter.machine.application_state == expected
        assert recovered.export() == exported
        assert recovered.adapter.active.epoch == 1
        assert not expected["pending_exports"]
    finally:
        close_book(recovered)


def compact_first_receipt():
    fixture = FixtureHierarchy(seed=2026138102)
    owner = KeyOwner(2026138102, "local-0", 0)
    source = fixture.append_operations("local-0", [owner.operation("register", 0)])
    checkpoint = fixture.checkpoint("local-0", source)
    fixture.queue(checkpoint)
    parent = fixture.deliver(checkpoint)
    state = candidate_compact_parent_receipt(fixture.ledger("local-0"), parent,
        fixture.histories["regional-0"], checkpoint.digest)
    return fixture, checkpoint, parent, state


def test_compact_order_needs_verified_parent_dependency_at_exact_replay_position(tmp_path):
    fixture, checkpoint, parent, state = compact_first_receipt()
    receipt_order = fixture.apply("local-0", state)
    records = public_records(fixture)
    path = tmp_path / "local.sqlite"
    book = make_book(path, fixture, chain="local-0")
    try:
        book.install(records[:2])
        before = book.adapter.export_state()
        with pytest.raises(ProtocolRejected):
            book.install([records[-1]])
        assert book.adapter.export_state() == before
        assert checkpoint.digest in book.adapter.machine.application_state["pending_exports"]
        book.install([records[2], records[-1]])
        assert book.adapter.history.log_head == receipt_order.digest
        assert checkpoint.digest in book.adapter.machine.application_state["receipts"]
        rows = book.journal.connection.execute(
            "SELECT own_sequence,records FROM stage2_proof_events ORDER BY id").fetchall()
        assert len(rows) == 1 and rows[0][0] == 2
        assert json.loads(rows[0][1])[0]["certificate"] == parent.to_dict()
    finally:
        close_book(book)
    recovered = make_book(path, fixture, chain="local-0")
    try:
        assert recovered.adapter.machine.application_state == state
    finally:
        close_book(recovered)


def test_restart_rejects_valid_parent_proof_moved_after_receipt_order(tmp_path):
    fixture, _, _, state = compact_first_receipt()
    fixture.apply("local-0", state)
    path = tmp_path / "local.sqlite"
    book = make_book(path, fixture, chain="local-0")
    try:
        book.install(public_records(fixture))
    finally:
        close_book(book)
    with sqlite3.connect(path) as connection:
        connection.execute("UPDATE stage2_proof_events SET own_sequence=3")
    # The ORDER and parent QC signatures remain genuine. Their journalled causal
    # order is invalid: an unsigned final snapshot cannot supply this dependency.
    with pytest.raises(ProtocolRejected):
        make_book(path, fixture, chain="local-0")


@pytest.mark.parametrize("field,value", [
    ("parent_sequence", True), ("parent_sequence", 1.0),
    ("parent_epoch", False), ("parent_epoch", 0.0),
    ("application_height", True), ("application_height", 1.0),
    ("parent_configuration", "0" * 64), ("parent_order", "f" * 64),
    ("parent_chain", "global-0"), ("schema", "abobft-parent-receipt/v3"),
])
def test_quorum_signed_compact_metadata_substitution_cannot_discharge_debt(field, value):
    fixture, checkpoint, _, state = compact_first_receipt()
    bad = deepcopy(state)
    bad["receipts"][checkpoint.digest][field] = value
    history = fixture.histories["local-0"]
    previous = history.to_dict()
    cert = fixture_certificate("ORDER", history.machine.order_content({"type": "APPLY", "state": bad}),
        history.active, fixture.keys)
    with pytest.raises(ProtocolRejected):
        history.apply_order(cert)
    assert history.to_dict() == previous
    assert checkpoint.digest in fixture.ledger("local-0").snapshot()["pending_exports"]


@pytest.mark.parametrize("mutation", ["existing_receipt_height", "old_operation_issued_at"])
def test_python_equal_numeric_mutation_of_old_state_is_not_a_valid_apply(mutation):
    fixture, checkpoint, _, state = compact_first_receipt()
    fixture.apply("local-0", state)
    bad = deepcopy(state)
    if mutation == "existing_receipt_height":
        bad["receipts"][checkpoint.digest]["application_height"] = 1.0
    else:
        bad["operations"]["register"]["issued_ms"] = False
    assert bad == state  # Python object equality is weaker than canonical JSON.
    previous = fixture.histories["local-0"].to_dict()
    with pytest.raises(ProtocolRejected):
        fixture.apply("local-0", bad)
    assert fixture.histories["local-0"].to_dict() == previous


class VotingHierarchy:
    """Real individual voters, with bounded deterministic message delivery."""
    def __init__(self, directory):
        self.directory, self.seed = directory, 2026138110
        self.chains = ("local-0", "regional-0", "global-0")
        self.nodes = {chain: tuple(f"{chain}/v{i:02}" for i in range(4)) for chain in self.chains}
        self.keys = fixture_keys(tuple(n for members in self.nodes.values() for n in members), self.seed)
        self.registry = public_registry(self.keys)
        self.genesis = {c: Configuration(c, 0, self.nodes[c], self.nodes[c][0]) for c in self.chains}
        self.roots = {c: g.to_dict() for c, g in self.genesis.items()}
        self.initial = {c: ContinuityLedger(c).snapshot() for c in self.chains}
        self.parents = {"local-0": "regional-0", "regional-0": "global-0"}
        self.books, self.orders = {}, []
        for chain in self.chains:
            config = dict(genesis=self.roots[chain], registry=self.registry,
                initial_state=self.initial[chain], ledger=True, parents=self.parents,
                genesis_by_chain=self.roots, initial_states=self.initial,
                addresses={node: ["127.0.0.1", 28000 + i] for i, node in enumerate(self.nodes[chain])},
                stage3={"intent_queue_limit": 256})
            (directory / f"{chain}.config.json").write_text(json.dumps(config))
            for node in self.nodes[chain]:
                self.books[node] = self.open(node, chain)

    def open(self, node, chain):
        path = self.directory / node.replace("/", "_") / "replica.sqlite"
        path.parent.mkdir(exist_ok=True)
        adapter = Stage2Adapter(self.genesis[chain], self.registry, self.initial[chain],
            ledger=True, parents=self.parents, admitted_nodes=self.nodes[chain])
        journal = ProofJournal(path, self.roots, self.initial)
        replica = Replica(node, self.keys[node], self.registry, adapter, path,
            before_replay=journal.before_replay, participants=self.nodes[chain])
        journal.finish_replay()
        book = EvidenceBook(adapter, replica, journal, self.roots, self.initial)
        with journal.connection:
            journal.connection.execute("CREATE TABLE IF NOT EXISTS stage3_intents "
                "(id TEXT PRIMARY KEY,position INTEGER UNIQUE,kind TEXT,payload TEXT,status TEXT,attempts INTEGER,last_error TEXT)")
            journal.connection.execute("CREATE TABLE IF NOT EXISTS stage3_relay_retry "
                "(checkpoint TEXT,attempts INTEGER,next_retry REAL,last_error TEXT,turn INTEGER)")
        return book

    def book(self, chain):
        return self.books[self.nodes[chain][0]]

    def ledger(self, chain):
        return ContinuityLedger(chain, self.book(chain).adapter.machine.application_state)

    def dependencies(self, chain):
        records = [{"chain": row["chain"], "certificate": row["certificate"]}
                   for row in self.orders]
        for node in self.nodes[chain]:
            self.books[node].install(records)

    def apply(self, chain, state):
        self.dependencies(chain)
        queue = deque(self.book(chain).replica.propose({"type": "APPLY", "state": state}))
        count = 0
        while queue:
            recipient, message = queue.popleft()
            queue.extend(self.books[recipient].replica.receive(message))
            count += 1
            assert count < 5000
        record = self.book(chain).replica.history()[-1]
        assert all(self.books[n].replica.history()[-1]["body"] == record["body"] for n in self.nodes[chain])
        cert = Certificate.from_dict(record)
        self.orders.append({"chain": chain, "sequence": cert.body["sequence"], "certificate": cert.to_dict()})
        return cert

    def checkpoint(self, source, order):
        book = self.book(source)
        body = checkpoint_content(book.adapter.history, order, self.parents[source],
            self.ledger(source).export_head(self.parents[source]))
        votes = []
        for node in book.adapter.active.members[:book.adapter.active.quorum]:
            voter = self.books[node]
            voter.replica.persist_observer_state()
            vote = voter.adapter.checkpoint_vote(body, node, self.keys[node])
            voter.journal.append_attestation("CHECKPOINT", body, vote, voter.adapter.sequence)
            votes.append(Vote(**vote))
        return Certificate("CHECKPOINT", canonical(body).decode(), tuple(votes))

    def cycle(self, operation, compact):
        local = self.apply("local-0", self.ledger("local-0").candidate_operations([operation]))
        cp = self.checkpoint("local-0", local)
        self.apply("local-0", self.ledger("local-0").candidate_queue_export(cp, self.book("local-0").adapter.history))
        self.dependencies("regional-0")
        regional = self.apply("regional-0", self.ledger("regional-0").candidate_accept_checkpoint(
            cp, self.book("regional-0").adapter.proofs["local-0"]))
        self.dependencies("local-0")
        build = candidate_compact_parent_receipt if compact else lambda ledger, order, history, identity: ledger.candidate_parent_receipt(order, history, identity)
        self.apply("local-0", build(self.ledger("local-0"), regional,
            self.book("local-0").adapter.proofs["regional-0"], cp.digest))
        upper = self.checkpoint("regional-0", regional)
        self.apply("regional-0", self.ledger("regional-0").candidate_queue_export(upper, self.book("regional-0").adapter.history))
        self.dependencies("global-0")
        global_order = self.apply("global-0", self.ledger("global-0").candidate_accept_checkpoint(
            upper, self.book("global-0").adapter.proofs["regional-0"]))
        self.dependencies("regional-0")
        self.apply("regional-0", build(self.ledger("regional-0"), global_order,
            self.book("regional-0").adapter.proofs["global-0"], upper.digest))

    def case(self):
        return dict(completed=True, seed=self.seed, replica_processes=len(self.books),
            chains=len(self.chains), public_registry=self.registry, topology=self.parents,
            orders=self.orders, finalized_orders=len(self.orders),
            statuses={node: {**book.replica.status(), "phase": book.adapter.machine.phase,
                "application_height": book.adapter.machine.application_height} for node, book in self.books.items()})

    def close(self):
        for book in self.books.values():
            close_book(book)
        self.books.clear()


def test_individual_voting_mixed_lifecycles_restart_and_unchanged_saved_evidence_audit(tmp_path):
    system = VotingHierarchy(tmp_path)
    owner = KeyOwner(2026138110, "local-0", 0)
    try:
        system.cycle(owner.operation("register", 0), compact=False)
        system.cycle(owner.operation("rotate", 1), compact=True)
        system.cycle(owner.operation("revoke", 2, "revoke"), compact=True)
        for chain in system.chains:
            state = system.ledger(chain).snapshot()
            assert set(state["operations"]) == {"register", "rotate", "revoke"}
            assert state["key_records"][owner.owner_id]["kind"] == "revoke"
            node = system.nodes[chain][0]
            before = system.books[node].export()
            close_book(system.books[node])
            system.books[node] = system.open(node, chain)
            assert system.books[node].adapter.machine.application_state == state
            assert system.books[node].export() == before
        case = system.case()
    finally:
        system.close()
    audit = audit_case(case, tmp_path)
    assert audit["completed"] and audit["stage3"]["proof_interleaving_verified"]
    assert audit["stage3"]["totals"]["own_order_instances"] == 4 * len(case["orders"])
    assert all(row["pending_exports"] == 0 for row in audit["stage3"]["replicas"].values())
