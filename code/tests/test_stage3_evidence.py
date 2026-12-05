"""Independent public-evidence replay and durability attacks.

FixtureHierarchy provides assumed ORDER certificates. These tests exercise
signature/ancestry verification and journal ordering, not distributed voting.
"""
from collections import deque
from copy import deepcopy
import json
import sqlite3

import pytest

from abobft.common import Configuration, ProtocolRejected, canonical, digest, fixture_keys, public_registry
from abobft.continuity import ContinuityLedger
from abobft.harness import FixtureHierarchy
from abobft.keys import KeyOwner
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.node import ProofJournal
from abobft.stage2.voting import Replica
from abobft.stage3.evidence import EvidenceBook
from abobft.stage3.audit import audit_case


def make_book(path, fixture, chain="regional-0"):
    nodes = fixture.nodes[chain]
    roots = {name: genesis.to_dict() for name, genesis in fixture.genesis.items()}
    initial = {name: ContinuityLedger(name).snapshot() for name in fixture.chains}
    adapter = Stage2Adapter(fixture.genesis[chain], fixture.registry, initial[chain],
        ledger=True, parents=fixture.parents, admitted_nodes=nodes)
    journal = ProofJournal(path, roots, initial)
    replica = Replica(nodes[0], fixture.keys[nodes[0]], fixture.registry, adapter, path,
        before_replay=journal.before_replay, participants=nodes)
    journal.finish_replay()
    return EvidenceBook(adapter, replica, journal, roots, initial)


def close_book(book):
    book.replica.close()
    book.journal.close()


def row(chain, certificate):
    return {"chain": chain, "certificate": certificate.to_dict()}


def test_valid_prefix_survives_bad_suffix_without_advancing_peer_cursor(tmp_path):
    fixture = FixtureHierarchy(seed=2026110706)
    order = fixture.append_operations("local-0", [KeyOwner(5, "local-0", 0).operation("one", 0)])
    book = make_book(tmp_path / "journal.sqlite", fixture)
    first = row("local-0", order)
    try:
        with pytest.raises(ProtocolRejected):
            book.install([first, {"invalid": True}])
        assert book.adapter.sequence == 0
        assert book.adapter.proofs["local-0"].sequence == 1
        assert book.get_cursor("peer") == 0
        assert book.export() == [first]
    finally:
        close_book(book)
    recovered = make_book(tmp_path / "journal.sqlite", fixture)
    try:
        assert recovered.adapter.sequence == 0
        assert recovered.adapter.proofs["local-0"].sequence == 1
        assert recovered.export() == [first]
        recovered.install([first])
        assert recovered.export() == [first]
        assert recovered.journal.connection.execute(
            "SELECT COUNT(*) FROM stage2_proof_events").fetchone()[0] == 1
    finally:
        close_book(recovered)


def test_interleaved_dependency_and_own_order_replay_is_append_stable(tmp_path):
    fixture = FixtureHierarchy(seed=2026110707)
    owner = KeyOwner(6, "local-0", 0)
    local = fixture.append_operations("local-0", [owner.operation("register", 0)])
    checkpoint = fixture.checkpoint("local-0", local)
    queued = fixture.queue(checkpoint)
    accepted = fixture.deliver(checkpoint)
    receipt = fixture.acknowledge(checkpoint, accepted)
    expected = [row("local-0", local), row("local-0", queued),
                row("regional-0", accepted), row("local-0", receipt)]
    book = make_book(tmp_path / "journal.sqlite", fixture)
    try:
        for index, record in enumerate(expected):
            prior = book.export()
            book.install([record])
            assert book.export()[:len(prior)] == prior
            assert book.export() == expected[:index + 1]
        book.set_cursor("peer", len(expected))
        assert book.adapter.sequence == 1
        assert book.adapter.proofs["local-0"].sequence == 3
    finally:
        close_book(book)
    recovered = make_book(tmp_path / "journal.sqlite", fixture)
    try:
        assert recovered.export() == expected
        assert recovered.get_cursor("peer") == len(expected)
        assert recovered.adapter.sequence == 1
        assert recovered.adapter.proofs["local-0"].sequence == 3
        assert checkpoint.digest in recovered.adapter.machine.application_state["anchors"]
    finally:
        close_book(recovered)


@pytest.mark.parametrize("attack", ["signature", "changed_state", "wrong_chain", "wrong_previous"])
def test_peer_cannot_substitute_foreign_prefix_and_keep_existing_state(tmp_path, attack):
    fixture = FixtureHierarchy(seed=2026110708)
    order = fixture.append_operations("local-0", [KeyOwner(7, "local-0", 0).operation("one", 0)])
    first = row("local-0", order)
    book = make_book(tmp_path / "journal.sqlite", fixture)
    try:
        book.install([first])
        forged = deepcopy(first)
        if attack == "signature":
            forged["certificate"]["signatures"][0]["signature"] = "00" * 64
        elif attack == "changed_state":
            forged["certificate"]["body"]["command"]["state"]["operations"] = {}
        elif attack == "wrong_chain":
            forged["chain"] = "unadmitted-source"
        else:
            forged["certificate"]["body"]["previous"] = "0" * 64
        with pytest.raises(ProtocolRejected):
            book.install([forged])
        assert book.export() == [first]
        assert book.adapter.sequence == 0
        assert book.adapter.proofs["local-0"].sequence == 1
    finally:
        close_book(book)


def test_dependency_import_cannot_bypass_own_ordering_but_core_can_verify_own_qc(tmp_path):
    fixture = FixtureHierarchy(seed=2026110709)
    order = fixture.apply("regional-0", fixture.ledger("regional-0").snapshot())
    book = make_book(tmp_path / "journal.sqlite", fixture)
    record = row("regional-0", order)
    try:
        with pytest.raises(ProtocolRejected, match="local consensus"):
            book.adapter.install_proof_orders([record], book.genesis, book.initial_states)
        assert book.adapter.sequence == 0
        book.install([record])
        assert book.adapter.sequence == 1
        assert book.replica.history() == [order.to_dict()]
        assert book.export() == [record]
    finally:
        close_book(book)


@pytest.mark.parametrize("cursor", [-1, True, 1.5, "2"])
def test_peer_cursor_never_accepts_invalid_or_regressing_offset(tmp_path, cursor):
    fixture = FixtureHierarchy(seed=2026110710)
    book = make_book(tmp_path / "journal.sqlite", fixture)
    try:
        book.set_cursor("peer", 2)
        with pytest.raises(ProtocolRejected):
            book.set_cursor("peer", cursor)
        assert book.get_cursor("peer") == 2
        with pytest.raises(ProtocolRejected):
            book.set_cursor("peer", 1)
        assert book.get_cursor("peer") == 2
    finally:
        close_book(book)


def make_autonomous_audit_fixture(directory):
    """Actual queued voting journals, with empty autonomous-service tables."""
    seed = 2026110716
    names = tuple(f"local-0/v{i:02}" for i in range(4))
    keys = fixture_keys(names, seed=seed)
    registry = public_registry(keys)
    genesis = Configuration("local-0", 0, names, names[0])
    roots, initial = {"local-0": genesis.to_dict()}, {"local-0": {}}
    config = {"genesis": genesis.to_dict(), "registry": registry, "initial_state": {},
        "parents": {}, "ledger": False, "genesis_by_chain": roots, "initial_states": initial,
        "addresses": {node: ["127.0.0.1", 25000 + i] for i, node in enumerate(names)},
        "stage3": {"intent_queue_limit": 1}}
    (directory / "local-0.config.json").write_text(json.dumps(config))
    replicas, journals = {}, {}
    try:
        for node in names:
            path = directory / node.replace("/", "_") / "replica.sqlite"
            path.parent.mkdir()
            journal = ProofJournal(path, roots, initial)
            journals[node] = journal
            replicas[node] = Replica(node, keys[node], registry,
                Stage2Adapter(genesis, registry), path, before_replay=journal.before_replay,
                participants=names)
            journal.finish_replay()
            with journal.connection:
                journal.connection.execute("CREATE TABLE stage3_peer_cursors (peer TEXT PRIMARY KEY,cursor INTEGER NOT NULL)")
                journal.connection.execute("CREATE TABLE stage3_intents (id TEXT PRIMARY KEY,position INTEGER UNIQUE,"
                    "kind TEXT,payload TEXT,status TEXT,attempts INTEGER,last_error TEXT)")
        queue = deque(replicas[names[0]].propose({"type": "APPLY", "state": {"verified": 1}}))
        while queue:
            recipient, message = queue.popleft()
            queue.extend(replicas[recipient].receive(message))
        history = replicas[names[0]].history()
        return {"completed": True, "seed": seed, "replica_processes": 4,
            "finalized_orders": 1, "public_registry": registry,
            "orders": [{"chain": "local-0", "sequence": 1, "certificate": history[0]}],
            "statuses": {node: {**replica.status(), "phase": replica.adapter.machine.phase,
                "application_height": replica.adapter.machine.application_height}
                for node, replica in replicas.items()}}
    finally:
        for replica in replicas.values():
            replica.close()
        for journal in journals.values():
            journal.close()


def test_autonomous_auditor_checks_real_voting_journals_and_replay(tmp_path):
    case = make_autonomous_audit_fixture(tmp_path)
    audit = audit_case(case, tmp_path)
    assert audit["completed"]
    assert audit["stage3"]["proof_interleaving_verified"]
    assert audit["stage3"]["totals"]["own_order_instances"] == 4
    assert audit["stage3"]["totals"]["retained_database_bytes"] > 0
    assert audit["stage3"]["totals"]["queued_intents"] == 0
    assert audit["attestation_journal_available"]


@pytest.mark.parametrize("attack", ["missing_table", "future_dependency", "malformed_dependency",
    "cursor_overshoot", "queue_limit", "wrong_intent_identity", "unowed_retry"])
def test_autonomous_auditor_detects_service_journal_mutations(tmp_path, attack):
    case = make_autonomous_audit_fixture(tmp_path)
    path = next(tmp_path.glob("*/replica.sqlite"))
    with sqlite3.connect(path) as db:
        if attack == "missing_table":
            db.execute("DROP TABLE stage3_intents")
        elif attack == "future_dependency":
            db.execute("INSERT INTO stage2_proof_events(own_sequence,records) VALUES(?,?)", (2, "[]"))
        elif attack == "malformed_dependency":
            db.execute("INSERT INTO stage2_proof_events(own_sequence,records) VALUES(?,?)", (0, '[{"invalid":true}]'))
        elif attack == "cursor_overshoot":
            own = json.loads(db.execute("SELECT value FROM metadata WHERE key='identity'").fetchone()[0])["node"]
            peer = next(node for node in case["public_registry"] if node != own)
            db.execute("INSERT INTO stage3_peer_cursors VALUES(?,?)", (peer, 100))
        elif attack in {"queue_limit", "wrong_intent_identity"}:
            for index in range(2 if attack == "queue_limit" else 1):
                payload = {"kind": "control", "command": {"type": "ABORT", "transition_id": str(index)}}
                identity = "0" * 64 if attack == "wrong_intent_identity" else digest(payload)
                db.execute("INSERT INTO stage3_intents VALUES(?,?,?,?,?,?,?)",
                    (identity, index + 1, "control", canonical(payload).decode(), "queued", 0, ""))
        else:
            db.execute("CREATE TABLE stage3_relay_retry (checkpoint TEXT,attempts INTEGER,next_retry REAL,last_error TEXT,turn INTEGER)")
            db.execute("INSERT INTO stage3_relay_retry VALUES(?,0,0,'',0)", ("0" * 64,))
    with pytest.raises(ProtocolRejected):
        audit_case(case, tmp_path)
