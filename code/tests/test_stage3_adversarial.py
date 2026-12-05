"""Independent stage-three attacks, with evidence type explicit in each test.

Pagination and locking tests run the actual runtime/voting verifier. Hierarchy
receipt tests use an explicitly assumed ordered-log fixture; they do not claim
distributed agreement merely because fixture quorum signatures verify.
"""
import asyncio
from collections import deque
from copy import deepcopy
import sqlite3
from types import SimpleNamespace

import pytest

from abobft.common import (
    Certificate, Configuration, ProtocolRejected, canonical, fixture_keys,
    public_registry, sign_vote,
)
from abobft.continuity import ContinuityLedger
from abobft.harness import FixtureHierarchy
from abobft.keys import KeyOwner
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.node import ProofJournal
from abobft.stage2.voting import Replica
from abobft.stage3.evidence import EvidenceBook
from abobft.stage3.intents import IntentService
from abobft.stage3.relay import RelayService
from abobft.stage3.runtime import Stage3Runtime


def make_runtime(path):
    nodes = tuple("abcd")
    keys = fixture_keys(nodes, seed=2026110701)
    registry = public_registry(keys)
    genesis = Configuration("local", 0, nodes, "a")
    adapter = Stage2Adapter(genesis, registry)
    replica = Replica("a", keys["a"], registry, adapter, path / "replica.sqlite")
    runtime = Stage3Runtime("a", keys["a"], replica, adapter,
        {node: ["127.0.0.1", 0] for node in nodes})
    return runtime


@pytest.mark.parametrize("payload", [
    None, [], {},
    {"records": [], "cursor": True, "total": 0},
    {"records": [], "cursor": 0, "total": False},
    {"records": {}, "cursor": 0, "total": 0},
    {"records": [], "cursor": -1, "total": 0},
    {"records": [], "cursor": 1, "total": 1},
    {"records": [None], "cursor": 0, "total": 1},
    {"records": [], "cursor": 0, "total": -1},
    {"records": [None] * 17, "cursor": 17, "total": 17},
    {"records": [], "cursor": 0, "total": 0, "replace_genesis": {}},
])
def test_malicious_evidence_page_cannot_reach_importer_or_change_head(tmp_path, payload):
    async def scenario():
        runtime = make_runtime(tmp_path)
        installed = []
        async def fake_peer(peer, request):
            assert peer == "b"
            return deepcopy(payload)
        async def spy_install(records):
            installed.append(records)
        runtime.call_peer = fake_peer
        runtime.install_evidence = spy_install
        try:
            before = canonical(runtime.adapter.export_state())
            with pytest.raises(ProtocolRejected, match="paginated"):
                await runtime.import_peer_evidence("b")
            assert installed == []
            assert canonical(runtime.adapter.export_state()) == before
            assert runtime.adapter.sequence == 0
        finally:
            await runtime.close()
    asyncio.run(scenario())


def test_well_shaped_page_with_forged_order_cannot_advance_consensus(tmp_path):
    async def scenario():
        runtime = make_runtime(tmp_path)
        body = runtime.adapter.machine.order_content({"type": "APPLY", "state": {"forged": 1}})
        forged = {"purpose": "ORDER", "body": body,
                  "signatures": [{"node": node, "signature": "00" * 64} for node in "abc"]}
        async def fake_peer(peer, request):
            return {"records": [forged], "cursor": 1, "total": 1}
        runtime.call_peer = fake_peer
        try:
            with pytest.raises(ProtocolRejected):
                await runtime.import_peer_evidence("b")
            assert runtime.adapter.sequence == 0
            assert runtime.replica.history() == []
            assert runtime.adapter.machine.application_state == {}
        finally:
            await runtime.close()
    asyncio.run(scenario())


def test_background_work_cannot_replace_an_actual_prepared_value(tmp_path):
    """Four independently keyed Replica objects prepare; COMMITs are withheld."""
    nodes = tuple("abcd")
    keys = fixture_keys(nodes, seed=2026110702)
    registry = public_registry(keys)
    genesis = Configuration("local", 0, nodes, "a")
    replicas = {node: Replica(node, keys[node], registry,
        Stage2Adapter(genesis, registry), tmp_path / f"{node}.sqlite") for node in nodes}
    first = {"type": "APPLY", "state": {"original": 1}}
    second = {"type": "APPLY", "state": {"replacement": 2}}
    try:
        traffic = deque(replicas["a"].propose(first))
        while traffic:
            recipient, message = traffic.popleft()
            if message["kind"] == "COMMIT":
                continue
            traffic.extend(replicas[recipient].receive(message))
        assert all(replica.status()["prepared"] for replica in replicas.values())
        locked = deepcopy(replicas["a"]._slot()["prepared"])
        with pytest.raises(ProtocolRejected, match="pending"):
            replicas["a"].propose(second)
        assert replicas["a"]._slot()["prepared"] == locked
        replicas["a"].timeout()
        assert replicas["a"]._slot()["prepared"] == locked
        assert all(replica.adapter.sequence == 0 for replica in replicas.values())
    finally:
        for replica in replicas.values():
            replica.close()


def test_committed_value_survives_restart_and_higher_view_then_finishes(tmp_path):
    """Actual replicas create commit evidence; stable ORDERs are then delayed."""
    nodes = tuple("abcd")
    keys = fixture_keys(nodes, seed=2026110705)
    registry = public_registry(keys)
    genesis = Configuration("local", 0, nodes, "a")
    replicas = {}

    def restart(node):
        if node in replicas:
            replicas[node].close()
        replicas[node] = Replica(node, keys[node], registry,
            Stage2Adapter(genesis, registry), tmp_path / f"{node}.sqlite")

    def deliver(messages, *, hold_stable=False):
        queue = deque(messages)
        delivered = 0
        while queue:
            recipient, message = queue.popleft()
            if hold_stable and message["kind"] in {"ORDER_VOTE", "ORDER_CERT"}:
                continue
            queue.extend(replicas[recipient].receive(message))
            delivered += 1
            assert delivered < 20000

    try:
        for node in nodes:
            restart(node)
        command = {"type": "APPLY", "state": {"survives_recovery": 1}}
        deliver(replicas["a"].propose(command), hold_stable=True)
        assert all(replica.status()["order_locked"] for replica in replicas.values())
        assert all(replica.adapter.sequence == 0 for replica in replicas.values())
        for node in nodes:
            restart(node)
            assert replicas[node].status()["order_locked"]
            assert replicas[node]._slot()["prepared"] is not None
            assert replicas[node]._slot()["commit_qc"] is not None
        reports = []
        for node in nodes:
            reports.extend(replicas[node].timeout())
        deliver(reports)
        # order_sent survives restart, so higher-view reproposal does not need
        # to issue a different stable signature. Deliver the durable originals.
        durable = [item for replica in replicas.values() for item in replica.store.outbound()
                   if item[1]["kind"] == "ORDER_VOTE"]
        deliver(durable)
        assert all(replica.adapter.sequence == 1 for replica in replicas.values())
        assert all(replica.adapter.machine.application_state == command["state"]
                   for replica in replicas.values())
        assert len({replica.adapter.log_head for replica in replicas.values()}) == 1
    finally:
        for replica in replicas.values():
            replica.close()


class AssumedSource:
    """Minimal relay runtime; FixtureHierarchy supplies an assumed agreed log."""
    def __init__(self):
        self.fixture = FixtureHierarchy(seed=2026110703)
        f = self.fixture
        self.node_id = f.nodes["local-0"][0]
        self.adapter = Stage2Adapter(f.genesis["local-0"], f.registry,
            ContinuityLedger("local-0").snapshot(), ledger=True, parents=f.parents)
        self.adapter.history = f.histories["local-0"]
        self.adapter.proofs = f.histories
        self.lock = asyncio.Lock()
        self.replica = SimpleNamespace(status=lambda: {"active": True, "leader": self.node_id})
        self.proof_journal = SimpleNamespace(connection=sqlite3.connect(":memory:"))
        self.intents = []
        self.reply = None

    def evidence_records(self):
        return [{"chain": row["chain"], "certificate": row["certificate"]}
                for row in self.fixture.orders]

    async def install_evidence(self, records):
        # Verify every record through a fresh pinned hierarchy. Shared fixture
        # state is not accepted as an alternative to checking public evidence.
        fresh = FixtureHierarchy(seed=2026110703)
        for row in records:
            fresh.histories[row["chain"]].apply_order(Certificate.from_dict(row["certificate"]))

    async def submit_intent(self, intent):
        self.intents.append(deepcopy(intent))

    async def call_peer(self, peer, request):
        return deepcopy(self.reply)


@pytest.mark.parametrize("attack", ["wrong_parent", "missing_anchor", "invalid_signature"])
def test_parent_finality_for_another_state_cannot_discharge_export(attack):
    runtime = AssumedSource()
    f = runtime.fixture
    operation = KeyOwner(2026110703, "local-0", 0).operation("original", 0)
    source_order = f.append_operations("local-0", [operation])
    checkpoint = f.checkpoint("local-0", source_order)
    f.queue(checkpoint)
    if attack == "wrong_parent":
        parent_order = f.apply("global-0", f.ledger("global-0").snapshot())
    else:
        parent_order = f.apply("regional-0", f.ledger("regional-0").snapshot())
    encoded = parent_order.to_dict()
    if attack == "invalid_signature":
        encoded["signatures"][0]["signature"] = "00" * 64
    runtime.reply = {"pending": False, "parent_order": encoded,
                     "records": runtime.evidence_records()}
    relay = RelayService(runtime, {"parents": f.parents,
        "genesis_by_chain": {chain: config.to_dict() for chain, config in f.genesis.items()}})
    try:
        before = canonical(f.ledger("local-0").snapshot())
        asyncio.run(relay._deliver_one())
        after = f.ledger("local-0").snapshot()
        assert canonical(after) == before
        assert checkpoint.digest in after["pending_exports"]
        assert after["receipts"] == {}
        assert runtime.intents == []
        assert relay.counters["delivery_failures"] == 1
    finally:
        runtime.proof_journal.connection.close()


@pytest.mark.parametrize("attack", ["another_identity", "changed_content", "signature"])
def test_individual_checkpoint_response_must_bind_requested_process_and_content(attack):
    runtime = AssumedSource()
    f = runtime.fixture
    operation = KeyOwner(2026110704, "local-0", 0).operation("record", 0)
    source_order = f.append_operations("local-0", [operation])
    checkpoint = f.checkpoint("local-0", source_order)
    body = checkpoint.body
    requested, other = f.nodes["local-0"][:2]
    signer = other if attack == "another_identity" else requested
    vote = sign_vote("CHECKPOINT", body, signer, f.keys[signer]).to_dict()
    answer_body = deepcopy(body)
    if attack == "changed_content":
        answer_body["destination_chain"] = "global-0"
    elif attack == "signature":
        vote["signature"] = "00" * 64
    runtime.reply = {"body": answer_body, "vote": vote}
    relay = RelayService(runtime, {"parents": f.parents})
    try:
        assert asyncio.run(relay._checkpoint_vote(requested, body)) is None
        assert relay.counters["checkpoint_vote_failures"] == 1
        assert runtime.intents == []
    finally:
        runtime.proof_journal.connection.close()


def make_intent_runtime(path, fixture):
    chain = "local-0"
    names = fixture.nodes[chain]
    roots = {name: genesis.to_dict() for name, genesis in fixture.genesis.items()}
    initial = {name: ContinuityLedger(name).snapshot() for name in fixture.chains}
    adapter = Stage2Adapter(fixture.genesis[chain], fixture.registry, initial[chain],
        ledger=True, parents=fixture.parents, admitted_nodes=names)
    journal = ProofJournal(path, roots, initial)
    replica = Replica(names[0], fixture.keys[names[0]], fixture.registry, adapter, path,
        before_replay=journal.before_replay, participants=names)
    journal.finish_replay()
    book = EvidenceBook(adapter, replica, journal, roots, initial)
    runtime = Stage3Runtime(names[0], fixture.keys[names[0]], replica, adapter,
        {node: ["127.0.0.1", 0] for node in names}, proof_journal=journal, evidence_book=book)
    runtime.intents = IntentService(runtime)
    # No sockets or background task: capture the actual voting core's output.
    runtime.captured = []
    runtime.transport.send_many = runtime.captured.extend
    return runtime


@pytest.mark.parametrize("command", [None, [], "ACTIVATE", 1,
    {"type": "APPLY", "transition_id": "x"}, {"type": "ABORT"}])
def test_malformed_transition_intent_cannot_enter_durable_queue(tmp_path, command):
    async def scenario():
        runtime = make_intent_runtime(tmp_path / "intent.sqlite", FixtureHierarchy())
        try:
            with pytest.raises(ProtocolRejected):
                await runtime.intents.submit({"kind": "control", "command": command})
            assert runtime.proof_journal.connection.execute(
                "SELECT COUNT(*) FROM stage3_intents").fetchone()[0] == 0
            assert runtime.background_errors == []
        finally:
            await runtime.close()
    asyncio.run(scenario())


def test_sixteen_unavailable_intents_cannot_starve_next_valid_operation(tmp_path):
    async def scenario():
        runtime = make_intent_runtime(tmp_path / "intent.sqlite", FixtureHierarchy())
        try:
            for index in range(16):
                await runtime.intents.submit({"kind": "parent_receipt",
                    "checkpoint_digest": f"{index:064x}", "parent_order": {}})
            operation = KeyOwner(2026110711, "local-0", 0).operation("valid", 0)
            await runtime.intents.submit({"kind": "key_update", "operations": [operation]})
            await runtime.intents.tick()
            assert not runtime.replica.status()["pending"]
            await runtime.intents.tick()
            assert runtime.replica.status()["pending"]
            assert runtime.replica._slot()["request"]["state"]["operations"] == {
                operation["operation_id"]: operation}
            assert runtime.intents.counters["deferred"] == 16
            assert runtime.intents.counters["proposed"] == 1
        finally:
            await runtime.close()
    asyncio.run(scenario())


def test_abort_reachable_behind_frozen_application_backlog(tmp_path):
    async def scenario():
        fixture = FixtureHierarchy(seed=2026110712)
        preparation = fixture.prepare("local-0", transition_id="frozen")
        runtime = make_intent_runtime(tmp_path / "intent.sqlite", fixture)
        try:
            runtime.evidence_book.install([{"chain": "local-0", "certificate": preparation.to_dict()}])
            assert runtime.adapter.machine.phase == "PREPARING"
            for index in range(20):
                operation = KeyOwner(2026110800 + index, "local-0", 0).operation(f"key-{index}", 0)
                await runtime.intents.submit({"kind": "key_update", "operations": [operation]})
            await runtime.intents.submit({"kind": "control", "command": {
                "type": "ABORT", "transition_id": "frozen"}})
            await runtime.intents.tick()
            assert runtime.replica._slot()["request"] == {"type": "ABORT", "transition_id": "frozen"}
            assert runtime.adapter.machine.phase == "PREPARING"
            assert runtime.adapter.sequence == 1
            assert runtime.intents.counters["proposed"] == 1
        finally:
            await runtime.close()
    asyncio.run(scenario())


def test_opposite_transition_resolution_is_not_reported_finalized(tmp_path):
    async def scenario():
        fixture = FixtureHierarchy(seed=2026110713)
        preparation = fixture.prepare("local-0", transition_id="cancelled")
        abort = fixture.abort("local-0")
        runtime = make_intent_runtime(tmp_path / "intent.sqlite", fixture)
        try:
            runtime.evidence_book.install([{"chain": "local-0", "certificate": cert.to_dict()}
                                           for cert in (preparation, abort)])
            intent = {"kind": "control", "command": {
                "type": "ACTIVATE", "transition_id": "cancelled", "ready": {}}}
            admitted = await runtime.intents.submit(intent)
            assert admitted["finalized"] is False
            await runtime.intents.tick()
            repeated = await runtime.intents.submit(intent)
            assert repeated["status"] == "superseded"
            assert repeated["finalized"] is False
            assert runtime.adapter.active.epoch == 0
            assert runtime.adapter.machine.transition_history["cancelled"]["status"] == "ABORTED"
            assert not runtime.replica.status()["pending"]
        finally:
            await runtime.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("resolved", [False, True])
def test_reused_transition_identifier_cannot_claim_another_candidate_prepared(tmp_path, resolved):
    async def scenario():
        fixture = FixtureHierarchy(seed=2026110715)
        preparation = fixture.prepare("local-0", transition_id="same-id")
        records = [preparation]
        if resolved:
            records.append(fixture.abort("local-0"))
        runtime = make_intent_runtime(tmp_path / "intent.sqlite", fixture)
        try:
            runtime.evidence_book.install([{"chain": "local-0", "certificate": cert.to_dict()}
                                           for cert in records])
            wrong = fixture.candidate("local-0", offset=8)
            intent = {"kind": "control", "command": {"type": "PREPARE",
                "transition_id": "same-id", "candidate": wrong.to_dict()}}
            await runtime.intents.submit(intent)
            await runtime.intents.tick()
            response = await runtime.intents.submit(intent)
            assert response["status"] == "superseded"
            assert response["finalized"] is False
            assert runtime.adapter.active.epoch == 0
            assert not runtime.replica.status()["pending"]
        finally:
            await runtime.close()
    asyncio.run(scenario())


def test_logical_queue_admission_survives_restart_without_implying_finality(tmp_path):
    async def scenario():
        fixture = FixtureHierarchy(seed=2026110714)
        path = tmp_path / "intent.sqlite"
        runtime = make_intent_runtime(path, fixture)
        operation = KeyOwner(2026110714, "local-0", 0).operation("durable", 0)
        intent = {"kind": "key_update", "operations": [operation]}
        try:
            first = await runtime.intents.submit(intent)
            assert first["status"] == "queued" and not first["finalized"]
            assert runtime.adapter.sequence == 0
        finally:
            await runtime.close()
        recovered = make_intent_runtime(path, fixture)
        try:
            duplicate = await recovered.intents.submit(intent)
            assert duplicate == first
            assert recovered.proof_journal.connection.execute(
                "SELECT COUNT(*) FROM stage3_intents").fetchone()[0] == 1
            await recovered.intents.tick()
            assert recovered.replica.status()["pending"]
            assert recovered.adapter.sequence == 0
        finally:
            await recovered.close()
    asyncio.run(scenario())
