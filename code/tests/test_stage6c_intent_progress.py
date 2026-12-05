"""Pending-slot backpressure around independently signed local consensus.

These tests deliver real one-key Replica envelopes in process. They establish
queue and voting semantics, not network throughput or arbitrary-delay liveness.
"""
import asyncio
from collections import deque
from copy import deepcopy

import pytest

from abobft.common import Configuration, canonical, fixture_keys, public_registry
from abobft.continuity import ContinuityLedger
from abobft.keys import KeyOwner
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.node import ProofJournal
from abobft.stage2.voting import Replica
from abobft.stage3.intents import IntentService
from abobft.stage3.runtime import Stage3Runtime


class SignedCluster:
    """No sockets, synthetic quorum constructor, or shared signing capability."""

    def __init__(self, path, *, observer=False):
        names = tuple("abcde" if observer else "abcd")
        keys = fixture_keys(names, seed=2026120201)
        registry = public_registry(keys)
        self.genesis = Configuration("local", 0, tuple("abcd"), "a")
        self.runtimes = {}
        initial = ContinuityLedger("local").snapshot()
        for node in names:
            db = path / f"{node}.sqlite"
            journal = ProofJournal(db, {"local": self.genesis.to_dict()},
                                   {"local": initial})
            adapter = Stage2Adapter(self.genesis, registry, initial, ledger=True)
            replica = Replica(node, keys[node], registry, adapter, db,
                              before_replay=journal.before_replay,
                              participants=names)
            journal.finish_replay()
            runtime = Stage3Runtime(node, keys[node], replica, adapter,
                {peer: ["127.0.0.1", 0] for peer in names}, proof_journal=journal)
            runtime.intents = IntentService(runtime)
            runtime.captured = []
            runtime.transport.send_many = runtime.captured.extend
            self.runtimes[node] = runtime

    def pump(self, messages, *, hold_kinds=()):
        queue, held = deque(messages), []
        delivered = 0
        while queue:
            recipient, message = queue.popleft()
            if message["kind"] in hold_kinds:
                held.append((recipient, message))
                continue
            queue.extend(self.runtimes[recipient].replica.receive(message))
            delivered += 1
            assert delivered < 20000, "unexpected protocol chatter"
        return held

    def pump_captured(self, node="a"):
        runtime = self.runtimes[node]
        messages = list(runtime.captured)
        runtime.captured.clear()
        return self.pump(messages)

    def prepare_registration(self):
        operation = KeyOwner(2026120202, "local", 0).operation("warmup", 0)
        state = ContinuityLedger("local").candidate_operations([operation])
        held = self.pump(self.runtimes["a"].replica.propose(
            {"type": "APPLY", "state": state}), hold_kinds={"COMMIT"})
        assert held
        assert all(runtime.replica.status()["prepared"]
                   and runtime.adapter.sequence == 0
                   for runtime in self.runtimes.values())
        return operation, held

    async def close(self):
        for runtime in self.runtimes.values():
            await runtime.close()


def queue_rows(runtime):
    return runtime.proof_journal.connection.execute(
        "SELECT id,position,kind,payload,status,attempts,last_error "
        "FROM stage3_intents ORDER BY position").fetchall()


def lifecycle():
    owner = KeyOwner(2026120203, "local", 1)
    return [owner.operation("primary-register", 1),
            owner.operation("primary-rotate", 2),
            owner.operation("primary-revoke", 3, "revoke")]


@pytest.mark.parametrize("observer", [False, True])
def test_prepared_pending_skips_candidate_copy_sql_and_queue_mutation(tmp_path,
                                                                   monkeypatch,
                                                                   observer):
    async def scenario():
        cluster = SignedCluster(tmp_path, observer=observer)
        try:
            _, held = cluster.prepare_registration()
            runtime = cluster.runtimes["e" if observer else "a"]
            for operation in lifecycle():
                await runtime.intents.submit({"kind": "key_update",
                                               "operations": [operation]})
            rows = queue_rows(runtime)
            state = canonical(runtime.replica.state)
            application = canonical(runtime.adapter.export_state())
            counters = dict(runtime.intents.counters)
            candidate_calls, ledger_copies, statements = [], [], []
            original_candidate = runtime.intents._candidate
            original_ledger = ContinuityLedger

            def candidate(intent):
                candidate_calls.append(intent["kind"])
                return original_candidate(intent)

            def ledger(*args, **kwargs):
                ledger_copies.append(True)
                return original_ledger(*args, **kwargs)

            monkeypatch.setattr(runtime.intents, "_candidate", candidate)
            monkeypatch.setattr("abobft.stage3.intents.ContinuityLedger", ledger)
            runtime.proof_journal.connection.set_trace_callback(statements.append)
            for _ in range(5):
                await runtime.intents.tick()
            runtime.proof_journal.connection.set_trace_callback(None)

            assert candidate_calls == []
            assert ledger_copies == []
            assert statements == []
            assert queue_rows(runtime) == rows
            assert canonical(runtime.replica.state) == state
            assert canonical(runtime.adapter.export_state()) == application
            assert dict(runtime.intents.counters) == counters
            assert runtime.captured == []
            assert held  # An authentic withheld quorum continuation remains.
        finally:
            await cluster.close()
    asyncio.run(scenario())


def test_late_actual_commit_quorum_releases_all_queued_key_lifecycle_work(tmp_path):
    async def scenario():
        cluster = SignedCluster(tmp_path)
        try:
            warmup, held = cluster.prepare_registration()
            runtime = cluster.runtimes["a"]
            # This component test retains its serial per-position contract;
            # atomic ready-key batching is exercised by dedicated batch tests.
            runtime.intents = IntentService(runtime, {"stage3": {
                "intent_key_batch_max_operations": 1}})
            operations = lifecycle()
            for operation in operations:
                await runtime.intents.submit({"kind": "key_update",
                                               "operations": [operation]})
            before = queue_rows(runtime)
            await runtime.intents.tick()
            assert queue_rows(runtime) == before
            assert runtime.adapter.sequence == 0
            assert runtime.captured == []

            # Only delivery of real COMMIT and stable ORDER signatures releases
            # the pending slot. The queue never fabricates completion.
            cluster.pump(held)
            assert all(r.adapter.sequence == 1 for r in cluster.runtimes.values())
            for expected_sequence, operation in enumerate(operations, 2):
                await runtime.intents.tick()
                assert runtime.replica.status()["pending"]
                cluster.pump_captured()
                assert all(r.adapter.sequence == expected_sequence
                           for r in cluster.runtimes.values())
                assert all(operation["operation_id"] in r.adapter.machine.application_state["operations"]
                           for r in cluster.runtimes.values())
            await runtime.intents.tick()
            assert {row[4] for row in queue_rows(runtime)} == {"done"}
            assert not runtime.replica.status()["pending"]
            assert len({r.adapter.log_head for r in cluster.runtimes.values()}) == 1
            for r in cluster.runtimes.values():
                state = r.adapter.machine.application_state
                assert set(state["operations"]) == {
                    warmup["operation_id"], *(o["operation_id"] for o in operations)}
                assert state["key_records"][operations[-1]["owner_id"]] == operations[-1]
                assert state["key_records"][operations[-1]["owner_id"]]["kind"] == "revoke"
        finally:
            await cluster.close()
    asyncio.run(scenario())


def test_idle_frozen_slot_still_prioritizes_actual_abort_over_application_backlog(tmp_path):
    async def scenario():
        cluster = SignedCluster(tmp_path)
        try:
            runtime = cluster.runtimes["a"]
            candidate = Configuration("local", 1, tuple("abcd"), "b",
                                      cluster.genesis.digest)
            cluster.pump(runtime.replica.propose({"type": "PREPARE",
                "candidate": candidate.to_dict(), "transition_id": "frozen"}))
            assert all(r.adapter.machine.phase == "PREPARING"
                       for r in cluster.runtimes.values())
            assert not runtime.replica.status()["pending"]
            for slot in range(20):
                operation = KeyOwner(2026120300 + slot, "local", slot).operation(
                    f"queued-{slot}", slot)
                await runtime.intents.submit({"kind": "key_update",
                                               "operations": [operation]})
            await runtime.intents.submit({"kind": "control", "command": {
                "type": "ABORT", "transition_id": "frozen"}})
            await runtime.intents.tick()
            assert runtime.replica._slot()["request"] == {
                "type": "ABORT", "transition_id": "frozen"}
            cluster.pump_captured()
            assert all(r.adapter.sequence == 2 and r.adapter.machine.phase == "ACTIVE"
                       for r in cluster.runtimes.values())
            await runtime.intents.tick()
            cluster.pump_captured()
            assert all(r.adapter.sequence == 3 for r in cluster.runtimes.values())
            assert "queued-0" in runtime.adapter.machine.application_state["operations"]
        finally:
            await cluster.close()
    asyncio.run(scenario())


def test_idle_inactive_observer_forwards_without_local_proposal_and_later_marks_done(tmp_path):
    async def scenario():
        cluster = SignedCluster(tmp_path, observer=True)
        try:
            observer, leader = cluster.runtimes["e"], cluster.runtimes["a"]
            operation = lifecycle()[0]
            intent = {"kind": "key_update", "operations": [operation]}
            await observer.intents.submit(intent)
            forwarded = []

            async def forward(peer, request):
                forwarded.append((peer, deepcopy(request)))
                return await cluster.runtimes[peer].intents.submit(request["intent"])

            observer.call_peer = forward
            await observer.intents.tick()
            assert forwarded == [("a", {"op": "intent", "intent": intent})]
            assert not observer.replica.status()["active"]
            assert not observer.replica.status()["pending"]
            assert observer.captured == []
            assert queue_rows(observer)[0][4] == "queued"
            await leader.intents.tick()
            cluster.pump_captured()
            assert all(r.adapter.sequence == 1 for r in cluster.runtimes.values())
            await observer.intents.tick()
            assert queue_rows(observer)[0][4] == "done"
            assert observer.captured == []
        finally:
            await cluster.close()
    asyncio.run(scenario())
