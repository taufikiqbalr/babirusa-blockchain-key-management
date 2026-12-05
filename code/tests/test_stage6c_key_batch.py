"""Candidate checks, executed only after the live campaign has stopped.

These reuse real independently keyed in-process voting helpers. They do not
assert network throughput or treat queue acknowledgements as finality.
"""
import asyncio
from collections import deque
from copy import deepcopy
import json
import os
from pathlib import Path

import pytest

from test_stage6c_intent_progress import SignedCluster, queue_rows

from abobft.common import Certificate, Configuration, ProtocolRejected, Vote, canonical
from abobft.continuity import ContinuityLedger, checkpoint_content
from abobft.keys import KeyOwner
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.node import ProofJournal
from abobft.stage2.voting import Replica
from abobft.stage3.runtime import Stage3Runtime
from abobft.stage3.intents import IntentService as BatchingIntentService


class BatchCluster(SignedCluster):
    def __init__(self, path, *, maximum=32, observer=False):
        super().__init__(path, observer=observer)
        self.maximum = maximum
        for runtime in self.runtimes.values():
            runtime.intents = BatchingIntentService(runtime, {
                "stage3": {"intent_key_batch_max_operations": maximum}})

    async def restart(self, node):
        previous = self.runtimes[node]
        path = previous.replica.store.path
        registry, key = previous.replica.registry, previous.private_key
        names = tuple(self.runtimes)
        await previous.close()
        initial = ContinuityLedger("local").snapshot()
        journal = ProofJournal(path, {"local": self.genesis.to_dict()}, {"local": initial})
        adapter = Stage2Adapter(self.genesis, registry, initial, ledger=True)
        replica = Replica(node, key, registry, adapter, path,
            before_replay=journal.before_replay, participants=names)
        journal.finish_replay()
        runtime = Stage3Runtime(node, key, replica, adapter,
            {peer: ["127.0.0.1", 0] for peer in names}, proof_journal=journal)
        runtime.intents = BatchingIntentService(runtime, {
            "stage3": {"intent_key_batch_max_operations": self.maximum}})
        runtime.captured = []
        runtime.transport.send_many = runtime.captured.extend
        self.runtimes[node] = runtime
        return runtime


def lifecycles(count=3):
    owners = [KeyOwner(2026121401, "local", slot + 1) for slot in range(count)]
    operations = []
    for version, kind in enumerate(("register", "rotate", "revoke"), 1):
        for index, owner in enumerate(owners):
            operations.append(owner.operation(f"owner-{index}-{kind}",
                version * 100 + index, kind))
    return operations


async def submit_operations(runtime, operations):
    replies = []
    for operation in operations:
        replies.append(await runtime.intents.submit({"kind": "key_update",
                                                    "operations": [operation]}))
    return replies


@pytest.mark.parametrize("maximum,expected_positions", [(1, 10), (32, 2)])
def test_same_ready_three_owner_lifecycles_use_fewer_actual_certified_positions(
        tmp_path, monkeypatch, maximum, expected_positions):
    async def scenario():
        cluster = BatchCluster(tmp_path, maximum=maximum)
        try:
            warmup, held = cluster.prepare_registration()
            runtime = cluster.runtimes["a"]
            operations = lifecycles()
            replies = await submit_operations(runtime, operations)
            assert all(not reply["finalized"] and reply["status"] == "queued" for reply in replies)
            before = queue_rows(runtime)
            original_candidate = runtime.intents._candidate
            calls = []

            def counted(intent):
                calls.append(True)
                return original_candidate(intent)

            monkeypatch.setattr(runtime.intents, "_candidate", counted)
            for _ in range(3):
                await runtime.intents.tick()
            assert calls == [] and queue_rows(runtime) == before
            cluster.pump(held)
            assert runtime.adapter.sequence == 1

            for _ in range(12):
                await runtime.intents.tick()
                # Composition and voting never mark individual rows finalized.
                if runtime.replica.status()["pending"]:
                    assert any(row[4] == "queued" for row in queue_rows(runtime))
                    cluster.pump_captured()
                if all(row[4] == "done" for row in queue_rows(runtime)):
                    break
            assert all(row[4] == "done" for row in queue_rows(runtime))
            assert {r.adapter.sequence for r in cluster.runtimes.values()} == {expected_positions}
            assert len({r.adapter.log_head for r in cluster.runtimes.values()}) == 1
            for replica in cluster.runtimes.values():
                state = replica.adapter.machine.application_state
                assert set(state["operations"]) == {warmup["operation_id"],
                    *(op["operation_id"] for op in operations)}
                for op in operations[-3:]:
                    assert state["key_records"][op["owner_id"]] == op
                    assert op["kind"] == "revoke" and op["version"] == 3
        finally:
            await cluster.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("problem", ["version_gap", "wrong_source", "same_id", "same_owner_version"])
def test_incompatible_suffix_stops_prefix_without_poisoning_or_discarding_rows(tmp_path, problem):
    async def scenario():
        cluster = BatchCluster(tmp_path)
        try:
            runtime = cluster.runtimes["a"]
            first_owner = KeyOwner(2026121402, "local", 0)
            first = first_owner.operation("first", 0)
            if problem == "version_gap":
                owner = KeyOwner(2026121402, "local", 1)
                owner.operation("unoffered-register", 0)
                bad = owner.operation("gap", 1)
            elif problem == "wrong_source":
                bad = KeyOwner(2026121402, "remote", 1).operation("wrong-source", 1)
            elif problem == "same_id":
                bad = KeyOwner(2026121402, "local", 1).operation("first", 1)
            else:
                bad = KeyOwner(2026121402, "local", 0).operation("alternate-version-one", 1)
            last = KeyOwner(2026121402, "local", 2).operation("last", 2)
            await submit_operations(runtime, [first, bad, last])
            await runtime.intents.tick()
            assert set(runtime.replica._slot()["request"]["state"]["operations"]) == {"first"}
            assert all(row[4] == "queued" for row in queue_rows(runtime))
            cluster.pump_captured()
            await runtime.intents.tick()
            cluster.pump_captured()
            await runtime.intents.tick()
            state = runtime.adapter.machine.application_state
            assert set(state["operations"]) == {"first", "last"}
            assert state["operations"]["first"] == first
            rows = queue_rows(runtime)
            assert rows[1][4] == "queued" and rows[1][5] > 0
            assert json.loads(rows[1][3])["operations"] == [bad]
            assert rows[0][4] == rows[2][4] == "done"
        finally:
            await cluster.close()
    asyncio.run(scenario())


def test_overlapping_exact_operations_remain_idempotent_and_rows_complete_only_after_qc(tmp_path):
    async def scenario():
        cluster = BatchCluster(tmp_path)
        try:
            runtime = cluster.runtimes["a"]
            register, rotate = lifecycles(1)[:2]
            await runtime.intents.submit({"kind": "key_update", "operations": [register]})
            await runtime.intents.submit({"kind": "key_update", "operations": [register, rotate]})
            await runtime.intents.tick()
            assert all(row[4] == "queued" for row in queue_rows(runtime))
            assert runtime.adapter.sequence == 0
            cluster.pump_captured()
            assert runtime.adapter.sequence == 1
            assert set(runtime.adapter.machine.application_state["operations"]) == {
                register["operation_id"], rotate["operation_id"]}
            await runtime.intents.tick()
            assert all(row[4] == "done" for row in queue_rows(runtime))
        finally:
            await cluster.close()
    asyncio.run(scenario())


def test_no_crossing_prepare_boundary_and_frozen_abort_keeps_priority(tmp_path):
    async def scenario():
        cluster = BatchCluster(tmp_path)
        try:
            runtime = cluster.runtimes["a"]
            first = KeyOwner(2026121403, "local", 0).operation("before-control", 0)
            last = KeyOwner(2026121403, "local", 1).operation("after-control", 1)
            candidate = Configuration("local", 1, tuple("abcd"), "b", cluster.genesis.digest)
            await submit_operations(runtime, [first])
            await runtime.intents.submit({"kind": "control", "command": {
                "type": "PREPARE", "transition_id": "boundary", "candidate": candidate.to_dict()}})
            await submit_operations(runtime, [last])
            await runtime.intents.tick()
            assert set(runtime.replica._slot()["request"]["state"]["operations"]) == {"before-control"}
            cluster.pump_captured()
            await runtime.intents.tick()
            assert runtime.replica._slot()["request"]["type"] == "PREPARE"
            cluster.pump_captured()
            assert runtime.adapter.machine.phase == "PREPARING"
            await runtime.intents.submit({"kind": "control", "command": {
                "type": "ABORT", "transition_id": "boundary"}})
            await runtime.intents.tick()
            assert runtime.replica._slot()["request"] == {"type": "ABORT", "transition_id": "boundary"}
            cluster.pump_captured()
            await runtime.intents.tick()
            cluster.pump_captured()
            assert runtime.adapter.machine.phase == "ACTIVE"
            assert set(runtime.adapter.machine.application_state["operations"]) == {
                "before-control", "after-control"}
        finally:
            await cluster.close()
    asyncio.run(scenario())


def test_real_checkpoint_export_is_a_batch_boundary(tmp_path):
    async def scenario():
        cluster = BatchCluster(tmp_path)
        try:
            for runtime in cluster.runtimes.values():
                runtime.adapter.parents["local"] = "regional"
                runtime.adapter.machine._application_validator.parent_by_chain["local"] = "regional"
            runtime = cluster.runtimes["a"]
            owner = KeyOwner(2026121404, "local", 0)
            warmup = owner.operation("checkpoint-source", 0)
            cluster.pump(runtime.replica.propose({"type": "APPLY", "state":
                ContinuityLedger("local").candidate_operations([warmup])}))
            content = checkpoint_content(runtime.adapter.history,
                Certificate.from_dict(runtime.replica.history()[-1]).digest, "regional", "")
            votes = tuple(Vote(**r.adapter.checkpoint_vote(content, r.node_id, r.private_key))
                for r in list(cluster.runtimes.values())[:3])
            checkpoint = Certificate("CHECKPOINT", canonical(content).decode(), votes)
            first = owner.operation("before-export", 1)
            last = owner.operation("after-export", 2)
            await submit_operations(runtime, [first])
            await runtime.intents.submit({"kind": "queue_export", "checkpoint": checkpoint.to_dict()})
            await submit_operations(runtime, [last])
            await runtime.intents.tick()
            assert "after-export" not in runtime.replica._slot()["request"]["state"]["operations"]
            cluster.pump_captured()
            await runtime.intents.tick()
            requested = runtime.replica._slot()["request"]["state"]
            assert checkpoint.digest in requested["pending_exports"]
            assert "after-export" not in requested["operations"]
            cluster.pump_captured()
            await runtime.intents.tick()
            cluster.pump_captured()
            assert "after-export" in runtime.adapter.machine.application_state["operations"]
            assert checkpoint.digest in runtime.adapter.machine.application_state["pending_exports"]
        finally:
            await cluster.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("observer", [False, True])
def test_nonleader_forwards_combined_intent_without_claiming_individual_finality(tmp_path, observer):
    async def scenario():
        cluster = BatchCluster(tmp_path, observer=observer)
        try:
            node = "e" if observer else "b"
            runtime, leader = cluster.runtimes[node], cluster.runtimes["a"]
            operations = [KeyOwner(2026121405, "local", slot).operation(f"forward-{slot}", slot)
                          for slot in range(2)]
            await submit_operations(runtime, operations)
            forwarded = []

            async def forward(peer, request):
                forwarded.append(deepcopy(request["intent"]))
                return await cluster.runtimes[peer].intents.submit(request["intent"])

            runtime.call_peer = forward
            await runtime.intents.tick()
            assert len(forwarded) == 1 and len(forwarded[0]["operations"]) == 2
            assert forwarded[0]["operations"] == sorted(operations,
                key=lambda op: (op["owner_id"], op["version"], op["operation_id"]))
            assert all(row[4] == "queued" for row in queue_rows(runtime))
            assert runtime.adapter.sequence == 0
            if observer:
                assert runtime.captured == []
                await leader.intents.tick()
                cluster.pump_captured()
            else:
                cluster.pump_captured(node)
            await runtime.intents.tick()
            assert all(row[4] == "done" for row in queue_rows(runtime))
            assert {r.adapter.sequence for r in cluster.runtimes.values()} == {1}
        finally:
            await cluster.close()
    asyncio.run(scenario())


def test_proposal_failure_and_restart_keep_individual_rows_until_real_finality(tmp_path, monkeypatch):
    async def scenario():
        cluster = BatchCluster(tmp_path)
        try:
            runtime = cluster.runtimes["a"]
            operations = [KeyOwner(2026121406, "local", slot).operation(f"durable-{slot}", slot)
                          for slot in range(2)]
            await submit_operations(runtime, operations)
            original = runtime.replica.propose

            def unavailable(command):
                raise ProtocolRejected("declared temporary proposal failure")

            monkeypatch.setattr(runtime.replica, "propose", unavailable)
            await runtime.intents.tick()
            assert all(row[4] == "queued" for row in queue_rows(runtime))
            assert runtime.adapter.sequence == 0
            monkeypatch.setattr(runtime.replica, "propose", original)
            await runtime.intents.tick()
            assert runtime.replica.status()["pending"]
            runtime = await cluster.restart("a")
            assert len(queue_rows(runtime)) == 2
            assert all(row[4] == "queued" for row in queue_rows(runtime))
            assert runtime.adapter.sequence == 0
            cluster.pump(runtime.replica.store.outbound())
            assert {r.adapter.sequence for r in cluster.runtimes.values()} == {1}
            await runtime.intents.tick()
            assert all(row[4] == "done" for row in queue_rows(runtime))
            assert set(runtime.adapter.machine.application_state["operations"]) == {
                op["operation_id"] for op in operations}
        finally:
            await cluster.close()
    asyncio.run(scenario())


def test_operation_cap_and_existing_large_first_intent_are_preserved(tmp_path):
    async def scenario():
        cluster = BatchCluster(tmp_path)
        try:
            runtime = cluster.runtimes["a"]
            operations = [KeyOwner(2026121407, "local", slot).operation(f"cap-{slot}", slot)
                          for slot in range(33)]
            await runtime.intents.submit({"kind": "key_update", "operations": operations[:32]})
            await submit_operations(runtime, operations[32:])
            await runtime.intents.tick()
            assert len(runtime.replica._slot()["request"]["state"]["operations"]) == 32
            assert "cap-32" not in runtime.replica._slot()["request"]["state"]["operations"]
            assert all(row[4] == "queued" for row in queue_rows(runtime))
        finally:
            await cluster.close()
    asyncio.run(scenario())


def test_combined_logical_intent_byte_bound_stops_before_oversized_suffix(tmp_path):
    async def scenario():
        cluster = BatchCluster(tmp_path)
        try:
            runtime = cluster.runtimes["a"]
            operations = [KeyOwner(2026121408, "local", slot).operation(
                f"large-{slot}-" + "x" * 600000, slot) for slot in range(2)]
            await submit_operations(runtime, operations)
            await runtime.intents.tick()
            assert len(runtime.replica._slot()["request"]["state"]["operations"]) == 1
            assert all(row[4] == "queued" for row in queue_rows(runtime))
        finally:
            await cluster.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("maximum,expected_positions", [(1, 9), (32, 3)])
def test_same_three_staged_arrivals_preserve_all_signed_operations_with_fewer_positions(
        tmp_path, maximum, expected_positions):
    async def scenario():
        cluster = BatchCluster(tmp_path, maximum=maximum)
        try:
            runtime = cluster.runtimes["a"]
            operations = lifecycles()
            # Each declared logical arrival admits three different owners at
            # one lifecycle stage. No future-stage operation is queued early.
            for stage in range(3):
                await submit_operations(runtime, operations[3 * stage:3 * stage + 3])
                for _ in range(5):
                    await runtime.intents.tick()
                    if runtime.replica.status()["pending"]:
                        cluster.pump_captured()
                    if all(row[4] == "done" for row in queue_rows(runtime)):
                        break
                assert all(row[4] == "done" for row in queue_rows(runtime))
                assert runtime.adapter.sequence == (stage + 1) * (3 if maximum == 1 else 1)
                assert len(runtime.adapter.machine.application_state["operations"]) == (stage + 1) * 3
            assert {r.adapter.sequence for r in cluster.runtimes.values()} == {expected_positions}
            assert len({r.adapter.log_head for r in cluster.runtimes.values()}) == 1
            assert all(runtime.adapter.machine.application_state["key_records"][op["owner_id"]] == op
                       for op in operations[-3:])
            if destination := os.environ.get("BATCH_EVIDENCE_DIRECTORY"):
                output = Path(destination)
                output.mkdir(parents=True, exist_ok=True)
                value = dict(combining_max_operations=maximum,
                    actual_certified_positions=expected_positions,
                    signed_original_operations=operations,
                    histories={node: r.replica.history() for node, r in cluster.runtimes.items()},
                    final_ledger=runtime.adapter.machine.application_state,
                    individual_queue_rows=queue_rows(runtime),
                    interpretation="real signed in-process BFT positions under three staged arrivals; no network speed claim")
                (output / f"staged_cap_{maximum}.json").write_bytes(canonical(value))
        finally:
            await cluster.close()
    asyncio.run(scenario())
