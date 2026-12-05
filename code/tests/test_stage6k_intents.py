"""Real independently keyed voting for composed queue requests and replay."""
import asyncio
from copy import deepcopy
import json

import pytest

from abobft.common import Certificate, Configuration, ProtocolRejected, Vote, canonical, fixture_keys, public_registry
from abobft.continuity import ContinuityLedger, checkpoint_content
from abobft.keys import KeyOwner
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.node import ProofJournal
from abobft.stage2.voting import Replica
from abobft.stage3.runtime import Stage3Runtime
from abobft.stage6k.batches import BATCH_FIELD
from abobft.stage6k.intents import BatchIntentService
from test_stage6c_intent_progress import SignedCluster, queue_rows


class WorkflowCluster(SignedCluster):
    def __init__(self, path, enabled=True, cap=4):
        self.path, self.enabled, self.cap = path, enabled, cap
        self.names = tuple("abcd")
        self.keys = fixture_keys(self.names, seed=2026132801)
        self.registry = public_registry(self.keys)
        self.genesis = Configuration("local", 0, self.names, "a")
        self.parents = {"local": "regional"}
        self.runtimes = {node: self.build(node) for node in self.names}

    def build(self, node):
        db = self.path / f"{node}.sqlite"
        initial = ContinuityLedger("local").snapshot()
        journal = ProofJournal(db, {"local": self.genesis.to_dict()}, {"local": initial})
        adapter = Stage2Adapter(self.genesis, self.registry, initial, ledger=True, parents=self.parents)
        replica = Replica(node, self.keys[node], self.registry, adapter, db,
            before_replay=journal.before_replay, participants=self.names)
        journal.finish_replay()
        runtime = Stage3Runtime(node, self.keys[node], replica, adapter,
            {peer: ["127.0.0.1", 0] for peer in self.names}, proof_journal=journal)
        runtime.intents = BatchIntentService(runtime, {
            "stage6k": dict(batch_intents=self.enabled, batch_max_steps=self.cap)})
        runtime.captured = []
        runtime.transport.send_many = runtime.captured.extend

        async def unavailable(*args, **kwargs):
            raise ConnectionError("no socket in independently signed in-process test")
        runtime.call_peer = unavailable
        return runtime

    async def restart(self, node):
        await self.runtimes[node].close()
        self.runtimes[node] = self.build(node)
        return self.runtimes[node]

    def registration_and_checkpoint(self):
        owner = KeyOwner(2026132801, "local", 0)
        register = owner.operation("registered", 0)
        state = ContinuityLedger("local").candidate_operations([register])
        self.pump(self.runtimes["a"].replica.propose({"type": "APPLY", "state": state}))
        adapter = self.runtimes["a"].adapter
        body = checkpoint_content(adapter.history, Certificate.from_dict(adapter.history.order_record(1)), "regional", "")
        votes = tuple(Vote(**r.adapter.checkpoint_vote(body, n, r.private_key)) for n, r in self.runtimes.items())
        return owner, register, Certificate("CHECKPOINT", canonical(body).decode(), votes)


@pytest.mark.parametrize("value", [None, [], True, 1, {"batch_intents": 1}, {"batch_max_steps": True},
    {"batch_max_steps": 1}, {"batch_max_steps": 9}])
def test_invalid_batch_settings_precede_runtime_access(value):
    with pytest.raises(ProtocolRejected):
        BatchIntentService(None, {"stage6k": value})


@pytest.mark.parametrize("enabled", [False, True])
@pytest.mark.parametrize("sender", ["a", "b"])
def test_export_plus_rotation_use_one_authorized_batch_without_early_ack_and_replay(tmp_path, enabled, sender):
    async def scenario():
        cluster = WorkflowCluster(tmp_path, enabled)
        try:
            owner, registration, checkpoint = cluster.registration_and_checkpoint()
            rotation = owner.operation("rotated", 1)
            runtime = cluster.runtimes[sender]
            first = {"kind": "queue_export", "checkpoint": checkpoint.to_dict()}
            second = {"kind": "key_update", "operations": [rotation]}
            for request in (first, second):
                assert not (await runtime.intents.submit(request))["finalized"]
            await runtime.intents.tick()
            assert runtime.adapter.sequence == 1
            proposed = runtime.replica._slot()["request"]["state"]
            assert (BATCH_FIELD in proposed) is enabled
            assert runtime.adapter.machine.application_state["key_records"][owner.owner_id] == registration
            before_rows = queue_rows(runtime)
            await runtime.intents.tick()
            assert queue_rows(runtime) == before_rows
            assert all(row[4] == "queued" for row in before_rows)
            cluster.pump_captured(sender)
            if not enabled:
                await runtime.intents.tick()
                cluster.pump_captured(sender)
            assert {r.adapter.sequence for r in cluster.runtimes.values()} == {2 if enabled else 3}
            assert len({r.adapter.log_head for r in cluster.runtimes.values()}) == 1
            for r in cluster.runtimes.values():
                state = r.adapter.machine.application_state
                assert state["key_records"][owner.owner_id] == rotation
                assert checkpoint.digest in state["pending_exports"]
                assert ContinuityLedger("local", state).unexported_operation_ids("regional") == [rotation["operation_id"]]
            await runtime.intents.tick()
            assert all(row[4] == "done" for row in queue_rows(runtime))
            snapshot = canonical(runtime.adapter.export_state())
            replacement = await cluster.restart(sender)
            assert canonical(replacement.adapter.export_state()) == snapshot
            assert all(row[4] == "done" for row in queue_rows(replacement))
        finally:
            await cluster.close()
    asyncio.run(scenario())


def test_invalid_intermediate_request_stays_queued_while_compatible_requests_finalize(tmp_path):
    async def scenario():
        cluster = WorkflowCluster(tmp_path)
        try:
            owner, _, checkpoint = cluster.registration_and_checkpoint()
            missing = KeyOwner(2026132802, "local", 1)
            missing.operation("never-admitted-registration", 0)
            gap = missing.operation("invalid-gap", 1)
            rotation = owner.operation("valid-rotation", 1)
            runtime = cluster.runtimes["a"]
            for intent in ({"kind": "queue_export", "checkpoint": checkpoint.to_dict()},
                           {"kind": "key_update", "operations": [gap]},
                           {"kind": "key_update", "operations": [rotation]}):
                await runtime.intents.submit(intent)
            await runtime.intents.tick()
            cluster.pump_captured()
            state = runtime.adapter.machine.application_state
            assert "invalid-gap" not in state["operations"] and state["operations"]["valid-rotation"] == rotation
            assert checkpoint.digest in state["pending_exports"]
            rows = queue_rows(runtime)
            assert rows[1][4] == "queued" and rows[1][5] == 0
            await runtime.intents.tick()
            assert queue_rows(runtime)[1][4] == "queued" and queue_rows(runtime)[1][5] > 0
        finally:
            await cluster.close()
    asyncio.run(scenario())


def test_pending_reconfiguration_is_never_composed_into_or_crossed_by_batch(tmp_path):
    async def scenario():
        cluster = WorkflowCluster(tmp_path)
        try:
            owner, _, checkpoint = cluster.registration_and_checkpoint()
            runtime = cluster.runtimes["a"]
            candidate = Configuration("local", 1, tuple("abcd"), "b", cluster.genesis.digest)
            for intent in ({"kind": "queue_export", "checkpoint": checkpoint.to_dict()},
                {"kind": "control", "command": {"type": "PREPARE", "transition_id": "boundary", "candidate": candidate.to_dict()}},
                {"kind": "key_update", "operations": [owner.operation("later-rotation", 1)]}):
                await runtime.intents.submit(intent)
            await runtime.intents.tick()
            assert BATCH_FIELD not in runtime.replica._slot()["request"]["state"]
            cluster.pump_captured()
            await runtime.intents.tick()
            assert runtime.replica._slot()["request"]["type"] == "PREPARE"
            cluster.pump_captured()
            before = canonical(runtime.adapter.export_state())
            await runtime.intents.tick()
            assert canonical(runtime.adapter.export_state()) == before
            assert "later-rotation" not in runtime.adapter.machine.application_state["operations"]
        finally:
            await cluster.close()
    asyncio.run(scenario())


def test_mixed_administration_cannot_bypass_the_existing_key_combination_cap(tmp_path):
    async def scenario():
        cluster = WorkflowCluster(tmp_path)
        try:
            owner, _, checkpoint = cluster.registration_and_checkpoint()
            runtime = cluster.runtimes["a"]
            runtime.intents = BatchIntentService(runtime, {
                "stage3": {"intent_key_batch_max_operations": 1},
                "stage6k": {"batch_intents": True}})
            rotation = owner.operation("one-rotation", 1)
            other = KeyOwner(2026132803, "local", 1).operation("other-registration", 0)
            for intent in ({"kind": "queue_export", "checkpoint": checkpoint.to_dict()},
                {"kind": "key_update", "operations": [rotation]},
                {"kind": "key_update", "operations": [other]}):
                await runtime.intents.submit(intent)
            await runtime.intents.tick()
            proposed = runtime.replica._slot()["request"]["state"]
            assert len(proposed[BATCH_FIELD]["steps"]) == 2
            assert rotation["operation_id"] in proposed["operations"]
            assert other["operation_id"] not in proposed["operations"]
            cluster.pump_captured()
            assert queue_rows(runtime)[2][4] == "queued"
            await runtime.intents.tick()
            cluster.pump_captured()
            assert runtime.adapter.machine.application_state["operations"][other["operation_id"]] == other
        finally:
            await cluster.close()
    asyncio.run(scenario())
