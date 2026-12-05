"""Real signed phase frontiers and retry durability for exact duplicates."""
from collections import deque
from copy import deepcopy
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3

import pytest

from abobft.common import Configuration, ProtocolRejected, canonical, fixture_keys, public_registry
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.voting import Replica
from abobft.stage2.wire import sign_message
from abobft.continuity import ContinuityLedger
from abobft.keys import KeyOwner


KINDS = {"PREPREPARE", "PREPARE", "COMMIT"}


class Cluster:
    def __init__(self, path, *, observer=False, chain="local", ledger=False):
        self.path = path
        self.names = tuple("abcde" if observer else "abcd")
        self.keys = fixture_keys(self.names, seed=2026120211)
        self.registry = public_registry(self.keys)
        self.genesis = Configuration(chain, 0, tuple("abcd"), "a")
        self.ledger = ledger
        self.replicas = {}
        for node in self.names:
            self.restart(node)

    def restart(self, node):
        if node in self.replicas:
            self.replicas[node].close()
        self.replicas[node] = Replica(node, self.keys[node], self.registry,
            Stage2Adapter(self.genesis, self.registry, ledger=self.ledger), self.path / f"{node}.sqlite",
            participants=self.names)

    def pump(self, messages, *, hold=(), duplicates=False):
        queue, retained, trace = deque(messages), [], []
        while queue:
            node, message = queue.popleft()
            if message["kind"] in hold:
                retained.append((node, message))
                continue
            replica = self.replicas[node]
            output = replica.receive(message)
            queue.extend(output)
            if duplicates and message["kind"] in KINDS:
                before = canonical(replica.state)
                duplicate = replica.receive(deepcopy(message))
                assert duplicate == []
                assert canonical(replica.state) == before
            trace.append([node, message, output, sha256(canonical(replica.state)).hexdigest()])
            assert len(trace) < 10000
        return retained, trace

    def close(self):
        for replica in self.replicas.values():
            replica.close()


def emit_trace(name, cluster, traces):
    value = dict(traces=traces, states={node: replica.state for node, replica in cluster.replicas.items()},
                 outboxes={node: replica.store.outbound() for node, replica in cluster.replicas.items()},
                 proofs={node: {chain: history.to_dict() for chain, history in replica.adapter.proofs.items()}
                         for node, replica in cluster.replicas.items()})
    destination = os.environ.get("TRACE_DIRECTORY")
    if not destination:
        return
    path = Path(destination)
    path.mkdir(exist_ok=True)
    (path / f"{name}.json").write_bytes(canonical(value))


@pytest.mark.parametrize("observer", [False, True])
def test_every_real_phase_frontier_duplicate_keeps_state_and_output(tmp_path, observer):
    cluster = Cluster(tmp_path, observer=observer)
    try:
        traces = []
        for number in range(1, 4):
            _, trace = cluster.pump(cluster.replicas["a"].propose(
                {"type": "APPLY", "state": {"version": number, "data": "x" * 2000}}),
                duplicates=True)
            traces.extend(trace)
            assert {replica.adapter.sequence for replica in cluster.replicas.values()} == {number}
        emit_trace(f"normal_{observer}", cluster, traces)
    finally:
        cluster.close()


def test_restart_at_prepared_frontier_retains_duplicate_noop_and_real_qc_progress(tmp_path):
    cluster = Cluster(tmp_path)
    try:
        held, trace = cluster.pump(cluster.replicas["a"].propose(
            {"type": "APPLY", "state": {"durable": True}}), hold={"COMMIT"}, duplicates=True)
        assert all(r.status()["prepared"] for r in cluster.replicas.values())
        cluster.restart("b")
        replica = cluster.replicas["b"]
        slot = replica._slot()
        existing = [slot["proposals"]["0"], *slot["prepares"]["0"].values()]
        for message in existing:
            before = canonical(replica.state)
            assert replica.receive(deepcopy(message)) == []
            assert canonical(replica.state) == before
        _, tail = cluster.pump(held, duplicates=True)
        assert all(r.adapter.sequence == 1 for r in cluster.replicas.values())
        emit_trace("restart_prepared", cluster, trace + tail)
    finally:
        cluster.close()


def test_held_stable_order_votes_still_finalize_after_commit_duplicates(tmp_path):
    cluster = Cluster(tmp_path)
    try:
        held, trace = cluster.pump(cluster.replicas["a"].propose(
            {"type": "APPLY", "state": {"committed": True}}),
            hold={"ORDER_VOTE", "ORDER_CERT"}, duplicates=True)
        assert all(r.status()["order_locked"] and r.adapter.sequence == 0
                   for r in cluster.replicas.values())
        for replica in cluster.replicas.values():
            slot = replica._slot()
            for message in slot["commits"]["0"].values():
                before = canonical(replica.state)
                assert replica.receive(deepcopy(message)) == []
                assert canonical(replica.state) == before
        _, tail = cluster.pump(held, duplicates=True)
        assert all(r.adapter.sequence == 1 for r in cluster.replicas.values())
        emit_trace("stable_delayed", cluster, trace + tail)
    finally:
        cluster.close()


@pytest.mark.parametrize("kind", sorted(KINDS))
@pytest.mark.parametrize("mutation", ["signature", "signed_conflict"])
def test_near_duplicate_cannot_bypass_outer_signature_or_equivocation(tmp_path, kind, mutation):
    cluster = Cluster(tmp_path)
    try:
        cluster.pump(cluster.replicas["a"].propose({"type": "APPLY", "state": {"x": 1}}),
                     hold={"ORDER_VOTE", "ORDER_CERT"})
        target = cluster.replicas["b"]
        slot = target._slot()
        table = {"PREPREPARE": "proposals", "PREPARE": "prepares", "COMMIT": "commits"}[kind]
        message = slot[table]["0"]
        if kind != "PREPREPARE":
            message = next(iter(message.values()))
        bad = deepcopy(message)
        if mutation == "signature":
            bad["signature"] = "00" * 64
        else:
            bad["body"]["value"]["command"]["state"] = {"x": 2}
            bad = sign_message(kind, bad["body"], bad["sender"], cluster.keys[bad["sender"]])
        before = canonical(target.state)
        with pytest.raises(ProtocolRejected):
            target.receive(bad)
        assert canonical(target.state) == before
    finally:
        cluster.close()


def test_duplicate_after_observer_storage_failure_retries_persistence_before_ack(tmp_path, monkeypatch):
    cluster = Cluster(tmp_path, observer=True)
    try:
        # Observer stores and checks votes but emits no phase envelopes. Thus
        # a failed persist can leave a received map populated with _out empty.
        observer = cluster.replicas["e"]
        first = cluster.replicas["a"].propose({"type": "APPLY", "state": {"x": 1}})
        message = next(message for node, message in first
                       if node == "e" and message["kind"] == "PREPREPARE")
        original = observer.store.persist
        attempts = []

        def fail_once(state, outbound=()):
            attempts.append(True)
            if len(attempts) == 1:
                raise sqlite3.OperationalError("declared test failure")
            return original(state, outbound)

        monkeypatch.setattr(observer.store, "persist", fail_once)
        with pytest.raises(sqlite3.OperationalError):
            observer.receive(message)
        assert observer._out == []
        assert observer.store.load()["slots"] == {}
        assert observer.receive(message) == []
        assert len(attempts) == 2
        assert observer.store.load() == observer.state
    finally:
        cluster.close()


@pytest.mark.parametrize("duplicate_kind", ["PREPREPARE", "PREPARE", "COMMIT"])
def test_imported_alternate_commit_proof_still_refreshes_on_duplicate(tmp_path, duplicate_kind):
    cluster = Cluster(tmp_path)
    try:
        held, trace = cluster.pump(cluster.replicas["a"].propose(
            {"type": "APPLY", "state": {"variant": True}}),
            hold={"ORDER_VOTE", "ORDER_CERT"})
        target = cluster.replicas["b"]
        slot = target._slot()
        local_qc = deepcopy(slot["commit_qc"])
        alternative = next(message for node, message in held
            if node == "b" and message["kind"] == "ORDER_VOTE"
            and message["sender"] != "b" and message["body"]["commit_qc"] != local_qc)
        target.receive(alternative)
        assert target.adapter.sequence == 0 and slot["commit_qc"] != local_qc
        table = {"PREPREPARE": "proposals", "PREPARE": "prepares", "COMMIT": "commits"}[duplicate_kind]
        duplicate = slot[table]["0"]
        if duplicate_kind != "PREPREPARE":
            duplicate = next(iter(duplicate.values()))
        assert target.receive(duplicate) == []
        assert slot["commit_qc"] == local_qc
        emit_trace(f"alternate_{duplicate_kind}", cluster, trace)
    finally:
        cluster.close()


def test_future_votes_and_authorized_new_view_remain_full_progress_inputs(tmp_path):
    cluster = Cluster(tmp_path)
    try:
        # Give every replica the request, while withholding phase PREPAREs.
        held, trace = cluster.pump(cluster.replicas["a"].propose(
            {"type": "APPLY", "state": {"future": True}}), hold={"PREPARE"})
        traffic = deque()
        for node in "bcd":
            traffic.extend(cluster.replicas[node].timeout())
        to_a = []
        while traffic:
            node, message = traffic.popleft()
            if node == "a":
                to_a.append((node, message))
            elif message["kind"] not in {"ORDER_VOTE", "ORDER_CERT"}:
                traffic.extend(cluster.replicas[node].receive(message))
        replica = cluster.replicas["a"]
        future = [(node, message) for node, message in to_a
                  if message["kind"] in {"PREPARE", "COMMIT"}]
        assert future and replica._slot()["view"] == 0
        for _, message in future:
            assert message["body"]["view"] == 1
            replica.receive(message)
        assert replica._slot()["prepares"].get("1")
        # Delivery of signed VC/NEW_VIEW/PREPREPARE authorizes view 1 and
        # immediately consumes the previously received votes.
        remaining = [(node, message) for node, message in to_a
                     if message["kind"] not in {"PREPARE", "COMMIT"}]
        cluster.pump(remaining)
        stable = [item for r in cluster.replicas.values() for item in r.store.outbound()
                  if item[1]["kind"] in {"ORDER_VOTE", "ORDER_CERT"}]
        cluster.pump(stable)
        assert all(r.adapter.sequence == 1 for r in cluster.replicas.values())
        emit_trace("future_view", cluster, trace)
    finally:
        cluster.close()


def test_verified_dependency_extension_preserves_previously_valid_phase_input(tmp_path):
    target = Cluster(tmp_path / "target", ledger=True)
    source = Cluster(tmp_path / "source", chain="remote", ledger=True)
    try:
        local_owner = KeyOwner(2026120212, "local", 0)
        local_state = ContinuityLedger("local").candidate_operations([
            local_owner.operation("pending-local", 0)])
        held, trace = target.pump(target.replicas["a"].propose(
            {"type": "APPLY", "state": local_state}), hold={"COMMIT"})
        remote_owner = KeyOwner(2026120213, "remote", 0)
        for number in range(2):
            adapter = source.replicas["a"].adapter
            remote_state = ContinuityLedger("remote", adapter.machine.application_state).candidate_operations([
                remote_owner.operation(f"remote-{number}", number)])
            source.pump(source.replicas["a"].propose({"type": "APPLY", "state": remote_state}))
            row = dict(chain="remote", certificate=source.replicas["a"].history()[-1])
            for replica in target.replicas.values():
                replica.adapter.install_proof_orders([row],
                    {"remote": source.genesis.to_dict()},
                    {"remote": ContinuityLedger("remote").snapshot()})
                slot = replica._slot()
                for message in [slot["proposals"]["0"], *slot["prepares"]["0"].values()]:
                    before = canonical(replica.state)
                    assert replica.receive(message) == []
                    assert canonical(replica.state) == before
        _, tail = target.pump(held)
        assert all(r.adapter.sequence == 1 for r in target.replicas.values())
        emit_trace("dependency_extension", target, trace + tail)
    finally:
        target.close()
        source.close()
