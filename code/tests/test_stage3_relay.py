"""Relay control-flow tests over an explicitly assumed ordered-log fixture.

These tests verify signatures, obligation semantics and crash reconstruction;
they are not real-process BFT or performance evidence. The deployment runner
separately exercises the same service over independently keyed TCP processes.
"""
import asyncio
from copy import deepcopy
from pathlib import Path
import sqlite3
from types import SimpleNamespace

import pytest

from abobft.common import Certificate, ProtocolRejected
from abobft.continuity import ContinuityLedger
from abobft.harness import FixtureHierarchy
from abobft.keys import KeyOwner
from abobft.stage2.application import Stage2Adapter
from abobft.stage3.relay import RelayService


class Clock:
    def __init__(self): self.value = 100.0
    def __call__(self): return self.value
    def advance(self, seconds=10): self.value += seconds


class AssumedLogCluster:
    def __init__(self, path=None, settings=None):
        self.fixture = FixtureHierarchy()
        self.clock = Clock()
        self.requests = []
        self.blocked = set()
        self.replies = {}
        self.bad_votes = set()
        self.settings = dict(settings or {})
        self.path = path
        self.runtimes = {}
        self.relays = {}
        for chain, nodes in self.fixture.nodes.items():
            for node in nodes[:8]:
                self.runtimes[node] = AssumedLogRuntime(self, node, chain)
        self.config = dict(parents=self.fixture.parents,
            chain_addresses={chain: {node: ["127.0.0.1", 1] for node in nodes[:8]}
                             for chain, nodes in self.fixture.nodes.items()},
            genesis_by_chain={chain: config.to_dict() for chain, config in self.fixture.genesis.items()},
            stage3=self.settings)
        for node, runtime in self.runtimes.items():
            self.relays[node] = RelayService(runtime, self.config, clock=self.clock)

    def relay(self, chain, offset=0):
        return self.relays[self.fixture.nodes[chain][offset]]

    def append(self, name="one", owner_seed=55, version=0):
        owner = KeyOwner(owner_seed, "local-0", 0)
        operation = owner.operation(name, version)
        self.fixture.append_operations("local-0", [operation])
        return operation

    def close(self):
        for runtime in self.runtimes.values(): runtime.proof_journal.connection.close()


class AssumedLogRuntime:
    def __init__(self, cluster, node, chain):
        self.cluster, self.node_id = cluster, node
        f = cluster.fixture
        self.adapter = Stage2Adapter(f.genesis[chain], f.registry, ContinuityLedger(chain).snapshot(),
                                     ledger=True, parents=f.parents)
        self.adapter.history = f.histories[chain]
        self.adapter.proofs = f.histories
        self.lock = asyncio.Lock()
        self.replica = SimpleNamespace(status=self._status)
        self.stop_event = asyncio.Event()
        self.fatal_error = None
        self.intents = []
        path = ":memory:" if cluster.path is None else str(Path(cluster.path) / (node.replace("/", "_") + ".sqlite"))
        self.proof_journal = SimpleNamespace(connection=sqlite3.connect(path))

    def _status(self):
        config = self.adapter.active
        return dict(active=self.node_id in config.members, leader=config.leader)

    def evidence_records(self):
        return [dict(chain=row["chain"], certificate=row["certificate"]) for row in self.cluster.fixture.orders]

    async def install_evidence(self, records):
        # Replay the complete public proof under pinned roots, independently
        # from the authoritative fixture used to implement assumed ordering.
        fresh = FixtureHierarchy()
        for row in records:
            fresh.histories[row["chain"]].apply_order(Certificate.from_dict(row["certificate"]))
        self.imported = records

    async def call_peer(self, peer, request):
        self.cluster.requests.append((peer, deepcopy(request)))
        if peer in self.cluster.blocked:
            raise ConnectionError("declared test partition")
        if peer in self.cluster.replies:
            return deepcopy(self.cluster.replies[peer])
        runtime = self.cluster.runtimes[peer]
        if request["op"] == "checkpoint_vote":
            body = request["body"]
            vote = runtime.adapter.checkpoint_vote(body, peer, self.cluster.fixture.keys[peer])
            if peer in self.cluster.bad_votes: vote["signature"] = "00" * 64
            return dict(body=body, vote=vote)
        return await self.cluster.relays[peer].dispatch(request)

    async def submit_intent(self, intent):
        self.intents.append(deepcopy(intent))
        f, chain = self.cluster.fixture, self.adapter.active.chain
        ledger = f.ledger(chain)
        kind = intent["kind"]
        if kind == "queue_export":
            checkpoint = Certificate.from_dict(intent["checkpoint"])
            state = ledger.candidate_queue_export(checkpoint, self.adapter.history)
        elif kind == "accept_checkpoint":
            checkpoint = Certificate.from_dict(intent["checkpoint"])
            state = ledger.candidate_accept_checkpoint(checkpoint, f.histories[checkpoint.body["chain"]])
        elif kind == "parent_receipt":
            checkpoint = ledger.snapshot()["pending_exports"][intent["checkpoint_digest"]]["checkpoint"]
            parent = checkpoint["body"]["destination_chain"]
            state = ledger.candidate_parent_receipt(Certificate.from_dict(intent["parent_order"]),
                                                   f.histories[parent], intent["checkpoint_digest"])
        elif kind == "checkpoint_refresh":
            state = ledger.snapshot()
        else:
            raise ProtocolRejected("unexpected test logical intent")
        if state != ledger.snapshot() or kind == "checkpoint_refresh":
            f.apply(chain, state)
        return {"pending": False}


def run(coro): return asyncio.run(coro)


def test_autonomous_three_tier_delivery_and_receipts_need_no_driver_queue_or_publish():
    cluster = AssumedLogCluster()
    operation = cluster.append()
    async def workflow():
        await cluster.relay("local-0").tick()
        await cluster.relay("regional-0").tick()
    run(workflow())
    assert operation["operation_id"] in cluster.fixture.ledger("global-0").snapshot()["operations"]
    assert cluster.relay("local-0").snapshot()["unacknowledged_originals"] == 0
    assert cluster.relay("regional-0").snapshot()["unacknowledged_originals"] == 0
    assert {request["op"] for _, request in cluster.requests} == {"checkpoint_vote", "relay_checkpoint"}
    cluster.close()


def test_unavailable_parent_does_not_expire_originals_and_eventually_recovers():
    cluster = AssumedLogCluster()
    operation = cluster.append()
    cluster.blocked.update(cluster.fixture.nodes["regional-0"][:8])
    relay = cluster.relay("local-0")
    run(relay.tick())
    before = relay.snapshot()
    assert before["pending_exports"] == before["unacknowledged_originals"] == 1
    assert before["retry_schedule"][0]["attempts"] == 1
    cluster.clock.advance(86_400)
    run(relay.tick())
    assert relay.snapshot()["pending_exports"] == 1
    cluster.blocked.clear()
    cluster.clock.advance()
    run(relay.tick())
    assert relay.snapshot()["unacknowledged_originals"] == 0
    assert operation["operation_id"] in cluster.fixture.ledger("regional-0").snapshot()["operations"]
    cluster.close()


def test_retry_state_survives_service_restart_and_is_reconstructible_if_deleted(tmp_path):
    cluster = AssumedLogCluster(tmp_path)
    cluster.append()
    cluster.blocked.update(cluster.fixture.nodes["regional-0"][:8])
    relay = cluster.relay("local-0")
    run(relay.tick())
    runtime = relay.runtime
    restarted = RelayService(runtime, cluster.config, clock=cluster.clock)
    assert restarted.snapshot()["retry_schedule"][0]["attempts"] == 1
    with runtime.proof_journal.connection:
        runtime.proof_journal.connection.execute("DELETE FROM stage3_relay_retry")
    assert restarted.snapshot()["pending_exports"] == 1
    assert restarted.snapshot()["retry_schedule"] == []
    cluster.clock.advance()
    run(restarted.tick())
    assert restarted.snapshot()["retry_schedule"][0]["attempts"] == 1
    assert restarted.snapshot()["unacknowledged_originals"] == 1
    cluster.close()


@pytest.mark.parametrize("answer", [{"received": True}, {"pending": True}, {}, {"pending": False}])
def test_transport_ack_or_pending_response_never_discharges_debt(answer):
    cluster = AssumedLogCluster()
    cluster.append()
    cluster.replies[cluster.fixture.nodes["regional-0"][0]] = answer
    relay = cluster.relay("local-0")
    run(relay.tick())
    assert relay.snapshot()["pending_exports"] == 1
    assert relay.snapshot()["receipt_count"] == 0
    assert not any(intent["kind"] == "parent_receipt" for intent in relay.runtime.intents)
    cluster.close()


def test_parent_rejects_valid_checkpoint_that_was_never_durably_exported():
    cluster = AssumedLogCluster()
    cluster.append()
    source = cluster.fixture.histories["local-0"]
    source_order = Certificate.from_dict(source.to_dict()["orders"][-1])
    checkpoint = cluster.fixture.checkpoint("local-0", source_order)
    parent = cluster.relay("regional-0")
    with pytest.raises(ProtocolRejected, match="durably exported"):
        run(parent.dispatch(dict(op="relay_checkpoint", checkpoint=checkpoint.to_dict(),
                                 records=cluster.relay("local-0").runtime.evidence_records())))
    assert parent._ledger().snapshot()["anchors"] == {}
    cluster.close()


def test_one_invalid_individual_checkpoint_vote_does_not_spoil_remaining_quorum():
    cluster = AssumedLogCluster()
    cluster.append()
    cluster.bad_votes.add(cluster.fixture.nodes["local-0"][0])
    relay = cluster.relay("local-0")
    run(relay.tick())
    assert relay.snapshot()["receipt_count"] == 1
    assert relay.snapshot()["counters"]["checkpoint_vote_failures"] == 1
    receipt = next(iter(relay._ledger().snapshot()["receipts"].values()))
    assert len(receipt["checkpoint"]["signatures"]) == 3
    cluster.close()


def test_missing_checkpoint_quorum_does_not_queue_or_deliver():
    cluster = AssumedLogCluster()
    cluster.append()
    cluster.bad_votes.update(cluster.fixture.nodes["local-0"][:2])
    relay = cluster.relay("local-0")
    run(relay.tick())
    assert relay.snapshot()["pending_exports"] == 0
    assert relay.snapshot()["unexported_originals"] == 1
    assert not any(request["op"] == "relay_checkpoint" for _, request in cluster.requests)
    cluster.close()


def test_backpressure_bounds_inflight_checkpoints_but_preserves_unexported_originals():
    cluster = AssumedLogCluster(settings={"relay_max_outstanding": 1})
    cluster.append()
    cluster.blocked.update(cluster.fixture.nodes["regional-0"][:8])
    relay = cluster.relay("local-0")
    run(relay.tick())
    cluster.append("two", owner_seed=56)
    cluster.clock.advance()
    run(relay.tick())
    assert relay.snapshot()["pending_exports"] == 1
    assert relay.snapshot()["unexported_originals"] == 1
    assert relay.snapshot()["unacknowledged_originals"] == 2
    cluster.blocked.clear()
    cluster.clock.advance()
    run(relay.tick())
    cluster.clock.advance()
    run(relay.tick())
    assert relay.snapshot()["unacknowledged_originals"] == 0
    assert len(cluster.fixture.ledger("regional-0").snapshot()["operations"]) == 2
    cluster.close()


def test_independent_active_nonleader_can_recover_an_existing_export():
    cluster = AssumedLogCluster()
    cluster.append()
    cluster.blocked.update(cluster.fixture.nodes["regional-0"][:8])
    run(cluster.relay("local-0").tick())
    follower = cluster.relay("local-0", 1)
    cluster.blocked.clear()
    cluster.clock.advance()
    run(follower.tick())
    assert follower.snapshot()["unacknowledged_originals"] == 0
    assert not any(intent["kind"] == "queue_export" for intent in follower.runtime.intents)
    cluster.close()


def test_active_nonleader_creates_checkpoint_when_primary_dies_before_export_request():
    cluster = AssumedLogCluster()
    cluster.append()
    cluster.blocked.add(cluster.fixture.nodes["local-0"][0])
    follower = cluster.relay("local-0", 1)
    run(follower.tick())
    assert follower.snapshot()["receipt_count"] == 1
    assert any(intent["kind"] == "queue_export" for intent in follower.runtime.intents)
    cluster.close()


def test_valid_parent_order_without_exact_anchor_is_not_a_receipt():
    cluster = AssumedLogCluster()
    cluster.append()
    unrelated = cluster.fixture.apply("regional-0", cluster.fixture.ledger("regional-0").snapshot())
    parent = cluster.fixture.nodes["regional-0"][0]
    cluster.replies[parent] = {"pending": False, "parent_order": unrelated.to_dict(),
                              "records": cluster.relay("local-0").runtime.evidence_records()}
    relay = cluster.relay("local-0")
    run(relay.tick())
    assert relay.snapshot()["pending_exports"] == 1
    assert relay.snapshot()["receipt_count"] == 0
    assert "does not contain" in relay.snapshot()["last_error"]
    cluster.close()


def test_fair_retry_rotation_allows_ordered_recovery_of_multiple_exports():
    cluster = AssumedLogCluster()
    cluster.append()
    cluster.blocked.update(cluster.fixture.nodes["regional-0"][:8])
    relay = cluster.relay("local-0")
    run(relay.tick())
    cluster.append("two", owner_seed=56)
    # The first failed obligation is in backoff; newly finalized originals can
    # create a second durable export instead of overwriting the first.
    run(relay.tick())
    assert relay.snapshot()["pending_exports"] == 2
    identities = [row["checkpoint"] for row in relay.snapshot()["retry_schedule"]]
    assert len(set(identities)) == 2
    cluster.blocked.clear()
    for _ in range(4):
        cluster.clock.advance()
        run(relay.tick())
    assert relay.snapshot()["pending_exports"] == 0
    assert relay.snapshot()["unacknowledged_originals"] == 0
    assert len(cluster.fixture.ledger("regional-0").snapshot()["operations"]) == 2
    cluster.close()


def test_global_tier_has_no_export_or_retry_obligation():
    cluster = AssumedLogCluster()
    global_relay = cluster.relay("global-0")
    run(global_relay.tick())
    assert global_relay.snapshot()["parent"] is None
    assert global_relay.snapshot()["unacknowledged_originals"] == 0
    assert cluster.requests == []
    cluster.close()


def test_research_relay_pause_is_durable_and_never_discharges_debt():
    cluster = AssumedLogCluster()
    cluster.append()
    relay = cluster.relay("local-0")
    run(relay.dispatch({"op": "relay_policy", "enabled": False}))
    run(relay.tick())
    assert relay.snapshot()["paused"] is True
    assert relay.snapshot()["unacknowledged_originals"] == 1
    assert relay.runtime.intents == []
    restarted = RelayService(relay.runtime, cluster.config, clock=cluster.clock)
    assert restarted.snapshot()["paused"] is True
    run(restarted.dispatch({"op": "relay_policy", "enabled": True}))
    run(restarted.tick())
    assert restarted.snapshot()["unacknowledged_originals"] == 0
    cluster.close()


@pytest.mark.parametrize("payload", [{"op": "relay_policy"}, {"op": "relay_policy", "enabled": 1},
                                      {"op": "relay_policy", "enabled": True, "surprise": 1}])
def test_research_relay_pause_rejects_malformed_settings(payload):
    cluster = AssumedLogCluster()
    with pytest.raises(ProtocolRejected, match="relay policy"):
        run(cluster.relay("local-0").dispatch(payload))
    cluster.close()


def test_new_epoch_can_export_previously_unexported_originals_after_refresh():
    cluster = AssumedLogCluster()
    cluster.append()
    f = cluster.fixture
    f.prepare("local-0")
    f.activate("local-0", f.ready("local-0"))
    relay = cluster.relay("local-0", 4)
    run(relay.tick())
    assert relay.runtime.intents[0]["kind"] == "checkpoint_refresh"
    assert relay.snapshot()["unexported_originals"] == 1
    run(relay.tick())
    assert relay.snapshot()["receipt_count"] == 1
    receipt = next(iter(relay._ledger().snapshot()["receipts"].values()))
    assert receipt["checkpoint"]["body"]["epoch"] == 1
    cluster.close()


def test_delayed_old_epoch_durable_export_remains_deliverable_after_activation():
    cluster = AssumedLogCluster()
    cluster.append()
    cluster.blocked.update(cluster.fixture.nodes["regional-0"][:8])
    run(cluster.relay("local-0").tick())
    f = cluster.fixture
    f.prepare("local-0")
    f.activate("local-0", f.ready("local-0"))
    cluster.blocked.clear()
    cluster.clock.advance()
    relay = cluster.relay("local-0", 4)
    run(relay.tick())
    assert relay.snapshot()["receipt_count"] == 1
    receipt = next(iter(relay._ledger().snapshot()["receipts"].values()))
    assert receipt["checkpoint"]["body"]["epoch"] == 0
    cluster.close()


def test_duplicate_delivery_returns_the_same_finalized_parent_order_without_new_apply():
    cluster = AssumedLogCluster()
    cluster.append()
    run(cluster.relay("local-0").tick())
    source = cluster.relay("local-0")
    receipt = next(iter(source._ledger().snapshot()["receipts"].values()))
    parent = cluster.relay("regional-0")
    before = parent.runtime.adapter.sequence
    response = run(parent.dispatch(dict(op="relay_checkpoint", checkpoint=receipt["checkpoint"],
                                         records=source.runtime.evidence_records())))
    assert parent.runtime.adapter.sequence == before
    assert Certificate.from_dict(response["parent_order"]).digest == receipt["parent_order"]
    cluster.close()


@pytest.mark.parametrize("settings", [dict(relay_max_outstanding=0), dict(relay_interval_seconds=0),
    dict(relay_retry_min_seconds=2, relay_retry_max_seconds=1)])
def test_invalid_relay_bounds_are_rejected(settings):
    cluster = AssumedLogCluster()
    with pytest.raises(ValueError):
        RelayService(cluster.relay("local-0").runtime, {**cluster.config, "stage3": settings})
    cluster.close()
