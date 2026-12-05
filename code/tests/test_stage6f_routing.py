"""Authenticated correctness and declared tradeoffs of committee routing.

These fixtures deliver individual signed messages without sockets or clocks.
Envelope counts establish routing behavior, never live speed or liveness under
arbitrary omissions. All legacy voting and receipt-barrier tests remain intact.
"""
from collections import deque
from copy import deepcopy

import pytest

from abobft.common import (Certificate, Configuration, ProtocolRejected, Vote,
                          canonical, fixture_keys, public_registry)
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.wire import sign_message, verify_message
from abobft.stage6f.routing import RoutingReplica


class Cluster:
    def __init__(self, path, *, enabled=True):
        self.names = tuple(f"n{i}" for i in range(8))
        self.keys = fixture_keys(self.names, seed=2026127101)
        self.registry = public_registry(self.keys)
        self.genesis = Configuration("local", 0, self.names[:4], "n0")
        self.path, self.enabled = path, enabled
        self.replicas = {node: self.open(node) for node in self.names}
        self.delivered = []

    def open(self, node):
        return RoutingReplica(node, self.keys[node], self.registry,
            Stage2Adapter(self.genesis, self.registry), self.path / f"{node}.sqlite",
            participants=self.names, active_voting_only=self.enabled)

    def pump(self, output, *, drop=lambda recipient, message: False):
        queue = deque(output)
        count = 0
        while queue:
            recipient, message = queue.popleft()
            if drop(recipient, message):
                continue
            self.delivered.append((recipient, deepcopy(message)))
            queue.extend(self.replicas[recipient].receive(message))
            count += 1
            assert count < 20000

    def close(self):
        for replica in self.replicas.values():
            replica.close()


@pytest.mark.parametrize("value", [None, 0, 1, "false", [], {}])
def test_routing_setting_requires_an_exact_boolean(tmp_path, value):
    keys = fixture_keys(("a", "b", "c", "d"))
    registry = public_registry(keys)
    genesis = Configuration("local", 0, tuple(keys), "a")
    with pytest.raises(ValueError, match="Boolean"):
        RoutingReplica("a", keys["a"], registry, Stage2Adapter(genesis, registry),
                       tmp_path / "not-created.sqlite", active_voting_only=value)
    assert not (tmp_path / "not-created.sqlite").exists()


def test_disabled_routing_preserves_ordinary_signed_output_and_persistence(tmp_path):
    from abobft.stage2.voting import Replica
    names = tuple(f"n{i}" for i in range(8))
    keys = fixture_keys(names, seed=2026127102)
    registry = public_registry(keys)
    genesis = Configuration("local", 0, names[:4], "n0")
    ordinary = Replica("n0", keys["n0"], registry,
        Stage2Adapter(genesis, registry), tmp_path / "ordinary.sqlite")
    routed = RoutingReplica("n0", keys["n0"], registry,
        Stage2Adapter(genesis, registry), tmp_path / "routed.sqlite")
    try:
        command = {"type": "APPLY", "state": {"value": 1}}
        assert routed.active_voting_only is False
        assert routed.propose(command) == ordinary.propose(command)
        assert routed.store.load() == ordinary.store.load()
        assert routed.store.outbound() == ordinary.store.outbound()
        assert routed.routing_snapshot()["counters"] == {}
    finally:
        ordinary.close()
        routed.close()


def test_initial_transient_output_targets_voters_and_is_durable_before_delivery(tmp_path):
    cluster = Cluster(tmp_path)
    try:
        leader = cluster.replicas["n0"]
        output = leader.propose({"type": "APPLY", "state": {"value": 1}})
        assert output == leader.store.outbound()
        assert {node for node, _ in output} == {"n1", "n2", "n3"}
        assert {message["kind"] for _, message in output} == {
            "REQUEST", "PREPREPARE", "PREPARE"}
        for _, message in output:
            verify_message(message, cluster.registry)
        assert leader.participants == cluster.names
        assert leader.routing_counters["omitted_inactive_envelopes"] == 12
        assert leader.store.load()["slots"][leader._slot_key()]["prepare_sent"]
    finally:
        cluster.close()


def test_real_quorum_certificates_keep_every_observer_synchronized(tmp_path):
    cluster = Cluster(tmp_path)
    try:
        for index in range(1, 4):
            cluster.pump(cluster.replicas["n1"].propose(
                {"type": "APPLY", "state": {"counter": index}}))
            assert {replica.adapter.sequence for replica in cluster.replicas.values()} == {index}
            assert len({replica.adapter.log_head for replica in cluster.replicas.values()}) == 1
            for node in cluster.names[4:]:
                assert not cluster.replicas[node].status()["active"]
                assert any(recipient == node and message["kind"] == "ORDER_CERT"
                           for recipient, message in cluster.delivered)
            for replica in cluster.replicas.values():
                cert = Certificate.from_dict(replica.history()[-1])
                assert len(cert.signatures) >= cluster.genesis.quorum
                assert {vote.node for vote in cert.signatures} <= set(cluster.genesis.members)
        assert sum(replica.routing_counters["omitted_inactive_envelopes"]
                   for replica in cluster.replicas.values()) > 0
    finally:
        cluster.close()


def test_faulty_primary_view_change_uses_real_active_quorum_and_certifies_observers(tmp_path):
    cluster = Cluster(tmp_path)
    drop = lambda recipient, message: recipient == "n0" or message["sender"] == "n0"
    try:
        cluster.pump(cluster.replicas["n1"].propose(
            {"type": "APPLY", "state": {"recovered": True}}), drop=drop)
        output = []
        for node in ("n1", "n2", "n3"):
            output.extend(cluster.replicas[node].timeout())
        cluster.pump(output, drop=drop)
        assert cluster.replicas["n0"].adapter.sequence == 0
        assert {cluster.replicas[node].adapter.sequence for node in cluster.names[1:]} == {1}
        new_views = [(node, message) for node, message in cluster.delivered
                     if message["kind"] == "NEW_VIEW"]
        assert new_views
        assert {node for node, _ in new_views} <= set(cluster.genesis.members)
        assert any(replica.routing_counters["omitted_NEW_VIEW"]
                   for replica in cluster.replicas.values())
        for _, message in new_views:
            verify_message(message, cluster.registry)
            assert len(message["body"]["view_changes"]) >= cluster.genesis.quorum
    finally:
        cluster.close()


def test_prepared_lock_survives_restart_and_higher_view_with_routing(tmp_path):
    cluster = Cluster(tmp_path)
    try:
        command = {"type": "APPLY", "state": {"prepared": "durable"}}
        cluster.pump(cluster.replicas["n0"].propose(command), drop=lambda recipient, message:
                     message["kind"] in {"COMMIT", "ORDER_VOTE", "ORDER_CERT"})
        assert all(cluster.replicas[node].status()["prepared"]
                   for node in cluster.genesis.members)
        old = cluster.replicas["n2"]
        saved = old.store.load()
        old.close()
        cluster.replicas["n2"] = cluster.open("n2")
        assert cluster.replicas["n2"].store.load() == saved
        assert cluster.replicas["n2"].status()["prepared"]
        output = []
        for node in ("n1", "n2", "n3"):
            output.extend(cluster.replicas[node].timeout())
        cluster.pump(output, drop=lambda recipient, message:
                     recipient == "n0" or message["sender"] == "n0")
        assert {cluster.replicas[node].adapter.sequence for node in cluster.names[1:]} == {1}
        assert all(cluster.replicas[node].adapter.machine.application_state == command["state"]
                   for node in cluster.names[1:])
        new_views = [message for _, message in cluster.delivered if message["kind"] == "NEW_VIEW"]
        assert new_views and all(message["body"]["selected"]["command"] == command
                                 for message in new_views)
    finally:
        cluster.close()


def test_disjoint_incoming_committee_gets_certified_prepare_activate_and_can_vote(tmp_path):
    cluster = Cluster(tmp_path)
    try:
        candidate = Configuration("local", 1, cluster.names[4:], "n4", cluster.genesis.digest)
        command = {"type": "PREPARE", "candidate": candidate.to_dict(),
                   "transition_id": "routed-disjoint"}
        cluster.pump(cluster.replicas["n0"].propose(command))
        assert {replica.adapter.sequence for replica in cluster.replicas.values()} == {1}
        votes = []
        content = cluster.replicas["n4"].adapter.machine.ready_content()
        for node in candidate.members[:candidate.quorum]:
            replica = cluster.replicas[node]
            replica.persist_observer_state()
            votes.append(Vote(**replica.adapter.ready_vote(node, cluster.keys[node])))
        ready = Certificate("READY", canonical(content).decode(), tuple(votes))
        cluster.pump(cluster.replicas["n0"].propose({"type": "ACTIVATE",
            "transition_id": "routed-disjoint", "ready": ready.to_dict()}))
        assert {replica.adapter.active.digest for replica in cluster.replicas.values()} == {candidate.digest}
        cluster.pump(cluster.replicas["n7"].propose(
            {"type": "APPLY", "state": {"new_epoch": 1}}))
        assert {replica.adapter.sequence for replica in cluster.replicas.values()} == {3}
        assert all(replica.adapter.machine.application_state == {"new_epoch": 1}
                   for replica in cluster.replicas.values())
        assert all(replica.participants == cluster.names for replica in cluster.replicas.values())
        with pytest.raises(ProtocolRejected, match="inactive"):
            cluster.replicas["n0"].propose({"type": "APPLY", "state": {}})
    finally:
        cluster.close()


@pytest.mark.parametrize("mutation", [
    "foreign_sender", "unknown_kind", "not_dict", "missing_context",
    "foreign_chain", "future_sequence", "boolean_sequence", "past_epoch",
    "bad_command", "extra_field", "future_view", "boolean_view",
])
def test_uncertain_or_noncurrent_envelopes_retain_ordinary_full_fanout(tmp_path, mutation):
    cluster = Cluster(tmp_path)
    try:
        replica = cluster.replicas["n0"]
        replica._slot()
        message = sign_message("REQUEST", dict(replica._ctx(), command={
            "type": "APPLY", "state": {"value": 1}}), "n0", cluster.keys["n0"])
        if mutation == "foreign_sender":
            message["sender"] = "n1"
        elif mutation == "unknown_kind":
            message["kind"] = "FUTURE_PHASE"
        elif mutation == "not_dict":
            message = []
        elif mutation == "missing_context":
            del message["body"]["configuration"]
        elif mutation == "foreign_chain":
            message["body"]["chain"] = "foreign"
        elif mutation == "future_sequence":
            message["body"]["sequence"] = 2
        elif mutation == "boolean_sequence":
            message["body"]["sequence"] = True
        elif mutation == "past_epoch":
            message["body"]["epoch"] = -1
        elif mutation == "bad_command":
            message["body"]["command"] = []
        elif mutation == "extra_field":
            message["body"]["unknown"] = 1
        else:
            message["kind"] = "PREPARE"
            message["body"]["value"] = message["body"].pop("command")
            message["body"]["view"] = 1 if mutation == "future_view" else False
        assert replica._routing_members(message) is None
        output = [(node, message) for node in cluster.names if node != replica.node_id]
        replica._out.extend(output)
        replica._route_pending_output()
        assert replica._out == output
        assert not replica.routing_counters
    finally:
        cluster.close()


def test_order_certificate_and_inactive_own_traffic_always_keep_full_fanout(tmp_path):
    cluster = Cluster(tmp_path)
    try:
        for node, kind in (("n0", "ORDER_CERT"), ("n4", "REQUEST")):
            replica = cluster.replicas[node]
            body = dict(replica._ctx(), command={"type": "APPLY", "state": {}})
            message = sign_message(kind, body, node, cluster.keys[node])
            assert replica._routing_members(message) is None
            output = [(peer, message) for peer in cluster.names if peer != node]
            replica._out.extend(output)
            replica._route_pending_output()
            assert replica._out == output
            replica._out.clear()
    finally:
        cluster.close()


@pytest.mark.parametrize("mutation", [
    None, "nested_future", "nested_foreign", "nested_boolean", "wrong_previous",
    "missing_vote", "bad_order", "bad_commit", "nested_extra",
])
def test_real_stable_vote_routes_only_with_exact_current_order_context(tmp_path, mutation):
    cluster = Cluster(tmp_path)
    try:
        replica = cluster.replicas["n0"]
        cluster.pump(replica.propose({"type": "APPLY", "state": {"value": 1}}),
            drop=lambda recipient, message: message["kind"] in {"ORDER_VOTE", "ORDER_CERT"})
        assert replica.adapter.sequence == 0
        message = next(deepcopy(message) for _, message in replica.store.outbound()
                       if message["kind"] == "ORDER_VOTE")
        verify_message(message, cluster.registry)
        assert replica._routing_members(message) == frozenset(cluster.genesis.members)
        if mutation == "nested_future":
            message["body"]["order"]["sequence"] = 2
        elif mutation == "nested_foreign":
            message["body"]["order"]["chain"] = "foreign"
        elif mutation == "nested_boolean":
            message["body"]["order"]["epoch"] = False
        elif mutation == "wrong_previous":
            message["body"]["order"]["previous"] = "other-head"
        elif mutation == "missing_vote":
            del message["body"]["vote"]
        elif mutation == "bad_order":
            message["body"]["order"] = []
        elif mutation == "bad_commit":
            message["body"]["commit_qc"] = []
        elif mutation == "nested_extra":
            message["body"]["order"]["extra"] = True
        if mutation is not None:
            assert replica._routing_members(message) is None
    finally:
        cluster.close()


@pytest.mark.parametrize("enabled,observer_has_commit", [(False, True), (True, False)])
def test_observer_only_commit_opportunity_is_reduced_but_restored_delivery_recovers(
        tmp_path, enabled, observer_has_commit):
    cluster = Cluster(tmp_path, enabled=enabled)
    try:
        # This is the existing assistance service's useful asymmetric loss
        # pattern: COMMIT reaches observers only. Routing deliberately removes
        # that opportunity; it does not claim equivalent loss recovery speed.
        cluster.pump(cluster.replicas["n0"].propose(
            {"type": "APPLY", "state": {"value": 1}}), drop=lambda recipient, message:
            message["kind"] == "COMMIT" and recipient in cluster.genesis.members)
        assert all(replica.adapter.sequence == 0 for replica in cluster.replicas.values())
        assert (cluster.replicas["n4"]._slot()["commit_qc"] is not None) == observer_has_commit
        assert all(cluster.replicas[node]._slot()["commit_qc"] is None
                   for node in cluster.genesis.members)
        # Restore phase delivery and run the ordinary signed prepared-value
        # view change. Every observer still receives complete ORDER evidence.
        output = []
        for node in cluster.genesis.members:
            output.extend(cluster.replicas[node].timeout())
        cluster.pump(output)
        assert {replica.adapter.sequence for replica in cluster.replicas.values()} == {1}
        assert all(replica.adapter.machine.application_state == {"value": 1}
                   for replica in cluster.replicas.values())
        assert cluster.replicas["n4"].routing_snapshot()[
            "observer_commit_assistance_opportunity"] == ("reduced" if enabled else "ordinary")
    finally:
        cluster.close()
