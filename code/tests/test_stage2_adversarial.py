"""Independent attacks against real one-key stage-two voting APIs.

Constructed quorum evidence below is verifier input, not a claim that several
correct replicas equivocate in a <= f execution. Queue recovery tests exercise
actual replica-generated evidence separately.
"""
from collections import deque
from copy import deepcopy

import pytest

from abobft.common import (
    Certificate, Configuration, ProtocolRejected, canonical, fixture_keys, public_registry,
    sign_vote,
)
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.voting import Replica
from abobft.stage2.wire import sign_message


class AttackSystem:
    def __init__(self, path):
        self.path = path
        self.nodes = tuple("abcdefgh")
        self.keys = fixture_keys(self.nodes, seed=2026102902)
        self.registry = public_registry(self.keys)
        self.genesis = Configuration("attack-local", 0, self.nodes[:4], "a")
        self.replicas = {}
        self.adapters = {}
        for node in self.nodes:
            self.restart(node)

    def restart(self, node):
        if node in self.replicas:
            self.replicas[node].close()
        adapter = Stage2Adapter(self.genesis, self.registry, {"counter": 0})
        self.adapters[node] = adapter
        self.replicas[node] = Replica(node, self.keys[node], self.registry,
                                      adapter, self.path / f"{node}.sqlite")
        return self.replicas[node]

    def value(self, counter=1, node="b"):
        return self.adapters[node].machine.order_content(
            {"type": "APPLY", "state": {"counter": counter}})

    def body(self, value=None, view=0):
        value = self.value() if value is None else value
        return {key: value[key] for key in
                ("chain", "epoch", "configuration", "sequence")} | {
                    "view": view, "value": deepcopy(value)}

    def signed(self, kind, body, sender):
        return sign_message(kind, body, sender, self.keys[sender])

    def prepared(self, value=None, view=0, signers="abc"):
        body = self.body(value, view)
        leader = self.genesis.members[view % 4]
        return {
            "proposal": self.signed("PREPREPARE", body, leader),
            "prepares": [self.signed("PREPARE", body, node) for node in signers],
        }

    def committed(self, value=None, view=0):
        body = self.body(value, view)
        return {"prepared": self.prepared(value, view),
                "commits": [self.signed("COMMIT", body, node) for node in "abc"]}

    def reports(self, prepared=None, view=1, signers="abc"):
        context = self.body(view=view)
        context.pop("value")
        return [self.signed("VIEW_CHANGE", context | {
            "prepared": deepcopy(prepared), "commit_qc": None}, node)
                for node in signers]

    def new_view(self, reports, selected=None, view=1, sender="b"):
        context = self.body(view=view)
        context.pop("value")
        return self.signed("NEW_VIEW", context | {
            "view_changes": reports, "selected": selected}, sender)

    def close(self):
        for replica in self.replicas.values():
            replica.close()

    def pump(self, messages, *, silent=(), hold_kinds=()):
        """Deliver actual replica outputs in FIFO order with a declared fault.

        Silent identities receive no messages and generate no queued behavior.
        Held kinds are retained verbatim for a later network continuation.
        Unexpected protocol rejection fails the test instead of being hidden.
        """
        queue = deque(messages)
        held = []
        delivered = 0
        while queue:
            recipient, message = queue.popleft()
            if recipient in silent or message["sender"] in silent:
                continue
            if message["kind"] in hold_kinds:
                held.append((recipient, message))
                continue
            queue.extend(self.replicas[recipient].receive(message))
            delivered += 1
            assert delivered < 20000, "unexpected unbounded protocol chatter"
        return held


@pytest.fixture
def system(tmp_path):
    instance = AttackSystem(tmp_path)
    yield instance
    instance.close()


def assert_no_order_output(messages):
    assert all(message["kind"] not in {"ORDER_VOTE", "ORDER_CERT"}
               for _, message in messages)


def test_primary_equivocation_cannot_replace_same_view_vote(system):
    replica = system.replicas["b"]
    first = system.signed("PREPREPARE", system.body(system.value(1)), "a")
    outbound = replica.receive(first)
    prepares = [message for _, message in outbound if message["kind"] == "PREPARE"]
    assert prepares and all(message["body"]["value"] == system.value(1) for message in prepares)
    before = canonical(replica.state)
    conflicting = system.signed("PREPREPARE", system.body(system.value(2)), "a")
    with pytest.raises(ProtocolRejected, match="equivocat"):
        replica.receive(conflicting)
    assert canonical(replica.state) == before
    assert replica.status()["sequence"] == 0


def test_restart_preserves_preprepare_vote_lock_before_delivery(system):
    replica = system.replicas["b"]
    replica.receive(system.signed("PREPREPARE", system.body(system.value(1)), "a"))
    # None of its outgoing votes have been delivered. Its own durable vote must
    # still constrain it after reconstructing a fresh application adapter.
    restarted = system.restart("b")
    with pytest.raises(ProtocolRejected, match="equivocat"):
        restarted.receive(system.signed("PREPREPARE", system.body(system.value(2)), "a"))
    assert restarted.status()["sequence"] == 0
    assert restarted.store.outbound()


def test_duplicate_prepare_packets_do_not_inflate_distinct_quorum(system):
    replica = system.replicas["b"]
    replica.receive(system.signed("PREPREPARE", system.body(), "a"))
    one_voter = system.signed("PREPARE", system.body(), "a")
    outbound = []
    for _ in range(12):
        outbound.extend(replica.receive(one_voter))
    assert not replica.status()["prepared"]
    assert all(message["kind"] != "COMMIT" for _, message in outbound)
    assert_no_order_output(outbound)
    assert replica.status()["sequence"] == 0


def test_commit_quorum_arriving_before_prepare_cannot_authorize_order(system):
    replica = system.replicas["b"]
    outbound = []
    for sender in "acd":
        outbound.extend(replica.receive(system.signed("COMMIT", system.body(), sender)))
    assert_no_order_output(outbound)
    assert not replica.status()["prepared"]
    assert not replica.status()["order_locked"]
    assert replica.status()["sequence"] == 0


@pytest.mark.parametrize("mutation", [
    "wrong_chain", "wrong_epoch", "wrong_configuration", "wrong_predecessor",
    "boolean_sequence", "outsider", "signature", "wrong_primary",
])
def test_cross_context_and_authentication_attacks_do_not_vote(system, mutation):
    replica = system.replicas["b"]
    body = system.body()
    sender = "a"
    if mutation == "wrong_chain":
        body["chain"] = "different-local"
    elif mutation == "wrong_epoch":
        body["epoch"] += 1
    elif mutation == "wrong_configuration":
        body["configuration"] = "0" * 64
    elif mutation == "wrong_predecessor":
        body["value"]["previous"] = "0" * 64
    elif mutation == "boolean_sequence":
        body["sequence"] = True
    elif mutation == "outsider":
        sender = "h"
    elif mutation == "wrong_primary":
        sender = "c"
    message = system.signed("PREPREPARE", body, sender)
    if mutation == "signature":
        message["signature"] = "00" * 64
    before = system.adapters["b"].export_state()
    with pytest.raises(ProtocolRejected):
        replica.receive(message)
    assert system.adapters["b"].export_state() == before
    assert replica.status()["sequence"] == 0
    assert not replica.status()["prepared"]


@pytest.mark.parametrize("mutation", [
    "wrong_selected", "quorum_missing", "duplicate_report", "wrong_leader",
    "mixed_target", "invalid_report_signature", "duplicate_prepare",
    "future_prepared", "omit_prepared_selection",
])
def test_new_view_requires_matching_verified_highest_prepared_evidence(system, mutation):
    replica = system.replicas["d"]
    prepared = system.prepared()
    reports = system.reports(prepared)
    selected = system.value()
    sender = "b"
    if mutation == "wrong_selected":
        selected = system.value(2)
    elif mutation == "quorum_missing":
        reports = reports[:2]
    elif mutation == "duplicate_report":
        reports = [reports[0], reports[0], reports[1]]
    elif mutation == "wrong_leader":
        sender = "c"
    elif mutation == "mixed_target":
        reports[-1] = system.reports(prepared, view=2, signers="c")[0]
    elif mutation == "invalid_report_signature":
        reports[-1]["signature"] = "00" * 64
    elif mutation == "duplicate_prepare":
        prepared["prepares"] = [prepared["prepares"][0]] * 3
        reports = system.reports(prepared)
    elif mutation == "future_prepared":
        reports = system.reports(system.prepared(view=1))
    elif mutation == "omit_prepared_selection":
        selected = None
    message = system.new_view(reports, selected, sender=sender)
    before = system.adapters["d"].export_state()
    with pytest.raises(ProtocolRejected):
        replica.receive(message)
    assert system.adapters["d"].export_state() == before
    assert replica.status()["view"] == 0
    assert replica.status()["sequence"] == 0


def test_admitted_faulty_report_alone_cannot_force_higher_view(system):
    replica = system.replicas["d"]
    report = system.reports(view=7, signers="a")[0]
    assert_no_order_output(replica.receive(report))
    assert replica.status()["view"] == 0
    assert replica.status()["sequence"] == 0


def test_restart_does_not_accept_stale_view_proposal(system):
    replica = system.replicas["d"]
    replica.receive(system.new_view(system.reports(), selected=None))
    assert replica.status()["view"] == 1
    replica = system.restart("d")
    assert replica.status()["view"] == 1
    outbound = replica.receive(system.signed("PREPREPARE", system.body(), "a"))
    assert outbound == []
    assert not replica.status()["prepared"]


def test_commit_proof_catchup_retains_prepared_evidence_for_view_change(system):
    replica = system.replicas["d"]
    value = system.value()
    commit = system.committed(value)
    message = system.signed("ORDER_VOTE", {
        "order": value,
        "vote": sign_vote("ORDER", value, "a", system.keys["a"]).to_dict(),
        "commit_qc": commit}, "a")
    replica.receive(message)
    # Only a and d stable votes exist locally, so it has a commit lock but not
    # a completed stable certificate. It must still be able to change view.
    assert replica.status()["order_locked"]
    assert replica.status()["sequence"] == 0
    outbound = replica.timeout()
    changes = [message for _, message in outbound if message["kind"] == "VIEW_CHANGE"]
    assert changes
    assert all(message["body"]["prepared"] is not None for message in changes)
    assert all(message["body"]["commit_qc"] is not None for message in changes)
    restarted = system.restart("d")
    assert restarted.status()["view"] == 1
    assert restarted.status()["order_locked"]


def test_incoming_ready_requires_installed_preparation(system):
    incoming = system.adapters["h"]
    with pytest.raises(ProtocolRejected, match="prepared"):
        incoming.ready_vote("h", system.keys["h"])


def test_one_byzantine_primary_equivocates_then_correct_view_recovers(system):
    command = {"type": "APPLY", "state": {"counter": 1}}
    system.pump(system.replicas["b"].propose(command), silent={"a"})
    # Exactly a is Byzantine. It signs conflicting proposals but contributes
    # no prepare or commit votes. b,c,d continue to run the actual code.
    traffic = []
    for node, counter in (("b", 1), ("c", 1), ("d", 2)):
        traffic.extend(system.replicas[node].receive(system.signed(
            "PREPREPARE", system.body(system.value(counter)), "a")))
    system.pump(traffic, silent={"a"})
    assert all(system.replicas[node].status()["sequence"] == 0 for node in "bcd")
    view_changes = []
    for node in "bcd":
        view_changes.extend(system.replicas[node].timeout())
    system.pump(view_changes, silent={"a"})
    for node in "bcdefgh":
        assert system.replicas[node].status()["sequence"] == 1
        assert system.adapters[node].machine.application_state == {"counter": 1}
    assert len({system.adapters[node].log_head for node in "bcdefgh"}) == 1


def test_restarted_journal_pins_initial_state_and_validity_policy(system):
    node = "b"
    system.replicas.pop(node).close()
    changed_initial = Stage2Adapter(system.genesis, system.registry, {"counter": 999})
    with pytest.raises(ProtocolRejected, match="journal"):
        Replica(node, system.keys[node], system.registry, changed_initial,
                system.path / f"{node}.sqlite")
    changed_policy = Stage2Adapter(system.genesis, system.registry, {"counter": 0},
                                  parents={"attack-local": "different-parent"})
    with pytest.raises(ProtocolRejected, match="journal"):
        Replica(node, system.keys[node], system.registry, changed_policy,
                system.path / f"{node}.sqlite")
    system.restart(node)


def test_malformed_buffered_future_vote_cannot_undo_valid_prefix_install(system):
    replica = system.replicas["h"]
    first = system.value()
    certificate = Certificate("ORDER", canonical(first).decode(), tuple(
        sign_vote("ORDER", first, node, system.keys[node]) for node in "abc"))
    second = dict(first, sequence=2, previous=certificate.digest,
                  command={"type": "APPLY", "state": {"counter": 2}})
    # A slow observer can receive slot-two evidence while its slot-one
    # certificate is delayed. A Byzantine sender may wrap valid public commit
    # evidence in a malformed stable vote. It must not roll back slot one.
    future = system.signed("ORDER_VOTE", {
        "order": second, "vote": {}, "commit_qc": system.committed(second)}, "a")
    replica.receive(future)
    assert replica.status()["sequence"] == 0
    replica.receive(system.signed("ORDER_CERT", {
        "certificate": certificate.to_dict(), "commit_qc": system.committed(first)}, "a"))
    assert replica.status()["sequence"] == 1
    assert replica.history() == [certificate.to_dict()]
    assert system.adapters["h"].machine.application_state == {"counter": 1}
    restarted = system.restart("h")
    assert restarted.status()["sequence"] == 1
    assert restarted.history() == [certificate.to_dict()]
