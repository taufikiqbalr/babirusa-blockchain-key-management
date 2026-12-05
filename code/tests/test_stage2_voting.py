from collections import deque

import pytest

from abobft.common import (Certificate, Configuration, ProtocolRejected, Vote,
                          canonical, fixture_keys, public_registry)
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.voting import Replica


def cluster(tmp_path, n=4, observers=0):
    names = tuple(f"n{i}" for i in range(n + observers))
    keys = fixture_keys(names)
    registry = public_registry(keys)
    config = Configuration("local", 0, tuple(sorted(names[:n])), names[0])
    replicas = {node: Replica(node, keys[node], registry, Stage2Adapter(config, registry),
                             tmp_path / f"{node}.sqlite") for node in names}
    return replicas, keys, registry, config


def pump(replicas, outgoing, *, drop=lambda recipient, message: False, limit=100000):
    queue = deque(outgoing)
    delivered = []
    while queue:
        recipient, message = queue.popleft()
        if drop(recipient, message):
            continue
        delivered.append((recipient, message))
        queue.extend(replicas[recipient].receive(message))
        if len(delivered) > limit:
            raise AssertionError("protocol message loop did not terminate")
    return delivered


@pytest.mark.parametrize("n", [4, 7])
def test_real_individual_votes_finalize_sequential_commands(tmp_path, n):
    replicas, _, registry, config = cluster(tmp_path, n)
    for index in range(1, 4):
        delivered = pump(replicas, replicas[config.members[-1]].propose(
            {"type": "APPLY", "state": {"counter": index}}))
        assert {r.status()["sequence"] for r in replicas.values()} == {index}
        assert len({r.status()["log_head"] for r in replicas.values()}) == 1
        for r in replicas.values():
            cert = Certificate.from_dict(r.history()[-1])
            assert len(cert.signatures) >= config.quorum
            assert r.adapter.machine.application_state == {"counter": index}
        assert {message["kind"] for _, message in delivered} >= {
            "REQUEST", "PREPREPARE", "PREPARE", "COMMIT", "ORDER_VOTE", "ORDER_CERT"}


def test_faulty_primary_timeout_rotates_to_live_leader(tmp_path):
    replicas, _, _, config = cluster(tmp_path)
    dead = {"n0"}
    drop = lambda recipient, message: recipient in dead or message["sender"] in dead
    pump(replicas, replicas["n1"].propose({"type": "APPLY", "state": {"recovered": True}}), drop=drop)
    assert all(r.status()["sequence"] == 0 for r in replicas.values())
    outgoing = []
    for node in ("n1", "n2", "n3"):
        outgoing.extend(replicas[node].timeout())
    pump(replicas, outgoing, drop=drop)
    assert {replicas[node].status()["sequence"] for node in ("n1", "n2", "n3")} == {1}
    assert replicas["n0"].status()["sequence"] == 0


def test_two_unavailable_replicas_cannot_manufacture_quorum(tmp_path):
    replicas, _, _, _ = cluster(tmp_path)
    drop = lambda recipient, message: recipient in {"n2", "n3"} or message["sender"] in {"n2", "n3"}
    pump(replicas, replicas["n0"].propose({"type": "APPLY", "state": {"value": 1}}), drop=drop)
    pump(replicas, replicas["n0"].timeout() + replicas["n1"].timeout(), drop=drop)
    assert {r.status()["sequence"] for r in replicas.values()} == {0}
    assert not any(r.history() for r in replicas.values())


def test_prepared_value_survives_timeout_and_restart(tmp_path):
    replicas, keys, registry, config = cluster(tmp_path)
    command = {"type": "APPLY", "state": {"durable": 1}}
    pump(replicas, replicas["n0"].propose(command),
         drop=lambda recipient, message: message["kind"] in {"COMMIT", "ORDER_VOTE", "ORDER_CERT"})
    assert all(r.status()["prepared"] for r in replicas.values())
    old = replicas["n2"]
    old.close()
    replicas["n2"] = Replica("n2", keys["n2"], registry, Stage2Adapter(config, registry), tmp_path / "n2.sqlite")
    assert replicas["n2"].status()["prepared"]
    messages = []
    for node in ("n1", "n2", "n3"):
        messages.extend(replicas[node].timeout())
    delivered = pump(replicas, messages,
                     drop=lambda recipient, message: recipient == "n0" or message["sender"] == "n0")
    assert all(replicas[node].status()["sequence"] == 1 for node in ("n1", "n2", "n3"))
    newviews = [m for _, m in delivered if m["kind"] == "NEW_VIEW"]
    assert newviews and all(m["body"]["selected"]["command"] == command for m in newviews)


def test_observer_catches_up_stable_certificates_and_restarts(tmp_path):
    replicas, keys, registry, config = cluster(tmp_path, observers=1)
    pump(replicas, replicas["n0"].propose({"type": "APPLY", "state": {"observed": True}}),
         drop=lambda recipient, message: recipient == "n4")
    observer = replicas["n4"]
    assert not observer.status()["active"]
    assert observer.status()["sequence"] == 0
    observer.sync_certificates(replicas["n0"].history())
    assert observer.status()["sequence"] == 1
    observer.persist_observer_state()
    observer.close()
    recovered = Replica("n4", keys["n4"], registry, Stage2Adapter(config, registry), tmp_path / "n4.sqlite")
    assert recovered.status()["sequence"] == 1
    assert recovered.adapter.machine.application_state == {"observed": True}
    with pytest.raises(ProtocolRejected):
        recovered.propose({"type": "APPLY", "state": {}})


def test_persistent_votes_exist_before_outbound_return(tmp_path):
    replicas, _, _, _ = cluster(tmp_path)
    leader = replicas["n0"]
    outgoing = leader.propose({"type": "APPLY", "state": {"x": 1}})
    stored = leader.store.load()
    slot = next(iter(stored["slots"].values()))
    assert slot["prepare_sent"]["0"]
    saved = leader.store.outbound()
    assert saved == outgoing
    assert any(message["kind"] == "PREPARE" for _, message in saved)


def test_replay_hook_runs_before_each_certificate_and_after_prefix(tmp_path):
    replicas, keys, registry, config = cluster(tmp_path)
    for i in range(2):
        pump(replicas, replicas["n0"].propose({"type": "APPLY", "state": {"i": i}}))
    replicas["n0"].close()
    calls = []
    rebuilt = Replica("n0", keys["n0"], registry, Stage2Adapter(config, registry),
        tmp_path / "n0.sqlite", before_replay=lambda adapter: calls.append(adapter.sequence))
    assert calls == [0, 1, 2]
    assert rebuilt.status()["sequence"] == 2


def test_journal_cannot_be_reused_with_another_identity(tmp_path):
    replicas, keys, registry, config = cluster(tmp_path)
    replicas["n0"].close()
    with pytest.raises(ProtocolRejected, match="another replica"):
        Replica("n1", keys["n1"], registry, Stage2Adapter(config, registry), tmp_path / "n0.sqlite")


def test_incorrect_own_private_key_is_rejected(tmp_path):
    _, keys, registry, config = cluster(tmp_path)
    with pytest.raises(ProtocolRejected, match="authenticated"):
        Replica("n0", keys["n1"], registry, Stage2Adapter(config, registry), tmp_path / "wrong.sqlite")


def test_observers_receive_real_order_and_disjoint_epoch_activates(tmp_path):
    replicas, keys, registry, config = cluster(tmp_path, observers=4)
    candidate = Configuration("local", 1, ("n4", "n5", "n6", "n7"), "n4", config.digest)
    command = {"type": "PREPARE", "candidate": candidate.to_dict(), "transition_id": "transition-1"}
    pump(replicas, replicas["n0"].propose(command))
    assert all(r.status()["sequence"] == 1 for r in replicas.values())
    votes = []
    content = replicas["n4"].adapter.machine.ready_content()
    for node in candidate.members[:candidate.quorum]:
        replicas[node].persist_observer_state()
        votes.append(Vote(**replicas[node].adapter.ready_vote(node, keys[node])))
    ready = Certificate("READY", canonical(content).decode(), tuple(votes))
    activation = {"type": "ACTIVATE", "transition_id": "transition-1", "ready": ready.to_dict()}
    pump(replicas, replicas["n0"].propose(activation))
    assert all(r.status()["epoch"] == 1 for r in replicas.values())
    pump(replicas, replicas["n7"].propose({"type": "APPLY", "state": {"new_epoch": True}}))
    assert all(r.status()["sequence"] == 3 for r in replicas.values())
    assert all(r.adapter.machine.application_state == {"new_epoch": True} for r in replicas.values())
    with pytest.raises(ProtocolRejected, match="inactive"):
        replicas["n0"].propose({"type": "APPLY", "state": {}})
