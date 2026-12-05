"""Recovery scheduling must not restart its sweep at every authenticated view.

The synchronous fixtures use ordinary, independently signed replica handlers.
No journal fields or view counters are edited, and no quorum is synthesized.
Only delivery is omitted while testing periodic replay admission.
"""
from collections import Counter, deque

import pytest

from abobft.common import Configuration, canonical, fixture_keys, public_registry
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.voting import Replica
from abobft.stage2.wire import verify_message
from abobft.stage3.runtime import Stage3Runtime


@pytest.fixture
def replicas():
    names = tuple(f"n{i}" for i in range(4))
    keys = fixture_keys(names)
    registry = public_registry(keys)
    genesis = Configuration("local", 0, names, "n0")
    runtimes = {}
    try:
        for name in names:
            adapter = Stage2Adapter(genesis, registry)
            replica = Replica(name, keys[name], registry, adapter, ":memory:")
            runtimes[name] = Stage3Runtime(name, keys[name], replica, adapter,
                {node: ["127.0.0.1", 0] for node in names},
                timeout_seconds=.04, stage3_settings={
                    "max_timeout_seconds": .04,
                    "retry_interval_seconds": .15})
        yield runtimes, registry
    finally:
        for runtime in runtimes.values():
            runtime.replica.close()


def checked_replay(runtime, registry, quota):
    """Check the public replay contract, including actual signature validity."""
    rows = runtime.current_retransmissions()
    assert len(rows) <= quota
    assert len({peer for peer, _ in rows}) == len(rows)
    state = runtime.replica.status()
    for _, message in rows:
        body = verify_message(message, registry)
        position = body["order"] if message["kind"] == "ORDER_VOTE" else body
        assert position["configuration"] == state["configuration"]
        assert position["sequence"] == state["sequence"] + 1
        if message["kind"] not in {"REQUEST", "ORDER_VOTE"}:
            assert body["view"] == state["view"]
    return rows


@pytest.mark.parametrize("quota", [1, 64])
def test_view_churn_does_not_restart_at_first_peer_or_request(replicas, quota):
    runtimes, registry = replicas
    runtime = runtimes["n0"]
    runtime.max_resends_per_cycle = quota
    runtime.replica.propose({"type": "APPLY", "state": {"counter": 1}})
    seen = Counter()

    # This is a legal declared envelope: the view timeout can expire between
    # successive replay cycles. Fresh timeout output is deliberately omitted.
    assert runtime.max_timeout_seconds < runtime.retry_interval
    for _ in range(18):
        seen.update((peer, message["kind"])
                    for peer, message in checked_replay(runtime, registry, quota))
        before = runtime.replica.status()["view"]
        runtime.replica.timeout()
        assert runtime.replica.status()["view"] == before + 1

    for peer in ("n1", "n2", "n3"):
        assert seen[peer, "REQUEST"] >= 1
        assert seen[peer, "VIEW_CHANGE"] >= 2


@pytest.mark.parametrize("quota", [1, 64])
def test_stable_order_votes_survive_churn_and_repeat_after_view_stabilizes(replicas, quota):
    runtimes, registry = replicas
    runtime = runtimes["n0"]
    runtime.max_resends_per_cycle = quota
    pending = deque(runtime.replica.propose({"type": "APPLY", "state": {"counter": 1}}))
    while pending:
        peer, message = pending.popleft()
        if message["kind"] not in {"ORDER_VOTE", "ORDER_CERT"}:
            pending.extend(runtimes[peer].replica.receive(message))
    assert all(node.replica.status()["order_locked"] and node.adapter.sequence == 0
               for node in runtimes.values())
    stable = {(peer, canonical(message)) for peer, message in runtime.replica.store.outbound()
              if message["kind"] in {"REQUEST", "ORDER_VOTE"}}
    assert {message["kind"] for _, message in runtime.replica.store.outbound()} >= {
        "REQUEST", "PREPREPARE", "PREPARE", "COMMIT", "ORDER_VOTE"}

    seen_during_churn = set()
    for _ in range(18):
        seen_during_churn.update((peer, canonical(message))
            for peer, message in checked_replay(runtime, registry, quota))
        runtime.replica.timeout()
    assert stable <= seen_during_churn

    # A forever growing stream of new views is not assumed to stabilize.
    # Once it does stabilize, every eligible durable envelope must recur.
    current_view = runtime.replica.status()["view"]
    expected = {(peer, canonical(message)) for peer, message in runtime.replica.store.outbound()
                if message["kind"] in {"REQUEST", "ORDER_VOTE"}
                or message["body"].get("view") == current_view}
    durable_before = runtime.replica.store.outbound()
    seen_stable = Counter()
    for _ in range(4 * len(expected)):
        seen_stable.update((peer, canonical(message))
            for peer, message in checked_replay(runtime, registry, quota))
    assert set(seen_stable) == expected
    assert min(seen_stable.values()) >= 2
    assert runtime.replica.store.outbound() == durable_before


@pytest.mark.parametrize("quota", [1, 64])
def test_next_finalized_position_replays_only_its_own_durable_output(replicas, quota):
    runtimes, registry = replicas
    runtime = runtimes["n0"]
    runtime.max_resends_per_cycle = quota
    pending = deque(runtime.replica.propose({"type": "APPLY", "state": {"counter": 1}}))
    # Establish genuine nonzero retry state before completing the old slot.
    checked_replay(runtime, registry, quota)
    while pending:
        peer, message = pending.popleft()
        pending.extend(runtimes[peer].replica.receive(message))
    assert all(node.adapter.sequence == 1 for node in runtimes.values())
    assert checked_replay(runtime, registry, quota) == []

    runtime.replica.propose({"type": "APPLY", "state": {"counter": 2}})
    seen = Counter()
    for _ in range(18):
        seen.update((peer, message["kind"])
                    for peer, message in checked_replay(runtime, registry, quota))
        runtime.replica.timeout()
    for peer in ("n1", "n2", "n3"):
        assert seen[peer, "REQUEST"] >= 1
        assert seen[peer, "VIEW_CHANGE"] >= 2
