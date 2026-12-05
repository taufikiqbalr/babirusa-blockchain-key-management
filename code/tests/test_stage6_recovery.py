"""Finite transient delivery bookkeeping; voting and durable output unchanged."""
import asyncio
from collections import Counter, deque
import socket
import time

import pytest

from abobft.stage2.tcp import FrameRejected
from abobft.stage3.runtime import ControlledTransport
from abobft.common import (Certificate, Configuration, canonical, fixture_keys,
                          public_registry, verify_certificate)
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.voting import Replica
from abobft.stage3.runtime import Stage3Runtime


def transport(**options):
    async def handler(request):
        return True
    return ControlledTransport("a", {name: ["127.0.0.1", i]
                                    for i, name in enumerate(("a", "b", "c"))},
                               handler, retry_attempts=1, **options)


def envelope(kind="PREPARE", *, sequence=1, view=0, sender="a", value=1,
             configuration="configuration"):
    return {"kind": kind, "sender": sender, "body": {
        "configuration": configuration, "sequence": sequence, "view": view,
        "value": value}, "signature": "fixture-transport-only"}


async def finish(transport):
    await asyncio.wait_for(transport.drain(), 1)
    await transport.close()


def test_queued_and_inflight_duplicates_coalesce_but_later_retry_is_allowed(monkeypatch):
    async def scenario():
        entered, release = asyncio.Event(), asyncio.Event()
        calls = []
        async def rpc(endpoint, request, **kwargs):
            calls.append(request)
            entered.set()
            await release.wait()
        monkeypatch.setattr("abobft.stage3.runtime.rpc_call", rpc)
        peer = transport(queue_limit=2)
        try:
            message = envelope()
            assert all(peer.enqueue("b", message) for _ in range(100))
            assert peer._queues["b"].qsize() == 1
            await entered.wait()
            assert all(peer.enqueue("b", message) for _ in range(100))
            assert peer._queues["b"].qsize() == 0
            assert len(calls) == 1
            assert peer.status()["pending_envelopes"] == 1
            release.set()
            await peer.drain(1)
            assert peer.status()["pending_envelopes"] == 0
            assert peer.enqueue("b", message)
            await peer.drain(1)
            assert len(calls) == 2
            assert peer.counters["coalesced_pending_messages"] == 199
        finally:
            await peer.close()
    asyncio.run(scenario())


def test_failure_releases_identity_for_fresh_durable_retry(monkeypatch):
    async def scenario():
        calls = []
        async def unavailable(endpoint, request, **kwargs):
            calls.append(request)
            raise ConnectionError("injected")
        monkeypatch.setattr("abobft.stage3.runtime.rpc_call", unavailable)
        peer = transport()
        try:
            for _ in range(2):
                assert peer.enqueue("b", envelope())
                await peer.drain(1)
                assert peer.status()["pending_envelopes"] == 0
            assert len(calls) == 2
            assert peer.counters["dropped_retry_exhausted"] == 2
        finally:
            await peer.close()
    asyncio.run(scenario())


def test_bound_is_per_peer_queue_plus_one_inflight(monkeypatch):
    async def scenario():
        entered, release = asyncio.Event(), asyncio.Event()
        async def rpc(endpoint, request, **kwargs):
            entered.set()
            await release.wait()
        monkeypatch.setattr("abobft.stage3.runtime.rpc_call", rpc)
        peer = transport(queue_limit=2)
        try:
            assert peer.enqueue("b", envelope(value=0))
            await entered.wait()
            assert peer.enqueue("b", envelope(value=1))
            assert peer.enqueue("b", envelope(value=2))
            assert not peer.enqueue("b", envelope(value=3))
            assert len(peer._pending_envelopes["b"]) == 3
            assert peer.status()["pending_limit_per_peer"] == 3
            assert peer.counters["dropped_queue_full"] == 1
            release.set()
            await peer.drain(1)
            assert not peer._pending_envelopes["b"]
        finally:
            await peer.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("kind", ["PREPREPARE", "PREPARE", "COMMIT", "VIEW_CHANGE", "NEW_VIEW"])
def test_superseded_transient_vote_is_omitted_without_removing_durable_data(kind):
    peer = transport()
    peer.delivery_position = lambda: ("configuration", 1, 3)
    assert peer._superseded(envelope(kind, view=2))
    assert not peer.enqueue("b", envelope(kind, view=2))
    assert peer.counters["dropped_superseded"] == 1
    assert not peer._queues


def test_proofs_requests_foreign_and_future_envelopes_are_not_pruned():
    peer = transport()
    peer.delivery_position = lambda: ("configuration", 2, 5)
    for kind in ("REQUEST", "ORDER_VOTE", "ORDER_CERT", "UNKNOWN"):
        assert not peer._superseded(envelope(kind, sequence=1, view=0))
    assert not peer._superseded(envelope(sequence=3, view=0))
    assert not peer._superseded(envelope(sequence=2, view=5))
    assert not peer._superseded(envelope(sequence=2, view=6))
    assert not peer._superseded(envelope(sequence=1, sender="b"))
    assert not peer._superseded(envelope(sequence=1, configuration="other"))
    assert not peer._superseded({"sender": "a", "kind": "PREPARE", "body": []})


def test_position_is_rechecked_after_network_delay(monkeypatch):
    async def scenario():
        position = ["configuration", 1, 0]
        calls = []
        async def rpc(endpoint, request, **kwargs):
            calls.append(request)
        monkeypatch.setattr("abobft.stage3.runtime.rpc_call", rpc)
        peer = transport()
        peer.delivery_position = lambda: tuple(position)
        peer.delay_seconds = 0.02
        try:
            assert peer.enqueue("b", envelope())
            await asyncio.sleep(0)
            position[2] = 1
            await peer.drain(1)
            assert calls == []
            assert peer.counters["dropped_superseded"] == 1
            assert peer.status()["pending_envelopes"] == 0
        finally:
            await peer.close()
    asyncio.run(scenario())


def test_peer_independence_and_fifo_for_distinct_envelopes(monkeypatch):
    async def scenario():
        entered, release = asyncio.Event(), asyncio.Event()
        delivered = []
        async def rpc(endpoint, request, **kwargs):
            if endpoint[1] == 1:
                entered.set()
                await release.wait()
            delivered.append((endpoint[1], request["message"]["body"]["value"]))
        monkeypatch.setattr("abobft.stage3.runtime.rpc_call", rpc)
        peer = transport()
        try:
            for value in (1, 2, 3):
                assert peer.enqueue("b", envelope(value=value))
                assert peer.enqueue("c", envelope(value=value))
            await entered.wait()
            await asyncio.wait_for(peer._queues["c"].join(), 1)
            assert delivered == [(2, 1), (2, 2), (2, 3)]
            release.set()
            await peer.drain(1)
            assert [value for port, value in delivered if port == 1] == [1, 2, 3]
        finally:
            await peer.close()
    asyncio.run(scenario())


def test_queued_copy_is_frozen_and_cancelled_pending_state_is_cleared(monkeypatch):
    async def scenario():
        entered = asyncio.Event()
        calls = []
        async def rpc(endpoint, request, **kwargs):
            calls.append(request)
            entered.set()
            await asyncio.Event().wait()
        monkeypatch.setattr("abobft.stage3.runtime.rpc_call", rpc)
        peer = transport()
        message = envelope(value=1)
        assert peer.enqueue("b", message)
        message["body"]["value"] = 999
        await entered.wait()
        assert calls[0]["message"]["body"]["value"] == 1
        assert peer.enqueue("b", envelope(value=2))
        await asyncio.wait_for(peer.close(), 1)
        assert peer.status()["pending_envelopes"] == 0
        assert not peer._pending_envelopes
        assert not peer.enqueue("b", envelope())
    asyncio.run(scenario())


def test_invalid_or_unknown_peers_do_not_allocate_identity_sets():
    peer = transport()
    for i in range(20):
        assert not peer.enqueue(f"unknown-{i}", {})
    assert not peer._pending_envelopes
    with pytest.raises(FrameRejected, match="finite"):
        peer.enqueue("b", {"number": float("nan")})
    assert not peer._pending_envelopes


@pytest.mark.parametrize("quota", [1, 2, 64])
def test_durable_replay_rotates_every_envelope_and_peer_including_order_votes(tmp_path, quota):
    names = tuple(f"n{i}" for i in range(4))
    keys = fixture_keys(names)
    registry = public_registry(keys)
    genesis = Configuration("local", 0, names, "n0")
    runtimes = {}
    for name in names:
        adapter = Stage2Adapter(genesis, registry)
        replica = Replica(name, keys[name], registry, adapter, tmp_path / f"{name}.sqlite")
        runtimes[name] = Stage3Runtime(name, keys[name], replica, adapter,
            {node: ["127.0.0.1", 0] for node in names},
            stage3_settings={"max_resends_per_cycle": quota})
    try:
        queue = deque(runtimes["n0"].replica.propose({"type": "APPLY", "state": {"value": 1}}))
        # Normal signed handlers produce each own ORDER_VOTE, but omit their
        # inter-peer delivery so the genuine committed position remains open.
        while queue:
            recipient, message = queue.popleft()
            if message["kind"] not in {"ORDER_VOTE", "ORDER_CERT"}:
                queue.extend(runtimes[recipient].replica.receive(message))
        runtime = runtimes["n0"]
        assert all(r.replica.status()["order_locked"] and r.adapter.sequence == 0
                   for r in runtimes.values())
        saved = runtime.replica.store.outbound()
        expected = {(recipient, canonical(message)) for recipient, message in saved}
        assert {message["kind"] for _, message in saved} >= {
            "REQUEST", "PREPREPARE", "PREPARE", "COMMIT", "ORDER_VOTE"}
        counts = Counter()
        for _ in range(3 * len(expected)):
            messages = runtime.current_retransmissions()
            assert len(messages) <= quota
            assert len({recipient for recipient, _ in messages}) == len(messages)
            counts.update((recipient, canonical(message)) for recipient, message in messages)
        assert set(counts) == expected
        assert min(counts.values()) >= 2
        assert runtime.replica.store.outbound() == saved

        changes = runtime.replica.timeout()
        view = runtime.replica.status()["view"]
        seen = []
        for _ in range(24):
            messages = runtime.current_retransmissions()
            assert len(messages) <= quota
            assert len({recipient for recipient, _ in messages}) == len(messages)
            seen.extend(messages)
        assert {message["kind"] for _, message in seen} >= {"REQUEST", "VIEW_CHANGE", "ORDER_VOTE"}
        assert all(message["kind"] in {"REQUEST", "ORDER_VOTE"}
                   or message["body"].get("view") == view for _, message in seen)

        # Complete individually signed view-change evidence for the next
        # leader, keeping generated NEW_VIEW output durable but undelivered.
        for name in names[1:]:
            changes.extend(runtimes[name].replica.timeout())
        queue = deque(changes)
        while queue:
            recipient, message = queue.popleft()
            if message["kind"] == "VIEW_CHANGE":
                queue.extend(runtimes[recipient].replica.receive(message))
        leader = runtimes["n1"]
        assert leader.replica.status()["view"] == 1
        assert any(message["kind"] == "NEW_VIEW"
                   for _, message in leader.replica.store.outbound())
        expected_current = {(recipient, canonical(message))
                            for recipient, message in leader.replica.store.outbound()
                            if message["kind"] in {"REQUEST", "ORDER_VOTE"}
                            or message["body"].get("view") == 1}
        seen_current = Counter()
        for _ in range(4 * len(expected_current)):
            messages = leader.current_retransmissions()
            assert len(messages) <= quota
            assert len({recipient for recipient, _ in messages}) == len(messages)
            seen_current.update((recipient, canonical(message)) for recipient, message in messages)
        assert set(seen_current) == expected_current
        assert min(seen_current.values()) >= 2
    finally:
        for runtime in runtimes.values():
            runtime.replica.close()


def test_production_defaults_recover_prepared_high_view_without_resubmission(tmp_path):
    """Separate declared envelope, not a relaxation of the original tight test."""
    async def scenario():
        names = tuple(f"n{i}" for i in range(4))
        keys = fixture_keys(names)
        registry = public_registry(keys)
        genesis = Configuration("local", 0, names, "n0")
        sockets, addresses = [], {}
        for name in names:
            sock = socket.socket()
            sock.bind(("127.0.0.1", 0))
            sockets.append(sock)
            addresses[name] = list(sock.getsockname())
        for sock in sockets:
            sock.close()

        def make(name):
            adapter = Stage2Adapter(genesis, registry)
            replica = Replica(name, keys[name], registry, adapter, tmp_path / f"{name}.sqlite")
            return Stage3Runtime(name, keys[name], replica, adapter, addresses)

        old = {name: make(name) for name in names}
        try:
            command = {"type": "APPLY", "state": {"high_view": "recovered"}}
            queue = deque(old["n0"].replica.propose(command))

            def deliver_preparation(queue):
                while queue:
                    recipient, message = queue.popleft()
                    if message["kind"] not in {"COMMIT", "ORDER_VOTE", "ORDER_CERT"}:
                        queue.extend(old[recipient].replica.receive(message))

            deliver_preparation(queue)
            for _ in range(9):
                queue = deque(output for runtime in old.values()
                              for output in runtime.replica.timeout())
                deliver_preparation(queue)
            assert all(runtime.replica._slot()["prepared"]["proposal"]["body"]["view"] == 9
                       for runtime in old.values())
            for _ in range(22):
                queue = deque(output for runtime in old.values()
                              for output in runtime.replica.timeout())
                while queue:
                    recipient, message = queue.popleft()
                    if message["kind"] == "VIEW_CHANGE":
                        queue.extend(old[recipient].replica.receive(message))
            assert all(runtime.replica.status()["view"] == 31
                       and runtime.adapter.sequence == 0
                       and runtime.replica._slot()["prepared"]["proposal"]["body"]["view"] == 9
                       for runtime in old.values())
        finally:
            for runtime in old.values():
                await runtime.close()

        restarted = [make(name) for name in names]
        try:
            for runtime in restarted:
                assert runtime.timeout_seconds == .5
                assert runtime.max_timeout_seconds == 2
                assert runtime.retry_interval == .15
                assert runtime.catchup_interval == .25
                assert runtime.transport.request_timeout == 2
                await runtime.start()
            deadline = time.monotonic() + 10
            # No submit after restart, no manually delivered sync/evidence.
            while not all(runtime.adapter.sequence == 1 for runtime in restarted):
                assert not any(runtime.background_errors for runtime in restarted)
                assert time.monotonic() < deadline, [r.replica.status() for r in restarted]
                await asyncio.sleep(.01)
            assert len({runtime.adapter.log_head for runtime in restarted}) == 1
            for runtime in restarted:
                assert runtime.adapter.machine.application_state == {"high_view": "recovered"}
                history = runtime.replica.history()
                assert len(history) == 1
                certificate = Certificate.from_dict(history[0])
                assert certificate.purpose == "ORDER"
                verify_certificate(certificate, genesis, registry)
        finally:
            for runtime in restarted:
                await runtime.close()
    asyncio.run(scenario())
