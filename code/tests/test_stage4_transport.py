"""Transient work bounds preserve signed messages and durable voting authority."""
import asyncio
from copy import deepcopy
import socket
import time

import pytest

from abobft.common import Configuration, fixture_keys, public_registry
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.voting import Replica
from abobft.stage3.runtime import Stage3Runtime
from abobft.stage4.transport import CurrentPositionTransport, replica_position


def position():
    return {"chain": "local", "epoch": 0, "configuration": "configuration-a", "sequence": 1, "view": 0}


def envelope(current, kind="REQUEST", marker=0):
    body = {k: v for k, v in current.items() if k != "view"}
    if kind in {"PREPREPARE", "PREPARE", "COMMIT", "VIEW_CHANGE", "NEW_VIEW"}:
        body["view"] = current["view"]
    if kind == "ORDER_VOTE":
        body = {"order": body, "marker": marker}
    elif kind == "ORDER_CERT":
        body = {"certificate": {"body": body}, "marker": marker}
    else:
        body["marker"] = marker
    return {"kind": kind, "body": body, "sender": "a", "signature": str(marker)}


def transport_fixture(current, *, queue_limit=8):
    async def handler(request):
        return True
    return CurrentPositionTransport("a", {"a": ["127.0.0.1", 0], "b": ["127.0.0.1", 1]},
        handler, current_position=lambda: dict(current), queue_limit=queue_limit,
        request_timeout=.1, retry_attempts=1)


def test_identical_queued_and_inflight_work_is_bounded_and_removed_after_delivery(monkeypatch):
    async def scenario():
        current = position()
        transport = transport_fixture(current)
        entered, release = asyncio.Event(), asyncio.Event()
        delivered = []
        async def rpc(endpoint, request, **kwargs):
            entered.set()
            await release.wait()
            delivered.append(request)
            return True
        monkeypatch.setattr("abobft.stage4.transport.rpc_call", rpc)
        try:
            message = envelope(current)
            for _ in range(1000):
                assert transport.enqueue("b", message)
            assert transport.status()["queued_messages"] == 1
            assert transport.status()["pending_envelope_identities"] == 1
            assert transport.counters["coalesced_exact_messages"] == 999
            await asyncio.wait_for(entered.wait(), 1)
            for _ in range(100):
                assert transport.enqueue("b", message)
            assert transport.status()["queued_messages"] == 0
            assert transport.status()["pending_envelope_identities"] == 1
            release.set()
            await transport.drain()
            assert len(delivered) == 1
            assert transport.status()["pending_envelope_identities"] == 0
            # A later retry is fresh work: no lasting message/application cache.
            assert transport.enqueue("b", message)
            await transport.drain()
            assert len(delivered) == 2
        finally:
            await transport.close()
    asyncio.run(scenario())


def test_current_view_work_prunes_obsolete_heads_but_preserves_request_and_stable_vote(monkeypatch):
    async def scenario():
        current = position()
        transport = transport_fixture(current, queue_limit=12)
        delivered = []
        async def rpc(endpoint, request, **kwargs):
            delivered.append(request["message"])
            return True
        monkeypatch.setattr("abobft.stage4.transport.rpc_call", rpc)
        try:
            request, order_vote = envelope(current), envelope(current, "ORDER_VOTE")
            assert transport.enqueue("b", request)
            assert transport.enqueue("b", order_vote)
            for marker in range(6):
                assert transport.enqueue("b", envelope(current, "PREPARE", marker))
            current["view"] = 3
            newest = envelope(current, "NEW_VIEW")
            assert transport.enqueue("b", newest)
            assert transport.status()["queued_messages"] == 3
            assert transport.counters["dropped_obsolete_queued"] == 6
            await transport.drain()
            assert delivered == [request, order_vote, newest]
            assert not transport.enqueue("b", envelope({**current, "view": 2}, "COMMIT"))
            assert transport.status()["pending_envelope_identities"] == 0
        finally:
            await transport.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("advance", ["sequence", "epoch"])
def test_obsolete_queued_position_is_not_sent_after_state_advances(monkeypatch, advance):
    async def scenario():
        current = position()
        transport = transport_fixture(current)
        entered, release = asyncio.Event(), asyncio.Event()
        delivered = []
        async def rpc(endpoint, request, **kwargs):
            entered.set()
            await release.wait()
            delivered.append(request["message"])
            return True
        monkeypatch.setattr("abobft.stage4.transport.rpc_call", rpc)
        try:
            first = envelope(current)
            assert transport.enqueue("b", first)
            await entered.wait()
            assert transport.enqueue("b", envelope(current, "PREPARE"))
            current["sequence"] += 1
            if advance == "epoch":
                current["epoch"] += 1
                current["configuration"] = "configuration-b"
            # No enqueue is needed to trigger the worker's stale-head check.
            release.set()
            await transport.drain()
            assert delivered == [first]
            assert transport.counters["dropped_obsolete_worker"] == 1
            assert transport.status()["pending_envelope_identities"] == 0
        finally:
            await transport.close()
    asyncio.run(scenario())


def test_delayed_unsent_old_view_packet_is_omitted_before_network_call(monkeypatch):
    async def scenario():
        current = position()
        transport = transport_fixture(current)
        transport.delay_seconds = .03
        calls = []
        async def rpc(*args, **kwargs):
            calls.append(args)
            return True
        monkeypatch.setattr("abobft.stage4.transport.rpc_call", rpc)
        try:
            assert transport.enqueue("b", envelope(current, "COMMIT"))
            await asyncio.sleep(.01)
            current["view"] = 1
            await transport.drain()
            assert calls == []
            assert transport.counters["dropped_obsolete_worker"] == 1
        finally:
            await transport.close()
    asyncio.run(scenario())


def test_newly_finalized_order_certificate_survives_epoch_change_once(monkeypatch):
    async def scenario():
        current = position()
        transport = transport_fixture(current)
        delivered = []
        async def rpc(endpoint, request, **kwargs):
            delivered.append(request["message"])
            return True
        monkeypatch.setattr("abobft.stage4.transport.rpc_call", rpc)
        try:
            certificate = envelope(current, "ORDER_CERT")
            current.update(sequence=2, epoch=1, configuration="configuration-b")
            assert transport.enqueue("b", certificate)
            await transport.drain()
            assert delivered == [certificate]
            current["sequence"] = 3
            assert not transport.enqueue("b", certificate)
        finally:
            await transport.close()
    asyncio.run(scenario())


def test_distinct_envelopes_remain_distinct_and_full_queue_does_not_leak_identity(monkeypatch):
    async def scenario():
        current = position()
        transport = transport_fixture(current, queue_limit=2)
        calls = []
        async def rpc(endpoint, request, **kwargs):
            calls.append(request)
            return True
        monkeypatch.setattr("abobft.stage4.transport.rpc_call", rpc)
        try:
            first = envelope(current)
            second = {**first, "signature": "different-actual-envelope"}
            third = envelope(current, marker=3)
            assert transport.enqueue("b", first)
            assert transport.enqueue("b", second)
            assert not transport.enqueue("b", third)
            assert transport.status()["pending_envelope_identities"] == 2
            await transport.drain()
            assert len(calls) == 2
            assert transport.status()["pending_envelope_identities"] == 0
            assert transport.enqueue("b", third)
            await transport.drain()
            assert len(calls) == 3
        finally:
            await transport.close()
    asyncio.run(scenario())


def test_real_tcp_large_full_state_consensus_survives_repeated_exact_outputs(tmp_path):
    async def scenario():
        names = tuple(f"n{i}" for i in range(4))
        keys = fixture_keys(names)
        registry = public_registry(keys)
        genesis = Configuration("local", 0, names, "n0")
        sockets, addresses, runtimes = [], {}, []
        for node in names:
            sock = socket.socket()
            sock.bind(("127.0.0.1", 0))
            sockets.append(sock)
            addresses[node] = sock.getsockname()
        for sock in sockets:
            sock.close()
        try:
            for node in names:
                adapter = Stage2Adapter(genesis, registry)
                replica = Replica(node, keys[node], registry, adapter, tmp_path / f"{node}.sqlite")
                runtime = Stage3Runtime(node, keys[node], replica, adapter, addresses,
                    timeout_seconds=.6, stage3_settings={"max_timeout_seconds": 3})
                runtime.transport = CurrentPositionTransport(node, addresses, runtime.dispatch,
                    current_position=lambda replica=replica: replica_position(replica),
                    request_timeout=5, max_frame_bytes=8 * 1024 * 1024, queue_limit=16)
                runtimes.append(runtime)
                await runtime.transport.start()
            state = {"key_record_payload": "x" * (128 * 1024), "version": 1}
            outgoing = runtimes[0].replica.propose({"type": "APPLY", "state": state})
            durable_before = runtimes[0].replica.store.outbound()
            for _ in range(80):
                runtimes[0].transport.send_many(outgoing)
            assert runtimes[0].transport.counters["coalesced_exact_messages"] >= 79 * len(outgoing)
            # Only transient pending transport work is coalesced. The complete
            # durable record is byte-for-byte unchanged by repeated scheduling.
            assert runtimes[0].replica.store.outbound() == durable_before
            deadline = time.monotonic() + 20
            while any(runtime.adapter.sequence != 1 for runtime in runtimes):
                assert time.monotonic() < deadline, [runtime.replica.status() for runtime in runtimes]
                assert not any(runtime.fatal_error for runtime in runtimes)
                await asyncio.sleep(.01)
            for runtime in runtimes:
                await runtime.transport.drain(timeout=5)
            assert all(runtime.adapter.machine.application_state == state for runtime in runtimes)
            assert len({runtime.adapter.log_head for runtime in runtimes}) == 1
            assert all(runtime.transport.counters["peak_pending_per_peer"] <= 6 for runtime in runtimes)
            assert all(runtime.transport.status()["pending_envelope_identities"] == 0 for runtime in runtimes)
            assert sum(runtime.transport.counters["rx_bytes"] for runtime in runtimes) > len(state["key_record_payload"])
        finally:
            for runtime in runtimes:
                await runtime.close()
            for sock in sockets:
                sock.close()
    asyncio.run(scenario())
