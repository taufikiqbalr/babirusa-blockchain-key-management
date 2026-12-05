"""Recovery checks exercise authentic votes and real localhost TCP omissions."""
import asyncio
from collections import deque
import socket
import time

import pytest

from abobft.common import Configuration, ProtocolRejected, fixture_keys, public_registry
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.voting import Replica
from abobft.stage3.runtime import ControlledTransport, Stage3Runtime


def runtime_fixture(tmp_path, *, node="n0", settings=None, addresses=None):
    names = tuple(f"n{i}" for i in range(4))
    keys = fixture_keys(names)
    registry = public_registry(keys)
    genesis = Configuration("local", 0, names, "n0")
    adapter = Stage2Adapter(genesis, registry)
    replica = Replica(node, keys[node], registry, adapter, tmp_path / f"{node}.sqlite")
    addresses = addresses or {name: ["127.0.0.1", 0] for name in names}
    return Stage3Runtime(node, keys[node], replica, adapter, addresses,
        timeout_seconds=0.04,
        transport_options={"request_timeout": 0.1, "retry_attempts": 1},
        stage3_settings=settings or {"max_timeout_seconds": 0.32,
            "retry_interval_seconds": 0.025, "catchup_interval_seconds": 0.025})


@pytest.mark.parametrize("settings", [
    {"max_timeout_seconds": 0.01}, {"max_timeout_seconds": float("nan")},
    {"retry_interval_seconds": 0}, {"catchup_interval_seconds": False},
    {"max_resends_per_cycle": 0}, {"max_resends_per_cycle": True},
])
def test_invalid_recovery_limits_rejected(tmp_path, settings):
    with pytest.raises(ValueError, match="recovery limits"):
        runtime_fixture(tmp_path, settings=settings)


def test_timeout_growth_is_bounded_and_duplicate_requests_do_not_reset_clock(tmp_path, monkeypatch):
    runtime = runtime_fixture(tmp_path)
    clock = [100.0]
    monkeypatch.setattr("abobft.stage3.runtime.time.monotonic", lambda: clock[0])
    try:
        runtime.replica.propose({"type": "APPLY", "state": {"counter": 1}})
        runtime._observe_progress()
        first = runtime._deadline
        clock[0] += 0.02
        runtime.replica.propose({"type": "APPLY", "state": {"counter": 1}})
        runtime._observe_progress()
        assert runtime._deadline == first
        runtime.replica._slot()["prepared"] = {"irrelevant_test_marker": True}
        runtime._observe_progress()
        assert runtime._deadline == first
        runtime.replica._slot()["prepared"] = None
        runtime.replica.timeout()
        runtime._observe_progress()
        assert runtime._deadline == pytest.approx(clock[0] + 0.08)
        assert runtime.effective_timeout(2) == pytest.approx(0.16)
        assert runtime.effective_timeout(10**100) == pytest.approx(0.32)
    finally:
        runtime.replica.close()


def test_retransmissions_are_durable_own_current_view_and_bounded(tmp_path):
    runtime = runtime_fixture(tmp_path, settings={"max_resends_per_cycle": 2})
    try:
        original = runtime.replica.propose({"type": "APPLY", "state": {"counter": 1}})
        seen = set()
        for _ in range(8):
            messages = runtime.current_retransmissions()
            assert len(messages) <= 2
            for recipient, message in messages:
                assert message["sender"] == runtime.node_id
                # String formatting is irrelevant; compare the persisted value.
                assert any(recipient == r and message == m for r, m in original)
                seen.add((recipient, message["kind"]))
        assert {kind for _, kind in seen} >= {"REQUEST", "PREPREPARE", "PREPARE"}
        runtime.replica.timeout()
        messages = []
        for _ in range(8):
            messages.extend(runtime.current_retransmissions())
        assert messages
        assert all(message["kind"] == "REQUEST" or message["body"].get("view") == 1
                   for _, message in messages)
        assert not any(message["kind"] in {"PREPREPARE", "PREPARE"} for _, message in messages)
    finally:
        runtime.replica.close()


def test_finalized_historical_votes_never_reenter_recurrent_retransmission(tmp_path):
    runtimes = {f"n{i}": runtime_fixture(tmp_path, node=f"n{i}") for i in range(4)}
    try:
        queue = deque(runtimes["n0"].replica.propose({"type": "APPLY", "state": {"i": 1}}))
        while queue:
            recipient, message = queue.popleft()
            queue.extend(runtimes[recipient].replica.receive(message))
        assert all(runtime.replica.status()["sequence"] == 1 for runtime in runtimes.values())
        assert runtimes["n0"].replica.store.outbound()
        assert all(runtime.current_retransmissions() == [] for runtime in runtimes.values())
    finally:
        for runtime in runtimes.values():
            runtime.replica.close()


def addresses_fixture():
    sockets, addresses = [], {}
    for i in range(4):
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        sockets.append(sock)
        addresses[f"n{i}"] = list(sock.getsockname())
    for sock in sockets:
        sock.close()
    return addresses


async def wait_sequence(runtimes, sequence, seconds=10):
    deadline = time.monotonic() + seconds
    while not all(runtime.adapter.sequence == sequence for runtime in runtimes):
        assert not any(runtime.background_errors for runtime in runtimes), [
            runtime.background_errors for runtime in runtimes]
        assert time.monotonic() < deadline, [runtime.replica.status() for runtime in runtimes]
        await asyncio.sleep(0.01)


def test_recurrent_retransmission_and_backoff_recover_after_partition_heals(tmp_path):
    async def scenario():
        addresses = addresses_fixture()
        runtimes = [runtime_fixture(tmp_path, node=node, addresses=addresses) for node in addresses]
        try:
            for runtime in runtimes:
                await runtime.start()
            for i, runtime in enumerate(runtimes):
                blocked = [node for j, node in enumerate(addresses) if (i < 2) != (j < 2)]
                await runtime.dispatch({"op": "network_policy", "blocked": blocked})
            await runtimes[0].dispatch({"op": "submit", "command":
                {"type": "APPLY", "state": {"partition_recovered": True}}})
            await asyncio.sleep(0.25)
            assert all(runtime.adapter.sequence == 0 for runtime in runtimes)
            assert any(runtime.timeout_count for runtime in runtimes)
            for runtime in runtimes:
                await runtime.dispatch({"op": "network_policy", "blocked": []})
            await wait_sequence(runtimes, 1)
            assert len({runtime.adapter.log_head for runtime in runtimes}) == 1
            assert any(runtime.recovery_counters["retransmitted_current_messages"] for runtime in runtimes)
        finally:
            for runtime in runtimes:
                await runtime.close()
    asyncio.run(scenario())


def test_unavailable_primary_recovers_and_restarted_replica_catches_up_without_sync_rpc(tmp_path):
    async def scenario():
        addresses = addresses_fixture()
        # The absent n0 owns the configured primary; three live voters suffice.
        runtimes = [runtime_fixture(tmp_path, node=node, addresses=addresses)
                    for node in ("n1", "n2", "n3")]
        try:
            for runtime in runtimes:
                await runtime.start()
            await runtimes[0].dispatch({"op": "submit", "command":
                {"type": "APPLY", "state": {"after_primary_failure": 1}}})
            await wait_sequence(runtimes, 1)
            assert sum(runtime.timeout_count for runtime in runtimes) >= 1
            newcomer = runtime_fixture(tmp_path, node="n0", addresses=addresses)
            runtimes.append(newcomer)
            await newcomer.start()
            # There is no driver history/sync/dependency delivery here.
            await wait_sequence(runtimes, 1)
            assert newcomer.adapter.machine.application_state == {"after_primary_failure": 1}
            assert newcomer.recovery_counters["anti_entropy_successes"] >= 1
        finally:
            for runtime in runtimes:
                await runtime.close()
    asyncio.run(scenario())


def test_background_exception_is_fatal_and_visible(tmp_path):
    async def scenario():
        runtime = runtime_fixture(tmp_path)
        async def broken():
            raise RuntimeError("injected background failure")
        try:
            runtime._task("injected", broken())
            await asyncio.wait_for(runtime.stop_event.wait(), 1)
            assert runtime.background_errors == ["injected:RuntimeError:injected background failure"]
            assert runtime.fatal_error == runtime.background_errors[0]
            with pytest.raises(ProtocolRejected, match="background"):
                await runtime.dispatch({"op": "status"})
        finally:
            await runtime.close()
    asyncio.run(scenario())


def test_transport_close_finishes_when_tcp_cleanup_consumes_cancellation(monkeypatch):
    """The frozen RPC cleanup can suppress cancellation while closing a writer."""
    async def scenario():
        entered = asyncio.Event()
        async def cancellation_consuming_rpc(*args, **kwargs):
            entered.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                return {"received": True}
        monkeypatch.setattr("abobft.stage3.runtime.rpc_call", cancellation_consuming_rpc)
        async def handler(request):
            return True
        transport = ControlledTransport("a", {"a": ["127.0.0.1", 0],
                                               "b": ["127.0.0.1", 1]}, handler)
        transport.enqueue("b", {"kind": "test"})
        await asyncio.wait_for(entered.wait(), 1)
        await asyncio.wait_for(transport.close(), 1)
        assert all(task.done() for task in transport._workers.values())
    asyncio.run(scenario())


def test_restart_resumes_unfinished_durable_request_without_client_resubmission(tmp_path):
    async def scenario():
        addresses = addresses_fixture()
        old = runtime_fixture(tmp_path, addresses=addresses)
        old.replica.propose({"type": "APPLY", "state": {"durable_request": "restored"}})
        await old.close()
        runtimes = [runtime_fixture(tmp_path, node=node, addresses=addresses) for node in addresses]
        try:
            for runtime in runtimes:
                await runtime.start()
            # No submit RPC follows the restart; only durable own envelopes
            # and autonomous evidence delivery may recover this command.
            await wait_sequence(runtimes, 1)
            assert all(runtime.adapter.machine.application_state == {"durable_request": "restored"}
                       for runtime in runtimes)
        finally:
            for runtime in runtimes:
                await runtime.close()
    asyncio.run(scenario())


def test_rejected_evidence_never_advances_durable_peer_cursor(tmp_path):
    async def scenario():
        runtime = runtime_fixture(tmp_path)
        class RejectingBook:
            cursor = 0
            def get_cursor(self, peer):
                return self.cursor
            def set_cursor(self, peer, value):
                self.cursor = value
            def install(self, records):
                raise ProtocolRejected("injected invalid peer certificate")
        runtime.evidence_book = RejectingBook()
        async def malicious_peer(peer, request):
            return {"records": [{"invalid": True}], "cursor": 1, "total": 1}
        runtime.call_peer = malicious_peer
        try:
            with pytest.raises(ProtocolRejected, match="invalid peer certificate"):
                await runtime.import_peer_evidence("n1")
            assert runtime.evidence_book.cursor == 0
            assert runtime.adapter.sequence == 0
        finally:
            await runtime.close()
    asyncio.run(scenario())


def test_public_evidence_pagination_and_policy_validation(tmp_path):
    async def scenario():
        runtime = runtime_fixture(tmp_path)
        try:
            ledger = await runtime.dispatch({"op": "ledger"})
            ledger["caller_mutation"] = True
            assert "caller_mutation" not in runtime.adapter.machine.application_state
            assert await runtime.dispatch({"op": "evidence", "after": 0, "limit": 1}) == {
                "records": [], "cursor": 0, "total": 0}
            for request in ({"op": "evidence", "after": -1},
                            {"op": "evidence", "limit": 65},
                            {"op": "evidence", "after": 1},
                            {"op": "network_policy", "blocked": ["unknown"]},
                            {"op": "network_policy", "delay_seconds": float("nan")}):
                with pytest.raises(ProtocolRejected):
                    await runtime.dispatch(request)
            await runtime.dispatch({"op": "network_policy", "blocked": ["n1"]})
            with pytest.raises(ConnectionError, match="policy"):
                await runtime.call_peer("n1", {"op": "evidence"})
            with pytest.raises(ProtocolRejected, match="policy"):
                await runtime.dispatch({"op": "evidence", "source": "n1"})
        finally:
            await runtime.close()
    asyncio.run(scenario())
