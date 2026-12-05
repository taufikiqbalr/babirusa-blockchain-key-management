"""Commit assistance uses independently emitted original quorum messages."""
import asyncio
from collections import deque
from copy import deepcopy
import socket
import time

import pytest

from abobft.common import Certificate, Configuration, ProtocolRejected, fixture_keys, public_registry
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.voting import Replica
from abobft.stage3.runtime import Stage3Runtime
from abobft.stage4.assistance import CommitAssistance


def cluster(tmp_path, *, chain="local", value=1):
    names = tuple(f"n{i}" for i in range(5))
    keys = fixture_keys(names)
    registry = public_registry(keys)
    genesis = Configuration(chain, 0, names[:4], "n0")
    addresses = {node: ["127.0.0.1", 0] for node in names}
    runtimes = {}
    for node in names:
        adapter = Stage2Adapter(genesis, registry)
        replica = Replica(node, keys[node], registry, adapter, tmp_path / f"{node}.sqlite")
        runtimes[node] = Stage3Runtime(node, keys[node], replica, adapter, addresses,
            timeout_seconds=0.1, transport_options={"retry_attempts": 1},
            stage3_settings={"max_timeout_seconds": 1})
    replicas = {node: runtime.replica for node, runtime in runtimes.items()}
    pump(replicas, replicas["n0"].propose({"type": "APPLY", "state": {"value": value}}),
         drop=lambda recipient, message: message["kind"] == "COMMIT" and recipient != "n4")
    assert all(replica.adapter.sequence == 0 for replica in replicas.values())
    assert replicas["n4"]._slot()["commit_qc"] is not None
    assert all(replicas[node]._slot()["commit_qc"] is None for node in names[:4])
    # No active replica has q COMMITs; the passive observer does. Move active
    # views without delivering a replacement NEW_VIEW certificate.
    for node in names[:4]:
        replicas[node].timeout()
    return runtimes, keys, registry, genesis


def pump(replicas, outbound, *, drop=lambda recipient, message: False):
    queue = deque(outbound)
    while queue:
        recipient, message = queue.popleft()
        if not drop(recipient, message):
            queue.extend(replicas[recipient].receive(message))


def close_all(runtimes):
    for runtime in runtimes.values():
        runtime.replica.close()


def test_observer_held_commit_proof_recovers_active_votes_without_view_rewind(tmp_path):
    runtimes, _, _, genesis = cluster(tmp_path)
    try:
        qc = deepcopy(runtimes["n4"].replica._slot()["commit_qc"])
        outbound = []
        for node in genesis.members[:genesis.quorum]:
            runtime = runtimes[node]
            messages = CommitAssistance(runtime).install(qc)
            assert messages
            assert all(message["sender"] == node for _, message in messages)
            assert all(message["kind"] == "ORDER_VOTE" for _, message in messages)
            assert runtime.replica.status()["view"] == 1
            saved = runtime.replica.store.load()
            slot = saved["slots"][runtime.replica._slot_key()]
            assert slot["order_sent"] and slot["commit_qc"] == qc
            assert all(pair in runtime.replica.store.outbound() for pair in messages)
            outbound.extend(messages)
        pump({node: runtime.replica for node, runtime in runtimes.items()}, outbound)
        assert all(runtime.adapter.sequence == 1 for runtime in runtimes.values())
        assert len({runtime.adapter.log_head for runtime in runtimes.values()}) == 1
        cert = Certificate.from_dict(runtimes["n0"].replica.history()[0])
        assert len(cert.signatures) >= genesis.quorum
        assert all(vote.node in genesis.members for vote in cert.signatures)
    finally:
        close_all(runtimes)


def test_assisted_own_vote_and_commit_lock_survive_restart(tmp_path):
    runtimes, keys, registry, genesis = cluster(tmp_path)
    try:
        old = runtimes["n1"].replica
        qc = deepcopy(runtimes["n4"].replica._slot()["commit_qc"])
        CommitAssistance(runtimes["n1"]).install(qc)
        before = old.store.outbound()
        old.close()
        adapter = Stage2Adapter(genesis, registry)
        recovered = Replica("n1", keys["n1"], registry, adapter, tmp_path / "n1.sqlite")
        runtimes["n1"].replica = recovered
        runtimes["n1"].adapter = adapter
        assert recovered.status()["view"] == 1
        assert recovered._slot()["order_sent"]
        assert recovered._slot()["commit_qc"] == qc
        assert recovered._slot()["order_lock"] == qc["prepared"]["proposal"]["body"]["value"]
        assert CommitAssistance(runtimes["n1"]).install(qc) == []
        assert recovered.store.outbound() == before
    finally:
        close_all(runtimes)


@pytest.mark.parametrize("mutation", ["signature", "duplicate", "shape"])
def test_invalid_commit_evidence_changes_no_state_or_durable_output(tmp_path, mutation):
    runtimes, _, _, _ = cluster(tmp_path)
    try:
        runtime = runtimes["n0"]
        qc = deepcopy(runtimes["n4"].replica._slot()["commit_qc"])
        if mutation == "signature":
            qc["commits"][0]["signature"] = "00" * 64
        elif mutation == "duplicate":
            qc["commits"] = [qc["commits"][0]] * 3
        else:
            qc["unexpected"] = True
        before = deepcopy(runtime.replica.state), runtime.replica.store.outbound()
        with pytest.raises(ProtocolRejected):
            CommitAssistance(runtime).install(qc)
        assert (runtime.replica.state, runtime.replica.store.outbound()) == before
    finally:
        close_all(runtimes)


def test_valid_other_chain_proof_and_inactive_voter_are_rejected(tmp_path):
    runtimes, _, _, _ = cluster(tmp_path / "local")
    foreign, _, _, _ = cluster(tmp_path / "foreign", chain="foreign")
    try:
        qc = deepcopy(foreign["n4"].replica._slot()["commit_qc"])
        with pytest.raises(ProtocolRejected, match="configuration and position"):
            CommitAssistance(runtimes["n0"]).install(qc)
        qc = deepcopy(runtimes["n4"].replica._slot()["commit_qc"])
        with pytest.raises(ProtocolRejected, match="inactive observer"):
            CommitAssistance(runtimes["n4"]).install(qc)
        assert not runtimes["n4"].replica._slot()["order_sent"]
    finally:
        close_all(runtimes)
        close_all(foreign)


def test_assistance_does_not_replace_conflicting_durable_order_lock(tmp_path):
    runtimes, _, _, _ = cluster(tmp_path / "first", value=1)
    # Independent fork fixtures create actual signed evidence of another value.
    # They model an impossible-under-assumptions conflicting quorum input, not
    # a legitimate second consensus execution on the same durable journals.
    fork, _, _, _ = cluster(tmp_path / "fork", value=2)
    try:
        runtime = runtimes["n0"]
        assistance = CommitAssistance(runtime)
        assistance.install(deepcopy(runtimes["n4"].replica._slot()["commit_qc"]))
        before = deepcopy(runtime.replica.state), runtime.replica.store.outbound()
        with pytest.raises(ProtocolRejected, match="ORDER lock"):
            assistance.install(deepcopy(fork["n4"].replica._slot()["commit_qc"]))
        assert (runtime.replica.state, runtime.replica.store.outbound()) == before
    finally:
        close_all(runtimes)
        close_all(fork)


def test_public_evidence_is_a_non_signing_same_chain_current_position_read(tmp_path):
    async def scenario():
        runtimes, _, _, _ = cluster(tmp_path)
        try:
            runtime = runtimes["n4"]
            assistance = CommitAssistance(runtime)
            request = {"op": "commit_evidence", "source": "n0", **runtime.replica._ctx()}
            before = deepcopy(runtime.replica.state), runtime.replica.store.outbound()
            response = await assistance.dispatch(request)
            assert response["commit_qc"] is not None
            assert (runtime.replica.state, runtime.replica.store.outbound()) == before
            response["commit_qc"]["commits"].clear()
            assert runtime.replica._slot()["commit_qc"]["commits"]
            for bad in ({**request, "sequence": 2}, {**request, "chain": "foreign"},
                        {**request, "source": "foreign-node"}, {**request, "source": []}):
                with pytest.raises(ProtocolRejected):
                    await assistance.dispatch(bad)
        finally:
            close_all(runtimes)
    asyncio.run(scenario())


def test_peer_round_robin_finds_observer_evidence_and_rejects_stale_response(tmp_path):
    async def scenario():
        runtimes, _, _, _ = cluster(tmp_path)
        try:
            runtime = runtimes["n0"]
            assistance = CommitAssistance(runtime)
            calls, emitted = [], []
            async def call_peer(peer, request):
                calls.append(peer)
                return await CommitAssistance(runtimes[peer]).dispatch({"source": "n0", **request})
            runtime.call_peer = call_peer
            runtime.transport.send_many = emitted.extend
            for _ in range(4):
                await assistance.tick()
            assert calls == ["n1", "n2", "n3", "n4"]
            assert emitted and runtime.replica._slot()["order_sent"]
            assert assistance.counters["verified_commit_proofs"] == 1
            async def stale(peer, request):
                return {"position": {**runtime.replica._ctx(), "sequence": 2}, "commit_qc": None}
            runtime.call_peer = stale
            await assistance.tick()
            assert assistance.counters["rejected_proofs"] == 1
        finally:
            close_all(runtimes)
    asyncio.run(scenario())


def test_background_assistance_recovers_observer_qc_over_real_tcp(tmp_path):
    async def scenario():
        runtimes, _, _, _ = cluster(tmp_path)
        sockets, addresses = [], {}
        services = []
        try:
            for node in runtimes:
                sock = socket.socket()
                sock.bind(("127.0.0.1", 0))
                sockets.append(sock)
                addresses[node] = sock.getsockname()
            for sock in sockets:
                sock.close()
            for runtime in runtimes.values():
                runtime.global_addresses = dict(addresses)
                runtime.transport.addresses = dict(addresses)
                runtime.catchup_interval = 0.01
                service = CommitAssistance(runtime)
                services.append(service)
                original = runtime.dispatch
                async def dispatch(request, service=service, original=original):
                    if request.get("op") == "commit_evidence":
                        return await service.dispatch(request)
                    return await original(request)
                runtime.transport.handler = dispatch
                # Start actual TCP message handlers, but no retransmission or
                # view-change timer. Thus only assistance can introduce the
                # observer's complete commit evidence into active voters.
                await runtime.transport.start()
            await services[0].start()
            deadline = time.monotonic() + 8
            while any(runtime.adapter.sequence != 1 for runtime in runtimes.values()):
                assert time.monotonic() < deadline
                assert not any(runtime.fatal_error for runtime in runtimes.values())
                await asyncio.sleep(0.01)
            assert services[0].counters["verified_commit_proofs"] >= 1
            assert len({runtime.adapter.log_head for runtime in runtimes.values()}) == 1
            assert all(runtime.adapter.machine.application_state == {"value": 1}
                       for runtime in runtimes.values())
        finally:
            for service in services:
                await service.close()
            for runtime in runtimes.values():
                await runtime.close()
            for sock in sockets:
                sock.close()
    asyncio.run(scenario())


def test_stage4_full_runtime_restart_resumes_durable_request_without_resubmission(tmp_path):
    """Use the actual deployment's timeout/retry operating limits, with TCP."""
    async def scenario():
        names = tuple(f"n{i}" for i in range(4))
        keys = fixture_keys(names)
        registry = public_registry(keys)
        genesis = Configuration("local", 0, names, "n0")
        sockets, addresses, runtimes, services = [], {}, [], []
        for node in names:
            sock = socket.socket()
            sock.bind(("127.0.0.1", 0))
            sockets.append(sock)
            addresses[node] = sock.getsockname()
        for sock in sockets:
            sock.close()
        def build(node):
            adapter = Stage2Adapter(genesis, registry)
            replica = Replica(node, keys[node], registry, adapter, tmp_path / f"{node}.sqlite")
            return Stage3Runtime(node, keys[node], replica, adapter, addresses,
                timeout_seconds=0.6,
                stage3_settings={"max_timeout_seconds": 3,
                    "retry_interval_seconds": .12, "catchup_interval_seconds": .10})
        try:
            old = build("n0")
            old.replica.propose({"type": "APPLY", "state": {"durable_request": "restored"}})
            await old.close()
            for node in names:
                runtime = build(node)
                runtimes.append(runtime)
                service = CommitAssistance(runtime)
                services.append(service)
                original = runtime.dispatch
                async def dispatch(request, service=service, original=original):
                    if request.get("op") == "commit_evidence":
                        return await service.dispatch(request)
                    return await original(request)
                runtime.dispatch = dispatch
                runtime.transport.handler = dispatch
            for runtime in runtimes:
                await runtime.start()
            for service in services:
                await service.start()
            deadline = time.monotonic() + 10
            # No new submit call follows reconstruction. Autonomous current
            # message retransmission and verified evidence must complete it.
            while any(runtime.adapter.sequence != 1 for runtime in runtimes):
                assert time.monotonic() < deadline, [runtime.replica.status() for runtime in runtimes]
                assert not any(runtime.fatal_error for runtime in runtimes)
                await asyncio.sleep(.02)
            assert all(runtime.adapter.machine.application_state == {"durable_request": "restored"}
                       for runtime in runtimes)
            assert len({runtime.adapter.log_head for runtime in runtimes}) == 1
        finally:
            for service in services:
                await service.close()
            for runtime in runtimes:
                await runtime.close()
            for sock in sockets:
                sock.close()
    asyncio.run(scenario())
