"""Transport checks use real localhost TCP, not a delivery simulator."""
import asyncio
from collections import Counter
import json
import time

import pytest

from abobft.stage2.tcp import (
    AsyncPeerTransport, FrameRejected, RPCRejected, decode_frame, encode_frame,
    rpc_call,
)


def test_framing_rejects_nonfinite_nonobject_and_oversize():
    for value in ([1], {"x": float("nan")}, {"x": "a" * 1000}):
        with pytest.raises(FrameRejected):
            encode_frame(value, 128)
    for raw in (b"{}", b"[]\n", b"{bad}\n", b'{"x":Infinity}\n', b'"x"\n'):
        with pytest.raises(FrameRejected):
            decode_frame(raw, 128)
    value = {"hello": ["world", 1, None]}
    assert decode_frame(encode_frame(value, 128), 128) == value


def test_real_tcp_echo_counts_both_directions_and_rejects_bad_rpc():
    async def scenario():
        async def handler(request):
            if request.get("op") != "echo":
                raise ValueError("unsupported operation")
            return request["value"]
        transport = AsyncPeerTransport("a", {"a": ["127.0.0.1", 0]}, handler)
        await transport.start()
        counts = Counter()
        try:
            assert await rpc_call(transport.endpoint,
                {"op": "echo", "value": [1, 2]}, counters=counts) == [1, 2]
            assert counts["tx_bytes"] == transport.counters["rx_bytes"]
            assert counts["rx_bytes"] == transport.counters["tx_bytes"]
            assert counts["rx_frames"] == counts["tx_frames"] == 1
            with pytest.raises(RPCRejected, match="unsupported"):
                await rpc_call(transport.endpoint, {"op": "unknown"})
            assert transport.counters["rejected_frames"] == 1
        finally:
            await transport.close()
    asyncio.run(scenario())


def test_malformed_and_oversized_connections_do_not_crash_server():
    async def scenario():
        async def handler(request):
            return "alive"
        transport = AsyncPeerTransport("a", {"a": ["127.0.0.1", 0]}, handler,
            max_frame_bytes=256, request_timeout=0.2)
        await transport.start()
        try:
            for raw in (b"{bad}\n", b"[]\n", b"z" * 1024 + b"\n"):
                reader, writer = await asyncio.open_connection(*transport.endpoint)
                writer.write(raw)
                await writer.drain()
                response = json.loads(await reader.readline())
                assert response["ok"] is False
                writer.close()
                await writer.wait_closed()
            assert await rpc_call(transport.endpoint, {"op": "ping"}, max_frame_bytes=256) == "alive"
            assert transport.counters["rejected_frames"] == 3
        finally:
            await transport.close()
    asyncio.run(scenario())


def test_fifo_delivery_owns_messages_and_has_bounded_queue():
    async def scenario():
        seen = []
        async def handler(request):
            seen.append(request["message"])
            return {"received": True}
        receiver = AsyncPeerTransport("b", {"b": ["127.0.0.1", 0]}, handler)
        await receiver.start()
        sender = AsyncPeerTransport("a", {"a": ["127.0.0.1", 0], "b": receiver.endpoint},
                                    handler, queue_limit=2)
        try:
            message = {"value": 1}
            assert sender.enqueue("b", message)
            message["value"] = 99
            assert sender.enqueue("b", {"value": 2})
            assert not sender.enqueue("b", {"value": 3})
            assert not sender.enqueue("unknown", {})
            await sender.drain()
            assert seen == [{"value": 1}, {"value": 2}]
            assert sender.counters["delivered_messages"] == 2
            assert sender.counters["dropped_queue_full"] == 1
            assert sender.counters["dropped_unknown_peer"] == 1
            assert sender.status()["queued_messages"] == 0
        finally:
            await sender.close()
            await receiver.close()
    asyncio.run(scenario())


def test_retry_exhaustion_is_bounded_and_does_not_poison_other_peers():
    async def scenario():
        # Binding then closing reserves a concrete currently unused local port.
        server = await asyncio.start_server(lambda r, w: None, "127.0.0.1", 0)
        unavailable = server.sockets[0].getsockname()[:2]
        server.close()
        await server.wait_closed()
        async def handler(request):
            return True
        transport = AsyncPeerTransport("a", {"a": ["127.0.0.1", 0], "b": unavailable},
            handler, retry_attempts=2, request_timeout=0.1)
        try:
            transport.enqueue("b", {"value": 1})
            await transport.drain(timeout=1)
            assert transport.counters["send_failures"] == 2
            assert transport.counters["send_retries"] == 1
            assert transport.counters["dropped_retry_exhausted"] == 1
        finally:
            await transport.close()
    asyncio.run(scenario())


def test_protocol_rejection_is_not_retried():
    async def scenario():
        async def reject(request):
            raise ValueError("bad signature")
        receiver = AsyncPeerTransport("b", {"b": ["127.0.0.1", 0]}, reject)
        await receiver.start()
        sender = AsyncPeerTransport("a", {"a": ["127.0.0.1", 0], "b": receiver.endpoint}, reject)
        try:
            sender.enqueue("b", {"signature": "invalid"})
            await sender.drain()
            assert sender.counters["rejected_messages"] == 1
            assert not sender.counters["send_retries"]
            assert receiver.counters["rejected_frames"] == 1
        finally:
            await sender.close()
            await receiver.close()
    asyncio.run(scenario())


def test_stalled_and_incomplete_peer_is_bounded():
    async def scenario():
        async def handler(request):
            return True
        transport = AsyncPeerTransport("a", {"a": ["127.0.0.1", 0]}, handler,
                                      request_timeout=0.05)
        await transport.start()
        try:
            reader, writer = await asyncio.open_connection(*transport.endpoint)
            writer.write(b'{"op":')
            await writer.drain()
            assert await asyncio.wait_for(reader.read(), 0.5) == b""
            writer.close()
            await writer.wait_closed()
            assert transport.counters["connection_errors"] == 1
            assert await rpc_call(transport.endpoint, {"op": "ping"}) is True
        finally:
            await transport.close()
    asyncio.run(scenario())


def test_oversized_response_returns_explicit_error():
    async def scenario():
        async def handler(request):
            return "a" * 1024
        transport = AsyncPeerTransport("a", {"a": ["127.0.0.1", 0]}, handler,
                                      max_frame_bytes=256)
        await transport.start()
        try:
            with pytest.raises(RPCRejected, match="response exceeds"):
                await rpc_call(transport.endpoint, {"op": "large"}, max_frame_bytes=256)
            assert transport.counters["oversized_responses"] == 1
        finally:
            await transport.close()
    asyncio.run(scenario())


def test_own_key_loader_checks_pinned_identity(tmp_path):
    from cryptography.hazmat.primitives import serialization
    from abobft.common import ProtocolRejected, fixture_keys, public_registry
    from abobft.stage2.node import load_own_private_key
    keys = fixture_keys(["a", "b"])
    registry = public_registry(keys)
    path = tmp_path / "own.key"
    path.write_text(keys["a"].private_bytes(serialization.Encoding.Raw,
        serialization.PrivateFormat.Raw, serialization.NoEncryption()).hex())
    assert load_own_private_key(path, registry["a"]).public_key().public_bytes(
        serialization.Encoding.Raw, serialization.PublicFormat.Raw).hex() == registry["a"]
    with pytest.raises(ProtocolRejected, match="pinned"):
        load_own_private_key(path, registry["b"])
    path.write_text("not a key")
    with pytest.raises(ProtocolRejected, match="private-key"):
        load_own_private_key(path, registry["a"])


def test_dependency_journal_restores_at_exact_own_prefix(tmp_path):
    from abobft.common import ProtocolRejected
    from abobft.stage2.node import ProofJournal
    path = tmp_path / "journal.sqlite3"
    first = ProofJournal(path, {}, {})
    first.append(0, [{"certificate": "first"}])
    first.append(2, [{"certificate": "second"}])
    first.close()
    restored = ProofJournal(path, {}, {})
    class Adapter:
        sequence = 0
        installed = []
        def install_proof_orders(self, records, roots, states):
            self.installed.append((self.sequence, records))
    adapter = Adapter()
    try:
        restored.before_replay(adapter)
        assert adapter.installed == [(0, [{"certificate": "first"}])]
        adapter.sequence = 1
        restored.before_replay(adapter)
        assert len(adapter.installed) == 1
        with pytest.raises(ProtocolRejected, match="unavailable"):
            restored.finish_replay()
        adapter.sequence = 2
        restored.before_replay(adapter)
        restored.finish_replay()
        assert adapter.installed[-1] == (2, [{"certificate": "second"}])
    finally:
        restored.close()


def test_attestation_receipt_commits_exact_public_own_vote(tmp_path):
    import sqlite3
    from abobft.common import fixture_keys, sign_vote
    from abobft.stage2.node import ProofJournal
    path = tmp_path / "attestation.sqlite3"
    journal = ProofJournal(path, {}, {})
    body = {"snapshot": "a" * 64, "transition_id": "development-attestation"}
    key = fixture_keys(["a"])["a"]
    vote = sign_vote("READY", body, "a", key).to_dict()
    try:
        journal.append_attestation("READY", body, vote, 3)
        # A separate SQLite connection observes the committed record, not an
        # uncommitted object shared with the signing process.
        with sqlite3.connect(path) as reader:
            purpose, encoded_body, encoded_vote, sequence = reader.execute(
                "SELECT purpose,body,vote,own_sequence FROM stage2_attestations").fetchone()
        assert purpose == "READY"
        assert json.loads(encoded_body) == body
        assert json.loads(encoded_vote) == vote
        assert sequence == 3
    finally:
        journal.close()
    with sqlite3.connect(path) as reader:
        assert reader.execute("SELECT COUNT(*) FROM stage2_attestations").fetchone()[0] == 1


def test_four_runtime_tcp_agreement_idle_and_restart(tmp_path):
    """Four runtime objects test TCP wiring; the full runner isolates processes."""
    import socket
    from cryptography.hazmat.primitives import serialization
    from abobft.common import (Certificate, Configuration, Vote, canonical,
                              fixture_keys, public_registry, verify_certificate)
    from abobft.continuity import ContinuityLedger, checkpoint_content
    from abobft.keys import KeyOwner
    from abobft.stage2.node import build_runtime
    async def scenario():
        names = ["a", "b", "c", "d"]
        keys = fixture_keys(names)
        registry = public_registry(keys)
        sockets = []
        addresses = {}
        for name in names:
            sock = socket.socket()
            sock.bind(("127.0.0.1", 0))
            sockets.append(sock)
            addresses[name] = list(sock.getsockname())
            (tmp_path / f"{name}.key").write_text(keys[name].private_bytes(
                serialization.Encoding.Raw, serialization.PrivateFormat.Raw,
                serialization.NoEncryption()).hex())
        genesis = Configuration("local", 0, tuple(names), "a")
        owner = KeyOwner(77, "local", 0)
        operation = owner.operation("key-register-1", 0)
        expected_state = ContinuityLedger("local").candidate_operations([operation])
        config = {"genesis": genesis.to_dict(), "ledger": True,
                  "parents": {"local": "regional"},
                  "registry": registry, "addresses": addresses, "timeout_seconds": 0.1}
        for sock in sockets:
            sock.close()
        runtimes = [build_runtime(config, name, tmp_path / f"{name}.key",
                                 tmp_path / f"{name}.db") for name in names]
        try:
            for runtime in runtimes:
                await runtime.start()
            # An idle chain must not rotate views merely because time passes.
            await asyncio.sleep(0.25)
            assert all(runtime.replica.status()["view"] == 0 for runtime in runtimes)
            assert all(runtime.timeout_count == 0 for runtime in runtimes)
            await rpc_call(addresses["b"], {"op": "submit", "command":
                {"type": "APPLY", "state": expected_state}})
            deadline = time.monotonic() + 8
            while not all(runtime.replica.status()["sequence"] == 1 for runtime in runtimes):
                assert time.monotonic() < deadline, [r.replica.status() for r in runtimes]
                await asyncio.sleep(0.005)
            assert len({runtime.replica.status()["log_head"] for runtime in runtimes}) == 1
            assert all(runtime.adapter.machine.application_state == expected_state
                       for runtime in runtimes)
            # CHECKPOINT signatures are independently issued by the actual
            # running source voters, after reconstructed state is durable.
            source = Certificate.from_dict(runtimes[0].replica.history()[0])
            body = checkpoint_content(runtimes[0].adapter.history, source, "regional")
            responses = [await rpc_call(addresses[name],
                {"op": "checkpoint_vote", "body": body}) for name in names[:3]]
            import sqlite3
            for name, response in zip(names[:3], responses):
                with sqlite3.connect(tmp_path / f"{name}.db") as reader:
                    purpose, encoded_body, encoded_vote, own_sequence = reader.execute(
                        "SELECT purpose,body,vote,own_sequence FROM stage2_attestations").fetchone()
                assert purpose == "CHECKPOINT"
                assert json.loads(encoded_body) == response["body"]
                assert json.loads(encoded_vote) == response["vote"]
                assert own_sequence == 1
            checkpoint = Certificate("CHECKPOINT", canonical(body).decode(),
                tuple(Vote(**response["vote"]) for response in responses))
            assert verify_certificate(checkpoint, genesis, registry, "CHECKPOINT") == body
            bad_body = {**body, "payload_root": "0" * 64}
            with pytest.raises(RPCRejected):
                await rpc_call(addresses["a"], {"op": "checkpoint_vote", "body": bad_body})
            with pytest.raises(RPCRejected):
                await rpc_call(addresses["a"], {"op": "message", "message":
                    {"kind": "COMMIT", "sender": "b", "body": {}, "signature": "0" * 128}})
            assert (await rpc_call(addresses["a"], {"op": "status"}))["sequence"] == 1
            await runtimes[-1].close()
            runtimes[-1] = build_runtime(config, "d", tmp_path / "d.key", tmp_path / "d.db")
            await runtimes[-1].start()
            status = await rpc_call(addresses["d"], {"op": "status"})
            assert status["sequence"] == 1
            assert status["runtime"]["own_private_key_count"] == 1
            assert runtimes[-1].adapter.machine.application_state == expected_state
            with pytest.raises(RPCRejected, match="prepared"):
                await rpc_call(addresses["d"], {"op": "ready"})
        finally:
            for runtime in runtimes:
                await runtime.close()
    asyncio.run(scenario())
